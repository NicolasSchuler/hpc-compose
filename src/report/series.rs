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

use crate::insight::files::{
    JobFilesInventory, LogSeverity, build_job_files_inventory_with, log_severity,
    strip_ansi_sequences,
};
use crate::insight::patterns::{
    DeviceActiveMean, IMBALANCE_LAG_PP, PatternFinding, device_on_node,
};
use crate::insight::run_telemetry::{
    AlignedTick, CoverageWindow, DeviceSeries, FleetCapacity, LoadedRunTelemetry, MigBoard,
    PhaseInterval, RunTelemetry, SamplingSummary, best_observed_fraction,
    load_run_telemetry_in_window, percentile_linear, round2, tick_has_partial_node_coverage,
    window_is_partial,
};
use crate::insight::service_graph::{ServiceGraph, build_service_graph_bounded};
use crate::job::{
    AllocationEvidence, AnnotationVerification, CoverageEvent, DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
    GpuDeviceSampleRow, JobAnnotationRecord, JobEvent, PhaseSourceKind, RunTelemetrySummary,
    ServiceRuntimeStateFile, StatsSnapshot, SubmissionRecord, allocation_totals_evidence,
    format_uptime_pct_floor, is_mig_slice_row, is_regular_file_within_boundary,
    load_annotations_jsonl, load_coverage_events_bounded, load_submission_record_from_archive_root,
    log_dir_for_record, metrics_dir_for_record_bounded, sha256_file,
    verify_annotation_numbers_by_reference,
};
use crate::output::contract::StatsOutput;
use crate::shell_quote::quote_if_needed_for_display;
use crate::time_util::parse_rfc3339_utc_unix;
use crate::tracked_paths;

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

/// How the report may state the two totals it sums over the whole
/// allocation, each by the evidence class of the run summary
/// ([`AllocationEvidence`]): the value itself when complete, the value as a
/// lower bound, or no total at all when the allocation was never observed as
/// a whole.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub(crate) struct TotalsEvidence {
    /// Evidence for the integrated GPU energy.
    pub(crate) gpu_energy: AllocationEvidence,
    /// Evidence for the idle GPU time.
    pub(crate) idle_gpu: AllocationEvidence,
}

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

/// One service lifecycle interval rendered in the service state lane.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ReportServiceLane {
    pub(crate) service: String,
    pub(crate) status: String,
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

/// One warning or error line of a log.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ReportLogFindingLine {
    /// One-based line number in the log file.
    pub(crate) line_number: u64,
    /// `error` or `warning`.
    pub(crate) severity: &'static str,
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

/// Distribution summaries of the plotted fleet series plus device capacities.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub(crate) struct MetricPercentiles {
    pub(crate) gpu_p50: Option<f64>,
    pub(crate) gpu_p95: Option<f64>,
    pub(crate) gpu_peak: Option<f64>,
    /// Peak fleet VRAM in use (sum over GPUs) in GiB.
    pub(crate) vram_used_peak_gib: Option<f64>,
    /// Fleet VRAM capacity (sum over GPUs) in GiB.
    pub(crate) vram_total_gib: Option<f64>,
    pub(crate) power_p50: Option<f64>,
    pub(crate) power_p95: Option<f64>,
    pub(crate) power_peak: Option<f64>,
    /// Fleet board power limit (sum over GPUs) in watts.
    pub(crate) power_limit_w: Option<f64>,
    pub(crate) cpu_p50: Option<f64>,
    pub(crate) cpu_p95: Option<f64>,
    pub(crate) cpu_peak: Option<f64>,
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
    pub(crate) dataset_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) bundle_sha256sums_digest: Option<String>,
    pub(crate) t0_unix: u64,
    pub(crate) t_end_unix: u64,
    /// Explicit `[start_unix, end_unix]` analysis window passed via `--window`,
    /// if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) analysis_window_unix: Option<(u64, u64)>,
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
    pub(crate) service_graph: ServiceGraph,
    pub(crate) device_heatmap: Vec<DeviceHeatmapRow>,
    /// Telemetry pattern findings, most severe first.
    pub(crate) diagnostics: Vec<PatternFinding>,
    pub(crate) files_inventory: JobFilesInventory,
    pub(crate) stats_output: StatsOutput,
    /// Time-aligned fleet series. The fleet sums (VRAM, power) carry no
    /// value inside a partial-telemetry span, so a missing node reads as a
    /// break instead of a dip.
    pub(crate) ticks: Vec<AlignedTick>,
    /// Raw samples and coverage events for the page's own run integration.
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
    pub(crate) log_excerpts: Vec<ReportLogExcerpt>,
    /// Warning and error lines per log, for logs exported with the bundle.
    pub(crate) log_findings: Vec<ReportLogFindings>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) annotations: Vec<VerifiedAnnotationView>,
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
        record,
        ReportSource::from_archive_label(archive_label),
        include_annotations,
        window,
    )
}

/// Loads the [`SingleRunReportModel`] of an archive replay, optionally clipped
/// to an explicit `[start_unix, end_unix]` analysis window.
pub(crate) fn load_single_run_replay_model_in_window(
    archive_root: &Path,
    job_id: Option<&str>,
    include_annotations: bool,
    window: Option<(u64, u64)>,
) -> Result<SingleRunReportModel> {
    let record = load_submission_record_from_archive_root(archive_root, job_id)?;
    load_single_run_model_for_record_with_options(
        archive_root,
        record,
        ReportSource::Archive(replay_archive_label(archive_root)),
        include_annotations,
        window,
    )
}

/// Loads a [`SingleRunReportModel`] for an already-loaded archive `record`.
/// `source` says whether the commands the model carries reach the run as a
/// tracked job or through an archive.
pub(crate) fn load_single_run_model_for_record(
    archive_root: &Path,
    record: SubmissionRecord,
    source: ReportSource<'_>,
) -> Result<SingleRunReportModel> {
    load_single_run_model_for_record_with_options(archive_root, record, source, false, None)
}

fn load_single_run_model_for_record_with_options(
    archive_root: &Path,
    record: SubmissionRecord,
    source: ReportSource<'_>,
    include_annotations: bool,
    window: Option<(u64, u64)>,
) -> Result<SingleRunReportModel> {
    let canonical_root =
        fs::canonicalize(archive_root).unwrap_or_else(|_| archive_root.to_path_buf());
    let live = source.is_live();
    let loaded: LoadedRunTelemetry =
        load_run_telemetry_in_window(&record, Some(&canonical_root), window)?;
    let mut snapshot = loaded.snapshot;
    let gpu_rows = loaded.gpu_rows;
    let coverage_events = loaded.coverage_events;
    let events = loaded.events;
    let runtime_state = loaded.runtime_state;
    let t0_unix = loaded.t0_unix;
    let t_end_unix = loaded.t_end_unix;
    let interval_seconds = loaded.interval_seconds;
    let sampler_interval_seconds = loaded.sampler_interval_seconds;
    let expected_nodes_u32 = loaded.expected_nodes;
    let phase_intervals = loaded.phase_intervals;
    let peak_vram_used_mib = loaded.peak_vram_used_mib;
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
    // When rendering a `--window` report, `load_run_telemetry_in_window`
    // retains only rows inside the window for display. Feed the browser
    // integrator the unclipped rows so straddling boundary intervals match
    // `stats --window` during the page self-check and brush selection.
    let (integrator_gpu_rows, integrator_coverage_events) = if window.is_some() {
        let full_cov = load_coverage_events_bounded(&record, Some(&canonical_root));
        let metrics_dir = metrics_dir_for_record_bounded(&record, Some(&canonical_root));
        let gpu_path = metrics_dir.join("gpu.jsonl");
        let full_gpu = if is_regular_file_within_boundary(&gpu_path, Some(&canonical_root)) {
            fs::read_to_string(&gpu_path)
                .ok()
                .map(|raw| {
                    raw.lines()
                        .filter_map(|line| {
                            serde_json::from_str::<GpuDeviceSampleRow>(line.trim()).ok()
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        (full_gpu, full_cov)
    } else {
        (gpu_rows, coverage_events.clone())
    };
    let mut integrator = build_integrator_input(
        &integrator_gpu_rows,
        &integrator_coverage_events,
        t0_unix,
        sampler_interval_seconds,
    );
    populate_integrator_context(
        &mut integrator,
        &snapshot,
        runtime_state.as_ref(),
        &integrator_gpu_rows,
        &integrator_coverage_events,
        &telemetry,
        t0_unix,
    );
    let partial_telemetry =
        build_partial_telemetry_spans(&telemetry.coverage_windows, &coverage_events);
    let mut ticks = telemetry.ticks;
    break_fleet_sums_in_partial_windows(&mut ticks, &telemetry.coverage_windows);
    let cpu_telemetry_gaps = build_cpu_telemetry_gaps(
        &telemetry.cpu_coverage_windows,
        &coverage_events,
        &ticks,
        telemetry.pattern_interval_seconds,
    );
    let phase_bands = build_phase_bands(&snapshot, &phase_intervals, t0_unix, t_end_unix);
    let service_lanes = build_service_lanes(runtime_state.as_ref(), t0_unix, t_end_unix);
    let log_excerpts =
        build_log_excerpts(&record, runtime_state.as_ref(), &canonical_root, &events);
    let log_findings = build_log_findings(&record, &canonical_root);

    let mut known_services: BTreeSet<String> = service_lanes
        .iter()
        .map(|lane| lane.service.clone())
        .collect();
    known_services.extend(record.service_logs.keys().cloned());
    let known_services: Vec<String> = known_services.into_iter().collect();
    let service_graph =
        build_service_graph_bounded(&record, &known_services, Some(&canonical_root));
    let display_name = report_display_name(&service_graph, &record);
    let wall_seconds = report_wall_seconds(&snapshot, t0_unix, t_end_unix);
    let run_time = run_time_window(runtime_state.as_ref(), wall_seconds, t0_unix, t_end_unix);
    let percentiles =
        build_metric_percentiles(&ticks, &telemetry.fleet_capacity, peak_vram_used_mib);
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
    // `shell` joins a running service, so it is only offered while the job runs.
    let shell_service = (!snapshot.scheduler.terminal)
        .then(|| known_services.first().map(String::as_str))
        .flatten();
    let files_inventory =
        build_report_files_inventory(&record, &canonical_root, source, shell_service, window);
    let verdict_sentence = build_verdict_sentence(
        &snapshot,
        wall_seconds,
        &telemetry.sampling,
        &telemetry.findings,
        totals_evidence.gpu_energy,
    );

    let dataset_sha256 = compute_dataset_sha256(&canonical_root);
    // The export a live report is rendered from is thrown away once the
    // report is written: its `SHA256SUMS` covers export-time data nobody can
    // check again, so a live report states no bundle digest.
    let bundle_sha256sums_digest = if live {
        None
    } else {
        confined_file(&canonical_root.join("SHA256SUMS"), &canonical_root)
            .and_then(|sums| sha256_file(&sums).ok())
    };
    // The embedded copy of the run's record names nothing of the machine the
    // report was rendered on: not the staging directory of a live report, not
    // the place an archive was unpacked to.
    let mut read_roots = vec![canonical_root.as_path()];
    if archive_root.is_absolute() {
        read_roots.push(archive_root);
    }
    relabel_archive_root_paths(&mut snapshot, &read_roots);

    let job_id = record.job_id.clone();
    let stats_output = StatsOutput::new(snapshot);
    let annotations = if include_annotations {
        let ann_path = canonical_root
            .join(tracked_paths::METADATA_DIR_NAME)
            .join(&job_id)
            .join(tracked_paths::ANNOTATIONS_FILE_NAME);
        let facts_json = serde_json::to_value(&stats_output).ok();
        let (records, _) = ann_path
            .parent()
            .and_then(|job_dir| confined_dir(job_dir, &canonical_root))
            .and_then(|job_dir| confined_file(&ann_path, &job_dir))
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

    let time_label = match window {
        Some((w_start, w_end)) => format!(
            "{} · --window {w_start}..{w_end}",
            run_time_label(w_start, w_end)
        ),
        None => run_time_label(run_time.start_unix, run_time.end_unix),
    };

    Ok(SingleRunReportModel {
        job_id,
        display_name,
        verdict_sentence,
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        archive_label: source.archive_label().to_string(),
        live,
        dataset_sha256,
        bundle_sha256sums_digest,
        t0_unix,
        t_end_unix,
        analysis_window_unix: window,
        run_time_label: time_label,
        run_time_basis: run_time.basis,
        interval_seconds,
        expected_nodes,
        supports_allocation_conclusions,
        totals_evidence,
        idle_threshold_pct: DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        prebucketed: telemetry.prebucketed,
        raw_tick_count: telemetry.raw_tick_count,
        wall_seconds,
        sampling: telemetry.sampling,
        percentiles,
        service_graph,
        device_heatmap,
        diagnostics: telemetry.findings,
        files_inventory,
        stats_output,
        ticks,
        integrator,
        coverage_windows: telemetry.coverage_windows,
        partial_telemetry,
        cpu_telemetry_gaps,
        phase_bands,
        service_lanes,
        events,
        log_excerpts,
        log_findings,
        annotations,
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

/// `YYYY-MM-DD` and `HH:MM:SS` (UTC) of a unix timestamp.
pub(crate) fn utc_date_and_clock(unix: u64) -> (String, String) {
    let days = (unix / 86_400) as i64;
    let second_of_day = unix % 86_400;
    // Howard Hinnant's days-to-civil algorithm (days since 1970-01-01).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (
        format!("{year:04}-{month:02}-{day:02}"),
        format!(
            "{:02}:{:02}:{:02}",
            second_of_day / 3_600,
            second_of_day % 3_600 / 60,
            second_of_day % 60
        ),
    )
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
        Some((start, start + wall.round() as u64))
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
    snapshot: &StatsSnapshot,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    gpu_rows: &[GpuDeviceSampleRow],
    coverage_events: &[CoverageEvent],
    telemetry: &RunTelemetry,
    t0_unix: u64,
) {
    let min_started =
        runtime_state.and_then(|state| state.services.iter().filter_map(|s| s.started_at).min());
    let max_service_finished = runtime_state.and_then(|state| {
        let all_finished =
            !state.services.is_empty() && state.services.iter().all(|s| s.finished_at.is_some());
        all_finished
            .then(|| state.services.iter().filter_map(|s| s.finished_at).max())
            .flatten()
    });
    let job_end_unix = [
        runtime_state.and_then(|state| state.job_finished_at),
        max_service_finished,
    ]
    .into_iter()
    .flatten()
    .max();
    let execution_span = match (min_started, job_end_unix) {
        (Some(started), Some(finished)) => Some((started, finished)),
        _ => {
            let mut min_ts: Option<u64> = None;
            let mut max_ts: Option<u64> = None;
            for ts in coverage_events
                .iter()
                .map(|e| e.ts)
                .chain(gpu_rows.iter().filter_map(|r| {
                    let ts = parse_rfc3339_utc_unix(&r.sampled_at)?;
                    r.utilization_gpu
                        .as_deref()
                        .and_then(|s| s.trim().parse::<f64>().ok())
                        .is_some_and(f64::is_finite)
                        .then_some(ts)
                }))
                .chain(
                    telemetry
                        .ticks
                        .iter()
                        .filter(|t| t.cpu_util_mean_pct.is_some())
                        .map(|t| t.ts_unix),
                )
            {
                min_ts = Some(min_ts.map_or(ts, |curr| curr.min(ts)));
                max_ts = Some(max_ts.map_or(ts, |curr| curr.max(ts)));
            }
            match (min_ts, max_ts) {
                (Some(lo), Some(hi)) if hi > lo => Some((lo, hi)),
                _ => None,
            }
        }
    };
    integrator.execution_span_rel_s = execution_span.map(|(started, finished)| {
        [
            started as i64 - t0_unix as i64,
            finished as i64 - t0_unix as i64,
        ]
    });

    if coverage_events.is_empty() {
        if !telemetry.prebucketed {
            let mut cpu_rel: Vec<i64> = telemetry
                .ticks
                .iter()
                .filter(|t| t.cpu_util_mean_pct.is_some())
                .map(|t| t.ts_unix as i64 - t0_unix as i64)
                .collect();
            cpu_rel.sort_unstable();
            cpu_rel.dedup();
            if !cpu_rel.is_empty() {
                integrator.cpu_sample_rel_s = Some(cpu_rel);
            }
        }
        let has_gpu_util = gpu_rows.iter().any(|r| {
            parse_rfc3339_utc_unix(&r.sampled_at).is_some()
                && r.utilization_gpu
                    .as_deref()
                    .and_then(|s| s.trim().parse::<f64>().ok())
                    .is_some_and(f64::is_finite)
        });
        let preferred = if has_gpu_util { "gpu" } else { "cpu" };
        integrator.legacy_coverage_fraction = snapshot.sampler.as_ref().and_then(|sampler| {
            sampler
                .collectors
                .iter()
                .find(|c| c.name == preferred)
                .and_then(|c| c.coverage.as_ref())
                .map(|cov| {
                    let expected = cov.expected_nodes.max(1) as f64;
                    let obs = (cov.observed_nodes as f64).min(expected);
                    if !cov.degraded && obs >= expected {
                        1.0
                    } else if obs <= 0.0 {
                        0.0
                    } else {
                        (obs / expected).clamp(0.0, 1.0)
                    }
                })
        });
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

/// Drops the fleet sums (VRAM in use, board power) of every tick in a
/// partially covered window: a sum over fewer nodes is not the fleet's value,
/// and drawn as one it reads as a dip. Utilization stays, as the mean and
/// spread of the GPUs that did report.
fn break_fleet_sums_in_partial_windows(
    ticks: &mut [AlignedTick],
    coverage_windows: &[CoverageWindow],
) {
    let best = best_observed_fraction(coverage_windows);
    for tick in ticks {
        if tick_has_partial_node_coverage(coverage_windows, best, tick.ts_unix) {
            tick.vram_used_mib = None;
            tick.gpu_power_total_w = None;
        }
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

fn build_service_lanes(
    runtime_state: Option<&ServiceRuntimeStateFile>,
    t0_unix: u64,
    t_end_unix: u64,
) -> Vec<ReportServiceLane> {
    let Some(st) = runtime_state else {
        return Vec::new();
    };
    let mut lanes = Vec::new();
    for svc in &st.services {
        let start = svc.started_at.unwrap_or(t0_unix).max(t0_unix);
        let end = svc.finished_at.unwrap_or(t_end_unix).max(start);
        let status = if svc.completed_successfully == Some(true) {
            "exited"
        } else if svc.last_exit_code.is_some_and(|c| c != 0) {
            "failed"
        } else if svc.healthy == Some(true) {
            "ready"
        } else if svc.finished_at.is_some() {
            "stopped"
        } else {
            "running"
        };
        lanes.push(ReportServiceLane {
            service: svc.service_name.clone(),
            status: status.to_string(),
            start_rel_s: start.saturating_sub(t0_unix) as f64,
            ready_rel_s: svc.ready_at.map(|r| r.saturating_sub(t0_unix) as f64),
            end_rel_s: end.saturating_sub(t0_unix) as f64,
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
    events: &[JobEvent],
) -> Vec<ReportLogExcerpt> {
    let Some(log_dir) = confined_dir(&log_dir_for_record(record), canonical_root) else {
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
fn build_log_findings(record: &SubmissionRecord, canonical_root: &Path) -> Vec<ReportLogFindings> {
    let log_dir = confined_dir(&log_dir_for_record(record), canonical_root);
    let batch_dir = record
        .batch_log
        .parent()
        .and_then(|dir| confined_dir(dir, canonical_root));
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
            Some(LogSeverity::Error) => ("error", &mut errors, &mut error_lines),
            Some(LogSeverity::Warn) => ("warning", &mut warnings, &mut warning_lines),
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

fn build_metric_percentiles(
    ticks: &[AlignedTick],
    capacity: &BTreeMap<u64, FleetCapacity>,
    peak_vram_used_mib: Option<f64>,
) -> MetricPercentiles {
    let gpu: Vec<f64> = ticks.iter().filter_map(|t| t.gpu_util_mean_pct).collect();
    let power: Vec<f64> = ticks.iter().filter_map(|t| t.gpu_power_total_w).collect();
    let cpu: Vec<f64> = ticks.iter().filter_map(|t| t.cpu_util_mean_pct).collect();
    let peak = |values: &[f64]| values.iter().copied().reduce(f64::max).map(round2);
    let pct = |values: &[f64], p: f64| percentile_linear(values, p).map(round2);
    let gib = |mib: f64| round2(mib / 1024.0);
    MetricPercentiles {
        gpu_p50: pct(&gpu, 50.0),
        gpu_p95: pct(&gpu, 95.0),
        gpu_peak: peak(&gpu),
        vram_used_peak_gib: peak_vram_used_mib
            .or_else(|| {
                ticks
                    .iter()
                    .filter_map(|t| t.vram_used_mib)
                    .reduce(f64::max)
            })
            .map(gib),
        vram_total_gib: capacity
            .values()
            .filter_map(|c| c.vram_total_mib)
            .reduce(f64::max)
            .map(gib),
        power_p50: pct(&power, 50.0),
        power_p95: pct(&power, 95.0),
        power_peak: peak(&power),
        power_limit_w: capacity
            .values()
            .filter_map(|c| c.power_limit_w)
            .reduce(f64::max)
            .map(round2),
        cpu_p50: pct(&cpu, 50.0),
        cpu_p95: pct(&cpu, 95.0),
        cpu_peak: peak(&cpu),
    }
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
    canonical_root: &Path,
    source: ReportSource<'_>,
    shell_service: Option<&str>,
    window: Option<(u64, u64)>,
) -> JobFilesInventory {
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
    let mut inventory =
        build_job_files_inventory_with(record, Some(canonical_root), Some(archive_label), &format);
    if live {
        // Plain shell commands such as `tail` name paths inside the
        // ephemeral export, which is gone once the report is written.
        for entry in &mut inventory.entries {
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
    inventory
}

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
            "View logs",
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
        commands.push(("View logs", scoped("logs", " --lines 200")));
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

fn build_verdict_sentence(
    snapshot: &StatsSnapshot,
    wall_seconds: Option<f64>,
    sampling: &SamplingSummary,
    diagnostics: &[PatternFinding],
    energy_evidence: AllocationEvidence,
) -> String {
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
        ("Ran", "for")
    };
    let mut sentence = match wall_seconds {
        Some(seconds) => format!("{verb} {preposition} {}", format_duration_short(seconds)),
        None => verb.to_string(),
    };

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
    match (gpu.and_then(|g| g.mean), energy_text) {
        (Some(mean), energy_text) => {
            sentence.push_str(&format!("; {gpus} averaged {mean:.0}%"));
            if let Some(p95) = gpu.and_then(|g| g.p95) {
                sentence.push_str(&format!(" (p95 {p95:.0}%)"));
            }
            if let Some(energy_text) = energy_text {
                sentence.push_str(&format!(" and used {energy_text}"));
            }
        }
        (None, Some(energy_text)) => sentence.push_str(&format!("; {gpus} used {energy_text}")),
        (None, None) => {
            sentence.push_str("; no GPU telemetry was recorded");
            if let Some(cpu) = summary
                .and_then(|s| s.cpu_util_pct.as_ref())
                .and_then(|c| c.mean)
            {
                sentence.push_str(&format!(" (CPU averaged {cpu:.0}%)"));
            }
        }
    }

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
        if display_uptime < 100.0 || unobserved_s > 0.0 {
            let gap_note = if sampling.largest_gap_s > 0.0 {
                format!(
                    "largest gap {}",
                    format_duration_short(sampling.largest_gap_s)
                )
            } else if unobserved_s > 0.0 {
                format!(
                    "partial node coverage, {} unobserved",
                    format_duration_short(unobserved_s)
                )
            } else {
                "partial node coverage".to_string()
            };
            sentence.push_str(&format!(
                "; telemetry uptime was {display_uptime:.1}% of node-time ({gap_note})"
            ));
        } else {
            sentence.push_str("; no telemetry anomalies detected");
        }
    } else {
        sentence.push_str("; no telemetry anomalies detected");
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

/// Energy with precision matched to magnitude: `2.89 Wh`, `12.4 Wh`,
/// `340 Wh`, `1.25 kWh`.
pub(crate) fn format_energy_wh(wh: f64) -> String {
    if wh >= 1000.0 {
        format!("{:.2} kWh", wh / 1000.0)
    } else if wh >= 100.0 {
        format!("{wh:.0} Wh")
    } else if wh >= 10.0 {
        format!("{wh:.1} Wh")
    } else {
        format!("{wh:.2} Wh")
    }
}

/// Top-level export files excluded when hashing a flat archive root so the
/// dataset digest stays invariant to export-time artifacts.
const FLAT_ARCHIVE_EXCLUDED_ROOT_FILES: &[&str] = &[
    "report.html",
    "SHA256SUMS",
    "bundle-receipt.json",
    "ro-crate-metadata.json",
    "redaction-report.json",
];

/// Computes a deterministic SHA-256 over all files under `.hpc-compose/` in
/// `archive_root` (or directly under `archive_root` for flat archives where
/// `.hpc-compose/` is absent), ignoring export-generated metadata and
/// rejecting symlinks (including a symlinked `.hpc-compose` root).
pub(crate) fn compute_dataset_sha256(archive_root: &Path) -> String {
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
    for (rel, path) in files {
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        if let Ok(digest) = sha256_file(&path) {
            hasher.update(digest.as_bytes());
        }
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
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
mod tests {
    use super::*;

    #[test]
    fn mig_dedup_service_lanes_log_excerpts_and_canonical_phases_cover_branches() {
        // MIG slice + parent dedup & metric parsing edge cases.
        let mig_rows: Vec<GpuDeviceSampleRow> = vec![
            serde_json::from_value(serde_json::json!({
                "sampled_at": "2025-12-07T09:33:20Z",
                "node": "node-01",
                "uuid": "GPU-PARENT",
                "utilization_gpu": "50%",
                "memory_used_mib": "1024 MiB",
                "power_draw_w": "200 W"
            }))
            .unwrap(),
            serde_json::from_value(serde_json::json!({
                "sampled_at": "2025-12-07T09:33:20Z",
                "node": "node-01",
                "device_kind": "mig",
                "parent_uuid": "GPU-PARENT",
                "uuid": "MIG-1",
                "utilization_gpu": "75%",
                "memory_used_mib": "2048 MiB",
                "power_draw_w": "200 W"
            }))
            .unwrap(),
            serde_json::from_value(serde_json::json!({
                "sampled_at": "2025-12-07T09:33:25Z",
                "node": "node-01",
                "index": "0",
                "utilization_gpu": "[N/A]",
                "power_draw_w": "N/A"
            }))
            .unwrap(),
        ];
        // The integrator input keeps every row as the job layer reads it:
        // values with a unit suffix are no numbers there, and the MIG rules
        // are left to the integrator.
        let input = build_integrator_input(&mig_rows, &[], 1_765_100_000, Some(5));
        assert_eq!(input.sampler_interval_seconds, Some(5));
        assert_eq!(input.names, ["0", "GPU-PARENT", "MIG-1", "node-01"]);
        let rows: Vec<serde_json::Value> = input
            .gpu_samples
            .iter()
            .map(|sample| serde_json::to_value(sample).unwrap())
            .collect();
        assert_eq!(
            rows,
            [
                serde_json::json!([0, 3, 1, null, null, 0]),
                serde_json::json!([0, 3, 2, null, null, 2, 1]),
                serde_json::json!([5, 3, 0, null, null, 1]),
            ]
        );

        // Service lanes across exited/failed/ready/stopped/running states.
        let state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
            "state_schema_version": 1,
            "job_started_at": 1000,
            "job_finished_at": 1100,
            "services": [
                { "service_name": "a", "started_at": 1000, "finished_at": 1020, "completed_successfully": true, "last_exit_code": 0 },
                { "service_name": "b", "started_at": 1000, "finished_at": 1030, "last_exit_code": 1 },
                { "service_name": "c", "started_at": 1000, "ready_at": 1010, "healthy": true },
                { "service_name": "d", "started_at": 1000, "finished_at": 1040 },
                { "service_name": "e", "started_at": 1000 }
            ]
        }))
        .unwrap();
        let lanes = build_service_lanes(Some(&state), 1000, 1100);
        assert_eq!(lanes.len(), 5);
        assert_eq!(lanes[0].status, "exited");
        assert_eq!(lanes[1].status, "failed");
        assert_eq!(lanes[2].status, "ready");
        assert_eq!(lanes[3].status, "stopped");
        assert_eq!(lanes[4].status, "running");

        // Log excerpts within canonical archive boundary.
        let tmp = tempfile::tempdir().unwrap();
        let log_dir = tmp.path().join("1").join("logs");
        fs::create_dir_all(&log_dir).unwrap();
        fs::write(log_dir.join("app.log"), "line1\nline2\nphase-hit\n").unwrap();
        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "1",
            "submitted_at": 1000,
            "compose_file": tmp.path().join("compose.yaml"),
            "submit_dir": tmp.path(),
            "script_path": tmp.path().join("job.sbatch"),
            "cache_dir": tmp.path().join("cache"),
            "runtime_root": tmp.path(),
            "batch_log": tmp.path().join("batch.out"),
            "service_logs": {}
        }))
        .unwrap();
        let ev: JobEvent = serde_json::from_value(serde_json::json!({
            "seq": 1,
            "ts_unix": 1010,
            "attempt": 0,
            "kind": "service.ready",
            "service": "app",
            "log_offset": 12
        }))
        .unwrap();
        let canon = fs::canonicalize(tmp.path()).unwrap();
        let excerpts = build_log_excerpts(&record, None, &canon, &[ev]);
        assert_eq!(excerpts.len(), 1);
        assert!(excerpts[0].lines.iter().any(|l| l.contains("phase-hit")));
    }

    use crate::report::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};

    fn load_fixture(run: &FixtureRun, label: &str) -> (tempfile::TempDir, SingleRunReportModel) {
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), run);
        let model = load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some(&run.job_id),
            label,
            false,
        )
        .unwrap();
        (tmp, model)
    }

    #[test]
    fn archive_model_states_sampling_limits_percentiles_and_outage_findings() {
        let mut run = FixtureRun::new("77001");
        run.with_outage = true;
        let (_tmp, model) = load_fixture(&run, "bundle");

        assert_eq!(model.display_name, "fixture-bench");
        assert_eq!(model.wall_seconds, Some(60.0));
        let sampling = &model.sampling;
        assert_eq!(sampling.nominal_dt_s, 5);
        assert_eq!(sampling.median_dt_s, 5.0);
        assert_eq!(sampling.max_dt_s, 25.0);
        assert_eq!(
            sampling.sample_count, 9,
            "13 ticks minus 4 lost to the outage"
        );
        assert_eq!(sampling.nyquist_period_s, 10.0);
        assert_eq!(sampling.largest_gap_s, 20.0);
        assert_eq!(sampling.observed_nodes, 1);
        assert!(sampling.telemetry_uptime_pct.is_some_and(|pct| pct < 100.0));

        let pct = &model.percentiles;
        assert_eq!(pct.gpu_p50, Some(85.0));
        assert_eq!(pct.gpu_peak, Some(85.0));
        assert_eq!(pct.vram_used_peak_gib, Some(4.0));
        assert_eq!(pct.vram_total_gib, Some(80.0));
        assert_eq!(pct.power_limit_w, Some(400.0));
        assert_eq!(pct.power_peak, Some(200.0));
        assert_eq!(pct.cpu_p95, Some(45.0));

        let ids: Vec<&str> = model.diagnostics.iter().map(|f| f.id.as_str()).collect();
        assert!(ids.contains(&"startup_idle"), "{ids:?}");
        assert!(ids.contains(&"telemetry_gaps"), "{ids:?}");
        let gaps = model
            .diagnostics
            .iter()
            .find(|f| f.id == "telemetry_gaps")
            .unwrap();
        assert_eq!(gaps.window_rel_s, Some((25.0, 45.0)));

        assert!(
            model
                .verdict_sentence
                .starts_with("Completed in 1m; GPUs averaged"),
            "{}",
            model.verdict_sentence
        );
        assert!(model.verdict_sentence.contains("used ≥"));
        assert!(model.verdict_sentence.contains("; top issue: "));
        assert!(model.verdict_sentence.ends_with('.'));

        let graph = &model.service_graph;
        assert_eq!(graph.nodes.len(), 2);
        assert_eq!(graph.node("app").map(|n| n.layer), Some(1));
        assert!(graph.node("app").is_some_and(|n| n.completes_job));
        assert_eq!(graph.edges.len(), 1);
        assert_eq!(graph.edges[0].condition, "healthy");

        assert_eq!(model.device_heatmap.len(), 1);
        let row = &model.device_heatmap[0];
        assert_eq!(row.label, "node-01 · GPU 0");
        assert_eq!(row.buckets.len(), 12);
        assert_eq!(row.buckets[0], Some(2.0));
        assert_eq!(row.buckets[6], None, "+30 s lies inside the outage");
        assert_eq!(row.buckets[11], Some(85.0));
        assert!(!row.lagging);

        let labels: Vec<&str> = model
            .files_inventory
            .quick_commands
            .iter()
            .map(|(label, _)| label.as_str())
            .collect();
        assert_eq!(
            labels,
            [
                "View logs",
                "Verify archive",
                "Stats",
                "Lifecycle events",
                "Debug"
            ]
        );
        assert!(
            model
                .files_inventory
                .quick_commands
                .iter()
                .all(|(_, cmd)| cmd.contains("--archive-root bundle --job-id 77001"))
        );
        assert!(
            model
                .files_inventory
                .entries
                .iter()
                .any(|e| e.kind == "telemetry" && e.relative_path.ends_with("gpu.jsonl"))
        );
    }

    #[test]
    fn live_model_flags_lagging_gpu_and_offers_cluster_commands_only() {
        let mut run = FixtureRun::new("77002");
        run.gpus = 2;
        run.failed = true;
        let (_tmp, model) = load_fixture(&run, LIVE_ARCHIVE_LABEL);

        assert_eq!(model.device_heatmap.len(), 2);
        assert!(!model.device_heatmap[0].lagging);
        assert!(model.device_heatmap[1].lagging);
        // The fixture's second GPU: index 1, exported under the pseudonym
        // `gpu-02`. The row and the finding name it by its index.
        assert_eq!(model.device_heatmap[0].label, "node-01 · GPU 0");
        assert_eq!(model.device_heatmap[1].label, "node-01 · GPU 1");
        // GPU 1 runs at 2 % while the model loads (+0 s to +10 s) and at 30 %
        // from +15 s on. The heatmap states the mean over the active window,
        // the same mean the uneven-utilization finding quotes; the whole-run
        // mean would be 23.54 %.
        assert_eq!(model.device_heatmap[0].mean_pct, Some(85.0));
        assert_eq!(model.device_heatmap[1].mean_pct, Some(30.0));
        assert_eq!(model.device_heatmap[1].p95_pct, Some(30.0));
        let imbalance = model
            .diagnostics
            .iter()
            .find(|f| f.id == "gpu_imbalance")
            .expect("uneven GPU utilization reported");
        assert!(
            imbalance
                .summary
                .starts_with("node-01 GPU 1 averages 30%, "),
            "{}",
            imbalance.summary
        );
        assert!(
            imbalance
                .evidence
                .contains(&("lagging".to_string(), "node-01 GPU 1".to_string())),
            "{:?}",
            imbalance.evidence
        );
        assert!(model.verdict_sentence.starts_with("Failed after 1m"));

        let quick = &model.files_inventory.quick_commands;
        let labels: Vec<&str> = quick.iter().map(|(label, _)| label.as_str()).collect();
        assert_eq!(
            labels,
            [
                "View logs",
                "Inspect artifacts",
                "Pull results",
                "Stats",
                "Debug"
            ],
            "terminal jobs get no interactive shell"
        );
        let entries = &model.files_inventory.entries;
        assert!(
            quick
                .iter()
                .map(|(_, cmd)| cmd.as_str())
                .chain(entries.iter().filter_map(|e| e.cli_command.as_deref()))
                .all(|cmd| cmd.starts_with("hpc-compose ") && !cmd.contains("--archive-root"))
        );
        let app_log = entries
            .iter()
            .find(|e| e.kind == "log" && e.label == "app")
            .unwrap();
        assert_eq!(app_log.error_lines, Some(1));
        let batch = entries.iter().find(|e| e.label == "batch");
        assert!(batch.is_none_or(|e| e.cli_command.is_none()));
    }

    #[test]
    fn verdict_sentence_names_outcome_gpu_energy_and_coverage() {
        let (_tmp, model) = load_fixture(&FixtureRun::new("77003"), "bundle");
        let sampling = SamplingSummary {
            telemetry_uptime_pct: Some(100.0),
            ..model.sampling.clone()
        };
        let base = model.stats_output.inner.clone();
        let complete_class = AllocationEvidence::Complete;
        let complete = build_verdict_sentence(&base, Some(65.0), &sampling, &[], complete_class);
        assert!(complete.starts_with("Completed in 1m 05s; GPUs averaged"));
        assert!(complete.ends_with("; no telemetry anomalies detected."));
        assert!(!complete.contains('≥'));

        // The energy is stated by its evidence class: as a lower bound, or as
        // what the observed GPUs used when no total can be stated.
        let bound = build_verdict_sentence(
            &base,
            Some(65.0),
            &sampling,
            &[],
            AllocationEvidence::LowerBound,
        );
        assert!(bound.contains("; GPUs averaged"), "{bound}");
        assert!(bound.contains(" and used ≥"), "{bound}");
        let observed_only = build_verdict_sentence(
            &base,
            Some(65.0),
            &sampling,
            &[],
            AllocationEvidence::PartialNodeScope,
        );
        assert!(
            observed_only.contains("; observed GPUs averaged"),
            "{observed_only}"
        );
        assert!(!observed_only.contains('≥'), "{observed_only}");

        let mut timeout = base.clone();
        timeout.scheduler.state = "TIMEOUT".to_string();
        timeout.scheduler.failed = true;
        assert!(
            build_verdict_sentence(&timeout, Some(7200.0), &sampling, &[], complete_class)
                .starts_with("Timed out after 2h")
        );

        let mut cancelled = base.clone();
        cancelled.scheduler.state = "CANCELLED by 42".to_string();
        assert!(
            build_verdict_sentence(&cancelled, None, &sampling, &[], complete_class)
                .starts_with("Cancelled;")
        );

        let mut running = base.clone();
        running.scheduler.state = "RUNNING".to_string();
        running.scheduler.terminal = false;
        running.scheduler.failed = false;
        assert!(
            build_verdict_sentence(&running, Some(42.0), &sampling, &[], complete_class)
                .starts_with("Running for 42s")
        );

        let mut unknown = base.clone();
        unknown.scheduler.state = "UNKNOWN".to_string();
        unknown.scheduler.failed = false;
        assert!(
            build_verdict_sentence(&unknown, Some(5.0), &sampling, &[], complete_class)
                .starts_with("Ran for 5s")
        );

        let mut cpu_only = base.clone();
        if let Some(summary) = cpu_only.summary.as_mut() {
            summary.gpu_util_pct = None;
            summary.gpu_energy_wh = None;
        }
        let partial = SamplingSummary {
            telemetry_uptime_pct: Some(80.0),
            largest_gap_s: 16.0,
            ..sampling.clone()
        };
        let lower_bound = AllocationEvidence::LowerBound;
        let text = build_verdict_sentence(&cpu_only, Some(60.0), &partial, &[], lower_bound);
        assert!(
            text.contains("; no GPU telemetry was recorded (CPU averaged 45%)"),
            "{text}"
        );
        assert!(
            text.ends_with("; telemetry uptime was 80.0% of node-time (largest gap 16s)."),
            "{text}"
        );

        let mut energy_only = base;
        if let Some(summary) = energy_only.summary.as_mut() {
            summary.gpu_util_pct = None;
            summary.gpu_energy_wh = Some(1250.0);
        }
        let finding = PatternFinding {
            id: "periodic_dips".to_string(),
            severity: crate::insight::patterns::PatternSeverity::Warn,
            title: "Periodic GPU utilization dips".to_string(),
            short_summary: String::new(),
            summary: String::new(),
            window_rel_s: None,
            evidence: vec![("period".to_string(), "20s".to_string())],
        };
        let text = build_verdict_sentence(
            &energy_only,
            Some(60.0),
            &partial,
            std::slice::from_ref(&finding),
            lower_bound,
        );
        assert!(text.contains("; GPUs used ≥1.25 kWh"), "{text}");
        assert!(text.ends_with("; top issue: Periodic GPU utilization dips (period 20s)."));
        let text = build_verdict_sentence(
            &energy_only,
            Some(60.0),
            &partial,
            &[finding],
            AllocationEvidence::PartialNodeScope,
        );
        assert!(text.contains("; observed GPUs used 1.25 kWh"), "{text}");
    }

    #[test]
    fn totals_evidence_follows_the_summary_class_and_keeps_the_older_reading_without_one() {
        let (_tmp, model) = load_fixture(&FixtureRun::new("77020"), "bundle");
        let mut summary = model
            .stats_output
            .inner
            .summary
            .clone()
            .expect("fixture summary");
        assert_eq!(
            model.totals_evidence,
            TotalsEvidence {
                gpu_energy: AllocationEvidence::Complete,
                idle_gpu: AllocationEvidence::Complete,
            },
            "every tick of the fixture observed its one node"
        );

        // The summary's class decides, whatever the collector scope says.
        for class in [
            AllocationEvidence::Complete,
            AllocationEvidence::LowerBound,
            AllocationEvidence::PartialNodeScope,
        ] {
            summary.allocation_evidence = Some(class);
            for supports in [true, false] {
                assert_eq!(
                    totals_evidence(Some(&summary), supports),
                    TotalsEvidence {
                        gpu_energy: class,
                        idle_gpu: class,
                    }
                );
            }
        }

        // Without a class: gaps make both totals lower bounds, and a GPU
        // collector that did not cover the allocation withholds the idle
        // total only.
        summary.allocation_evidence = None;
        summary.coverage_ratio = Some(1.0);
        assert_eq!(
            totals_evidence(Some(&summary), true),
            TotalsEvidence {
                gpu_energy: AllocationEvidence::Complete,
                idle_gpu: AllocationEvidence::Complete,
            }
        );
        summary.coverage_ratio = Some(0.97);
        assert_eq!(
            totals_evidence(Some(&summary), true),
            TotalsEvidence {
                gpu_energy: AllocationEvidence::LowerBound,
                idle_gpu: AllocationEvidence::LowerBound,
            }
        );
        summary.coverage_ratio = Some(1.0);
        assert_eq!(
            totals_evidence(Some(&summary), false),
            TotalsEvidence {
                gpu_energy: AllocationEvidence::LowerBound,
                idle_gpu: AllocationEvidence::PartialNodeScope,
            }
        );
        assert_eq!(
            totals_evidence(None, true),
            TotalsEvidence {
                gpu_energy: AllocationEvidence::Complete,
                idle_gpu: AllocationEvidence::Complete,
            }
        );
    }

    #[test]
    fn run_time_label_states_the_utc_date_clock_range_and_span() {
        // 2025-12-07T09:33:20Z, the first sample of the fixture.
        assert_eq!(
            utc_date_and_clock(FIXTURE_T0),
            ("2025-12-07".to_string(), "09:33:20".to_string())
        );
        assert_eq!(
            utc_date_and_clock(0),
            ("1970-01-01".to_string(), "00:00:00".to_string())
        );
        // Leap day and the last second of a year.
        assert_eq!(utc_date_and_clock(1_709_164_800).0, "2024-02-29");
        assert_eq!(
            utc_date_and_clock(1_767_225_599),
            ("2025-12-31".to_string(), "23:59:59".to_string())
        );
        assert_eq!(
            run_time_label(FIXTURE_T0, FIXTURE_T0 + 60),
            "2025-12-07 · 09:33:20–09:34:20 UTC · 1m"
        );
        // A run across midnight names both dates.
        assert_eq!(
            run_time_label(1_767_225_000, 1_767_226_200),
            "2025-12-31 23:50:00 – 2026-01-01 00:10:00 UTC · 20m"
        );
        assert_eq!(
            run_time_label(FIXTURE_T0, FIXTURE_T0),
            "2025-12-07 · 09:33:20 UTC"
        );

        let (_tmp, model) = load_fixture(&FixtureRun::new("77021"), "bundle");
        assert_eq!(
            model.run_time_label,
            "2025-12-07 · 09:33:20–09:34:20 UTC · 1m"
        );
        assert_eq!(model.run_time_basis, RunTimeBasis::Job);
    }

    /// Rewrites the runtime state of a written fixture job: the supervisor
    /// started at +0 s, the first service at +3 s, and the job ended at
    /// `job_finished_offset` (still running when `None`).
    fn rewrite_state_with_a_late_first_service(
        root: &Path,
        job_id: &str,
        job_finished_offset: Option<u64>,
    ) {
        let finished = job_finished_offset.map(|offset| FIXTURE_T0 + offset);
        let state = serde_json::json!({
            "state_schema_version": 1,
            "revision": 2,
            "updated_at_unix": FIXTURE_T0 + 60,
            "backend": "slurm",
            "job_status": if finished.is_some() { "completed" } else { "running" },
            "job_started_at": FIXTURE_T0,
            "job_finished_at": finished,
            "services": [
                {
                    "service_name": "api",
                    "started_at": FIXTURE_T0 + 3,
                    "ready_at": FIXTURE_T0 + 5,
                    "finished_at": finished.map(|end| end - 2),
                    "healthy": true
                },
                {
                    "service_name": "app",
                    "started_at": FIXTURE_T0 + 5,
                    "finished_at": finished.map(|end| end - 1),
                    "healthy": true
                }
            ]
        });
        fs::write(
            root.join(".hpc-compose").join(job_id).join("state.json"),
            state.to_string(),
        )
        .unwrap();
    }

    #[test]
    fn run_time_label_states_the_stretch_the_wall_time_measures() {
        // The supervisor started three seconds before the first service and
        // the last sample was taken at +60 s, two seconds after the job
        // ended: first to last recorded fact is 60 s, the wall time 55 s.
        let run = FixtureRun::new("77030");
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &run);
        rewrite_state_with_a_late_first_service(tmp.path(), &run.job_id, Some(58));
        let model =
            load_single_run_model_from_archive_with_options(tmp.path(), Some("77030"), ".", false)
                .unwrap();
        assert_eq!(
            (model.t0_unix, model.t_end_unix),
            (FIXTURE_T0, FIXTURE_T0 + 60)
        );
        assert_eq!(model.wall_seconds, Some(55.0));
        assert_eq!(
            model.run_time_label, "2025-12-07 · 09:33:23–09:34:18 UTC · 55s",
            "first service start to job end, with the wall time the tile shows"
        );
        assert_eq!(model.run_time_basis, RunTimeBasis::Job);
        // The figure caption carries the same label.
        let svg = crate::report::svg::render_single_run_svg(&model, "cmd");
        assert!(
            svg.contains(">2025-12-07 · 09:33:23–09:34:18 UTC · 55s · "),
            "{svg}"
        );
        assert!(!svg.contains("09:33:20–09:34:20"));

        // A job that has not ended has no end of its own: the label falls
        // back to the first and the last recorded fact.
        rewrite_state_with_a_late_first_service(tmp.path(), &run.job_id, None);
        let model =
            load_single_run_model_from_archive_with_options(tmp.path(), Some("77030"), ".", false)
                .unwrap();
        assert_eq!(
            model.run_time_label,
            "2025-12-07 · 09:33:20–09:34:20 UTC · 1m"
        );
        assert_eq!(model.run_time_basis, RunTimeBasis::Samples);
    }

    #[test]
    fn run_time_window_needs_a_recorded_start_end_and_wall_time() {
        let state = |job_finished_at: Option<u64>, service_finished_at: Option<u64>| {
            serde_json::from_value::<ServiceRuntimeStateFile>(serde_json::json!({
                "job_started_at": 1000,
                "job_finished_at": job_finished_at,
                "services": [
                    { "service_name": "a", "started_at": 1003, "finished_at": service_finished_at },
                    { "service_name": "b", "started_at": 1010, "finished_at": service_finished_at }
                ]
            }))
            .unwrap()
        };
        let job = |start_unix, end_unix| RunTimeWindow {
            start_unix,
            end_unix,
            basis: RunTimeBasis::Job,
        };
        let samples = RunTimeWindow {
            start_unix: 1000,
            end_unix: 1100,
            basis: RunTimeBasis::Samples,
        };
        // Ended by the supervisor, or by every service having finished.
        assert_eq!(
            run_time_window(Some(&state(Some(1090), None)), Some(87.0), 1000, 1100),
            job(1003, 1090)
        );
        assert_eq!(
            run_time_window(Some(&state(None, Some(1080))), Some(77.0), 1000, 1100),
            job(1003, 1080)
        );
        // Still running, no wall time, or no runtime state at all.
        assert_eq!(
            run_time_window(Some(&state(None, None)), Some(100.0), 1000, 1100),
            samples
        );
        assert_eq!(
            run_time_window(Some(&state(Some(1090), None)), None, 1000, 1100),
            samples
        );
        assert_eq!(run_time_window(None, Some(100.0), 1000, 1100), samples);
    }

    /// Rewrites the telemetry of a written fixture job as a two-node run of
    /// one GPU per node, sampled every 5 s for 60 s, in which `node-02` did
    /// not report from +20 s through +30 s.
    fn rewrite_as_two_node_run_with_one_node_missing(root: &Path, job_id: &str) {
        let metrics_dir = root.join(".hpc-compose").join(job_id).join("metrics");
        let iso = |offset: u64| {
            let total = 20 + offset;
            format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
        };
        let mut gpu_lines = String::new();
        let mut coverage_lines = String::new();
        for step in (0..=60_u64).step_by(5) {
            let node_two_missing = (20..=30).contains(&step);
            let observed = if node_two_missing { 1 } else { 2 };
            coverage_lines.push_str(&format!(
                "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\
                 \"observed_nodes\":{observed},\"degraded\":{node_two_missing}}}\n",
                FIXTURE_T0 + step
            ));
            for (node, uuid) in [("node-01", "gpu-01"), ("node-02", "gpu-02")] {
                if node == "node-02" && node_two_missing {
                    continue;
                }
                gpu_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{}\",\"node\":\"{node}\",\"index\":\"0\",\"uuid\":\"{uuid}\",\
                     \"utilization_gpu\":\"80\",\"memory_used_mib\":\"4096\",\
                     \"memory_total_mib\":\"81920\",\"power_draw_w\":\"200.0\",\
                     \"power_limit_w\":\"400.0\"}}\n",
                    iso(step)
                ));
            }
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
        fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).unwrap();
    }

    #[test]
    fn a_window_only_one_node_reported_is_a_partial_span_with_broken_fleet_sums() {
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &FixtureRun::new("77022"));
        rewrite_as_two_node_run_with_one_node_missing(tmp.path(), "77022");
        let model =
            load_single_run_model_from_archive_with_options(tmp.path(), Some("77022"), "b", false)
                .unwrap();

        assert_eq!(
            model.partial_telemetry,
            [PartialTelemetrySpan {
                start_unix: FIXTURE_T0 + 20,
                end_unix: FIXTURE_T0 + 35,
                start_rel_s: 20.0,
                end_rel_s: 35.0,
                observed_nodes: 1,
                expected_nodes: 2,
            }]
        );
        for tick in &model.ticks {
            let partial = (20.0..35.0).contains(&tick.rel_s);
            // The sums of one node are not the fleet's: no value, so the
            // line breaks instead of dipping to half.
            assert_eq!(tick.vram_used_mib.is_none(), partial, "{tick:?}");
            assert_eq!(tick.gpu_power_total_w.is_none(), partial, "{tick:?}");
            // Utilization is a mean over the GPUs that reported.
            assert_eq!(tick.gpu_util_mean_pct, Some(80.0), "{tick:?}");
            if !partial {
                assert_eq!(tick.vram_used_mib, Some(8192.0));
                assert_eq!(tick.gpu_power_total_w, Some(400.0));
            }
        }
        // The peak and the percentiles describe the whole fleet only.
        assert_eq!(model.percentiles.power_p50, Some(400.0));
        assert_eq!(model.percentiles.vram_used_peak_gib, Some(8.0));
        // The heatmap still shows the device that did report.
        let reporting = &model.device_heatmap[0];
        assert_eq!(reporting.label, "node-01 · GPU 0");
        assert!(reporting.buckets.iter().all(Option::is_some));
        let missing = &model.device_heatmap[1];
        assert!(missing.buckets[5].is_none(), "{:?}", missing.buckets);
        assert_eq!(
            model.totals_evidence.gpu_energy,
            AllocationEvidence::LowerBound
        );

        // A run observed on the same share of its nodes throughout has no
        // partial span: nothing in it was observed any better.
        let single = load_fixture(&FixtureRun::new("77023"), "b").1;
        assert!(single.partial_telemetry.is_empty());
        assert!(single.ticks.iter().all(|t| t.gpu_power_total_w.is_some()));
    }

    #[test]
    fn cpu_chart_gaps_follow_the_cpu_collector_and_never_the_gpu_collector_alone() {
        let load = |tmp: &tempfile::TempDir, job_id: &str| {
            load_single_run_model_from_archive_with_options(tmp.path(), Some(job_id), "b", false)
                .unwrap()
        };
        let metrics_dir = |tmp: &tempfile::TempDir, job_id: &str| {
            tmp.path().join(".hpc-compose").join(job_id).join("metrics")
        };
        let cpu_samples_without = |missing: std::ops::RangeInclusive<u64>| {
            (0..=60_u64)
                .step_by(5)
                .filter(|step| !missing.contains(step))
                .map(|step| {
                    let total = 20 + step;
                    format!(
                        "{{\"sampled_at\":\"2025-12-07T09:{:02}:{:02}Z\",\"node\":\"node-01\",\
                         \"cpu_util_pct\":45.0}}\n",
                        33 + total / 60,
                        total % 60
                    )
                })
                .collect::<String>()
        };

        // The GPU collector alone was out from +25 s through +40 s: the GPU
        // charts are hatched, the CPU chart kept its samples and is not.
        let mut gpu_outage = FixtureRun::new("77040");
        gpu_outage.with_outage = true;
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &gpu_outage);
        let model = load(&tmp, "77040");
        assert_eq!(
            merge_outage_windows(&model.coverage_windows),
            [RelativeSpan {
                start_rel_s: 25.0,
                end_rel_s: 45.0
            }]
        );
        assert_eq!(model.cpu_telemetry_gaps, ChartTelemetryGaps::default());

        // The CPU collector alone lost its samples and recorded no coverage
        // events: the CPU chart is hatched where the samples are missing, from
        // one tick spacing after the last one, and the GPU charts are not.
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &FixtureRun::new("77041"));
        fs::write(
            metrics_dir(&tmp, "77041").join("cpu.jsonl"),
            cpu_samples_without(25..=40),
        )
        .unwrap();
        let model = load(&tmp, "77041");
        assert!(merge_outage_windows(&model.coverage_windows).is_empty());
        assert!(model.partial_telemetry.is_empty());
        assert_eq!(
            model.cpu_telemetry_gaps,
            ChartTelemetryGaps {
                outages: vec![RelativeSpan {
                    start_rel_s: 25.0,
                    end_rel_s: 45.0
                }],
                partial: Vec::new(),
            }
        );
        // Two tick spacings between CPU samples are not a gap.
        fs::write(
            metrics_dir(&tmp, "77041").join("cpu.jsonl"),
            cpu_samples_without(25..=25),
        )
        .unwrap();
        assert_eq!(
            load(&tmp, "77041").cpu_telemetry_gaps,
            ChartTelemetryGaps::default()
        );

        // With coverage events of the CPU collector, the chart follows them:
        // nobody reported at +10 s and +15 s, one of two nodes from +40 s
        // through +50 s. The samples in `cpu.jsonl` are complete and ignored.
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &FixtureRun::new("77042"));
        let coverage_path = metrics_dir(&tmp, "77042").join("coverage.jsonl");
        let mut coverage_lines = fs::read_to_string(&coverage_path).unwrap();
        for step in (0..=60_u64).step_by(5) {
            let observed = match step {
                10 | 15 => 0,
                40..=50 => 1,
                _ => 2,
            };
            coverage_lines.push_str(&format!(
                "{{\"ts\":{},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\
                 \"observed_nodes\":{observed},\"degraded\":{}}}\n",
                FIXTURE_T0 + step,
                observed < 2
            ));
        }
        fs::write(&coverage_path, coverage_lines).unwrap();
        let model = load(&tmp, "77042");
        assert!(merge_outage_windows(&model.coverage_windows).is_empty());
        assert!(model.partial_telemetry.is_empty());
        assert_eq!(
            model.cpu_telemetry_gaps,
            ChartTelemetryGaps {
                outages: vec![RelativeSpan {
                    start_rel_s: 10.0,
                    end_rel_s: 20.0
                }],
                partial: vec![PartialTelemetrySpan {
                    start_unix: FIXTURE_T0 + 40,
                    end_unix: FIXTURE_T0 + 55,
                    start_rel_s: 40.0,
                    end_rel_s: 55.0,
                    observed_nodes: 1,
                    expected_nodes: 2,
                }],
            }
        );
    }

    #[test]
    fn a_service_without_a_readiness_probe_runs_from_its_start() {
        let state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
            "state_schema_version": 1,
            "job_started_at": 1000,
            "job_finished_at": 1100,
            "services": [
                { "service_name": "stage", "started_at": 1000, "finished_at": 1040,
                  "readiness_configured": false, "completed_successfully": true, "last_exit_code": 0 },
                { "service_name": "head", "started_at": 1040, "ready_at": 1050, "finished_at": 1100,
                  "readiness_configured": true, "healthy": true },
                { "service_name": "stuck", "started_at": 1040, "finished_at": 1100,
                  "readiness_configured": true },
                { "service_name": "legacy", "started_at": 1000, "finished_at": 1100 }
            ]
        }))
        .unwrap();
        let lanes = build_service_lanes(Some(&state), 1000, 1100);
        let stated: Vec<(&str, Option<bool>, bool)> = lanes
            .iter()
            .map(|lane| {
                (
                    lane.service.as_str(),
                    lane.readiness_probe,
                    lane.runs_without_readiness_probe(),
                )
            })
            .collect();
        assert_eq!(
            stated,
            [
                ("stage", Some(false), true),
                ("head", Some(true), false),
                // A declared probe that never passed is a boot that never
                // ended, and a state that does not say stays as it was.
                ("stuck", Some(true), false),
                ("legacy", None, false),
            ]
        );
    }

    #[test]
    fn integrator_input_keeps_file_order_raw_values_and_every_collector() {
        let row = |value: serde_json::Value| -> GpuDeviceSampleRow {
            serde_json::from_value(value).unwrap()
        };
        let rows = vec![
            row(serde_json::json!({
                "sampled_at": "2025-12-07T09:33:25Z", "node": "n2", "uuid": "GPU-B",
                "utilization_gpu": " 40 ", "power_draw_w": "-1"
            })),
            row(serde_json::json!({
                "sampled_at": "2025-12-07T09:33:20Z", "node": "n1", "uuid": "GPU-A",
                "utilization_gpu": "90.5", "power_draw_w": "250.25"
            })),
            row(serde_json::json!({
                "sampled_at": "not a time", "node": "n1", "uuid": "GPU-A",
                "utilization_gpu": "1", "power_draw_w": "1"
            })),
            row(serde_json::json!({
                "sampled_at": "2025-12-07T09:33:20Z", "node": "n1", "device_kind": "mig",
                "parent_uuid": "GPU-A", "uuid": "MIG-A1", "utilization_gpu": null,
                "power_draw_w": null
            })),
            row(serde_json::json!({
                "sampled_at": "2025-12-07T09:33:20Z", "index": " ", "utilization_gpu": "inf"
            })),
        ];
        let events: Vec<CoverageEvent> = [
            ("gpu", "allocation", 2, 1, true),
            ("cpu", "batch_node", 2, 2, false),
        ]
        .into_iter()
        .map(|(collector, scope, expected, observed, degraded)| {
            serde_json::from_value(serde_json::json!({
                "ts": FIXTURE_T0 + 5,
                "collector": collector,
                "scope": scope,
                "expected_nodes": expected,
                "observed_nodes": observed,
                "degraded": degraded
            }))
            .unwrap()
        })
        .collect();
        let input = build_integrator_input(&rows, &events, FIXTURE_T0, None);
        assert_eq!(
            serde_json::to_value(&input).unwrap(),
            serde_json::json!({
                "sampler_interval_seconds": null,
                "names": ["", "0", "GPU-A", "GPU-B", "MIG-A1", "n1", "n2"],
                "gpu_samples": [
                    // File order; a negative reading is kept for the
                    // integrator to drop, the row without a time is not a
                    // sample at all.
                    [5, 6, 3, 40.0, -1.0, 0],
                    [0, 5, 2, 90.5, 250.25, 0],
                    [0, 5, 4, null, null, 2, 2],
                    // No node, no UUID, a blank index, a non-finite value.
                    [0, 0, 1, null, null, 1],
                ],
                "coverage_events": [
                    [5, "gpu", "allocation", 2, 1, 1],
                    [5, "cpu", "batch_node", 2, 2, 0],
                ],
            })
        );
    }

    /// The excerpt lines around `offset` of a log held whole in memory.
    fn whole_lines_around(bytes: &[u8], offset: usize) -> Vec<String> {
        LogWindow::whole(bytes).whole_lines_around(offset as u64)
    }

    #[test]
    fn a_log_excerpt_reads_only_its_window_and_gives_the_lines_of_the_whole_log() {
        // 12 000 numbered lines of 20 bytes, one line of 9 000 bytes without
        // a break in the middle, and a last line without a line break.
        let mut log = String::new();
        for n in 1..=6000 {
            log.push_str(&format!("line {n:05} {}\n", "x".repeat(8)));
        }
        let endless_from = log.len();
        log.push_str(&"y".repeat(9000));
        log.push('\n');
        for n in 6001..=12_000 {
            log.push_str(&format!("line {n:05} {}\n", "x".repeat(8)));
        }
        log.push_str("last line without a break");
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("big.log");
        fs::write(&path, &log).unwrap();
        let len = log.len();
        assert!(len > 240_000);

        let reach = LOG_EXCERPT_RADIUS_BYTES + LOG_EXCERPT_LINE_SEARCH_BYTES;
        for offset in [
            0,
            7,
            reach - 1,
            reach,
            reach + 1,
            60_000,
            endless_from - 3,
            endless_from + 4500,
            endless_from + 8990,
            len - reach,
            len - 30,
            len,
            len + 5000,
        ] {
            let window = LogWindow::read_around(&path, offset as u64).unwrap();
            assert!(
                window.bytes.len() <= 2 * reach,
                "offset {offset}: read {} bytes",
                window.bytes.len()
            );
            let lines = window.whole_lines_around(offset as u64);
            assert_eq!(
                lines,
                whole_lines_around(log.as_bytes(), offset),
                "offset {offset}"
            );
            assert!(!lines.is_empty(), "offset {offset}");
        }
        // Spot checks of what the lines are: whole numbered lines in the
        // middle, the cut line marked on both sides, the unterminated end.
        let middle = LogWindow::read_around(&path, 60_000)
            .unwrap()
            .whole_lines_around(60_000);
        assert_eq!(middle.len(), 6);
        assert!(middle.iter().all(|line| line.len() == 19), "{middle:?}");
        assert!(middle.contains(&"line 03001 xxxxxxxx".to_string()));
        let cut = LogWindow::read_around(&path, (endless_from + 4500) as u64)
            .unwrap()
            .whole_lines_around((endless_from + 4500) as u64);
        assert_eq!(cut.len(), 1);
        assert!(cut[0].starts_with('…') && cut[0].ends_with('…'), "{cut:?}");
        let end = LogWindow::read_around(&path, len as u64)
            .unwrap()
            .whole_lines_around(len as u64);
        assert_eq!(
            end.last().map(String::as_str),
            Some("last line without a break")
        );
    }

    #[cfg(unix)]
    #[test]
    fn log_text_is_read_only_from_regular_files_inside_the_log_directory() {
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &FixtureRun::new("77050"));
        let outside = tempfile::tempdir().unwrap();
        let job_dir = tmp.path().join(".hpc-compose/77050");
        let logs = job_dir.join("logs");

        // A log outside the log directory that a climbing service name reaches.
        fs::write(
            tmp.path().join(".hpc-compose/outside.log"),
            "ERROR SECRET-CLIMB\n",
        )
        .unwrap();
        // A symlink planted in the log directory that leads out of the archive.
        fs::write(outside.path().join("secret.txt"), "ERROR SECRET-LINK\n").unwrap();
        std::os::unix::fs::symlink(outside.path().join("secret.txt"), logs.join("evil.log"))
            .unwrap();
        // A real log in the log directory of a service the run does not list.
        fs::write(logs.join("ghost.log"), "ERROR SECRET-UNLISTED\n").unwrap();

        let mut events = fs::read_to_string(job_dir.join("events.jsonl")).unwrap();
        for (seq, service) in [
            (6, "../../outside"),
            (7, "evil"),
            (8, "ghost"),
            (9, ".."),
            (10, "logs/api"),
            (11, ""),
            (12, "app"),
        ] {
            events.push_str(&format!(
                "{{\"seq\":{seq},\"ts_unix\":{},\"attempt\":0,\"kind\":\"service.started\",\
                 \"service\":{},\"log_offset\":3}}\n",
                FIXTURE_T0 + 20,
                serde_json::json!(service)
            ));
        }
        fs::write(job_dir.join("events.jsonl"), events).unwrap();

        let model =
            load_single_run_model_from_archive_with_options(tmp.path(), Some("77050"), "b", false)
                .unwrap();
        // The listed service keeps its excerpt; nothing else is followed.
        assert_eq!(
            model.log_excerpts,
            [ReportLogExcerpt {
                service: "app".to_string(),
                log_offset: 3,
                lines: vec!["INFO loading model".to_string(), "INFO done".to_string()],
            }]
        );
        assert!(
            model
                .log_findings
                .iter()
                .all(|findings| findings.label != "evil" && findings.label != "ghost")
        );
        let payload = serde_json::to_string(&model).unwrap();
        assert!(!payload.contains("SECRET"), "text from outside the logs");

        // Even a record that lists the planted names as services of the run
        // gets no text through them: the path check alone holds.
        let canonical_root = fs::canonicalize(tmp.path()).unwrap();
        let mut record = load_submission_record_from_archive_root(tmp.path(), Some("77050"))
            .expect("fixture record");
        let canonical_logs = fs::canonicalize(&logs).unwrap();
        record
            .service_logs
            .insert("evil".to_string(), canonical_logs.join("evil.log"));
        record.service_logs.insert(
            "outside".to_string(),
            canonical_logs.join("../../outside.log"),
        );
        let event = |service: &str| -> JobEvent {
            serde_json::from_value(serde_json::json!({
                "seq": 1, "ts_unix": FIXTURE_T0, "attempt": 0, "kind": "service.started",
                "service": service, "log_offset": 3
            }))
            .unwrap()
        };
        let named = [event("evil"), event("../../outside"), event("api")];
        let excerpts = build_log_excerpts(&record, None, &canonical_root, &named);
        assert_eq!(excerpts.len(), 1, "{excerpts:?}");
        assert_eq!(excerpts[0].service, "api");
        // The warning and error lines of the planted logs are not listed
        // either, although both files hold an error line.
        let findings = build_log_findings(&record, &canonical_root);
        assert!(
            findings
                .iter()
                .all(|found| found.lines.iter().all(|line| !line.text.contains("SECRET"))),
            "{findings:?}"
        );
        assert!(
            findings
                .iter()
                .all(|found| found.label != "evil" && found.label != "outside")
        );

        // The helpers: a directory outside the archive root is no place to
        // read from, and a file counts only directly inside its directory.
        assert!(confined_dir(outside.path(), &canonical_root).is_none());
        assert_eq!(
            confined_dir(&logs, &canonical_root),
            Some(canonical_logs.clone())
        );
        assert_eq!(
            confined_file(&logs.join("app.log"), &canonical_logs),
            Some(canonical_logs.join("app.log"))
        );
        assert!(confined_file(&logs.join("evil.log"), &canonical_logs).is_none());
        assert!(confined_file(&logs.join("../../outside.log"), &canonical_logs).is_none());
        assert!(confined_file(&logs.join("missing.log"), &canonical_logs).is_none());
        assert!(
            confined_file(&logs, &canonical_root.join(".hpc-compose/77050")).is_none(),
            "a directory is not a file"
        );
        for (name, plain) in [
            ("app", true),
            ("a.b-c_d", true),
            ("", false),
            (".", false),
            ("..", false),
            ("a..b", false),
            ("a/b", false),
            ("a\\b", false),
        ] {
            assert_eq!(is_plain_log_name(name), plain, "{name:?}");
        }
    }

    #[test]
    fn log_excerpts_start_and_end_on_line_boundaries() {
        // 40 lines of 20 bytes each; an offset in the middle of line 20.
        let log: String = (1..=40)
            .map(|n| format!("line {n:02} {}\n", "x".repeat(11)))
            .collect();
        assert_eq!(log.len(), 40 * 20);
        let lines = whole_lines_around(log.as_bytes(), 19 * 20 + 7);
        assert_eq!(lines.len(), 6);
        assert!(
            lines
                .iter()
                .all(|line| line.starts_with("line ") && line.len() == 19),
            "{lines:?}"
        );
        assert!(lines.iter().any(|line| line.starts_with("line 20 ")));

        // At the very end of the log: its last lines, whole.
        let tail = whole_lines_around(log.as_bytes(), log.len());
        assert_eq!(tail.last().map(String::as_str), Some("line 40 xxxxxxxxxxx"));
        assert!(
            tail.iter().all(|line| line.starts_with("line ")),
            "{tail:?}"
        );

        // Terminal colors are removed, and a line too long to find its
        // boundaries says where it was cut.
        let colored = b"\x1b[31mERROR\x1b[0m boom\nnext\n";
        assert_eq!(whole_lines_around(colored, 3), ["ERROR boom", "next"]);
        let endless = "y".repeat(10_000);
        let cut = whole_lines_around(endless.as_bytes(), 5_000);
        assert_eq!(cut.len(), 1);
        assert!(cut[0].starts_with('…') && cut[0].ends_with('…'), "{cut:?}");
        assert!(whole_lines_around(b"", 0).is_empty());
    }

    #[test]
    fn log_findings_list_the_first_error_and_warning_lines_with_line_numbers() {
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &FixtureRun::new("77024"));
        let logs = tmp.path().join(".hpc-compose/77024/logs");
        let mut app = String::from("INFO start\n");
        for n in 1..=7 {
            app.push_str(&format!("\u{1b}[33mWARNING\u{1b}[0m slow batch {n}\n"));
        }
        app.push_str(
            "INFO still going\nERROR CUDA out of memory\nTraceback (most recent call last):\n",
        );
        fs::write(logs.join("app.log"), &app).unwrap();
        fs::write(logs.join("batch.out"), "warn: node drained\n").unwrap();

        let model =
            load_single_run_model_from_archive_with_options(tmp.path(), Some("77024"), "b", false)
                .unwrap();
        let labels: Vec<&str> = model
            .log_findings
            .iter()
            .map(|f| f.label.as_str())
            .collect();
        assert_eq!(labels, ["app", "batch"], "the clean api log lists nothing");

        let app = &model.log_findings[0];
        assert_eq!((app.error_lines, app.warning_lines), (2, 7));
        let listed: Vec<(u64, &str, &str)> = app
            .lines
            .iter()
            .map(|line| (line.line_number, line.severity, line.text.as_str()))
            .collect();
        assert_eq!(
            listed,
            [
                // Both errors, and the first three of the seven warnings.
                (2, "warning", "WARNING slow batch 1"),
                (3, "warning", "WARNING slow batch 2"),
                (4, "warning", "WARNING slow batch 3"),
                (10, "error", "ERROR CUDA out of memory"),
                (11, "error", "Traceback (most recent call last):"),
            ]
        );
        // The counts are the ones the files inventory states for the log.
        let entry = model
            .files_inventory
            .entries
            .iter()
            .find(|entry| entry.kind == "log" && entry.label == "app")
            .unwrap();
        assert_eq!(entry.error_lines, Some(app.error_lines));
        assert_eq!(entry.warning_lines, Some(app.warning_lines));
        assert_eq!(model.log_findings[1].lines[0].text, "warn: node drained");
        assert_eq!(model.log_findings[1].lines[0].line_number, 1);
    }

    #[test]
    fn largest_gap_never_exceeds_the_unobserved_time_of_a_fixture_run() {
        for (job_id, with_outage) in [("77025", false), ("77026", true)] {
            let mut run = FixtureRun::new(job_id);
            run.with_outage = with_outage;
            let (_tmp, model) = load_fixture(&run, "bundle");
            let unobserved = model
                .stats_output
                .inner
                .summary
                .as_ref()
                .map(|summary| summary.uncovered_seconds)
                .expect("fixture summary");
            assert!(
                model.sampling.largest_gap_s <= unobserved,
                "largest gap {} s, unobserved {} s",
                model.sampling.largest_gap_s,
                unobserved
            );
        }
        // The same holds when the sampler wrote nothing from +25 s through
        // +45 s: the stretch between the ticks at +20 s and +50 s is 30 s, of
        // which one 5 s interval is credited to the tick before it.
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &FixtureRun::new("77027"));
        let metrics_dir = tmp.path().join(".hpc-compose/77027/metrics");
        let stalled: Vec<String> = (25..=45_u64)
            .step_by(5)
            .map(|step| {
                format!(
                    "2025-12-07T09:{:02}:{:02}Z",
                    33 + (20 + step) / 60,
                    (20 + step) % 60
                )
            })
            .collect();
        for name in ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl"] {
            let kept: String = fs::read_to_string(metrics_dir.join(name))
                .unwrap()
                .lines()
                .filter(|line| !stalled.iter().any(|at| line.contains(at.as_str())))
                .map(|line| format!("{line}\n"))
                .collect();
            fs::write(metrics_dir.join(name), kept).unwrap();
        }
        let model =
            load_single_run_model_from_archive_with_options(tmp.path(), Some("77027"), "b", false)
                .unwrap();
        let summary = model.stats_output.inner.summary.as_ref().unwrap();
        assert_eq!(model.sampling.largest_gap_s, 25.0);
        assert_eq!(summary.uncovered_seconds, 25.0);
        assert_eq!(summary.coverage_ratio, Some(0.58));
        let stalled_windows: Vec<(f64, f64, f64)> = model
            .coverage_windows
            .iter()
            .filter(|window| window.observed_fraction <= 0.0)
            .map(|window| {
                (
                    window.start_rel_s,
                    window.end_rel_s,
                    window.observed_fraction,
                )
            })
            .collect();
        assert_eq!(stalled_windows, [(25.0, 50.0, 0.0)]);
    }

    #[test]
    fn display_name_skips_generic_compose_stems() {
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &FixtureRun::new("77004"));
        let record = load_submission_record_from_archive_root(tmp.path(), Some("77004")).unwrap();
        let unnamed = ServiceGraph::default();
        let mut specific = record.clone();
        specific.compose_file = PathBuf::from("/x/llm-serving.yaml");
        assert_eq!(report_display_name(&unnamed, &specific), "llm-serving");
        let mut generic = record;
        generic.compose_file = PathBuf::from("/x/docker-compose.yml");
        assert_eq!(report_display_name(&unnamed, &generic), "Job 77004");
        let named = ServiceGraph {
            job_name: Some("  bench  ".to_string()),
            ..ServiceGraph::default()
        };
        assert_eq!(report_display_name(&named, &generic), "bench");
    }

    #[test]
    fn heatmap_buckets_hold_samples_until_gaps_and_label_devices() {
        let grid = HeatmapGrid {
            t0_unix: 1000,
            span: 20.0,
            bucket_count: 4,
            interval: 5.0,
        };
        // 1000 holds to 1005; 1005 holds one interval (next sample is 15 s
        // away); 1020 sits exactly at the span end and counts as a point.
        let buckets = grid.bucket(&[(1000, 10.0), (1005, 30.0), (1020, 90.0)], &[]);
        assert_eq!(buckets, [Some(10.0), Some(30.0), None, Some(90.0)]);
        // An outage between two close samples stops the hold.
        let outage = grid.bucket(&[(1000, 10.0), (1010, 50.0)], &[(4.0, 6.0)]);
        assert_eq!(outage, [Some(10.0), None, Some(50.0), None]);
        // Samples past the span are ignored.
        assert_eq!(grid.bucket(&[(1100, 10.0)], &[]), [None, None, None, None]);

        // A row is labelled with the display name of its device.
        assert_eq!(heatmap_device_label("node-02", "GPU 2"), "node-02 · GPU 2");
        assert_eq!(heatmap_device_label("", "GPU 3"), "GPU 3");
        assert_eq!(
            heatmap_device_label("node-01", "gpu-01"),
            "node-01 · gpu-01"
        );
        assert_eq!(
            heatmap_device_label("n", "GPU 1 slice 0"),
            "n · GPU 1 slice 0"
        );
        // Without a recorded index the name is the UUID, which is shortened.
        assert_eq!(
            heatmap_device_label("n", "GPU-1234567890abcdef"),
            "n · GPU-12345678…"
        );
        assert!(build_device_heatmap(&[], &[], &[], 0, 10, 5, &[]).is_empty());
    }

    /// A device series of node `n`, keyed by `device` and named by `index`.
    fn indexed_series(device: &str, index: u64, samples: &[(u64, f64)]) -> DeviceSeries {
        DeviceSeries {
            node: "n".to_string(),
            device: device.to_string(),
            name: format!("GPU {index}"),
            index: Some(index),
            samples: samples.to_vec(),
        }
    }

    #[test]
    fn heatmap_rows_are_named_by_index_and_flag_the_device_the_finding_names() {
        // Keyed by UUID, listed by index: the order of the series is kept.
        let series = [
            indexed_series("GPU-ffff", 9, &[(1000, 80.0), (1005, 80.0)]),
            indexed_series("GPU-0000", 10, &[(1000, 80.0), (1005, 80.0)]),
        ];
        let imbalance = |lagging: &str| PatternFinding {
            id: "gpu_imbalance".to_string(),
            severity: crate::insight::patterns::PatternSeverity::Warn,
            title: "Uneven GPU utilization".to_string(),
            short_summary: String::new(),
            summary: String::new(),
            window_rel_s: None,
            evidence: vec![("lagging".to_string(), lagging.to_string())],
        };
        let rows = |finding: &PatternFinding| -> Vec<(String, bool)> {
            build_device_heatmap(
                &series,
                &[],
                &[],
                1000,
                1010,
                5,
                std::slice::from_ref(finding),
            )
            .into_iter()
            .map(|row| (row.label, row.lagging))
            .collect()
        };
        // The finding names the device as `device_on_node` does, and the
        // row with that name carries the badge.
        assert_eq!(
            rows(&imbalance(&device_on_node("n", "GPU 10"))),
            [
                ("n · GPU 9".to_string(), false),
                ("n · GPU 10".to_string(), true)
            ]
        );
        // A device key is no name: it flags nothing.
        assert_eq!(
            rows(&imbalance("n/GPU-0000")),
            [
                ("n · GPU 9".to_string(), false),
                ("n · GPU 10".to_string(), false)
            ]
        );
    }

    #[test]
    fn heatmap_takes_mean_p95_and_lagging_from_the_shared_active_means() {
        let series = |device: &str, samples: &[(u64, f64)]| DeviceSeries {
            node: "n".to_string(),
            device: device.to_string(),
            name: device.to_string(),
            index: None,
            samples: samples.to_vec(),
        };
        let active = |device: &str, mean_pct: f64, p95_pct: f64| DeviceActiveMean {
            node: "n".to_string(),
            device: device.to_string(),
            name: device.to_string(),
            index: None,
            mean_pct,
            p95_pct,
            sample_count: 1,
        };
        // Each device idles at +0 s and works at +5 s; only +5 s is active.
        let rows = build_device_heatmap(
            &[
                series("a", &[(1000, 1.0), (1005, 90.0)]),
                series("b", &[(1000, 1.0), (1005, 60.0)]),
                series("c", &[]),
            ],
            &[active("a", 90.0, 90.0), active("b", 60.0, 61.234)],
            &[],
            1000,
            1010,
            5,
            &[],
        );
        let stated: Vec<(Option<f64>, Option<f64>, bool)> = rows
            .iter()
            .map(|row| (row.mean_pct, row.p95_pct, row.lagging))
            .collect();
        assert_eq!(
            stated,
            [
                (Some(90.0), Some(90.0), false),
                // 15 pp below the median of the shared means (75 %).
                (Some(60.0), Some(61.23), true),
                // A device without readings in the active window states none.
                (None, None, false),
            ]
        );
        // The buckets still show the whole run.
        assert_eq!(rows[0].buckets, [Some(1.0), Some(90.0)]);
    }

    #[test]
    fn heatmap_rows_of_mig_enabled_boards_are_marked_and_state_their_slices() {
        // Two MIG-enabled boards on node-01 exactly as the sampler writes
        // them: the board reports memory and power but no utilization, and
        // its slices carry no values. A third GPU is an ordinary one.
        let tmp = tempfile::tempdir().unwrap();
        write_tracked_job(tmp.path(), &FixtureRun::new("77060"));
        let metrics_dir = tmp.path().join(".hpc-compose/77060/metrics");
        let mut gpu_lines = String::new();
        for step in (0..=60_u64).step_by(5) {
            let total = 20 + step;
            let at = format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60);
            for (index, uuid, util) in [
                ("0", "gpu-01", serde_json::Value::Null),
                ("1", "gpu-02", serde_json::Value::Null),
                ("2", "gpu-03", serde_json::json!("70")),
            ] {
                gpu_lines.push_str(&format!(
                    "{}\n",
                    serde_json::json!({
                        "sampled_at": at, "node": "node-01", "device_kind": "physical",
                        "index": index, "uuid": uuid, "utilization_gpu": util,
                        "memory_used_mib": "4096", "memory_total_mib": "81920",
                        "power_draw_w": "200.0", "power_limit_w": "400.0"
                    })
                ));
            }
            for (parent, uuid, profile) in [
                ("gpu-01", "mig-01-0", serde_json::json!("3g.40gb")),
                ("gpu-01", "mig-01-1", serde_json::json!("3g.40gb")),
                // The profile of this board's slice was not recorded.
                ("gpu-02", "mig-02-0", serde_json::Value::Null),
            ] {
                gpu_lines.push_str(&format!(
                    "{}\n",
                    serde_json::json!({
                        "sampled_at": at, "node": "node-01", "device_kind": "mig",
                        "parent_uuid": parent, "mig_profile": profile, "uuid": uuid,
                        "utilization_gpu": null, "memory_used_mib": null,
                        "memory_total_mib": null, "power_draw_w": null, "power_limit_w": null
                    })
                ));
            }
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
        let model =
            load_single_run_model_from_archive_with_options(tmp.path(), Some("77060"), "b", false)
                .unwrap();
        let rows: Vec<(&str, bool, Option<&str>, bool)> = model
            .device_heatmap
            .iter()
            .map(|row| {
                (
                    row.label.as_str(),
                    row.mig_board,
                    row.mig_slices.as_deref(),
                    row.buckets.iter().all(Option::is_none),
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                // Not observed, and marked as a board that cannot report it.
                // A MIG-enabled board is named by its index like any GPU.
                ("node-01 · GPU 0", true, Some("2 × 3g.40gb"), true),
                ("node-01 · GPU 1", true, None, true),
                ("node-01 · GPU 2", false, None, false),
            ]
        );
        // Only the rows of MIG boards carry the two fields in the payload.
        let payload = serde_json::to_value(&model.device_heatmap).unwrap();
        assert_eq!(payload[0]["mig_board"], true);
        assert_eq!(payload[0]["mig_slices"], "2 × 3g.40gb");
        assert!(payload[1].get("mig_slices").is_none());
        assert!(payload[2].get("mig_board").is_none());

        assert_eq!(format_mig_slices(&[]), None);
        assert_eq!(
            format_mig_slices(&[("1g.10gb".to_string(), 2), ("3g.40gb".to_string(), 1)]).as_deref(),
            Some("2 × 1g.10gb + 1 × 3g.40gb")
        );
        // A board is matched by node and device: the same key elsewhere is
        // another GPU.
        let series = |node: &str| DeviceSeries {
            node: node.to_string(),
            device: "GPU-P".to_string(),
            name: "GPU 0".to_string(),
            index: Some(0),
            samples: Vec::new(),
        };
        let devices = [series("n1"), series("n2")];
        let mut rows = build_device_heatmap(&devices, &[], &[], 1000, 1010, 5, &[]);
        mark_mig_boards(
            &mut rows,
            &devices,
            &[MigBoard {
                node: "n2".to_string(),
                device: "GPU-P".to_string(),
                slices_by_profile: vec![("7g.80gb".to_string(), 1)],
            }],
        );
        assert!(!rows[0].mig_board && rows[1].mig_board);
        assert_eq!(rows[1].mig_slices.as_deref(), Some("1 × 7g.80gb"));
    }

    #[test]
    fn live_quick_commands_offer_shell_while_running_and_quote_arguments() {
        let live = report_quick_commands(
            "123",
            ReportSource::from_archive_label(LIVE_ARCHIVE_LABEL),
            Some("my app"),
        );
        let shell = live
            .iter()
            .find(|(label, _)| label == "Interactive shell")
            .unwrap();
        assert_eq!(shell.1, "hpc-compose shell --service 'my app' --job-id 123");
        let archive = report_quick_commands(
            "123",
            ReportSource::from_archive_label("/data/run bundle"),
            None,
        );
        assert!(
            archive[0]
                .1
                .contains("--archive-root '/data/run bundle' --job-id 123")
        );
        // An archive replay names the option with the placeholder: it is an
        // archive command although the label is the one a live report carries.
        let replay =
            report_quick_commands("123", ReportSource::Archive(ARCHIVE_ROOT_PLACEHOLDER), None);
        assert_eq!(
            replay[0].1,
            "hpc-compose logs --archive-root '<archive-root>' --job-id 123 --lines 200"
        );
        assert!(replay.iter().all(|(_, command)| {
            command.contains(" --archive-root '<archive-root>' --job-id 123")
        }));
    }

    #[test]
    fn replay_label_keeps_a_relative_directory_and_hides_an_absolute_one() {
        // As typed, so the commands run as copied from the same directory.
        assert_eq!(
            replay_archive_label(Path::new("run-archive")),
            "run-archive"
        );
        assert_eq!(replay_archive_label(Path::new(".")), ".");
        assert_eq!(
            replay_archive_label(Path::new("../runs/run 7")),
            "../runs/run 7"
        );
        // An absolute directory is a place on the rendering machine.
        assert_eq!(
            replay_archive_label(Path::new("/srv/archives/run-7")),
            ARCHIVE_ROOT_PLACEHOLDER
        );
        assert_eq!(
            replay_archive_label(Path::new("")),
            ARCHIVE_ROOT_PLACEHOLDER
        );

        let replay = report_quick_commands(
            "123",
            ReportSource::Archive(replay_archive_label(Path::new("../runs/run 7"))),
            None,
        );
        assert_eq!(
            replay[0].1,
            "hpc-compose logs --archive-root '../runs/run 7' --job-id 123 --lines 200"
        );
    }

    #[test]
    fn number_formatting_is_stable() {
        assert_eq!(format_duration_short(44.6), "45s");
        assert_eq!(format_duration_short(65.0), "1m 05s");
        assert_eq!(format_duration_short(8040.0), "2h 14m");
        assert_eq!(format_duration_short(f64::NAN), "—");
        // The report writes durations as the CLI, `watch` and the menu bar
        // do: a zero minor unit is dropped, and days are a unit.
        for seconds in [
            0u64, 59, 60, 2_280, 3_599, 3_600, 7_200, 86_399, 86_400, 183_600,
        ] {
            assert_eq!(
                format_duration_short(seconds as f64),
                crate::time_util::format_duration_human(seconds),
                "{seconds} s"
            );
        }
        assert_eq!(format_duration_short(2_280.0), "38m");
        assert_eq!(format_duration_short(7_200.0), "2h");
        assert_eq!(format_duration_short(183_600.0), "2d 03h");
        assert_eq!(format_energy_wh(2.891), "2.89 Wh");
        assert_eq!(format_energy_wh(12.44), "12.4 Wh");
        assert_eq!(format_energy_wh(340.2), "340 Wh");
        assert_eq!(format_energy_wh(1250.0), "1.25 kWh");
        assert_eq!(FIXTURE_T0, 1_765_100_000);
    }

    #[test]
    fn verdict_sentence_floors_sub_100_uptime_and_avoids_largest_gap_0s_on_partial_nodes() {
        let (_tmp, model) = load_fixture(&FixtureRun::new("77090"), "bundle");
        let mut snap = model.stats_output.inner.clone();
        if let Some(summary) = snap.summary.as_mut() {
            summary.uncovered_seconds = 12.0;
        }
        let partial = SamplingSummary {
            telemetry_uptime_pct: Some(99.96),
            largest_gap_s: 0.0,
            ..model.sampling.clone()
        };
        let sentence = build_verdict_sentence(
            &snap,
            Some(60.0),
            &partial,
            &[],
            AllocationEvidence::LowerBound,
        );
        assert!(
            sentence.contains(
                "telemetry uptime was 99.9% of node-time (partial node coverage, 12s unobserved)"
            ),
            "{sentence}"
        );
        assert!(!sentence.contains("100.0%"), "{sentence}");
        assert!(!sentence.contains("largest gap 0s"), "{sentence}");
    }

    #[test]
    fn repeated_phase_intervals_withhold_multi_iteration_summed_energy() {
        let (_tmp, model) = load_fixture(&FixtureRun::new("77091"), "bundle");
        let mut snap = model.stats_output.inner.clone();
        let phases = snap.phases.as_mut().expect("fixture phases");
        phases.source = PhaseSourceKind::Declared;
        if let Some(eval_row) = phases.phases.iter_mut().find(|r| r.name == "eval") {
            eval_row.iteration_count = 2;
            eval_row.gpu_energy_wh = Some(42.5);
            eval_row.warn_after_seconds = Some(25);
            eval_row.overrun = true;
        }
        let intervals = vec![
            PhaseInterval {
                name: "eval".to_string(),
                track: "main".to_string(),
                start_unix: FIXTURE_T0,
                end_unix: FIXTURE_T0 + 20,
                expect_idle_gpu: false,
                expect_idle_cpu: false,
            },
            PhaseInterval {
                name: "eval".to_string(),
                track: "main".to_string(),
                start_unix: FIXTURE_T0 + 25,
                end_unix: FIXTURE_T0 + 55,
                expect_idle_gpu: false,
                expect_idle_cpu: false,
            },
        ];
        let bands = build_phase_bands(&snap, &intervals, FIXTURE_T0, FIXTURE_T0 + 60);
        assert_eq!(bands.len(), 2);
        assert_eq!(bands[0].gpu_energy_wh, None);
        assert_eq!(bands[1].gpu_energy_wh, None);
        assert!(!bands[0].overrun, "20s <= 25s warn_after");
        assert!(bands[1].overrun, "30s > 25s warn_after");
    }

    #[test]
    fn metric_percentiles_uses_full_resolution_peak_vram_over_prebucketed_ticks() {
        let ticks = vec![AlignedTick {
            ts_unix: FIXTURE_T0,
            rel_s: 0.0,
            gpu_util_mean_pct: Some(50.0),
            gpu_util_min_pct: None,
            gpu_util_max_pct: None,
            gpu_power_total_w: Some(200.0),
            vram_used_mib: Some(4096.0),
            cpu_util_mean_pct: Some(25.0),
        }];
        let pcts = build_metric_percentiles(&ticks, &BTreeMap::new(), Some(10_240.0));
        assert_eq!(pcts.vram_used_peak_gib, Some(10.0));
        let fallback = build_metric_percentiles(&ticks, &BTreeMap::new(), None);
        assert_eq!(fallback.vram_used_peak_gib, Some(4.0));
    }

    #[test]
    fn scan_log_findings_preserves_warning_on_exact_tail_line_boundary_and_skips_partial_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let tail_len = LOG_FINDING_SCAN_TAIL_BYTES as usize;

        // Warning starts cleanly at `len - LOG_FINDING_SCAN_TAIL_BYTES` right after `\n`.
        let aligned_path = tmp.path().join("aligned.log");
        let prefix = "x".repeat(63) + "\n";
        let warning_line = "WARN: boundary warning must be kept\n";
        let pad_after = "ok\n".repeat((tail_len - warning_line.len()) / 3);
        let remainder = tail_len - warning_line.len() - pad_after.len();
        let mut aligned_content = String::with_capacity(prefix.len() + tail_len);
        aligned_content.push_str(&prefix);
        aligned_content.push_str(warning_line);
        aligned_content.push_str(&pad_after);
        aligned_content.push_str(&".".repeat(remainder));
        assert_eq!(aligned_content.len() - prefix.len(), tail_len);
        fs::write(&aligned_path, &aligned_content).unwrap();
        let aligned = scan_log_findings("app", &aligned_path).unwrap();
        assert_eq!(aligned.warning_lines, 1);
        assert_eq!(aligned.lines.len(), 1);
        assert_eq!(aligned.lines[0].line_number, 0);
        assert_eq!(aligned.lines[0].text, "WARN: boundary warning must be kept");

        // Mid-line start (previous byte is not `\n`): partial first line is skipped,
        // subsequent error is kept.
        let mid_path = tmp.path().join("midline.log");
        let mid_prefix = "x".repeat(64);
        let mid_first = "WARN: partial fragment should be skipped\n";
        let second_err = "ERROR: real failure in tail\n";
        let mid_pad = "ok\n".repeat((tail_len - mid_first.len() - second_err.len()) / 3);
        let mid_rem = tail_len - mid_first.len() - second_err.len() - mid_pad.len();
        let mut mid_content = String::with_capacity(mid_prefix.len() + tail_len);
        mid_content.push_str(&mid_prefix);
        mid_content.push_str(mid_first);
        mid_content.push_str(second_err);
        mid_content.push_str(&mid_pad);
        mid_content.push_str(&".".repeat(mid_rem));
        fs::write(&mid_path, &mid_content).unwrap();
        let mid = scan_log_findings("app", &mid_path).unwrap();
        assert_eq!(mid.warning_lines, 0);
        assert_eq!(mid.error_lines, 1);
        assert_eq!(mid.lines[0].text, "ERROR: real failure in tail");
    }

    #[test]
    fn dataset_sha256_hashes_flat_archives_and_rejects_symlinked_metadata_dir() {
        let empty_digest = hex::encode(Sha256::new().finalize());

        // Flat archive (no `.hpc-compose/`): hashes telemetry/record files while
        // ignoring export-generated metadata files.
        let flat = tempfile::tempdir().unwrap();
        fs::write(flat.path().join("record.json"), r#"{"job_id":"1"}"#).unwrap();
        fs::create_dir_all(flat.path().join("metrics")).unwrap();
        fs::write(flat.path().join("metrics/gpu.jsonl"), "{}\n").unwrap();
        let digest_before = compute_dataset_sha256(flat.path());
        assert_ne!(digest_before, empty_digest);
        fs::write(flat.path().join("report.html"), "<html></html>").unwrap();
        fs::write(flat.path().join("SHA256SUMS"), "abc").unwrap();
        fs::write(flat.path().join("bundle-receipt.json"), "{}").unwrap();
        assert_eq!(compute_dataset_sha256(flat.path()), digest_before);

        // Symlinked `.hpc-compose` root is rejected before walking.
        #[cfg(unix)]
        {
            let outside = tempfile::tempdir().unwrap();
            fs::write(outside.path().join("secret.txt"), "sensitive").unwrap();
            let linked = tempfile::tempdir().unwrap();
            std::os::unix::fs::symlink(
                outside.path(),
                linked.path().join(tracked_paths::METADATA_DIR_NAME),
            )
            .unwrap();
            assert_eq!(compute_dataset_sha256(linked.path()), empty_digest);
        }
    }
}
