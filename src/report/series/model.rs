//! Core data structures, serialization shapes, and formatting primitives for
//! single-run offline HTML and SVG reports.

use std::path::Path;

use serde::{Serialize, Serializer};

use crate::insight::files::{JobFilesInventory, LogSeverity};
use crate::insight::patterns::PatternFinding;
use crate::insight::run_telemetry::{
    AlignedTick, CoverageWindow, MetricPercentiles, RunHealth, SamplingAdequacy, SamplingSummary,
    TotalsEvidence,
};
use crate::insight::service_graph::ServiceGraph;
use crate::job::{AnnotationVerification, AppMetricSeries, JobAnnotationRecord, JobEvent};
use crate::output::contract::StatsOutput;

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

    pub(super) fn is_live(self) -> bool {
        self == Self::Live
    }

    /// The label the report model carries for this source.
    pub(super) fn archive_label(self) -> &'a str {
        match self {
            Self::Live => LIVE_ARCHIVE_LABEL,
            Self::Archive(label) => label,
        }
    }
}

/// Maximum presentation ticks embedded in an HTML/SVG report model before
/// deterministic pre-bucketing caps the series for compact payloads.
pub(super) const REPORT_MAX_PRESENTATION_TICKS: usize = 2_000;
/// Maximum raw GPU sample rows embedded in `integrator` for browser-side
/// cross-checking. Standard multi-hour runs stay well under this cap; huge
/// multi-day runs omit raw integrator samples so the HTML stays compact and
/// `verifySingleRun` cleanly reports `skipped: true`.
pub(super) const MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES: usize = 24_000;
/// Maximum raw coverage event rows embedded in `integrator`.
pub(super) const MAX_EMBEDDED_INTEGRATOR_COVERAGE_EVENTS: usize = 10_000;

/// What joins the run's time and its analysis window in
/// [`SingleRunReportModel::run_time_label`] (`… · window +00:50–+02:40 (1m 50s)`).
pub(crate) const WINDOW_LABEL_SEPARATOR: &str = " · window ";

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
    /// Requested allocation walltime limit in seconds,
    /// resolved from `record.requested_walltime` or the persisted config snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) requested_walltime_s: Option<u64>,
    /// Requested allocation memory in MiB, resolved from the
    /// persisted config snapshot (`slurm.mem` / `slurm.mem_per_gpu`),
    /// `sacct` `ReqTRES`/`AllocTRES`, or recorded step `AllocTRES`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) requested_memory_mib: Option<u64>,
    /// Peak observed host RSS across the allocation in MiB,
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
pub(in super::super) enum SingleRunDetail {
    /// Complete single-run report model for `stats --html/--svg`.
    Full { include_annotations: bool },
    /// Lean run payload for multi-run comparisons: omits unrendered single-run
    /// payloads (`integrator`, `log_excerpts`, `log_findings`, `device_heatmap`,
    /// `service_graph`, `diagnostics`) and avoids scanning archive logs.
    Comparison,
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
