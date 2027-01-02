//! One derivation of the facts a recorded run's telemetry supports: time
//! bounds, coverage windows, the time-aligned fleet series, fleet capacity,
//! sampling density, per-device utilization, declared phase intervals, and
//! the heuristic pattern findings.
//!
//! Every presentation surface (the HTML report, the SVG figure, the
//! comparison report, and the `watch` TUI) takes these numbers from here, so
//! two surfaces never state different values for the same run.
//! [`derive_run_telemetry`] is pure; [`load_run_telemetry`] reads the tracked
//! files of one job through the bounded job-layer loaders and then derives.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::Serialize;

use super::patterns::{
    DeviceActiveMean, DevicePoint, PatternFinding, PatternTick, analyze_telemetry_patterns,
    device_active_means, device_listing_order,
};
use crate::job::{
    AllocationEvidence, CoverageEvent, CpuSampleRow, DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
    DeviceKind, GpuDeviceSampleRow, HostFacts, InventoryPatternFindingBrief,
    InventoryTelemetryBrief, JobEvent, JobEventsQuery, JobState, MeasuredRun, MetricsTail,
    MigCoveredParents, PhaseSourceKind, PhaseTelemetryReport, PhaseTelemetryRow, RecordedTelemetry,
    STATUS_GPU_HISTORY_LEN, ServiceRuntimeStateFile, SlurmPeakRss, StatsSnapshot, SubmissionRecord,
    TypedConfigSnapshot, allocation_totals_evidence, collector_coverage_summaries,
    coverage_event_credited_seconds, coverage_event_observed_fraction, credited_stretch_f64,
    estimated_step_rss_bytes, format_uptime_pct_floor, history_slot_seconds, is_mig_slice_row,
    is_regular_file_within_boundary, load_declared_phases_for_record, load_job_events_bounded,
    load_runtime_state_bounded, parse_scheduler_timestamp, primary_collector_sample_count,
    scan_slurm_jsonl_peak_rss_bounded, stats_from_measurement, time_weighted_quantile,
};
#[cfg(test)]
use crate::job::{CollectorCoverageScope, read_telemetry_jsonl};
use crate::memory::{parse_memory_bytes, parse_slurm_memory_request_bytes};
use crate::spec::{
    DEFAULT_PHASE_TRACK, MetricsCollector, PhaseIdleResource, parse_slurm_time_limit,
};
use crate::time_util::{format_duration_human, parse_rfc3339_utc_unix};
use crate::tracked_paths::{MetricsFile, STATE_FILE_NAME};

pub(crate) use crate::job::{
    MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO, MIN_COMPARABLE_SAMPLE_COUNT, is_undersampled_for_energy,
    undersampled_comparison_reason,
};

/// Maximum pattern findings retained in a compact telemetry brief (`jobs list --with-status`).
pub(crate) const STATUS_PATTERN_FINDINGS_MAX: usize = 6;

/// Number of distinct sample timestamps above which the aligned series is
/// deterministically pre-bucketed to `(min, mean, max)` buckets, so a long
/// run stays small on every surface.
const PREBUCKET_TICK_THRESHOLD: usize = 50_000;
const PREBUCKET_TARGET_BUCKETS: usize = 4_000;
/// Sampler interval assumed when neither the phase report nor the sampler
/// metadata records one.
pub(crate) const DEFAULT_SAMPLER_INTERVAL_SECONDS: u64 = 5;

/// Inclusive time span of consecutive observations reduced to one chart point.
#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
pub(crate) struct TickBucket {
    pub(crate) start_unix: u64,
    pub(crate) end_unix: u64,
    /// At least one contributing sample covered only part of the fleet.
    pub(crate) partial_coverage: bool,
}

/// One time-aligned fleet telemetry sample point (with `None` explicitly marking
/// unobserved gaps so charts never bridge outages).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct AlignedTick {
    /// Sample time in unix seconds (the bucket's middle sample when
    /// pre-bucketed).
    pub(crate) ts_unix: u64,
    /// Original observations behind this midpoint. Absent for raw samples and gaps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) bucket: Option<TickBucket>,
    /// Seconds after the first recorded fact of the run.
    pub(crate) rel_s: f64,
    /// Mean utilization across the GPUs that reported at this tick.
    pub(crate) gpu_util_mean_pct: Option<f64>,
    /// Lowest per-GPU utilization at this tick.
    pub(crate) gpu_util_min_pct: Option<f64>,
    /// Highest per-GPU utilization at this tick.
    pub(crate) gpu_util_max_pct: Option<f64>,
    /// GPU memory in use, summed over the fleet.
    pub(crate) vram_used_mib: Option<f64>,
    /// Board power draw, summed over the physical GPUs.
    pub(crate) gpu_power_total_w: Option<f64>,
    /// Mean host CPU utilization across the nodes that reported.
    pub(crate) cpu_util_mean_pct: Option<f64>,
}

impl AlignedTick {
    pub(crate) fn start_unix(&self) -> u64 {
        self.bucket.map_or(self.ts_unix, |bucket| bucket.start_unix)
    }

    pub(crate) fn end_unix(&self) -> u64 {
        self.bucket.map_or(self.ts_unix, |bucket| bucket.end_unix)
    }

    /// True only for an explicit all-`None` gap marker across all six plotted
    /// metric fields.
    pub(crate) fn is_gap_marker(&self) -> bool {
        self.gpu_util_mean_pct.is_none()
            && self.gpu_util_min_pct.is_none()
            && self.gpu_util_max_pct.is_none()
            && self.vram_used_mib.is_none()
            && self.gpu_power_total_w.is_none()
            && self.cpu_util_mean_pct.is_none()
    }

    pub(crate) fn has_partial_node_coverage(&self, windows: &[CoverageWindow], best: f64) -> bool {
        self.bucket.map_or_else(
            || tick_has_partial_node_coverage(windows, best, self.ts_unix),
            |bucket| bucket.partial_coverage,
        )
    }
}

/// Evidence classes for the two allocation-wide totals (integrated GPU energy
/// and idle GPU time): complete, lower bound, or partial node scope.
#[allow(dead_code)] // Consumed by report::series once wired in the follow-up batch.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub(crate) struct TotalsEvidence {
    /// Evidence for the integrated GPU energy.
    pub(crate) gpu_energy: AllocationEvidence,
    /// Evidence for the idle GPU time.
    pub(crate) idle_gpu: AllocationEvidence,
}

impl TotalsEvidence {
    /// Reduces the energy and idle-GPU evidence classes conservatively:
    /// partial node scope dominates lower bound, which dominates complete.
    #[allow(dead_code)] // Consumed by report::series once wired in the follow-up batch.
    #[must_use]
    pub(crate) const fn overall(self) -> AllocationEvidence {
        if matches!(self.gpu_energy, AllocationEvidence::PartialNodeScope)
            || matches!(self.idle_gpu, AllocationEvidence::PartialNodeScope)
        {
            AllocationEvidence::PartialNodeScope
        } else if matches!(self.gpu_energy, AllocationEvidence::LowerBound)
            || matches!(self.idle_gpu, AllocationEvidence::LowerBound)
        {
            AllocationEvidence::LowerBound
        } else {
            AllocationEvidence::Complete
        }
    }
}

/// One coverage window `[start_unix, end_unix]` with observed node fraction
/// `0.0..=1.0`.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct CoverageWindow {
    /// Time of the coverage event that opens the window, in unix seconds.
    pub(crate) start_unix: u64,
    /// Time of the next coverage event, or the end of the run.
    pub(crate) end_unix: u64,
    /// `start_unix` in seconds after the first recorded fact of the run.
    pub(crate) start_rel_s: f64,
    /// `end_unix` in seconds after the first recorded fact of the run.
    pub(crate) end_rel_s: f64,
    /// Share of the expected nodes that reported: 1 when all did, 0 for an
    /// outage, in between when only some did.
    pub(crate) observed_fraction: f64,
    /// Collector the window describes (`gpu`, else the first by name).
    pub(crate) collector: String,
    /// Coverage scope the collector reported, such as `allocation`.
    pub(crate) scope: String,
    /// True when the collector marked the tick as degraded.
    pub(crate) degraded: bool,
    /// Collector's reason for a degraded tick.
    pub(crate) reason: Option<String>,
}

/// How densely the sampler observed the run, so every chart can state what it
/// cannot resolve.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct SamplingSummary {
    /// Configured sampler interval in seconds.
    pub(crate) nominal_dt_s: u64,
    /// Median spacing between consecutive samples of one node (0 with fewer
    /// than two samples).
    pub(crate) median_dt_s: f64,
    /// Largest spacing between consecutive samples of one node.
    pub(crate) max_dt_s: f64,
    /// Distinct sample timestamps of the primary collector (GPU, else CPU).
    pub(crate) sample_count: usize,
    /// Shortest period the sampler can resolve: twice the nominal interval.
    pub(crate) nyquist_period_s: f64,
    /// Observed share of expected node-time, in percent.
    pub(crate) telemetry_uptime_pct: Option<f64>,
    /// Longest stretch without samples: a zero-coverage window or a missed
    /// stretch between two samples more than two intervals apart.
    pub(crate) largest_gap_s: f64,
    /// Distinct nodes that reported samples.
    pub(crate) observed_nodes: usize,
}

/// Observed utilization samples of one physical GPU or MIG slice.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DeviceSeries {
    /// Node the device sits on (empty when the sampler recorded none).
    pub(crate) node: String,
    /// Stable device key, see [`device_key_for_row`]: the identity of the
    /// device. Not what a person reads; that is `name`.
    pub(crate) device: String,
    /// Name a person reads for the device, such as `GPU 2`, see
    /// [`device_display_name`]. A MIG slice that names its board reads
    /// `<board name> slice <n>`.
    pub(crate) name: String,
    /// Recorded index of the device on its node as a number, see
    /// [`device_index_number`]: where the device is listed
    /// ([`device_listing_order`]). A MIG slice has the number of its board.
    pub(crate) index: Option<u64>,
    /// `(unix seconds, utilization %)`, sorted by time.
    pub(crate) samples: Vec<(u64, f64)>,
}

/// A MIG-enabled physical GPU: a board that MIG slice rows name as their
/// parent. NVML reports no utilization for such a board itself; its memory and
/// board power are still its own readings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MigBoard {
    /// Node the board sits on (empty when the sampler recorded none).
    pub(crate) node: String,
    /// Device key of the board, as in [`DeviceSeries::device`].
    pub(crate) device: String,
    /// Distinct slices of the board per recorded slice profile (`3g.40gb`),
    /// sorted by profile. A slice without a recorded profile is left out.
    pub(crate) slices_by_profile: Vec<(String, usize)>,
}

/// Fleet capacity (sums over GPUs) at one sample timestamp.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct FleetCapacity {
    /// GPU memory capacity, summed over the fleet.
    pub(crate) vram_total_mib: Option<f64>,
    /// Board power limit, summed over the physical GPUs.
    pub(crate) power_limit_w: Option<f64>,
}

/// One declared phase interval paired from a `phase.entered` and a
/// `phase.exited` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PhaseInterval {
    /// Declared phase name.
    pub(crate) name: String,
    /// Phase track; `main` unless the event names another.
    pub(crate) track: String,
    /// Time of the `phase.entered` event, in unix seconds.
    pub(crate) start_unix: u64,
    /// Exit time, or the end of the run for a phase that never exited.
    pub(crate) end_unix: u64,
    /// The phase declared an idle GPU as expected.
    pub(crate) expect_idle_gpu: bool,
    /// The phase declared an idle CPU as expected.
    pub(crate) expect_idle_cpu: bool,
}

impl PhaseInterval {
    /// `(start, end)` in seconds after `t0_unix`.
    #[must_use]
    pub(crate) fn rel_window(&self, t0_unix: u64) -> (f64, f64) {
        (
            self.start_unix.saturating_sub(t0_unix) as f64,
            self.end_unix.saturating_sub(t0_unix) as f64,
        )
    }
}

/// Raw telemetry of one run plus the few run-level facts the derivation needs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RunTelemetryInput<'a> {
    /// Rows of `gpu.jsonl`: one per device and sample.
    pub(crate) gpu_rows: &'a [GpuDeviceSampleRow],
    /// Rows of `cpu.jsonl`: one per node and sample.
    pub(crate) cpu_rows: &'a [CpuSampleRow],
    /// Per-tick coverage events of every collector.
    pub(crate) coverage_events: &'a [CoverageEvent],
    /// Unix time of the first recorded fact of the run.
    pub(crate) t0_unix: u64,
    /// Unix time of the last recorded fact of the run.
    pub(crate) t_end_unix: u64,
    /// Configured sampler interval in seconds.
    pub(crate) interval_seconds: u64,
    /// Sampler interval the sampler metadata records, `None` without
    /// metadata. Decides where a stretch between two coverage events is a
    /// sampler stall; an assumed default never does.
    pub(crate) sampler_interval_seconds: Option<u64>,
    /// Run-level observed share of expected node-time (`0.0..=1.0`) from the
    /// run telemetry summary.
    pub(crate) coverage_ratio: Option<f64>,
    /// `(start, end)` in seconds after `t0_unix` of the phases that declared
    /// an idle GPU as expected; they never count against the run.
    pub(crate) declared_idle_gpu_windows: &'a [(f64, f64)],
}

/// Distribution summaries of the full-resolution fleet series plus device capacities.
///
/// Percentiles (`gpu_p50`/`gpu_p95`, `power_p50`/`power_p95`, `cpu_p50`/`cpu_p95`)
/// use the single time-weighted interval definition shared with
/// `job::telemetry_summary` (`ANA-12`). VRAM GiB fields keep 4 decimals so
/// single-decimal display formatting never suffers double rounding (`ANA-12`).
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub(crate) struct MetricPercentiles {
    pub(crate) gpu_p50: Option<f64>,
    pub(crate) gpu_p95: Option<f64>,
    pub(crate) gpu_peak: Option<f64>,
    /// Peak fleet VRAM in use (sum over GPUs) in MiB (unrounded source for
    /// single-step display formatting via [`format_mib_as_gib`], `ANA-12`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) vram_used_peak_mib: Option<f64>,
    /// Fleet VRAM capacity (sum over GPUs) in MiB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) vram_total_mib: Option<f64>,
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

/// Converts MiB to GiB and formats with `decimals` decimal places in a single
/// rounding step (avoiding `round2` followed by `{:.1}` double rounding, `ANA-12`).
#[must_use]
pub(crate) fn format_mib_as_gib(mib: f64, decimals: usize) -> String {
    let gib = mib / 1024.0;
    let normalized = if gib == 0.0 { 0.0 } else { gib };
    format!("{normalized:.decimals$}")
}

/// Unified semantic health tone for a run across HTML, receipt, badge, SVG, and
/// `watch` TUI (`VIS-1`, `ANA-01`, `ANA-02`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunHealthTone {
    /// Run is still queued or executing (`◐`).
    Progressing,
    /// Run completed with adequate evidence and no major GPU waste findings (`✓`).
    Healthy,
    /// Run completed with a major warning: unused/mostly-idle GPU, unmeasured
    /// run, telemetry uptime below 95%, or partial node scope (`▲`).
    Warning,
    /// Run ended in a failed or interrupted terminal state (`✗`).
    Failed,
}

/// Inputs to the single shared [`derive_run_health`] reducer (`VIS-1`, `ANA-01`, `ANA-02`).
#[derive(Debug, Clone, Default)]
pub(crate) struct RunHealthInput<'a> {
    /// Scheduler state string (e.g. `"COMPLETED"`, `"FAILED"`, `"RUNNING"`).
    pub(crate) scheduler_state: &'a str,
    /// Whether the job reached a terminal state.
    pub(crate) terminal: bool,
    /// Whether the scheduler or supervisor marked the run failed.
    pub(crate) failed: bool,
    /// Optional concise failure detail (e.g. `"client exit 1"`).
    pub(crate) failure_detail: Option<String>,
    /// Whether metrics sampling was configured/enabled for this run.
    pub(crate) metrics_enabled: bool,
    /// Whether the job is CPU-only (no GPUs requested and none on host).
    #[allow(dead_code)]
    pub(crate) cpu_only_job: bool,
    /// Floored telemetry uptime percentage (`0.0..=100.0`), or `None` when unmeasured.
    pub(crate) telemetry_uptime_pct: Option<f64>,
    /// Allocation evidence class from `RunTelemetrySummary` / `totals_evidence`.
    pub(crate) allocation_evidence: Option<AllocationEvidence>,
    /// Unobserved seconds in the run (if known).
    pub(crate) unobserved_seconds: Option<f64>,
    /// Optional major wasted-GPU / unused-GPU diagnostic summary (e.g. `"GPU never used"`,
    /// `"GPU mostly idle"`). Wave 2.2 wires this directly from `patterns.rs`.
    pub(crate) major_gpu_waste_reason: Option<String>,
    /// Explicit flag for major wasted-GPU findings when no custom label is passed.
    pub(crate) has_major_waste_finding: bool,
}

/// Unified health verdict shared by HTML, receipt, badge, SVG, and TUI (`VIS-1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct RunHealth {
    /// Semantic tone (`Progressing`, `Healthy`, `Warning`, `Failed`).
    pub(crate) tone: RunHealthTone,
    /// Canonical UTF-8 verdict glyph: `"✓"`, `"▲"`, `"✗"`, or `"◐"`.
    pub(crate) glyph: &'static str,
    /// ASCII fallback glyph: `"+"`, `"!"`, `"x"`, or `"o"`.
    pub(crate) ascii_glyph: &'static str,
    /// Concise verdict label (e.g. `"COMPLETED"`, `"FAILED · client exit 1"`,
    /// `"COMPLETED · not measured"`, `"COMPLETED · partly measured (71%)"`,
    /// `"COMPLETED · GPU never used"`).
    pub(crate) short_reason: String,
    /// Whether a prominent amber warning banner should be rendered (true ONLY
    /// for `Warning` states; `Complete` runs with a small unobserved tail never
    /// get an amber banner, `VIS-1` / `ANA-02`).
    pub(crate) show_warning_banner: bool,
    /// Plain-language evidence summary matching `allocation_evidence` (`ANA-02`, `ANA-03`).
    pub(crate) evidence_label: String,
}

/// Derives the single shared [`RunHealth`] verdict from terminal state,
/// telemetry coverage/evidence, and major GPU waste diagnostics (`VIS-1`,
/// `ANA-01`, `ANA-02`).
#[must_use]
pub(crate) fn derive_run_health(input: &RunHealthInput<'_>) -> RunHealth {
    let parsed_state = JobState::parse(input.scheduler_state);
    let state_token = input
        .scheduler_state
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .trim_end_matches('+')
        .to_ascii_uppercase();
    let is_terminal = input.terminal || parsed_state.is_terminal();
    let is_failed = input.failed || (parsed_state.is_terminal() && !parsed_state.is_success());

    let format_pct = |pct: f64| -> String {
        if (pct - pct.round()).abs() < 0.05 {
            format!("{pct:.0}%")
        } else {
            format!("{pct:.1}%")
        }
    };

    let evidence_label = match (
        input.allocation_evidence,
        input.telemetry_uptime_pct,
        input.unobserved_seconds,
    ) {
        (Some(AllocationEvidence::PartialNodeScope), Some(pct), _) => {
            format!("partial node coverage ({} measured)", format_pct(pct))
        }
        (Some(AllocationEvidence::PartialNodeScope), None, _) => {
            "partial node coverage".to_string()
        }
        (Some(AllocationEvidence::LowerBound), Some(pct), _) if pct <= 0.0 => {
            "no telemetry recorded for this run".to_string()
        }
        (Some(AllocationEvidence::LowerBound), Some(pct), _) => {
            format!(
                "measured {} of the run · totals are lower bounds",
                format_pct(pct)
            )
        }
        (Some(AllocationEvidence::LowerBound), None, _) => "totals are lower bounds".to_string(),
        (Some(AllocationEvidence::Complete), Some(pct), Some(unobs)) if unobs >= 1.0 => {
            format!(
                "measured {} of the run (last {} not measured)",
                format_pct(pct),
                format_duration_human(unobs.round() as u64)
            )
        }
        (Some(AllocationEvidence::Complete), _, _) => "complete (no gaps)".to_string(),
        (None, Some(pct), _) if pct <= 0.0 => "no telemetry recorded for this run".to_string(),
        (None, Some(pct), _) => format!("measured {} of the run", format_pct(pct)),
        (None, None, _) if input.metrics_enabled => {
            "no telemetry recorded for this run".to_string()
        }
        (None, None, _) => "metrics were off for this run".to_string(),
    };

    if is_failed {
        let label = if state_token.is_empty() {
            "FAILED".to_string()
        } else {
            state_token
        };
        let short_reason = match input
            .failure_detail
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(detail) => format!("{label} · {detail}"),
            None => label,
        };
        return RunHealth {
            tone: RunHealthTone::Failed,
            glyph: "✗",
            ascii_glyph: "x",
            short_reason,
            show_warning_banner: false,
            evidence_label,
        };
    }

    if !is_terminal {
        let label = if state_token.is_empty() {
            "RUNNING".to_string()
        } else {
            state_token
        };
        return RunHealth {
            tone: RunHealthTone::Progressing,
            glyph: "◐",
            ascii_glyph: "o",
            short_reason: label,
            show_warning_banner: false,
            evidence_label,
        };
    }

    if input.has_major_waste_finding || input.major_gpu_waste_reason.is_some() {
        let waste_label = input
            .major_gpu_waste_reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("GPU unused");
        return RunHealth {
            tone: RunHealthTone::Warning,
            glyph: "▲",
            ascii_glyph: "!",
            short_reason: format!("COMPLETED · {waste_label}"),
            show_warning_banner: true,
            evidence_label,
        };
    }

    let unmeasured = input.telemetry_uptime_pct.is_some_and(|pct| pct <= 0.0)
        || (input.metrics_enabled && input.telemetry_uptime_pct.is_none());
    if unmeasured {
        return RunHealth {
            tone: RunHealthTone::Warning,
            glyph: "▲",
            ascii_glyph: "!",
            short_reason: "COMPLETED · not measured".to_string(),
            show_warning_banner: true,
            evidence_label,
        };
    }

    let partial_scope = input.allocation_evidence == Some(AllocationEvidence::PartialNodeScope);
    let low_uptime = input.telemetry_uptime_pct.is_some_and(|pct| pct < 95.0);
    if partial_scope || low_uptime {
        let short_reason = match input.telemetry_uptime_pct {
            Some(pct) => format!("COMPLETED · partly measured ({})", format_pct(pct)),
            None => "COMPLETED · partly measured".to_string(),
        };
        return RunHealth {
            tone: RunHealthTone::Warning,
            glyph: "▲",
            ascii_glyph: "!",
            short_reason,
            show_warning_banner: true,
            evidence_label,
        };
    }

    RunHealth {
        tone: RunHealthTone::Healthy,
        glyph: "✓",
        ascii_glyph: "+",
        short_reason: "COMPLETED".to_string(),
        show_warning_banner: false,
        evidence_label,
    }
}

/// Qualitative sampling-adequacy tier (`ANA-03`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SamplingAdequacyTier {
    /// Sampling cadence is dense relative to run duration and load swings.
    Good,
    /// Sampling is too coarse for a short or bursty run; short bursts can be
    /// missed and integrated energy/idle totals may drift substantially.
    Coarse,
    /// No telemetry samples were recorded.
    Insufficient,
}

/// Assessment of whether the sampling interval resolved the run's dynamics (`ANA-03`).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct SamplingAdequacy {
    pub(crate) tier: SamplingAdequacyTier,
    pub(crate) sample_count: usize,
    pub(crate) interval_seconds: u64,
    pub(crate) wall_seconds: Option<u64>,
    pub(crate) interval_to_wall_ratio: Option<f64>,
    pub(crate) too_few_samples: bool,
    pub(crate) rapid_burst_aliasing: bool,
    pub(crate) rapid_swing_reversals: usize,
    pub(crate) reversal_rate: f64,
    pub(crate) warning: Option<String>,
    /// Honest totals label: `"complete (no gaps)"` (never `"exact"`),
    /// `"lower bounds"`, or `"partial node coverage"`.
    pub(crate) totals_quality_label: &'static str,
}

/// Evaluates whether the sampler cadence was fine enough to resolve a run's
/// bursts and duration (`ANA-03`), and returns honest non-"exact" totals wording.
#[must_use]
pub(crate) fn assess_sampling_adequacy(
    ticks: &[AlignedTick],
    sampling: &SamplingSummary,
    wall_seconds: Option<u64>,
    allocation_evidence: Option<AllocationEvidence>,
) -> SamplingAdequacy {
    let totals_quality_label = match allocation_evidence {
        Some(AllocationEvidence::PartialNodeScope) => "partial node coverage",
        Some(AllocationEvidence::LowerBound) => "lower bounds",
        Some(AllocationEvidence::Complete) | None => "complete (no gaps)",
    };

    let sample_count = sampling.sample_count;
    let interval_seconds = sampling.nominal_dt_s.max(1);
    let interval_to_wall_ratio = wall_seconds
        .filter(|&w| w > 0)
        .map(|w| round4(interval_seconds as f64 / w as f64));

    if sample_count == 0 {
        return SamplingAdequacy {
            tier: SamplingAdequacyTier::Insufficient,
            sample_count: 0,
            interval_seconds,
            wall_seconds,
            interval_to_wall_ratio,
            too_few_samples: true,
            rapid_burst_aliasing: false,
            rapid_swing_reversals: 0,
            reversal_rate: 0.0,
            warning: Some("No telemetry samples were recorded for this run.".to_string()),
            totals_quality_label,
        };
    }

    // Count sharp direction reversals (>= 20 pp up-then-down or down-then-up)
    // across consecutive primary utilization readings.
    let gpu_series: Vec<f64> = ticks.iter().filter_map(|t| t.gpu_util_mean_pct).collect();
    let series: Vec<f64> = if !gpu_series.is_empty() {
        gpu_series
    } else {
        ticks.iter().filter_map(|t| t.cpu_util_mean_pct).collect()
    };
    let deltas: Vec<f64> = series.windows(2).map(|pair| pair[1] - pair[0]).collect();
    let mut rapid_swing_reversals = 0usize;
    let mut transition_pairs = 0usize;
    for pair in deltas.windows(2) {
        transition_pairs += 1;
        if pair[0].abs() >= 20.0 && pair[1].abs() >= 20.0 && pair[0] * pair[1] < 0.0 {
            rapid_swing_reversals += 1;
        }
    }
    let reversal_rate = if transition_pairs > 0 {
        round4(rapid_swing_reversals as f64 / transition_pairs as f64)
    } else {
        0.0
    };

    let too_few_samples = is_undersampled_for_energy(sample_count, interval_seconds, wall_seconds);
    let rapid_burst_aliasing =
        rapid_swing_reversals >= 6 && reversal_rate >= 0.35 && interval_seconds > 1;

    let (tier, warning) = if too_few_samples {
        let suggested_interval = if interval_seconds > 5 { "5s" } else { "1s" };
        let wall_phrase = wall_seconds
            .filter(|&w| w > 0)
            .map(|w| format!(" for a {} job", format_duration_human(w)))
            .unwrap_or_default();
        (
            SamplingAdequacyTier::Coarse,
            Some(format!(
                "Only {sample_count} sample{} (every {interval_seconds}s){wall_phrase}: short bursts can be missed and energy or idle totals may be off by tens of percent. Use metrics.interval: {suggested_interval} for short jobs.",
                if sample_count == 1 { "" } else { "s" }
            )),
        )
    } else if rapid_burst_aliasing {
        (
            SamplingAdequacyTier::Coarse,
            Some(format!(
                "Utilization swung sharply ({rapid_swing_reversals} reversals across {sample_count} samples every {interval_seconds}s): short bursts may alias against the sampling interval. Use metrics.interval: 1s for bursty runs."
            )),
        )
    } else {
        (SamplingAdequacyTier::Good, None)
    };

    SamplingAdequacy {
        tier,
        sample_count,
        interval_seconds,
        wall_seconds,
        interval_to_wall_ratio,
        too_few_samples,
        rapid_burst_aliasing,
        rapid_swing_reversals,
        reversal_rate,
        warning,
        totals_quality_label,
    }
}

/// Distinguishes node-wide `/proc/stat` CPU utilization from job-level Slurm
/// step CPU utilization (`ANA-10`).
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub(crate) struct CpuUtilizationBreakdown {
    /// Mean node-wide `/proc/stat` CPU utilization across all host cores (%).
    pub(crate) node_cpu_util_pct: Option<f64>,
    /// Total observed host core count across nodes (from `cpu.jsonl`).
    pub(crate) node_core_count: Option<u64>,
    /// Explicit label for the node-wide CPU figure (`"node CPU (all N cores)"`
    /// when `node_core_count` is known, else `"node CPU"`).
    pub(crate) node_cpu_label: String,
    /// Job-level CPU utilization (% of requested cores), from Slurm step `ave_cpu`.
    pub(crate) job_cpu_util_pct: Option<f64>,
    /// Average busy cores consumed by the job's Slurm steps (`total_cpu_s / elapsed_s`).
    pub(crate) job_busy_cores: Option<f64>,
    /// Requested CPU cores for the job (from `AllocTRES` or config snapshot).
    pub(crate) requested_cpus: Option<u64>,
    /// Total step CPU seconds accumulated across steps.
    pub(crate) total_step_cpu_seconds: Option<f64>,
}

/// Formats the honest label for node-wide `/proc/stat` CPU (`ANA-10`).
#[must_use]
pub(crate) fn node_cpu_label(core_count: Option<u64>) -> String {
    match core_count {
        Some(1) => "node CPU (all 1 core)".to_string(),
        Some(n) if n > 1 => format!("node CPU (all {n} cores)"),
        _ => "node CPU".to_string(),
    }
}

/// Derives both node-wide and job-level CPU utilization figures (`ANA-10`).
#[must_use]
pub(crate) fn derive_cpu_breakdown(
    node_cpu_util_pct: Option<f64>,
    node_core_count: Option<u64>,
    total_step_cpu_seconds: Option<f64>,
    elapsed_seconds: Option<u64>,
    requested_cpus: Option<u64>,
) -> CpuUtilizationBreakdown {
    let job_busy_cores = match (total_step_cpu_seconds, elapsed_seconds) {
        (Some(cpu_s), Some(elapsed)) if elapsed > 0 => Some(round2(cpu_s / elapsed as f64)),
        _ => None,
    };
    let job_cpu_util_pct = match (total_step_cpu_seconds, elapsed_seconds, requested_cpus) {
        (Some(cpu_s), Some(elapsed), Some(req)) if elapsed > 0 && req > 0 => {
            Some(round2((cpu_s / elapsed as f64 / req as f64) * 100.0))
        }
        _ => None,
    };
    CpuUtilizationBreakdown {
        node_cpu_util_pct,
        node_core_count,
        node_cpu_label: node_cpu_label(node_core_count),
        job_cpu_util_pct,
        job_busy_cores,
        requested_cpus,
        total_step_cpu_seconds: total_step_cpu_seconds.map(round2),
    }
}

/// Returns `true` when the job did not request GPUs (per its config snapshot),
/// host facts list no GPUs, and no GPU telemetry rows were recorded (`ANA-21`).
#[must_use]
pub(crate) fn is_cpu_only_job(
    record: &SubmissionRecord,
    host_facts: Option<&HostFacts>,
    gpu_rows: &[GpuDeviceSampleRow],
) -> bool {
    if !gpu_rows.is_empty() {
        return false;
    }
    let requested_gpu = record
        .config_snapshot_yaml
        .as_deref()
        .and_then(crate::spec::EffectiveComposeConfig::snapshot_requests_gpu);
    let host_has_gpus = host_facts.is_some_and(|facts| !facts.gpus.is_empty());
    requested_gpu == Some(false) && !host_has_gpus
}

/// Observed vs uncovered seconds and uptime percentage computed by the single
/// shared telemetry coverage integrator (`ARCH-01`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct TelemetryUptime {
    pub(crate) observed_seconds: f64,
    pub(crate) uncovered_seconds: f64,
    /// Unrounded percentage `0.0..=100.0` (`observed / (observed + uncovered) * 100`).
    pub(crate) raw_pct: f64,
    /// Floored 1-decimal percentage (capped at `99.9` whenever `uncovered_seconds > 0`).
    pub(crate) floored_pct: f64,
}

/// Single shared telemetry uptime derivation across `stats`, `report`,
/// `jobs list`, and `watch` (`ARCH-01`, `ARCH-06`).
///
/// - When `coverage_events` exist (filtered/clipped to `window` if supplied),
///   integrates per-tick node coverage with [`coverage_event_credited_seconds`].
/// - Otherwise integrates distinct primary sample timestamps with the same
///   [`coverage_event_credited_seconds`] 2×-interval stall rule (eliminating
///   the legacy 1.5× jump heuristic).
/// - When `wall_seconds` is `Some(wall)`, matches `job::telemetry_summary`
///   closed-span accounting verbatim (trailing/leading time beyond sample pairs
///   is uncovered).
/// - When `wall_seconds` is `None` (rolling tail without a closed run end),
///   credits the final tick for one capped nominal interval.
#[must_use]
pub(crate) fn compute_telemetry_uptime(
    gpu_rows: &[GpuDeviceSampleRow],
    cpu_rows: &[CpuSampleRow],
    coverage_events: &[CoverageEvent],
    sampler_interval_seconds: Option<u64>,
    window: Option<(u64, u64)>,
    wall_seconds: Option<u64>,
    include_cpu_fallback: bool,
) -> Option<TelemetryUptime> {
    let in_window = |ts: u64| window.is_none_or(|(lo, hi)| ts >= lo && ts <= hi);

    // 1. Coverage events path.
    let window_events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|ev| in_window(ev.ts))
        .collect();
    if !window_events.is_empty() {
        let mut by_collector: BTreeMap<&str, Vec<&CoverageEvent>> = BTreeMap::new();
        for ev in window_events {
            by_collector
                .entry(ev.collector.as_str())
                .or_default()
                .push(ev);
        }
        let any_observed = by_collector
            .values()
            .any(|evts| evts.iter().any(|e| e.observed_nodes > 0));
        if any_observed {
            by_collector.retain(|_, evts| evts.iter().any(|e| e.observed_nodes > 0));
        }
        let chosen = by_collector
            .get(MetricsCollector::Gpu.as_str())
            .or_else(|| by_collector.values().next())
            .cloned()
            .unwrap_or_default();

        // Merge duplicate timestamps conservatively (minimum observed fraction).
        let mut by_ts: BTreeMap<u64, f64> = BTreeMap::new();
        for ev in chosen {
            let frac = coverage_event_observed_fraction(ev);
            by_ts
                .entry(ev.ts)
                .and_modify(|existing| *existing = existing.min(frac))
                .or_insert(frac);
        }
        let ticks: Vec<(u64, f64)> = by_ts.into_iter().collect();
        if ticks.is_empty() {
            return None;
        }
        if ticks.len() == 1 {
            let frac = ticks[0].1;
            let dt = wall_seconds
                .or(sampler_interval_seconds)
                .unwrap_or(1)
                .max(1) as f64;
            let observed = dt * frac;
            let uncovered = dt * (1.0 - frac);
            let raw_pct = (frac * 100.0).clamp(0.0, 100.0);
            return Some(TelemetryUptime {
                observed_seconds: observed,
                uncovered_seconds: uncovered,
                raw_pct,
                floored_pct: format_uptime_pct_floor(raw_pct, uncovered),
            });
        }
        let mut credited_stretches = Vec::with_capacity(ticks.len().saturating_sub(1));
        let mut observed = 0.0_f64;
        let mut uncovered = 0.0_f64;
        for pair in ticks.windows(2) {
            let (start, start_frac) = pair[0];
            let (end, _) = pair[1];
            let stretch = end.saturating_sub(start);
            if stretch == 0 {
                continue;
            }
            let credited = coverage_event_credited_seconds(stretch, sampler_interval_seconds);
            credited_stretches.push(credited);
            let credited_f = credited as f64;
            observed += credited_f * start_frac;
            uncovered += credited_f * (1.0 - start_frac) + (stretch - credited) as f64;
        }
        if let Some(wall) = wall_seconds {
            let wall_f = wall as f64;
            let accounted = observed + uncovered;
            if wall_f > accounted {
                uncovered += wall_f - accounted;
            }
        } else if !credited_stretches.is_empty() {
            credited_stretches.sort_unstable();
            let median_credited = credited_stretches[credited_stretches.len() / 2];
            let tail_dt = sampler_interval_seconds
                .map_or(median_credited, |iv| median_credited.min(iv))
                .max(1) as f64;
            let last_frac = ticks.last().map_or(0.0, |&(_, f)| f);
            observed += tail_dt * last_frac;
            uncovered += tail_dt * (1.0 - last_frac);
        }
        let total = observed + uncovered;
        if total <= 0.0 {
            return None;
        }
        let raw_pct = (observed / total * 100.0).clamp(0.0, 100.0);
        return Some(TelemetryUptime {
            observed_seconds: observed,
            uncovered_seconds: uncovered,
            raw_pct,
            floored_pct: format_uptime_pct_floor(raw_pct, uncovered),
        });
    }

    // 2. Sample-timestamp fallback (legacy runs without `coverage.jsonl`).
    let mut gpu_stamps: BTreeMap<u64, bool> = BTreeMap::new();
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at).filter(|&ts| in_window(ts)) else {
            continue;
        };
        let has_util = row.utilization_gpu_reading().non_negative().is_some();
        gpu_stamps
            .entry(ts)
            .and_modify(|seen| *seen |= has_util)
            .or_insert(has_util);
    }
    let stamps: Vec<(u64, bool)> = if !gpu_stamps.is_empty() {
        gpu_stamps.into_iter().collect()
    } else if include_cpu_fallback {
        let mut cpu_stamps: BTreeMap<u64, bool> = BTreeMap::new();
        for row in cpu_rows {
            let Some(ts) = row
                .sampled_at
                .as_deref()
                .and_then(parse_rfc3339_utc_unix)
                .filter(|&ts| in_window(ts))
            else {
                continue;
            };
            let has_util = row.cpu_util_pct.is_some_and(f64::is_finite);
            cpu_stamps
                .entry(ts)
                .and_modify(|seen| *seen |= has_util)
                .or_insert(has_util);
        }
        cpu_stamps.into_iter().collect()
    } else {
        return None;
    };
    if stamps.is_empty() {
        return None;
    }

    let nominal = sampler_interval_seconds
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    if stamps.len() == 1 {
        let ok = stamps[0].1;
        let dt = wall_seconds.unwrap_or(nominal).max(1) as f64;
        let observed = if ok { dt } else { 0.0 };
        let uncovered = if ok { 0.0 } else { dt };
        let raw_pct = if ok { 100.0 } else { 0.0 };
        return Some(TelemetryUptime {
            observed_seconds: observed,
            uncovered_seconds: uncovered,
            raw_pct,
            floored_pct: format_uptime_pct_floor(raw_pct, uncovered),
        });
    }

    let mut observed = 0.0_f64;
    let mut uncovered = 0.0_f64;
    for pair in stamps.windows(2) {
        let (start, start_ok) = pair[0];
        let (end, _) = pair[1];
        let stretch = end.saturating_sub(start);
        if stretch == 0 {
            continue;
        }
        let credited = coverage_event_credited_seconds(stretch, sampler_interval_seconds);
        let credited_f = credited as f64;
        if start_ok {
            observed += credited_f;
        } else {
            uncovered += credited_f;
        }
        uncovered += (stretch - credited) as f64;
    }
    if let Some(wall) = wall_seconds {
        let wall_f = wall as f64;
        let accounted = observed + uncovered;
        if wall_f > accounted {
            uncovered += wall_f - accounted;
        }
    } else {
        let tail_dt = nominal as f64;
        if stamps.last().is_some_and(|&(_, ok)| ok) {
            observed += tail_dt;
        } else {
            uncovered += tail_dt;
        }
    }
    let total = observed + uncovered;
    if total <= 0.0 {
        return None;
    }
    let raw_pct = (observed / total * 100.0).clamp(0.0, 100.0);
    Some(TelemetryUptime {
        observed_seconds: observed,
        uncovered_seconds: uncovered,
        raw_pct,
        floored_pct: format_uptime_pct_floor(raw_pct, uncovered),
    })
}

/// Inputs for building an [`InventoryTelemetryBrief`] via [`telemetry_brief`] (`ARCH-06`).
pub(crate) struct TelemetryBriefInputs<'a> {
    /// Expected nodes in the allocation.
    pub(crate) expected_nodes: usize,
    /// Sampler interval from `meta.json`.
    pub(crate) interval_seconds: Option<u64>,
    /// Optional explicit `[start_unix, end_unix]` analysis window; when `None`,
    /// defaults to the rolling `STATUS_GPU_HISTORY_LEN` slots ending at the
    /// newest sample.
    pub(crate) window: Option<(u64, u64)>,
    /// Optional known run wall duration (seconds) for closed-run parity with
    /// `stats` and `report`.
    pub(crate) known_wall_seconds: Option<u64>,
    /// `Some` for a running job: pattern findings are derived for it.
    pub(crate) patterns: Option<PatternBriefInputs<'a>>,
}

/// Job facts that pattern findings in [`telemetry_brief`] depend on.
pub(crate) struct PatternBriefInputs<'a> {
    /// Attention summary already states a coverage problem, so drop duplicate
    /// `telemetry_gaps` findings.
    pub(crate) coverage_already_reported: bool,
    /// Yields declared GPU-idle phase intervals up to `newest_tick_unix`.
    pub(crate) declared_idle_gpu: &'a dyn Fn(u64) -> Vec<PhaseInterval>,
}

/// Builds an [`InventoryTelemetryBrief`] from bounded metrics-file tails using
/// the single shared protocol parser (`sampler_protocol`), coverage integrator
/// ([`compute_telemetry_uptime`]), and telemetry derivation
/// ([`derive_run_telemetry`]) (`ARCH-01`, `ARCH-06`).
#[must_use]
pub(crate) fn telemetry_brief(
    gpu: &MetricsTail,
    cpu: &MetricsTail,
    coverage: &MetricsTail,
    inputs: &TelemetryBriefInputs<'_>,
) -> Option<InventoryTelemetryBrief> {
    let gpu_parsed: Vec<(u64, GpuDeviceSampleRow)> = gpu
        .lines
        .iter()
        .filter_map(|line| GpuDeviceSampleRow::from_json_line(line))
        .filter_map(|row| Some((parse_scheduler_timestamp(&row.sampled_at)?, row)))
        .collect();
    let cpu_parsed: Vec<(u64, CpuSampleRow)> = cpu
        .lines
        .iter()
        .filter_map(|line| CpuSampleRow::from_json_line(line))
        .filter_map(|row| {
            let ts = row
                .sampled_at
                .as_deref()
                .and_then(parse_scheduler_timestamp)?;
            Some((ts, row))
        })
        .collect();

    let latest_gpu_unix = gpu_parsed.iter().map(|(ts, _)| *ts).max();
    let latest_cpu_unix = cpu_parsed.iter().map(|(ts, _)| *ts).max();
    let end_unix = inputs
        .window
        .map(|(_, hi)| hi)
        .or_else(|| latest_gpu_unix.max(latest_cpu_unix))?;

    let observed_spacing = |stamps_iter: Vec<u64>| -> Option<u64> {
        let stamps: BTreeSet<u64> = stamps_iter.into_iter().collect();
        let stamps: Vec<u64> = stamps.into_iter().collect();
        let mut deltas: Vec<u64> = stamps.windows(2).map(|pair| pair[1] - pair[0]).collect();
        deltas.sort_unstable();
        deltas.get(deltas.len().saturating_sub(1) / 2).copied()
    };
    let interval = inputs
        .interval_seconds
        .or_else(|| {
            if !gpu_parsed.is_empty() {
                observed_spacing(gpu_parsed.iter().map(|(ts, _)| *ts).collect())
            } else {
                observed_spacing(cpu_parsed.iter().map(|(ts, _)| *ts).collect())
            }
        })
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    let slot_seconds = history_slot_seconds(interval);
    let window_seconds = slot_seconds * STATUS_GPU_HISTORY_LEN as u64;
    let (window_start_exclusive, explicit_window) = match inputs.window {
        Some((lo, hi)) => (lo.saturating_sub(1), Some((lo, hi))),
        None => (end_unix.saturating_sub(window_seconds), None),
    };
    let in_window = |ts: u64| match explicit_window {
        Some((lo, hi)) => ts >= lo && ts <= hi,
        None => ts > window_start_exclusive && ts <= end_unix,
    };

    let mut latest_gpu_rows = Vec::new();
    let mut window_gpu_rows = Vec::new();
    let mut oldest_gpu_unix: Option<u64> = None;
    let mut gpu_rows_before_window = false;
    for (ts, row) in gpu_parsed {
        if Some(ts) == latest_gpu_unix {
            latest_gpu_rows.push(row.clone());
        }
        if in_window(ts) {
            oldest_gpu_unix = Some(oldest_gpu_unix.map_or(ts, |m| m.min(ts)));
            window_gpu_rows.push(row);
        } else if ts <= window_start_exclusive {
            gpu_rows_before_window = true;
        }
    }

    let mut latest_cpu_rows = Vec::new();
    let mut window_cpu_rows = Vec::new();
    let mut oldest_cpu_unix: Option<u64> = None;
    for (ts, row) in cpu_parsed {
        if Some(ts) == latest_cpu_unix {
            latest_cpu_rows.push(row.clone());
        }
        if in_window(ts) {
            oldest_cpu_unix = Some(oldest_cpu_unix.map_or(ts, |m| m.min(ts)));
            window_cpu_rows.push(row);
        }
    }

    let latest_gpu_tick = (!latest_gpu_rows.is_empty())
        .then(|| GpuDeviceSampleRow::aggregate_fleet_tick(&latest_gpu_rows, &[]));
    let latest_cpu_tick = (!latest_cpu_rows.is_empty())
        .then(|| GpuDeviceSampleRow::aggregate_fleet_tick(&[], &latest_cpu_rows));
    let observed_nodes = latest_gpu_tick
        .as_ref()
        .map(|tick| tick.observed_node_count())
        .filter(|count| *count > 0)
        .or_else(|| {
            latest_cpu_tick
                .as_ref()
                .map(|tick| tick.observed_node_count())
        })
        .unwrap_or(0);

    // Parse coverage events cleanly through the typed CoverageEvent struct.
    let all_coverage_events: Vec<CoverageEvent> = coverage
        .lines
        .iter()
        .filter_map(|line| serde_json::from_str::<CoverageEvent>(line.trim()).ok())
        .collect();
    let coverage_window = match explicit_window {
        Some(win) => Some(win),
        None => all_coverage_events
            .iter()
            .map(|ev| ev.ts)
            .max()
            .map(|newest| {
                (
                    newest.saturating_sub(window_seconds).saturating_add(1),
                    newest,
                )
            }),
    };
    let telemetry_uptime = compute_telemetry_uptime(
        &window_gpu_rows,
        &window_cpu_rows,
        &all_coverage_events,
        inputs.interval_seconds,
        coverage_window,
        inputs.known_wall_seconds,
        false,
    );
    let telemetry_uptime_pct = telemetry_uptime.map(|uptime| {
        if inputs.known_wall_seconds.is_some() {
            uptime.floored_pct
        } else {
            uptime.raw_pct
        }
    });

    let window_first_unix = [oldest_gpu_unix, oldest_cpu_unix]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(end_unix);
    let window_coverage_events: Vec<CoverageEvent> = all_coverage_events
        .into_iter()
        .filter(|ev| in_window(ev.ts))
        .collect();
    let declared_idle_gpu_windows: Vec<(f64, f64)> = match &inputs.patterns {
        Some(patterns) if oldest_gpu_unix.is_some() => (patterns.declared_idle_gpu)(end_unix)
            .iter()
            .filter(|interval| interval.end_unix >= window_first_unix)
            .map(|interval| interval.rel_window(window_first_unix))
            .collect(),
        _ => Vec::new(),
    };
    let telemetry = derive_run_telemetry(&RunTelemetryInput {
        gpu_rows: &window_gpu_rows,
        cpu_rows: &window_cpu_rows,
        coverage_events: &window_coverage_events,
        t0_unix: window_first_unix,
        t_end_unix: end_unix,
        interval_seconds: interval,
        sampler_interval_seconds: inputs.interval_seconds,
        coverage_ratio: None,
        declared_idle_gpu_windows: &declared_idle_gpu_windows,
    });

    let read_was_cut = [gpu, cpu]
        .iter()
        .any(|tail| !tail.reaches_file_start && !tail.lines.is_empty());
    let slots = if read_was_cut {
        STATUS_GPU_HISTORY_LEN
    } else {
        (((end_unix - window_first_unix) / slot_seconds) as usize + 1).min(STATUS_GPU_HISTORY_LEN)
    };
    let gpu_util_history = if oldest_gpu_unix.is_some() {
        brief_slot_history(&telemetry.ticks, end_unix, slot_seconds, slots, |tick| {
            tick.gpu_util_mean_pct
        })
    } else {
        Vec::new()
    };
    let cpu_util_history = if oldest_cpu_unix.is_some() {
        brief_slot_history(&telemetry.ticks, end_unix, slot_seconds, slots, |tick| {
            tick.cpu_util_mean_pct
        })
    } else {
        Vec::new()
    };
    let has_history = !gpu_util_history.is_empty() || !cpu_util_history.is_empty();

    let (pattern_findings, pattern_window_seconds) = match &inputs.patterns {
        Some(patterns) => {
            let reaches_run_start = gpu.reaches_file_start && !gpu_rows_before_window;
            let findings = telemetry
                .findings
                .iter()
                .filter(|finding| reaches_run_start || !finding.needs_run_start())
                .filter(|finding| {
                    !(patterns.coverage_already_reported && finding.id == "telemetry_gaps")
                })
                .take(STATUS_PATTERN_FINDINGS_MAX)
                .map(pattern_finding_to_brief)
                .collect();
            (findings, Some(end_unix - window_first_unix + interval))
        }
        None => (Vec::new(), None),
    };

    let cpu_util_pct = latest_cpu_tick
        .as_ref()
        .and_then(|tick| tick.cpu_util_mean_pct());
    let cpu_sampled_at_unix = cpu_util_pct.and(latest_cpu_unix);

    Some(InventoryTelemetryBrief {
        gpu_util_pct: latest_gpu_tick
            .as_ref()
            .and_then(|tick| tick.gpu_util_mean_pct()),
        vram_used_mib: latest_gpu_tick
            .as_ref()
            .and_then(|tick| tick.vram_used_mib)
            .map(|mib| mib.round() as u64),
        vram_total_mib: latest_gpu_tick
            .as_ref()
            .and_then(|tick| tick.vram_total_mib)
            .map(|mib| mib.round() as u64),
        power_w: latest_gpu_tick.as_ref().and_then(|tick| tick.power_draw_w),
        power_limit_w: latest_gpu_tick.as_ref().and_then(|tick| tick.power_limit_w),
        cpu_util_pct,
        gpu_util_history,
        observed_nodes,
        expected_nodes: inputs.expected_nodes.max(1),
        telemetry_uptime_pct,
        gpu_count: u32::try_from(physical_gpu_count(&latest_gpu_rows))
            .ok()
            .filter(|count| *count > 0),
        history_interval_seconds: has_history.then_some(slot_seconds),
        history_end_unix: has_history.then_some(end_unix),
        cpu_util_history,
        pattern_findings,
        pattern_window_seconds,
        gpu_sampled_at_unix: latest_gpu_unix,
        cpu_sampled_at_unix,
    })
}

fn brief_slot_history(
    ticks: &[AlignedTick],
    end_unix: u64,
    slot_seconds: u64,
    slots: usize,
    value: impl Fn(&AlignedTick) -> Option<f64>,
) -> Vec<Option<u8>> {
    let mut sums = vec![(0.0_f64, 0_u32); slots];
    for tick in ticks.iter().filter(|tick| tick.ts_unix <= end_unix) {
        let Some(reading) = value(tick).filter(|reading| reading.is_finite()) else {
            continue;
        };
        let slots_back = ((end_unix - tick.ts_unix) / slot_seconds.max(1)) as usize;
        if slots_back < slots {
            let slot = &mut sums[slots - 1 - slots_back];
            slot.0 += reading;
            slot.1 += 1;
        }
    }
    sums.into_iter()
        .map(|(sum, count)| {
            (count > 0).then(|| (sum / f64::from(count)).round().clamp(0.0, 100.0) as u8)
        })
        .collect()
}

fn pattern_finding_to_brief(finding: &PatternFinding) -> InventoryPatternFindingBrief {
    InventoryPatternFindingBrief {
        id: finding.id.clone(),
        severity: serde_json::to_value(finding.severity)
            .ok()
            .and_then(|severity| severity.as_str().map(str::to_string))
            .unwrap_or_default(),
        title: finding.title.clone(),
        short_summary: finding.short_summary.clone(),
        summary: finding.summary.clone(),
    }
}

/// Everything derived from the raw telemetry of one run.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RunTelemetry {
    /// Contiguous coverage windows of the primary collector, sorted by start.
    pub(crate) coverage_windows: Vec<CoverageWindow>,
    /// Contiguous coverage windows of the `cpu` collector, sorted by start;
    /// empty when it recorded no coverage event.
    pub(crate) cpu_coverage_windows: Vec<CoverageWindow>,
    /// Time-aligned fleet series with explicit gap markers.
    pub(crate) ticks: Vec<AlignedTick>,
    /// True when `ticks` holds buckets instead of one entry per sample.
    pub(crate) prebucketed: bool,
    /// Distinct sample timestamps before any pre-bucketing.
    pub(crate) raw_tick_count: usize,
    /// Distributions from the original observations, before display reduction.
    pub(crate) percentiles: MetricPercentiles,
    /// Fleet capacity per sample timestamp (unix seconds).
    pub(crate) fleet_capacity: BTreeMap<u64, FleetCapacity>,
    /// How densely the sampler observed the run.
    pub(crate) sampling: SamplingSummary,
    /// Observed utilization per device, in listing order
    /// ([`device_listing_order`]).
    pub(crate) device_series: Vec<DeviceSeries>,
    /// The MIG-enabled boards of the run, sorted by node, then device.
    pub(crate) mig_boards: Vec<MigBoard>,
    /// Tick spacing the pattern detectors ran with: the sampler interval, or
    /// the median bucket spacing of a pre-bucketed run.
    pub(crate) pattern_interval_seconds: u64,
    /// Telemetry pattern findings, most severe first.
    pub(crate) findings: Vec<PatternFinding>,
    /// Mean and p95 utilization of every device over the active window of
    /// the run: the per-device numbers the uneven-GPU-utilization finding
    /// quotes, see [`device_active_means`].
    pub(crate) device_active_means: Vec<DeviceActiveMean>,
}

/// The tracked telemetry of one job as loaded from disk, with everything
/// derived from it.
#[derive(Debug)]
pub(crate) struct LoadedRunTelemetry {
    /// Offline stats snapshot with the run summary and the per-phase report.
    pub(crate) snapshot: StatsSnapshot,
    /// Rows used to display the selected window (the full run by default).
    pub(crate) display: RecordedTelemetry,
    /// Original observations for integrations straddling a window boundary.
    pub(crate) full_samples: Option<RecordedTelemetry>,
    pub(crate) execution_span: Option<(u64, u64)>,
    /// Lifecycle events of `events.jsonl`, in file order.
    pub(crate) events: Vec<JobEvent>,
    /// Supervisor runtime state, when the job recorded one.
    pub(crate) runtime_state: Option<ServiceRuntimeStateFile>,
    /// Unix time of the first recorded fact of the run.
    pub(crate) t0_unix: u64,
    /// Unix time of the last recorded fact of the run.
    pub(crate) t_end_unix: u64,
    /// First and last recorded fact of the whole run, before an analysis
    /// window clipped `t0_unix` and `t_end_unix` to itself: the origin and
    /// the end of the run's own time axis.
    pub(crate) run_span_unix: (u64, u64),
    /// Configured sampler interval in seconds (at least 1).
    pub(crate) interval_seconds: u64,
    /// Sampler interval the sampler metadata records, `None` without
    /// metadata (see [`RunTelemetryInput::sampler_interval_seconds`]).
    pub(crate) sampler_interval_seconds: Option<u64>,
    /// Nodes the job's allocation was expected to span (at least 1).
    pub(crate) expected_nodes: u32,
    /// Declared phase intervals, sorted by start, `main` track first.
    pub(crate) phase_intervals: Vec<PhaseInterval>,
    /// True when no GPUs were requested and host facts list none (`ANA-21`).
    pub(crate) cpu_only_job: bool,
    /// Node-wide `/proc/stat` vs job-level Slurm step CPU breakdown.
    pub(crate) cpu_breakdown: CpuUtilizationBreakdown,
    /// Everything derived from the rows above.
    pub(crate) telemetry: RunTelemetry,
}

/// The run-level telemetry numbers every surface must state identically.
// The `watch` TUI reads them from here; the report reads the same values
// through `RunTelemetry::sampling`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RunTelemetryHeadline {
    /// Observed share of expected node-time, in percent.
    pub(crate) telemetry_uptime_pct: Option<f64>,
    /// Longest stretch without samples, in seconds.
    pub(crate) largest_gap_s: f64,
    /// Total seconds the run summary counts as not observed.
    pub(crate) unobserved_seconds: Option<f64>,
    /// Configured sampler interval in seconds.
    pub(crate) interval_seconds: u64,
    /// Distinct sample timestamps of the primary collector (GPU, else CPU).
    pub(crate) sample_count: usize,
    /// Distinct nodes that reported samples.
    pub(crate) observed_nodes: usize,
    /// Nodes the job's allocation was expected to span.
    pub(crate) expected_nodes: usize,
    /// How far allocation-wide totals are supported by the recorded coverage.
    pub(crate) allocation_evidence: Option<AllocationEvidence>,
}

impl LoadedRunTelemetry {
    /// Per-node CPU means over exactly the observations behind each displayed
    /// tick. A nearby midpoint on the other side of a gap is never a match.
    pub(crate) fn cpu_nodes_by_tick(&self) -> Vec<Vec<(String, f64)>> {
        let ticks = &self.telemetry.ticks;
        let mut per_tick = vec![BTreeMap::new(); ticks.len()];
        for row in &self.display.cpu_rows {
            let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
                continue;
            };
            let Some(util) = row.cpu_util_pct.filter(|value| value.is_finite()) else {
                continue;
            };
            let index = ticks.partition_point(|tick| tick.end_unix() < ts);
            if ticks.get(index).is_some_and(|tick| tick.start_unix() <= ts) {
                let node = row.node.as_deref().unwrap_or_default();
                let (sum, count) = per_tick[index].entry(node).or_insert((0.0, 0usize));
                *sum += util;
                *count += 1;
            }
        }
        per_tick
            .into_iter()
            .map(|nodes| {
                nodes
                    .into_iter()
                    .map(|(node, (sum, count))| (node.to_string(), sum / count as f64))
                    .collect()
            })
            .collect()
    }

    /// Evidence class of the run's two allocation-wide totals, GPU energy
    /// and idle GPU time, in this order: [`allocation_totals_evidence`] with
    /// whether the GPU collector covered the allocation, read from the
    /// sampler's collector status the way the HTML report reads it (a run
    /// without sampler metadata counts as covered). CPU-only jobs (`ANA-21`)
    /// ignore a missing GPU collector.
    #[must_use]
    pub(crate) fn totals_evidence(&self) -> (AllocationEvidence, AllocationEvidence) {
        let gpu_covers_allocation = if self.cpu_only_job {
            true
        } else {
            self.snapshot.sampler.as_ref().is_none_or(|sampler| {
                collector_coverage_summaries(&sampler.collectors, self.expected_nodes)
                    .iter()
                    .filter(|summary| summary.collector_kind() == Some(MetricsCollector::Gpu))
                    .all(|summary| {
                        summary
                            .coverage
                            .supports_allocation_conclusions(self.expected_nodes)
                    })
            })
        };
        allocation_totals_evidence(self.snapshot.summary.as_ref(), gpu_covers_allocation)
    }

    /// Unified health verdict for this loaded run (`VIS-1`, `ANA-01`, `ANA-02`).
    /// Pass `major_gpu_waste_reason` to override or supply a waste finding;
    /// otherwise any `gpu_never_used` / `gpu_mostly_idle` pattern finding is
    /// picked up automatically once wired in Wave 2.2.
    #[must_use]
    pub(crate) fn run_health(&self, major_gpu_waste_reason: Option<String>) -> RunHealth {
        let headline = self.headline();
        let waste_from_patterns = self
            .telemetry
            .findings
            .iter()
            .find(|f| matches!(f.id.as_str(), "gpu_never_used" | "gpu_mostly_idle"))
            .map(|f| f.title.clone());
        let failure_detail = self
            .snapshot
            .first_failure
            .as_ref()
            .map(|ff| format!("{} exit {}", ff.service, ff.exit_code));
        let metrics_enabled = self.snapshot.sampler.is_some()
            || snapshot_metrics_enabled_flag(&self.snapshot) == Some(true);
        derive_run_health(&RunHealthInput {
            scheduler_state: &self.snapshot.scheduler.state,
            terminal: self.snapshot.scheduler.terminal,
            failed: self.snapshot.scheduler.failed,
            failure_detail,
            metrics_enabled,
            cpu_only_job: self.cpu_only_job,
            telemetry_uptime_pct: headline.telemetry_uptime_pct,
            allocation_evidence: Some(self.totals_evidence().0),
            unobserved_seconds: headline.unobserved_seconds,
            major_gpu_waste_reason: major_gpu_waste_reason.or(waste_from_patterns),
            has_major_waste_finding: false,
        })
    }

    /// Evaluates whether the sampler cadence resolved this run's workload (`ANA-03`).
    #[must_use]
    pub(crate) fn sampling_adequacy(&self) -> SamplingAdequacy {
        self.sampling_adequacy_with_wall_seconds(None)
    }

    /// Evaluates sampling adequacy using an authoritative wall-time override
    /// when supplied (falling back to this loaded snapshot's wall time).
    #[must_use]
    pub(crate) fn sampling_adequacy_with_wall_seconds(
        &self,
        wall_seconds_override: Option<u64>,
    ) -> SamplingAdequacy {
        let wall_seconds = wall_seconds_override
            .or_else(|| self.snapshot.summary.as_ref().and_then(|s| s.wall_seconds));
        assess_sampling_adequacy(
            &self.telemetry.ticks,
            &self.telemetry.sampling,
            wall_seconds,
            Some(self.totals_evidence().0),
        )
    }

    /// The numbers every surface must agree on for this run.
    #[must_use]
    pub(crate) fn headline(&self) -> RunTelemetryHeadline {
        let summary = self.snapshot.summary.as_ref();
        let sampling = &self.telemetry.sampling;
        RunTelemetryHeadline {
            telemetry_uptime_pct: sampling.telemetry_uptime_pct,
            largest_gap_s: sampling.largest_gap_s,
            unobserved_seconds: summary.map(|summary| summary.uncovered_seconds),
            interval_seconds: self.interval_seconds,
            sample_count: sampling.sample_count,
            observed_nodes: sampling.observed_nodes,
            expected_nodes: self.expected_nodes as usize,
            allocation_evidence: summary.and_then(|summary| summary.allocation_evidence),
        }
    }

    /// Derives the single-source requested-versus-used resource comparison
    /// reusing this run's already-loaded `slurm.jsonl` rows when `full_detail`
    /// is enabled (avoiding any extra filesystem read).
    #[must_use]
    pub(crate) fn requested_vs_used(
        &self,
        full_detail: bool,
        window: Option<(u64, u64)>,
    ) -> RequestedVsUsedSummary {
        let gpu_covers_allocation = self.cpu_only_job
            || self.snapshot.sampler.as_ref().is_none_or(|sampler| {
                collector_coverage_summaries(&sampler.collectors, self.expected_nodes)
                    .iter()
                    .filter(|summary| summary.collector_kind() == Some(MetricsCollector::Gpu))
                    .all(|summary| {
                        summary
                            .coverage
                            .supports_allocation_conclusions(self.expected_nodes)
                    })
            });
        let preloaded_slurm_peak = full_detail.then(|| {
            self.full_samples
                .as_ref()
                .unwrap_or(&self.display)
                .slurm_peak_rss(window)
        });
        derive_requested_vs_used(
            &self.snapshot,
            &RequestedVsUsedOptions {
                gpu_covers_allocation,
                cpu_only_job: self.cpu_only_job,
                expected_nodes: Some(self.expected_nodes),
                archive_boundary: None,
                window,
                scan_slurm_jsonl: false,
                preloaded_slurm_peak: preloaded_slurm_peak.flatten(),
            },
        )
    }
}

/// Maximum bytes read from a fallback `state.json` when deriving `work_end_unix`
/// without a tracked `SubmissionRecord`.
const MAX_FALLBACK_STATE_BYTES: u64 = 4 * 1024 * 1024;

/// Single-source requested-versus-used resource comparison for a job run
/// (walltime, host RSS vs requested memory, and GPU memory vs capacity).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(crate) struct RequestedVsUsedSummary {
    /// Observed wall-clock duration in seconds (`phases` conservation total or summary wall time).
    pub(crate) wall_seconds: Option<u64>,
    /// Requested Slurm walltime limit in seconds.
    pub(crate) requested_walltime_seconds: Option<u64>,
    /// Highest concurrent resident memory observed across Slurm steps, in MiB.
    pub(crate) peak_rss_mib: Option<u64>,
    /// Number of concurrent distinct Slurm steps contributing to `peak_rss_mib`.
    pub(crate) peak_rss_step_count: Option<usize>,
    /// Requested allocation memory in MiB (from config snapshot or TRES accounting).
    pub(crate) requested_memory_mib: Option<u64>,
    /// Peak observed GPU memory in MiB (fleet-wide when available, else single-GPU fallback).
    pub(crate) peak_gpu_memory_mib: Option<u64>,
    /// Total GPU memory capacity matching `peak_gpu_memory_mib`, in MiB.
    pub(crate) gpu_memory_capacity_mib: Option<u64>,
    /// `true` when GPU memory fell back to per-GPU peak/capacity rather than fleet-wide totals.
    pub(crate) gpu_memory_per_gpu_fallback: bool,
}

/// Options controlling how [`derive_requested_vs_used`] resolves resource
/// limits and peak RSS for a [`StatsSnapshot`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RequestedVsUsedOptions<'a> {
    /// Whether the GPU collector covers the full allocation.
    pub(crate) gpu_covers_allocation: bool,
    /// True when the job requested no GPUs and host facts list none.
    pub(crate) cpu_only_job: bool,
    /// Fallback node count when neither config snapshot nor host facts record one.
    pub(crate) expected_nodes: Option<u32>,
    /// Optional canonical archive root confining any `slurm.jsonl` disk scan.
    pub(crate) archive_boundary: Option<&'a Path>,
    /// Optional inclusive `[start_unix, end_unix]` analysis window.
    pub(crate) window: Option<(u64, u64)>,
    /// When `true` (and `preloaded_slurm_peak` is `None`), performs a bounded,
    /// symlink-safe scan of `slurm.jsonl` on disk.
    pub(crate) scan_slurm_jsonl: bool,
    /// Pre-computed peak RSS from already-loaded telemetry rows, avoiding a
    /// duplicate `slurm.jsonl` scan.
    pub(crate) preloaded_slurm_peak: Option<SlurmPeakRss>,
}

fn bytes_to_mib_rounded(bytes: u64) -> Option<u64> {
    (bytes > 0).then(|| (bytes.saturating_add(524_288) / 1_048_576).max(1))
}

fn snapshot_metrics_enabled_flag(snapshot: &StatsSnapshot) -> Option<bool> {
    let metrics = snapshot
        .record
        .as_ref()
        .and_then(|rec| rec.config_snapshot_yaml.as_deref())
        .and_then(|yaml| crate::spec::parse_upgraded_snapshot_yaml(yaml).ok())
        .and_then(|doc| doc.get("slurm").and_then(|s| s.get("metrics")).cloned())?;
    metrics.as_bool().or_else(|| {
        metrics
            .get("enabled")
            .and_then(serde_norway::Value::as_bool)
    })
}

/// Returns `true` when the job's recorded configuration snapshot explicitly
/// disabled metrics (`slurm.metrics: false` or `slurm.metrics.enabled: false`).
#[must_use]
pub(crate) fn metrics_explicitly_off(snapshot: &StatsSnapshot) -> bool {
    snapshot_metrics_enabled_flag(snapshot) == Some(false)
}

/// Resolves the timestamp at which workload execution ended (before teardown)
/// using phase boundaries first, then bounded/symlink-safe runtime state.
#[must_use]
pub(crate) fn work_end_unix(
    snapshot: &StatsSnapshot,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    archive_boundary: Option<&Path>,
) -> Option<u64> {
    if let Some(phases) = snapshot.phases.as_ref() {
        if let Some(teardown_start) = phases
            .phases
            .iter()
            .find(|p| p.track == DEFAULT_PHASE_TRACK && p.name == "teardown")
            .and_then(|p| p.start_unix)
        {
            return Some(teardown_start);
        }
        if let Some(active_end) = phases
            .phases
            .iter()
            .find(|p| p.track == DEFAULT_PHASE_TRACK && p.name == "active_run")
            .and_then(|p| p.end_unix)
        {
            return Some(active_end);
        }
    }
    let loaded_state;
    let state = match runtime_state {
        Some(state) => Some(state),
        None => {
            loaded_state = load_runtime_state_for_snapshot_bounded(snapshot, archive_boundary);
            loaded_state.as_ref()
        }
    }?;
    let non_stopped_end = state
        .services
        .iter()
        .filter(|svc| svc.stop_reason.is_none())
        .filter_map(|svc| svc.finished_at)
        .max();
    non_stopped_end.or(state.job_finished_at).or_else(|| {
        state
            .services
            .iter()
            .filter_map(|svc| svc.finished_at)
            .max()
    })
}

fn load_runtime_state_for_snapshot_bounded(
    snapshot: &StatsSnapshot,
    archive_boundary: Option<&Path>,
) -> Option<ServiceRuntimeStateFile> {
    if let Some(metrics_dir) = snapshot.metrics_dir.as_deref() {
        let job_dir = metrics_dir.parent()?;
        let candidates = [
            job_dir.join(STATE_FILE_NAME),
            job_dir
                .parent()
                .and_then(Path::parent)
                .map(|root| root.join(STATE_FILE_NAME))
                .unwrap_or_default(),
        ];
        for path in candidates {
            if path.as_os_str().is_empty() {
                continue;
            }
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink()
                || !meta.file_type().is_file()
                || meta.len() > MAX_FALLBACK_STATE_BYTES
            {
                continue;
            }
            if archive_boundary.is_some()
                && !is_regular_file_within_boundary(&path, archive_boundary)
            {
                continue;
            }
            if let Ok(raw) = fs::read_to_string(&path)
                && let Ok(state) = serde_json::from_str(&raw)
            {
                return Some(state);
            }
        }
        return None;
    }
    snapshot
        .record
        .as_ref()
        .and_then(|record| load_runtime_state_bounded(record, archive_boundary))
}

/// Derives requested-versus-used walltime, host RSS, and GPU memory metrics
/// for a [`StatsSnapshot`], parsing `config_snapshot_yaml` at most once and
/// using the bounded, symlink-safe `slurm.jsonl` reader when disk scanning is
/// requested.
#[must_use]
pub(crate) fn derive_requested_vs_used(
    snapshot: &StatsSnapshot,
    options: &RequestedVsUsedOptions<'_>,
) -> RequestedVsUsedSummary {
    let parsed_config = snapshot
        .record
        .as_ref()
        .and_then(|rec| rec.config_snapshot_yaml.as_deref())
        .and_then(|yaml| TypedConfigSnapshot::from_yaml_str(yaml).ok());

    let wall_seconds = snapshot
        .phases
        .as_ref()
        .and_then(|phases| phases.conservation.wall_seconds_total)
        .or_else(|| snapshot.summary.as_ref().and_then(|s| s.wall_seconds))
        .filter(|&s| s > 0);

    let requested_walltime_seconds =
        resolve_requested_walltime_s(snapshot.record.as_ref(), parsed_config.as_ref());
    let requested_memory_mib =
        resolve_requested_memory_mib(snapshot, parsed_config.as_ref(), options.expected_nodes);
    let (peak_rss_mib, peak_rss_step_count) = match resolve_peak_rss_mib(snapshot, options) {
        Some((mib, count)) => (Some(mib), Some(count)),
        None => (None, None),
    };

    let (peak_gpu_memory_mib, gpu_memory_capacity_mib, gpu_memory_per_gpu_fallback) = if !options
        .cpu_only_job
        && let Some(summary) = snapshot.summary.as_ref()
    {
        if let (Some(peak_fleet), Some(total_cap)) = (
            summary.peak_fleet_gpu_memory_mib,
            total_gpu_memory_mib(snapshot, options.gpu_covers_allocation),
        ) {
            (Some(peak_fleet), Some(total_cap), false)
        } else if let (Some(peak_dev), Some(single_cap)) =
            (summary.peak_gpu_memory_mib, single_gpu_memory_mib(snapshot))
        {
            (Some(peak_dev), Some(single_cap), true)
        } else {
            (None, None, false)
        }
    } else {
        (None, None, false)
    };

    RequestedVsUsedSummary {
        wall_seconds,
        requested_walltime_seconds,
        peak_rss_mib,
        peak_rss_step_count,
        requested_memory_mib,
        peak_gpu_memory_mib,
        gpu_memory_capacity_mib,
        gpu_memory_per_gpu_fallback,
    }
}

fn resolve_requested_walltime_s(
    record: Option<&SubmissionRecord>,
    parsed_config: Option<&TypedConfigSnapshot>,
) -> Option<u64> {
    let record = record?;
    if let Some(walltime) = record.requested_walltime.as_ref() {
        if walltime.seconds > 0 {
            return Some(walltime.seconds);
        }
        if let Ok(parsed) = parse_slurm_time_limit(&walltime.original)
            && parsed > 0
        {
            return Some(parsed);
        }
    }
    parsed_config
        .and_then(|parsed| parsed.effective_slurm()?.time.as_deref())
        .and_then(|raw| parse_slurm_time_limit(raw).ok())
        .filter(|&seconds| seconds > 0)
}

fn resolve_requested_memory_mib(
    snapshot: &StatsSnapshot,
    parsed_config: Option<&TypedConfigSnapshot>,
    expected_nodes: Option<u32>,
) -> Option<u64> {
    if let Some(slurm) = parsed_config.and_then(TypedConfigSnapshot::effective_slurm) {
        let nodes = slurm
            .nodes
            .filter(|&n| n > 0)
            .or_else(|| {
                snapshot
                    .host_facts
                    .as_ref()
                    .and_then(|h| h.node_count)
                    .filter(|&n| n > 0)
                    .map(u64::from)
            })
            .unwrap_or_else(|| u64::from(expected_nodes.unwrap_or(1).max(1)));
        if let Some(mem_raw) = slurm.mem.as_deref()
            && let Some(per_node_bytes) = parse_slurm_memory_request_bytes(mem_raw)
            && per_node_bytes > 0
        {
            return bytes_to_mib_rounded(per_node_bytes.saturating_mul(nodes));
        }
        if let Some(per_gpu_raw) = slurm.mem_per_gpu.as_deref()
            && let Some(per_gpu_bytes) = parse_slurm_memory_request_bytes(per_gpu_raw)
            && per_gpu_bytes > 0
        {
            let total_gpus = slurm
                .gpus
                .filter(|&g| g > 0)
                .map(u64::from)
                .or_else(|| {
                    slurm
                        .gpus_per_node
                        .filter(|&g| g > 0)
                        .map(|g| u64::from(g).saturating_mul(nodes))
                })
                .or_else(|| {
                    snapshot
                        .host_facts
                        .as_ref()
                        .map(|h| (h.gpus.len() as u64).saturating_mul(nodes))
                        .filter(|&g| g > 0)
                });
            if let Some(gpus) = total_gpus {
                return bytes_to_mib_rounded(per_gpu_bytes.saturating_mul(gpus));
            }
        }
    }
    let tres_mem = |map: &BTreeMap<String, String>| {
        map.get("mem")
            .or_else(|| map.get("memory"))
            .and_then(|raw| parse_memory_bytes(raw))
            .filter(|&bytes| bytes > 0)
    };
    if let Some(accounting) = snapshot.accounting.as_ref() {
        let from_req = accounting
            .rows
            .iter()
            .filter_map(|row| tres_mem(&row.req_tres_map))
            .max();
        let from_alloc = accounting
            .rows
            .iter()
            .filter_map(|row| tres_mem(&row.alloc_tres_map))
            .max();
        if let Some(bytes) = from_req.or(from_alloc) {
            return bytes_to_mib_rounded(bytes);
        }
    }
    snapshot
        .steps
        .iter()
        .filter_map(|step| tres_mem(&step.alloc_tres_map))
        .max()
        .and_then(bytes_to_mib_rounded)
}

fn resolve_peak_rss_mib(
    snapshot: &StatsSnapshot,
    options: &RequestedVsUsedOptions<'_>,
) -> Option<(u64, usize)> {
    let from_slurm = options
        .preloaded_slurm_peak
        .map(|peak| (peak.bytes, peak.step_count))
        .or_else(|| {
            if !options.scan_slurm_jsonl {
                return None;
            }
            let metrics_dir = snapshot.metrics_dir.as_deref()?;
            let path = MetricsFile::Slurm.path_in(metrics_dir);
            scan_slurm_jsonl_peak_rss_bounded(&path, options.archive_boundary, options.window)
                .map(|peak| (peak.bytes, peak.step_count))
        });
    let from_accounting = options
        .window
        .is_none()
        .then(|| {
            snapshot
                .accounting
                .as_ref()
                .and_then(|acc| acc.summary.as_ref())
                .and_then(|sum| sum.max_rss_bytes)
                .filter(|&bytes| bytes > 0)
                .map(|bytes| (bytes, 1usize))
        })
        .flatten();
    let steps_peak = || {
        let mut count = 0usize;
        let mut sum = 0u64;
        for step in &snapshot.steps {
            if let Some(bytes) = estimated_step_rss_bytes(
                Some(&step.max_rss),
                Some(&step.ave_rss),
                Some(&step.ntasks),
            ) {
                sum = sum.saturating_add(bytes);
                count += 1;
            }
        }
        (sum > 0).then_some((sum, count))
    };
    let chosen = match (from_slurm, from_accounting) {
        (Some((sb, sc)), Some((ab, ac))) => {
            if ab > sb {
                Some((ab, ac))
            } else {
                Some((sb, sc))
            }
        }
        (Some(v), None) => Some(v),
        (None, Some((ab, ac))) => {
            if !options.scan_slurm_jsonl {
                match steps_peak() {
                    Some((sb, sc)) if sb > ab => Some((sb, sc)),
                    _ => Some((ab, ac)),
                }
            } else {
                Some((ab, ac))
            }
        }
        (None, None) => steps_peak(),
    };
    chosen.and_then(|(bytes, count)| bytes_to_mib_rounded(bytes).map(|mib| (mib, count)))
}

fn total_gpu_memory_mib(snapshot: &StatsSnapshot, gpu_covers_allocation: bool) -> Option<u64> {
    if let Some(host) = snapshot.host_facts.as_ref() {
        let node_count = host.node_count.filter(|&n| n > 0).unwrap_or(1) as u64;
        if gpu_covers_allocation || node_count == 1 {
            let per_node: u64 = host.gpus.iter().filter_map(|g| g.memory_total_mib).sum();
            let total = per_node.saturating_mul(node_count);
            if total > 0 {
                return Some(total);
            }
        }
    }
    let gpu = snapshot.sampler.as_ref()?.gpu.as_ref()?;
    let from_nodes: u64 = gpu
        .nodes
        .iter()
        .filter_map(|node| node.memory_total_mib)
        .sum();
    if from_nodes > 0 {
        return Some(from_nodes);
    }
    let from_devices: u64 = gpu
        .gpus
        .iter()
        .filter(|d| !DeviceKind::from_raw(d.device_kind.as_deref()).is_mig())
        .filter_map(|d| d.memory_total_mib.as_deref())
        .filter_map(|raw| raw.trim().parse::<u64>().ok())
        .sum();
    (from_devices > 0).then_some(from_devices)
}

fn single_gpu_memory_mib(snapshot: &StatsSnapshot) -> Option<u64> {
    if let Some(host) = snapshot.host_facts.as_ref()
        && let Some(max_dev) = host.gpus.iter().filter_map(|g| g.memory_total_mib).max()
        && max_dev > 0
    {
        return Some(max_dev);
    }
    let gpu = snapshot.sampler.as_ref()?.gpu.as_ref()?;
    if let Some(max_dev) = gpu
        .gpus
        .iter()
        .filter(|d| !DeviceKind::from_raw(d.device_kind.as_deref()).is_mig())
        .filter_map(|d| d.memory_total_mib.as_deref())
        .filter_map(|raw| raw.trim().parse::<u64>().ok())
        .max()
        && max_dev > 0
    {
        return Some(max_dev);
    }
    gpu.nodes
        .iter()
        .filter(|node| node.gpu_count > 0)
        .filter_map(|node| node.memory_total_mib.map(|tot| tot / node.gpu_count as u64))
        .max()
        .filter(|&per_gpu| per_gpu > 0)
}

/// Loads the tracked telemetry of `record` and derives its [`RunTelemetry`].
///
/// The stats snapshot is built offline (run summary and per-phase report, no
/// scheduler commands). With `archive_root`, every file is read strictly
/// inside that root; without it, the record's own tracked paths are read.
pub(crate) fn load_run_telemetry(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
) -> Result<LoadedRunTelemetry> {
    load_run_telemetry_in_window(record, archive_root, None)
}

/// Loads the tracked telemetry of `record`, optionally clipped to an explicit
/// `[start_unix, end_unix]` analysis window, and derives its [`RunTelemetry`].
///
/// The stats snapshot is built offline through
/// [`MeasuredRun`]: with `archive_root`, every
/// file is confined to the canonical archive root; without it (`None`), live
/// tracked paths including an external `slurm.runtime_root` or symlinked
/// `submit_dir` are followed directly.
pub(crate) fn load_run_telemetry_in_window(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
    window: Option<(u64, u64)>,
) -> Result<LoadedRunTelemetry> {
    let measurement = MeasuredRun::load(record, true, archive_root, true, window);
    run_telemetry_from_measurement(record, measurement)
}

/// Consume the observation that already supplied comparison or statistics
/// evidence. Do not resolve the attempt, runtime state or events again.
pub(crate) fn run_telemetry_from_measurement(
    record: &SubmissionRecord,
    measurement: MeasuredRun,
) -> Result<LoadedRunTelemetry> {
    let snapshot = stats_from_measurement(record, &measurement)
        .with_context(|| format!("failed to build stats snapshot for job {}", record.job_id))?;
    let interval_seconds = snapshot
        .phases
        .as_ref()
        .map(|p| p.sampler_interval_seconds)
        .or_else(|| snapshot.sampler.as_ref().map(|s| s.interval_seconds))
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    let sampler_interval_seconds = snapshot
        .sampler
        .as_ref()
        .map(|sampler| sampler.interval_seconds);
    let expected_nodes = measurement.expected_nodes;
    let window = measurement.window;
    let execution_span = measurement.execution_span;
    let mut events = measurement.observation.event_rows().to_vec();
    let runtime_state = measurement.observation.runtime_state().cloned();
    let (full_t0, recorded_end) = determine_time_bounds(
        record,
        &measurement.samples.gpu_rows,
        &measurement.samples.cpu_rows,
        &measurement.samples.coverage_events,
        &events,
        runtime_state.as_ref(),
    );
    let full_t_end = recorded_end.max(measurement.observed_at());
    let (display, full_samples) = measurement.samples.into_display_and_full(window);
    let mut phase_intervals =
        declared_phase_intervals(snapshot.phases.as_ref(), &events, full_t_end);
    let (t0_unix, t_end_unix) = if let Some((w_start, w_end)) = window {
        events.retain(|ev| ev.ts_unix >= w_start && ev.ts_unix <= w_end);
        phase_intervals = phase_intervals
            .into_iter()
            .filter_map(|mut iv| {
                let start = iv.start_unix.max(w_start);
                let end = iv.end_unix.min(w_end);
                if end < start || (end == start && iv.end_unix != iv.start_unix) {
                    return None;
                }
                iv.start_unix = start;
                iv.end_unix = end;
                Some(iv)
            })
            .collect();
        if w_start <= w_end {
            let clipped_t0 = full_t0.clamp(w_start, w_end);
            let clipped_t_end = full_t_end.clamp(w_start, w_end).max(clipped_t0);
            (clipped_t0, clipped_t_end)
        } else {
            (w_start, w_start)
        }
    } else {
        (full_t0, full_t_end)
    };

    let declared_idle_gpu_windows: Vec<(f64, f64)> = phase_intervals
        .iter()
        .filter(|interval| interval.expect_idle_gpu)
        .map(|interval| interval.rel_window(t0_unix))
        .collect();
    let telemetry = derive_run_telemetry(&RunTelemetryInput {
        gpu_rows: &display.gpu_rows,
        cpu_rows: &display.cpu_rows,
        coverage_events: &display.coverage_events,
        t0_unix,
        t_end_unix,
        interval_seconds,
        sampler_interval_seconds,
        coverage_ratio: snapshot.summary.as_ref().and_then(|s| s.coverage_ratio),
        declared_idle_gpu_windows: &declared_idle_gpu_windows,
    });
    let cpu_only_job = is_cpu_only_job(record, snapshot.host_facts.as_ref(), &display.gpu_rows);
    let source_for_cpu = full_samples.as_ref().unwrap_or(&display);
    let cpu_breakdown = derive_cpu_breakdown(
        snapshot
            .summary
            .as_ref()
            .and_then(|s| s.cpu_util_pct.as_ref())
            .and_then(|u| u.mean),
        source_for_cpu.node_core_count(),
        source_for_cpu.total_step_cpu_seconds(window),
        snapshot.summary.as_ref().and_then(|s| s.wall_seconds),
        source_for_cpu.resolve_requested_cpus(record.config_snapshot_yaml.as_deref()),
    );

    Ok(LoadedRunTelemetry {
        snapshot,
        display,
        full_samples,
        execution_span,
        events,
        runtime_state,
        t0_unix,
        t_end_unix,
        run_span_unix: (full_t0, full_t_end),
        interval_seconds,
        sampler_interval_seconds,
        expected_nodes,
        phase_intervals,
        cpu_only_job,
        cpu_breakdown,
        telemetry,
    })
}

/// Derives every telemetry fact of one run from its raw rows, without I/O.
///
/// This is the only place that runs the pattern detectors over a whole
/// recorded run: with the job layer's idle threshold
/// ([`DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT`]) and the declared-idle GPU
/// windows of `input`.
#[must_use]
pub(crate) fn derive_run_telemetry(input: &RunTelemetryInput<'_>) -> RunTelemetry {
    let coverage_windows = build_coverage_windows(
        input.coverage_events,
        input.t0_unix,
        input.t_end_unix,
        input.sampler_interval_seconds,
    );
    let cpu_coverage_windows = build_cpu_coverage_windows(
        input.coverage_events,
        input.t0_unix,
        input.t_end_unix,
        input.sampler_interval_seconds,
    );
    let aligned = build_aligned_ticks(
        input.gpu_rows,
        input.cpu_rows,
        &coverage_windows,
        input.t0_unix,
        input.interval_seconds,
        input.sampler_interval_seconds,
    );
    let fleet_capacity = aligned.fleet_capacity;
    let telemetry_uptime_pct = input
        .coverage_ratio
        .map(|ratio| format_uptime_pct_floor(ratio * 100.0, 0.0));
    let sampling = build_sampling_summary(
        input.gpu_rows,
        input.cpu_rows,
        &coverage_windows,
        input.interval_seconds,
        telemetry_uptime_pct,
    );
    let device_series = build_device_series(input.gpu_rows);
    let pattern_interval_seconds = if aligned.prebucketed {
        median_tick_spacing(&aligned.ticks).unwrap_or(input.interval_seconds)
    } else {
        input.interval_seconds
    };
    let (pattern_ticks, device_points) = build_pattern_inputs(
        &aligned.ticks,
        &fleet_capacity,
        &device_series,
        &coverage_windows,
        input.t0_unix,
        pattern_interval_seconds,
    );
    let findings = analyze_telemetry_patterns(
        &pattern_ticks,
        &device_points,
        pattern_interval_seconds,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        input.declared_idle_gpu_windows,
    );
    let device_active_means = device_active_means(
        &pattern_ticks,
        &device_points,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        input.declared_idle_gpu_windows,
    );
    RunTelemetry {
        coverage_windows,
        cpu_coverage_windows,
        ticks: aligned.ticks,
        prebucketed: aligned.prebucketed,
        raw_tick_count: aligned.raw_tick_count,
        percentiles: aligned.percentiles,
        fleet_capacity,
        sampling,
        device_series,
        mig_boards: build_mig_boards(input.gpu_rows),
        pattern_interval_seconds,
        findings,
        device_active_means,
    }
}

/// Parses one sampler metric (`"85"`, `"85 %"`, `"4096 MiB"`, `"185.5 W"`);
/// empty and not-available values yield `None`. Delegates to the single
/// typed parser in `job::sampler_protocol`.
#[cfg(test)]
pub(crate) fn parse_metric_f64(raw: Option<&str>) -> Option<f64> {
    GpuDeviceSampleRow::parse_metric_reading(raw).value()
}

/// Distinct physical GPUs among `gpu_rows`, meant for the rows of one sample.
///
/// A physical row counts once per node and device key
/// ([`device_key_for_row`]). The MIG slices of a board ([`is_mig_slice_row`])
/// count as that one board, whether or not the board has a row of its own. A
/// slice that names no parent is not counted: which board it sits on is
/// unknown.
#[must_use]
pub(crate) fn physical_gpu_count(gpu_rows: &[GpuDeviceSampleRow]) -> usize {
    let boards: BTreeSet<(&str, String)> = gpu_rows
        .iter()
        .filter_map(|row| {
            let node = row.node.as_deref().unwrap_or_default();
            if !is_mig_slice_row(row) {
                return Some((node, device_key_for_row(row)));
            }
            row.mig_parent_uuid()
                .map(|parent| (node, parent.to_string()))
        })
        .collect();
    boards.len()
}

/// Stable per-device key: the (pseudonymized) UUID, else `idx:<index>`, else
/// `gpu:0`.
///
/// The key is the identity of a device: grouping, joins, deduplication and
/// MIG parent matching go by it. A person reads [`device_display_name`]
/// instead.
pub(crate) fn device_key_for_row(row: &GpuDeviceSampleRow) -> String {
    if let Some(uuid) = row.uuid.as_deref().filter(|s| !s.is_empty()) {
        uuid.to_string()
    } else if let Some(idx) = row.index.as_deref().filter(|s| !s.trim().is_empty()) {
        format!("idx:{idx}")
    } else {
        "gpu:0".to_string()
    }
}

/// The name a person reads for a physical GPU, from the index the sampler
/// recorded for it and its key ([`device_key_for_row`]).
///
/// People know a GPU by its index on the node (`nvidia-smi -i 2`,
/// `CUDA_VISIBLE_DEVICES`), so a device with a non-empty index is `GPU
/// <index>`. Without one it keeps its key when that is a UUID or an export
/// pseudonym. A key that stands for an index itself reads the same way:
/// `idx:3` is `GPU 3`, and `gpu:0`, the key of a row with neither index nor
/// UUID, is `GPU 0`. The name is never `GPU` alone.
///
/// This is the only place that builds the name; every surface that shows a
/// single GPU takes it from here.
#[must_use]
pub(crate) fn device_display_name(index: Option<&str>, key: &str) -> String {
    fn non_empty(text: &str) -> Option<&str> {
        Some(text.trim()).filter(|text| !text.is_empty())
    }
    let index = index
        .and_then(non_empty)
        .or_else(|| key.strip_prefix("idx:").and_then(non_empty))
        .or_else(|| (key == "gpu:0").then_some("0"));
    match index {
        Some(index) => format!("GPU {index}"),
        None => key.to_string(),
    }
}

/// A recorded device index as a number, so `10` is listed after `9`
/// ([`device_listing_order`]). `None` without an index, and for one that is
/// no whole number (such as the `<board>:<slice>` index of a MIG slice).
#[must_use]
pub(crate) fn device_index_number(index: Option<&str>) -> Option<u64> {
    index?.trim().parse().ok()
}

/// First and last unix time any recorded fact of the run names: samples,
/// coverage events, job events, and service lifecycle timestamps. Falls back
/// to the submission time for a run that recorded nothing.
fn determine_time_bounds(
    record: &SubmissionRecord,
    gpu_rows: &[GpuDeviceSampleRow],
    cpu_rows: &[CpuSampleRow],
    coverage_events: &[CoverageEvent],
    events: &[JobEvent],
    runtime_state: Option<&ServiceRuntimeStateFile>,
) -> (u64, u64) {
    let mut min_ts: Option<u64> = None;
    let mut max_ts: Option<u64> = None;
    let mut push = |ts: u64| {
        if ts == 0 {
            return;
        }
        min_ts = Some(min_ts.map_or(ts, |m| m.min(ts)));
        max_ts = Some(max_ts.map_or(ts, |m| m.max(ts)));
    };
    for r in gpu_rows {
        if let Some(ts) = parse_rfc3339_utc_unix(&r.sampled_at) {
            push(ts);
        }
    }
    for r in cpu_rows {
        if let Some(ts) = r.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) {
            push(ts);
        }
    }
    for c in coverage_events {
        push(c.ts);
    }
    for e in events {
        push(e.ts_unix);
    }
    if let Some(st) = runtime_state {
        if let Some(ts) = st.job_started_at {
            push(ts);
        }
        if let Some(ts) = st.job_finished_at {
            push(ts);
        }
        for svc in &st.services {
            if let Some(ts) = svc.started_at {
                push(ts);
            }
            if let Some(ts) = svc.ready_at {
                push(ts);
            }
            if let Some(ts) = svc.finished_at {
                push(ts);
            }
        }
    }
    let t0 = min_ts.unwrap_or(record.submitted_at);
    let t_end = max_ts.unwrap_or(t0).max(t0);
    (t0, t_end)
}

/// Pairs the `phase.entered` / `phase.exited` events of declared phases into
/// intervals, sorted by start time, `main` track first, then name. A phase
/// still open after the last event runs to `t_end_unix`. Yields nothing
/// unless the phase report comes from declared phases.
fn declared_phase_intervals(
    phases: Option<&PhaseTelemetryReport>,
    events: &[JobEvent],
    t_end_unix: u64,
) -> Vec<PhaseInterval> {
    let Some(phases) = phases.filter(|phases| phases.source == PhaseSourceKind::Declared) else {
        return Vec::new();
    };
    let rows: BTreeMap<(&str, &str), &PhaseTelemetryRow> = phases
        .phases
        .iter()
        .map(|row| ((row.track.as_str(), row.name.as_str()), row))
        .collect();
    pair_phase_events(events, t_end_unix, |track, name| {
        rows.get(&(track, name))
            .map_or(&[][..], |row| row.expect_idle.as_slice())
    })
}

/// The intervals in which a declared phase of `record` expects an idle GPU,
/// sorted by start time. An open phase runs to `t_end_unix`.
///
/// These are the intervals [`load_run_telemetry`] derives its declared-idle
/// GPU windows from, paired by the same rule, but read from the declared
/// phases and the recorded phase events alone: no stats snapshot and no
/// telemetry file is loaded, so a surface that polls every tracked job can
/// afford it. A job that declares no GPU-idle phase costs no event read.
#[must_use]
pub(crate) fn declared_idle_gpu_intervals(
    record: &SubmissionRecord,
    t_end_unix: u64,
) -> Vec<PhaseInterval> {
    let declared = load_declared_phases_for_record(None, record, false);
    if !declared
        .iter()
        .any(|phase| phase.expect_idle.contains(&PhaseIdleResource::Gpu))
    {
        return Vec::new();
    }
    let events = load_job_events_bounded(record, &JobEventsQuery::default(), None)
        .map(|report| report.events)
        .unwrap_or_default();
    idle_gpu_intervals(&declared, t_end_unix, &events)
}

/// Reuse the events read for this poll instead of opening the history again.
pub(crate) fn declared_idle_gpu_intervals_from_events(
    record: &SubmissionRecord,
    t_end_unix: u64,
    events: &[JobEvent],
) -> Vec<PhaseInterval> {
    let declared = load_declared_phases_for_record(None, record, false);
    idle_gpu_intervals(&declared, t_end_unix, events)
}

fn idle_gpu_intervals(
    declared: &[crate::spec::PhaseSpec],
    t_end_unix: u64,
    events: &[JobEvent],
) -> Vec<PhaseInterval> {
    // Keyed like the rows of the per-phase report: declared track and name.
    let expect_idle: BTreeMap<(&str, &str), &[PhaseIdleResource]> = declared
        .iter()
        .map(|phase| {
            (
                (phase.effective_track(), phase.name.as_str()),
                phase.expect_idle.as_slice(),
            )
        })
        .collect();
    if !expect_idle
        .values()
        .any(|resources| resources.contains(&PhaseIdleResource::Gpu))
    {
        return Vec::new();
    }
    let mut intervals = pair_phase_events(events, t_end_unix, |track, name| {
        expect_idle.get(&(track, name)).copied().unwrap_or_default()
    });
    intervals.retain(|interval| interval.expect_idle_gpu);
    intervals
}

/// Pairs `phase.entered` / `phase.exited` events into intervals, sorted by
/// start time, `main` track first, then name. A phase still open after the
/// last event runs to `t_end_unix`. `expect_idle(track, name)` yields the
/// resources that phase declared idle.
fn pair_phase_events<'a>(
    events: &[JobEvent],
    t_end_unix: u64,
    expect_idle: impl Fn(&str, &str) -> &'a [PhaseIdleResource],
) -> Vec<PhaseInterval> {
    let interval = |track: String, name: String, start_unix: u64, end_unix: u64| {
        let expect_idle = expect_idle(&track, &name);
        PhaseInterval {
            expect_idle_gpu: expect_idle.contains(&PhaseIdleResource::Gpu),
            expect_idle_cpu: expect_idle.contains(&PhaseIdleResource::Cpu),
            name,
            track,
            start_unix,
            end_unix,
        }
    };
    let mut active_starts: BTreeMap<(String, String), u64> = BTreeMap::new();
    let mut intervals = Vec::new();
    for ev in events {
        let Some(phase_name) = ev.phase.as_deref() else {
            continue;
        };
        let track = ev.track.as_deref().unwrap_or("main").to_string();
        let key = (track.clone(), phase_name.to_string());
        match ev.kind.as_str() {
            "phase.entered" => {
                // Close any currently active phase on the same track (including
                // a duplicate `phase.entered` for the same phase) so same-track
                // intervals remain disjoint and match `job::phases`.
                let to_close: Vec<(String, String)> = active_starts
                    .keys()
                    .filter(|(active_track, _)| active_track == &track)
                    .cloned()
                    .collect();
                for prev_key in to_close {
                    if let Some(prev_start) = active_starts.remove(&prev_key) {
                        let (prev_track, prev_name) = prev_key;
                        intervals.push(interval(
                            prev_track,
                            prev_name,
                            prev_start,
                            ev.ts_unix.max(prev_start),
                        ));
                    }
                }
                active_starts.insert(key, ev.ts_unix);
            }
            "phase.exited" => {
                if let Some(start) = active_starts.remove(&key) {
                    let (track, name) = key;
                    intervals.push(interval(track, name, start, ev.ts_unix.max(start)));
                }
            }
            _ => {}
        }
    }
    for ((track, name), start) in active_starts {
        intervals.push(interval(track, name, start, t_end_unix.max(start)));
    }
    intervals.sort_by_key(|interval| {
        (
            interval.start_unix,
            interval.track != "main",
            interval.name.clone(),
        )
    });
    intervals
}

/// Reason a coverage window carries when it stands for a sampler stall: the
/// stretch between two coverage events that no event accounts for.
pub(crate) const SAMPLER_STALL_REASON: &str = "sampler_stalled: no sampler tick in this stretch";

/// Reason a coverage window carries when it stands for an unobserved tail:
/// the stretch after the last coverage event that no later event accounts for.
pub(crate) const UNOBSERVED_TAIL_REASON: &str =
    "unobserved_tail: no sampler tick after last sample";

/// Turns the per-tick coverage events of one collector (`gpu` when it observed
/// at least one node, else the first active collector alphabetically) into
/// contiguous windows.
///
/// An event speaks for one sampler interval. When the next event of the
/// collector (or `t_end_unix` for the last event) arrives more than two
/// intervals later, the rest of the stretch becomes its own not-observed window
/// ([`coverage_event_credited_seconds`], the rule the run summary integrates
/// with). Without a sampler interval the whole stretch belongs to the event.
fn build_coverage_windows(
    coverage_events: &[CoverageEvent],
    t0_unix: u64,
    t_end_unix: u64,
    sampler_interval_seconds: Option<u64>,
) -> Vec<CoverageWindow> {
    if coverage_events.is_empty() {
        return Vec::new();
    }
    let mut by_collector: BTreeMap<&str, Vec<&CoverageEvent>> = BTreeMap::new();
    for ev in coverage_events {
        by_collector
            .entry(ev.collector.as_str())
            .or_default()
            .push(ev);
    }
    // Mirror `job::telemetry_summary`: on CPU-only nodes using default
    // collectors `[gpu, slurm, cpu]`, an unavailable GPU collector emits
    // `observed_nodes: 0` ticks. Ignore zero-observation collectors whenever
    // another collector captured real coverage.
    let any_collector_observed = by_collector
        .values()
        .any(|evts| evts.iter().any(|e| e.observed_nodes > 0));
    if any_collector_observed {
        by_collector.retain(|_, evts| evts.iter().any(|e| e.observed_nodes > 0));
    }
    // Prefer `gpu` collector when present, else first collector alphabetically.
    let chosen = by_collector
        .get(MetricsCollector::Gpu.as_str())
        .or_else(|| by_collector.values().next())
        .cloned()
        .unwrap_or_default();
    collector_coverage_windows(chosen, t0_unix, t_end_unix, sampler_interval_seconds)
}

/// The coverage windows of the `cpu` collector, built like the primary
/// windows ([`build_coverage_windows`]); empty when that collector recorded
/// no coverage event. A chart fed by the CPU collector reads its gaps here,
/// not from the GPU collector's windows.
fn build_cpu_coverage_windows(
    coverage_events: &[CoverageEvent],
    t0_unix: u64,
    t_end_unix: u64,
    sampler_interval_seconds: Option<u64>,
) -> Vec<CoverageWindow> {
    let events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|event| event.collector_kind() == Some(MetricsCollector::Cpu))
        .collect();
    collector_coverage_windows(events, t0_unix, t_end_unix, sampler_interval_seconds)
}

/// Contiguous windows from the coverage events of one collector.
fn collector_coverage_windows(
    mut sorted: Vec<&CoverageEvent>,
    t0_unix: u64,
    t_end_unix: u64,
    sampler_interval_seconds: Option<u64>,
) -> Vec<CoverageWindow> {
    sorted.sort_by_key(|e| e.ts);
    let mut windows = Vec::new();
    for (idx, left) in sorted.iter().enumerate() {
        let next_ts = sorted.get(idx + 1).map(|next| next.ts);
        let stretch_end = next_ts.unwrap_or(t_end_unix).max(left.ts);
        if stretch_end <= left.ts {
            continue;
        }
        // Apply the stall rule to both intermediate stretches and an
        // unobserved tail after the last coverage event: a tail longer than
        // two intervals credits only one interval to the last event and emits
        // an explicit zero-coverage tail window to `t_end_unix`.
        let end_ts = left.ts
            + coverage_event_credited_seconds(stretch_end - left.ts, sampler_interval_seconds);
        let frac = coverage_event_observed_fraction(left);
        let window = |start_unix: u64, end_unix: u64| CoverageWindow {
            start_unix,
            end_unix,
            start_rel_s: start_unix.saturating_sub(t0_unix) as f64,
            end_rel_s: end_unix.saturating_sub(t0_unix) as f64,
            observed_fraction: round4(frac),
            collector: left.collector.clone(),
            scope: left.scope.as_str().to_string(),
            degraded: left.degraded,
            reason: left.reason.clone(),
        };
        windows.push(window(left.ts, end_ts));
        if end_ts < stretch_end {
            let reason = if next_ts.is_some() {
                SAMPLER_STALL_REASON
            } else {
                UNOBSERVED_TAIL_REASON
            };
            windows.push(CoverageWindow {
                observed_fraction: 0.0,
                degraded: true,
                reason: Some(reason.to_string()),
                ..window(end_ts, stretch_end)
            });
        }
    }
    windows
}

/// Largest observed node share any coverage window of the run reached.
#[must_use]
pub(crate) fn best_observed_fraction(coverage_windows: &[CoverageWindow]) -> f64 {
    coverage_windows
        .iter()
        .map(|window| window.observed_fraction)
        .fold(0.0, f64::max)
}

/// True for a window in which some nodes reported, but fewer than in the
/// best-covered windows of the run ([`best_observed_fraction`]): fleet-wide
/// sums inside it span fewer nodes than everywhere else. A run that is
/// observed on the same share of its nodes throughout (for example on the
/// batch node only) has no such window.
#[must_use]
pub(crate) fn window_is_partial(window: &CoverageWindow, best_observed_fraction: f64) -> bool {
    window.observed_fraction > 0.0 && window.observed_fraction < best_observed_fraction
}

/// True when `ts` lies in a partially covered window
/// ([`window_is_partial`]). `coverage_windows` must be sorted by start, as
/// [`RunTelemetry::coverage_windows`] is.
#[must_use]
pub(crate) fn tick_has_partial_node_coverage(
    coverage_windows: &[CoverageWindow],
    best_observed_fraction: f64,
    ts: u64,
) -> bool {
    coverage_at(coverage_windows, ts)
        .is_some_and(|window| window_is_partial(window, best_observed_fraction))
}

/// The window holding `ts` is the last that starts at or before it.
pub(crate) fn coverage_at(coverage_windows: &[CoverageWindow], ts: u64) -> Option<&CoverageWindow> {
    coverage_windows
        .partition_point(|window| window.start_unix <= ts)
        .checked_sub(1)
        .map(|index| &coverage_windows[index])
        .filter(|window| ts <= window.end_unix)
}

/// Plotted ticks and the full-resolution measurements from which they came.
struct AlignedTicksBuild {
    ticks: Vec<AlignedTick>,
    prebucketed: bool,
    raw_tick_count: usize,
    percentiles: MetricPercentiles,
    fleet_capacity: BTreeMap<u64, FleetCapacity>,
}

/// Aggregates GPU and CPU rows into one fleet tick per sample timestamp via
/// `sampler_protocol::FleetTick`, inserting explicit all-`None` markers where
/// samples are missing or an outage lies between two ticks (`ARCH-01`).
fn build_aligned_ticks(
    gpu_rows: &[GpuDeviceSampleRow],
    cpu_rows: &[CpuSampleRow],
    coverage_windows: &[CoverageWindow],
    t0_unix: u64,
    interval_seconds: u64,
    sampler_interval_seconds: Option<u64>,
) -> AlignedTicksBuild {
    let mut gpu_by_ts: BTreeMap<u64, Vec<GpuDeviceSampleRow>> = BTreeMap::new();
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        gpu_by_ts.entry(ts).or_default().push(row.clone());
    }
    let mut cpu_by_ts: BTreeMap<u64, Vec<CpuSampleRow>> = BTreeMap::new();
    for row in cpu_rows {
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        cpu_by_ts.entry(ts).or_default().push(row.clone());
    }

    let mut all_ts: BTreeSet<u64> = BTreeSet::new();
    all_ts.extend(gpu_by_ts.keys().copied());
    all_ts.extend(cpu_by_ts.keys().copied());

    // Pre-collect and merge zero-coverage outage windows once so the scan over
    // monotonically increasing timestamps runs in O(N + M) with one cursor.
    let mut outage_windows: Vec<(u64, u64)> = coverage_windows
        .iter()
        .filter(|w| w.observed_fraction <= 0.0)
        .map(|w| (w.start_unix, w.end_unix))
        .collect();
    outage_windows.sort_unstable();
    let mut merged_outages: Vec<(u64, u64)> = Vec::with_capacity(outage_windows.len());
    for (start, end) in outage_windows {
        if let Some(last) = merged_outages.last_mut()
            && start <= last.1
        {
            last.1 = last.1.max(end);
        } else {
            merged_outages.push((start, end));
        }
    }
    let mut outage_cursor = 0usize;

    let raw_count = all_ts.len();
    let gap_threshold = interval_seconds.saturating_mul(2).max(2);
    let mut raw_ticks: Vec<AlignedTick> = Vec::with_capacity(raw_count * 2);
    let mut fleet_capacity: BTreeMap<u64, FleetCapacity> = BTreeMap::new();
    let mut prev_ts: Option<u64> = None;

    for ts in all_ts {
        let g_rows = gpu_by_ts.get(&ts).map_or(&[][..], Vec::as_slice);
        let c_rows = cpu_by_ts.get(&ts).map_or(&[][..], Vec::as_slice);
        let fleet = GpuDeviceSampleRow::aggregate_fleet_tick(g_rows, c_rows);
        if !g_rows.is_empty() {
            fleet_capacity.insert(
                ts,
                FleetCapacity {
                    vram_total_mib: fleet.vram_total_mib,
                    power_limit_w: fleet.power_limit_w,
                },
            );
        }
        if let Some(prev) = prev_ts {
            while outage_cursor < merged_outages.len() && merged_outages[outage_cursor].1 <= prev {
                outage_cursor += 1;
            }
            let has_outage = merged_outages
                .get(outage_cursor)
                .is_some_and(|&(start, _)| start < ts);
            let gpu_bridge_outage = has_outage
                && !fleet.gpu_utils_pct.is_empty()
                && raw_ticks.last().is_some_and(|last| {
                    last.gpu_util_mean_pct.is_some() || last.gpu_power_total_w.is_some()
                });
            if ts.saturating_sub(prev) > gap_threshold || gpu_bridge_outage {
                let mid = prev + ts.saturating_sub(prev) / 2;
                raw_ticks.push(AlignedTick {
                    bucket: None,
                    ts_unix: mid,
                    rel_s: mid.saturating_sub(t0_unix) as f64,
                    gpu_util_mean_pct: None,
                    gpu_util_min_pct: None,
                    gpu_util_max_pct: None,
                    vram_used_mib: None,
                    gpu_power_total_w: None,
                    cpu_util_mean_pct: None,
                });
            }
        }
        raw_ticks.push(AlignedTick {
            bucket: None,
            ts_unix: ts,
            rel_s: ts.saturating_sub(t0_unix) as f64,
            gpu_util_mean_pct: fleet.gpu_util_mean_pct().map(round2),
            gpu_util_min_pct: fleet.gpu_util_min_pct().map(round2),
            gpu_util_max_pct: fleet.gpu_util_max_pct().map(round2),
            vram_used_mib: fleet.vram_used_mib.map(round2),
            gpu_power_total_w: fleet.power_draw_w.map(round2),
            cpu_util_mean_pct: fleet.cpu_util_mean_pct().map(round2),
        });
        prev_ts = Some(ts);
    }

    // A sum over fewer nodes is not a fleet value. Mask it before measuring
    // the distribution, then keep the missing span when reducing the display.
    let best_cov = best_observed_fraction(coverage_windows);
    for tick in &mut raw_ticks {
        if tick.has_partial_node_coverage(coverage_windows, best_cov) {
            tick.vram_used_mib = None;
            tick.gpu_power_total_w = None;
        }
    }
    let percentiles =
        build_metric_percentiles(&raw_ticks, &fleet_capacity, sampler_interval_seconds);
    let prebucketed = raw_count > PREBUCKET_TICK_THRESHOLD;
    let ticks = if prebucketed {
        prebucket_aligned_ticks(
            &raw_ticks,
            raw_count,
            coverage_windows,
            best_cov,
            PREBUCKET_TARGET_BUCKETS,
        )
    } else {
        raw_ticks
    };
    AlignedTicksBuild {
        ticks,
        prebucketed,
        raw_tick_count: raw_count,
        percentiles,
        fleet_capacity,
    }
}

/// Deterministic min/mean/max pre-bucketing over contiguous non-gap runs.
///
/// Splits `raw_ticks` around every explicit all-`None` gap marker, pre-buckets
/// each contiguous observed run independently, and re-emits every gap marker
/// verbatim between bucketed segments. If CPU sampling continues during a
/// GPU outage, reduce those CPU observations separately from their neighbours.
fn prebucket_aligned_ticks(
    raw_ticks: &[AlignedTick],
    raw_sample_count: usize,
    coverage_windows: &[CoverageWindow],
    best_cov: f64,
    target_buckets: usize,
) -> Vec<AlignedTick> {
    let stride = (raw_sample_count / target_buckets.max(1)).max(2);
    let mut bucketed = Vec::with_capacity(target_buckets + 64);
    let gpu_outage = |tick: &AlignedTick| {
        tick.gpu_util_mean_pct.is_none()
            && coverage_at(coverage_windows, tick.ts_unix).is_some_and(|w| {
                MetricsCollector::from_wire_name(&w.collector) == Some(MetricsCollector::Gpu)
                    && w.observed_fraction <= 0.0
                    && tick.ts_unix < w.end_unix
            })
    };

    let mut idx = 0usize;
    while idx < raw_ticks.len() {
        if raw_ticks[idx].is_gap_marker() {
            let gap = &raw_ticks[idx];
            bucketed.push(gap.clone());
            idx += 1;
            continue;
        }
        let run_start = idx;
        let in_outage = gpu_outage(&raw_ticks[idx]);
        while idx < raw_ticks.len()
            && !raw_ticks[idx].is_gap_marker()
            && gpu_outage(&raw_ticks[idx]) == in_outage
        {
            idx += 1;
        }
        let run = &raw_ticks[run_start..idx];
        for chunk in run.chunks(stride) {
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
                .any(|t| tick_has_partial_node_coverage(coverage_windows, best_cov, t.ts_unix));
            let start_ts = chunk[0].ts_unix;
            let end_ts = chunk[chunk.len() - 1].ts_unix;
            bucketed.push(AlignedTick {
                ts_unix: mid.ts_unix,
                bucket: Some(TickBucket {
                    start_unix: start_ts,
                    end_unix: end_ts,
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

/// Time-weighted percentile matching `job::telemetry_summary::summarize_series`
/// (`ANA-12`): pairs consecutive observed ticks with weight
/// `coverage_event_credited_seconds(dt, sampler_interval_seconds)`. When
/// `backward_delta` is true (for `/proc/stat` CPU deltas), the weight belongs to
/// the later tick; otherwise (GPU utilization / power) it belongs to the earlier
/// tick. Falls back to unweighted percentile when fewer than 2 weighted ticks exist.
fn time_weighted_distribution(
    ticks: &[AlignedTick],
    pick: fn(&AlignedTick) -> Option<f64>,
    sampler_interval_seconds: Option<u64>,
    backward_delta: bool,
) -> [Option<f64>; 3] {
    let observed: Vec<(u64, f64)> = ticks
        .iter()
        .filter_map(|tick| {
            let value = pick(tick).filter(|v| v.is_finite())?;
            Some((tick.ts_unix, value))
        })
        .collect();
    if observed.is_empty() {
        return [None, None, None];
    }
    let peak = observed
        .iter()
        .map(|&(_, v)| v)
        .fold(f64::NEG_INFINITY, f64::max);

    let mut weighted: Vec<(f64, f64)> = Vec::with_capacity(observed.len().saturating_sub(1));
    let mut total_weight = 0.0_f64;
    if backward_delta {
        let non_gap: Vec<(u64, Option<f64>)> = ticks
            .iter()
            .filter(|t| !t.is_gap_marker())
            .map(|t| (t.ts_unix, pick(t).filter(|v| v.is_finite())))
            .collect();
        for pair in non_gap.windows(2) {
            let stretch = pair[1].0.saturating_sub(pair[0].0);
            if stretch == 0 {
                continue;
            }
            if let Some(val) = pair[1].1 {
                let dt = coverage_event_credited_seconds(stretch, sampler_interval_seconds) as f64;
                if dt > 0.0 {
                    weighted.push((val, dt));
                    total_weight += dt;
                }
            }
        }
    } else {
        for pair in observed.windows(2) {
            let stretch = pair[1].0.saturating_sub(pair[0].0);
            if stretch == 0 {
                continue;
            }
            let dt = coverage_event_credited_seconds(stretch, sampler_interval_seconds) as f64;
            if dt > 0.0 {
                weighted.push((pair[0].1, dt));
                total_weight += dt;
            }
        }
    }

    if total_weight > 0.0 {
        let p50 = time_weighted_quantile(&weighted, 0.50).unwrap_or(peak);
        let p95 = time_weighted_quantile(&weighted, 0.95).unwrap_or(peak);
        return [Some(round2(p50)), Some(round2(p95)), Some(round2(peak))];
    }

    let mut values: Vec<f64> = observed.into_iter().map(|(_, v)| v).collect();
    values.sort_by(f64::total_cmp);
    [50.0, 95.0, 100.0].map(|p| sorted_percentile(&values, p).map(round2))
}

fn build_metric_percentiles(
    ticks: &[AlignedTick],
    capacity: &BTreeMap<u64, FleetCapacity>,
    sampler_interval_seconds: Option<u64>,
) -> MetricPercentiles {
    let [gpu_p50, gpu_p95, gpu_peak] = time_weighted_distribution(
        ticks,
        |tick| tick.gpu_util_mean_pct,
        sampler_interval_seconds,
        false,
    );
    let [power_p50, power_p95, power_peak] = time_weighted_distribution(
        ticks,
        |tick| tick.gpu_power_total_w,
        sampler_interval_seconds,
        false,
    );
    let [cpu_p50, cpu_p95, cpu_peak] = time_weighted_distribution(
        ticks,
        |tick| tick.cpu_util_mean_pct,
        sampler_interval_seconds,
        true,
    );
    let vram_used_peak_mib = ticks
        .iter()
        .filter_map(|t| t.vram_used_mib)
        .reduce(f64::max);
    let vram_total_mib = capacity
        .values()
        .filter_map(|c| c.vram_total_mib)
        .reduce(f64::max);
    // Keep 4 decimals in GiB so formatting to 1 or 2 decimal places rounds once
    // from the MiB measurement rather than double-rounding (`ANA-12`).
    let gib = |mib: f64| round4(mib / 1024.0);
    MetricPercentiles {
        gpu_p50,
        gpu_p95,
        gpu_peak,
        vram_used_peak_mib,
        vram_total_mib,
        vram_used_peak_gib: vram_used_peak_mib.map(gib),
        vram_total_gib: vram_total_mib.map(gib),
        power_p50,
        power_p95,
        power_peak,
        power_limit_w: capacity
            .values()
            .filter_map(|c| c.power_limit_w)
            .reduce(f64::max)
            .map(round2),
        cpu_p50,
        cpu_p95,
        cpu_peak,
    }
}

/// Fleet VRAM capacity and board power limit per sample timestamp, with the
/// same MIG deduplication as the plotted series (a MIG parent never counts
/// next to its slices; slices never carry board power).
#[cfg(test)]
fn fleet_capacity_by_ts(gpu_rows: &[GpuDeviceSampleRow]) -> BTreeMap<u64, FleetCapacity> {
    let mut by_ts: BTreeMap<u64, Vec<GpuDeviceSampleRow>> = BTreeMap::new();
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        by_ts.entry(ts).or_default().push(row.clone());
    }
    by_ts
        .into_iter()
        .map(|(ts, rows)| {
            let fleet = GpuDeviceSampleRow::aggregate_fleet_tick(&rows, &[]);
            (
                ts,
                FleetCapacity {
                    vram_total_mib: fleet.vram_total_mib,
                    power_limit_w: fleet.power_limit_w,
                },
            )
        })
        .collect()
}

/// Sampling density from the per-node sample timestamps of the primary
/// collector (GPU, else CPU), the coverage windows, and the floored run-level
/// telemetry uptime percentage.
fn build_sampling_summary(
    gpu_rows: &[GpuDeviceSampleRow],
    cpu_rows: &[CpuSampleRow],
    coverage_windows: &[CoverageWindow],
    interval_seconds: u64,
    telemetry_uptime_pct: Option<f64>,
) -> SamplingSummary {
    let mut per_node: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for row in gpu_rows {
        if let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) {
            per_node
                .entry(row.node.clone().unwrap_or_default())
                .or_default()
                .insert(ts);
        }
    }
    if per_node.is_empty() {
        for row in cpu_rows {
            if let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) {
                per_node
                    .entry(row.node.clone().unwrap_or_default())
                    .or_default()
                    .insert(ts);
            }
        }
    }
    let nominal = interval_seconds.max(1);
    let nominal_f = nominal as f64;
    let mut spacings: Vec<f64> = Vec::new();
    for stamps in per_node.values() {
        spacings.extend(
            stamps
                .iter()
                .zip(stamps.iter().skip(1))
                .map(|(a, b)| (b - a) as f64),
        );
    }
    let missed_stretch = spacings
        .iter()
        .copied()
        .map(|dt| dt - credited_stretch_f64(dt, nominal_f))
        .fold(0.0, f64::max);
    SamplingSummary {
        nominal_dt_s: nominal,
        median_dt_s: percentile_linear(&spacings, 50.0)
            .map(round2)
            .unwrap_or(0.0),
        max_dt_s: spacings.iter().copied().fold(0.0, f64::max),
        sample_count: primary_collector_sample_count(gpu_rows, cpu_rows),
        nyquist_period_s: 2.0 * nominal_f,
        telemetry_uptime_pct,
        // When `coverage.jsonl` is present, `coverage_windows` already records
        // both explicit zero-coverage outages and sampler stalls (`> 2 * dt`).
        // Mixing raw sample spacing into it would over-report by 1s whenever a
        // timeout arrived slightly past `dt` and disagree with the chart hatch
        // (and could exceed `uncovered_seconds`). Fall back to `missed_stretch`
        // only for legacy runs without coverage windows.
        largest_gap_s: round2(if coverage_windows.is_empty() {
            missed_stretch
        } else {
            longest_outage_seconds(coverage_windows)
        }),
        observed_nodes: per_node.len(),
    }
}

/// Longest run of consecutive zero-coverage windows, in seconds.
fn longest_outage_seconds(windows: &[CoverageWindow]) -> f64 {
    let mut longest = 0.0_f64;
    let mut current: Option<(f64, f64)> = None;
    for window in windows.iter().filter(|w| w.observed_fraction <= 0.0) {
        current = match current {
            Some((start, end)) if window.start_rel_s <= end => {
                Some((start, end.max(window.end_rel_s)))
            }
            Some((start, end)) => {
                longest = longest.max(end - start);
                Some((window.start_rel_s, window.end_rel_s))
            }
            None => Some((window.start_rel_s, window.end_rel_s)),
        };
    }
    if let Some((start, end)) = current {
        longest = longest.max(end - start);
    }
    longest
}

/// How one device is named and where it is listed.
struct DeviceLabel {
    /// See [`DeviceSeries::name`].
    name: String,
    /// See [`DeviceSeries::index`].
    index: Option<u64>,
}

/// Name and index number of the devices in `gpu_rows`, by node and device
/// key ([`device_key_for_row`]).
///
/// A physical GPU is named ([`device_display_name`]) from the first non-empty
/// index its rows record, so rows that disagree on the index do not rename
/// it. A MIG slice that names its board is `<board name> slice <n>`: `n`
/// counts the slices of the board from 0 in the order the sampler first lists
/// them, as the `Device <n>` of `nvidia-smi -L` does, and the slice is listed
/// with the index number of its board. A slice that names no board has no
/// entry.
fn device_labels(gpu_rows: &[GpuDeviceSampleRow]) -> BTreeMap<(String, String), DeviceLabel> {
    // (node, device key) -> first non-empty index of a physical GPU.
    let mut indices: BTreeMap<(String, String), Option<String>> = BTreeMap::new();
    // (node, board key) -> its slices in the order the sampler lists them.
    let mut slices: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    for row in gpu_rows {
        let node = row.node.clone().unwrap_or_default();
        let key = device_key_for_row(row);
        if is_mig_slice_row(row) {
            if let Some(board) = row.mig_parent_uuid() {
                let listed = slices.entry((node, board.to_string())).or_default();
                if !listed.contains(&key) {
                    listed.push(key);
                }
            }
            continue;
        }
        let index = indices.entry((node, key)).or_default();
        if index.is_none() {
            *index = row
                .index
                .as_deref()
                .map(str::trim)
                .filter(|index| !index.is_empty())
                .map(str::to_string);
        }
    }
    let mut labels: BTreeMap<(String, String), DeviceLabel> = indices
        .into_iter()
        .map(|((node, key), index)| {
            let label = DeviceLabel {
                name: device_display_name(index.as_deref(), &key),
                index: device_index_number(index.as_deref()),
            };
            ((node, key), label)
        })
        .collect();
    for ((node, board), listed) in slices {
        let (board_name, board_index) = match labels.get(&(node.clone(), board.clone())) {
            Some(label) => (label.name.clone(), label.index),
            // Only its slices report this board: no row records its index.
            None => (device_display_name(None, &board), None),
        };
        for (position, slice) in listed.into_iter().enumerate() {
            labels
                .entry((node.clone(), slice))
                .or_insert_with(|| DeviceLabel {
                    name: format!("{board_name} slice {position}"),
                    index: board_index,
                });
        }
    }
    labels
}

/// Per-device observed utilization, in listing order
/// ([`device_listing_order`]). A MIG parent is skipped wherever its slices
/// report utilization themselves (the same deduplication as the fleet
/// series), and a slice that never reports utilization yields no series.
fn build_device_series(gpu_rows: &[GpuDeviceSampleRow]) -> Vec<DeviceSeries> {
    let covered_parents = MigCoveredParents::from_rows(gpu_rows);
    let mut by_device: BTreeMap<(String, String), BTreeMap<u64, f64>> = BTreeMap::new();
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        if covered_parents.covers_utilization(row) {
            continue;
        }
        let util = row.utilization_gpu_reading().non_negative();
        if util.is_none() && is_mig_slice_row(row) {
            continue;
        }
        let node = row.node.clone().unwrap_or_default();
        let samples = by_device
            .entry((node, device_key_for_row(row)))
            .or_default();
        if let Some(util) = util {
            samples.insert(ts, util);
        }
    }
    let mut labels = device_labels(gpu_rows);
    let mut series: Vec<DeviceSeries> = by_device
        .into_iter()
        .map(|(device, samples)| {
            // A MIG slice that names no board is left with its key.
            let label = labels.remove(&device).unwrap_or_else(|| DeviceLabel {
                name: device_display_name(None, &device.1),
                index: None,
            });
            let (node, device) = device;
            DeviceSeries {
                node,
                device,
                name: label.name,
                index: label.index,
                samples: samples.into_iter().collect(),
            }
        })
        .collect();
    series.sort_by(|a, b| {
        device_listing_order((&a.node, a.index, &a.device), (&b.node, b.index, &b.device))
    });
    series
}

/// The MIG-enabled boards of a run: every physical GPU a MIG slice row names
/// as its parent, with its distinct slices counted per recorded profile.
/// Sorted by node, then device.
fn build_mig_boards(gpu_rows: &[GpuDeviceSampleRow]) -> Vec<MigBoard> {
    // (node, parent device) -> slice device -> recorded profile.
    let mut slices: BTreeMap<(String, String), BTreeMap<String, Option<String>>> = BTreeMap::new();
    for row in gpu_rows {
        let Some(parent) = row.mig_parent_uuid() else {
            continue;
        };
        let profile = row
            .mig_profile
            .as_deref()
            .map(str::trim)
            .filter(|profile| !profile.is_empty())
            .map(str::to_string);
        let recorded = slices
            .entry((row.node.clone().unwrap_or_default(), parent.to_string()))
            .or_default()
            .entry(device_key_for_row(row))
            .or_default();
        if recorded.is_none() {
            *recorded = profile;
        }
    }
    slices
        .into_iter()
        .map(|((node, device), board_slices)| {
            let mut by_profile: BTreeMap<String, usize> = BTreeMap::new();
            for profile in board_slices.into_values().flatten() {
                *by_profile.entry(profile).or_default() += 1;
            }
            MigBoard {
                node,
                device,
                slices_by_profile: by_profile.into_iter().collect(),
            }
        })
        .collect()
}

/// Converts plotted ticks and device series into detector inputs.
///
/// Explicit gap markers are dropped because the detectors infer missing
/// samples from the spacing of observed ticks. In a run with GPU telemetry, a
/// CPU-only tick counts as a GPU telemetry gap only when no GPU sample lies
/// within one interval of it, so CPU samples taken slightly off the GPU
/// cadence never read as outages.
///
/// A tick is marked as partially covered when it lies in a coverage window in
/// which some nodes reported, but fewer than in the best-covered windows of
/// the run: its fleet-wide sums then span fewer nodes than those of the other
/// ticks. A run that is observed on the same share of its nodes throughout
/// (for example on the batch node only) has no such ticks.
fn build_pattern_inputs(
    ticks: &[AlignedTick],
    capacity: &BTreeMap<u64, FleetCapacity>,
    devices: &[DeviceSeries],
    coverage_windows: &[CoverageWindow],
    t0_unix: u64,
    interval_seconds: u64,
) -> (Vec<PatternTick>, Vec<DevicePoint>) {
    let best_observed_fraction = best_observed_fraction(coverage_windows);
    let has_gpu =
        |tick: &AlignedTick| tick.gpu_util_mean_pct.is_some() || tick.gpu_power_total_w.is_some();
    let gpu_stamps: Vec<u64> = ticks
        .iter()
        .filter(|tick| has_gpu(tick))
        .map(|tick| tick.ts_unix)
        .collect();
    let interval = interval_seconds.max(1);
    let mut pattern_ticks = Vec::with_capacity(ticks.len());
    for tick in ticks {
        let is_gap = if has_gpu(tick) {
            false
        } else if tick.cpu_util_mean_pct.is_none() {
            continue;
        } else if gpu_stamps.is_empty() {
            false
        } else if nearest_distance(&gpu_stamps, tick.ts_unix) < interval {
            continue;
        } else {
            true
        };
        let cap = capacity
            .get(&tick.ts_unix)
            .or_else(|| {
                let bucket = tick.bucket?;
                capacity
                    .range(bucket.start_unix..=bucket.end_unix)
                    .next()
                    .map(|(_, cap)| cap)
            })
            .copied()
            .unwrap_or_default();
        pattern_ticks.push(PatternTick {
            rel_s: tick.rel_s,
            gpu_util_pct: tick.gpu_util_mean_pct,
            vram_used_mib: tick.vram_used_mib,
            vram_total_mib: cap.vram_total_mib,
            power_w: tick.gpu_power_total_w,
            power_limit_w: cap.power_limit_w,
            is_gap,
            partial_coverage: tick
                .has_partial_node_coverage(coverage_windows, best_observed_fraction),
        });
    }
    let device_points = devices
        .iter()
        .flat_map(|series| {
            series.samples.iter().map(move |&(ts, util)| DevicePoint {
                rel_s: ts.saturating_sub(t0_unix) as f64,
                node: series.node.clone(),
                device: series.device.clone(),
                name: series.name.clone(),
                index: series.index,
                util_pct: util,
            })
        })
        .collect();
    (pattern_ticks, device_points)
}

/// Distance from `ts` to the nearest entry of the sorted `stamps`.
fn nearest_distance(stamps: &[u64], ts: u64) -> u64 {
    let idx = stamps.partition_point(|&stamp| stamp < ts);
    let after = stamps.get(idx).map(|&stamp| stamp - ts);
    let before = idx.checked_sub(1).map(|i| ts - stamps[i]);
    after.into_iter().chain(before).min().unwrap_or(u64::MAX)
}

/// Median spacing of observed ticks in whole seconds (for pre-bucketed runs,
/// whose ticks are coarser than the sampler interval).
fn median_tick_spacing(ticks: &[AlignedTick]) -> Option<u64> {
    let spacings: Vec<f64> = ticks
        .windows(2)
        .map(|pair| pair[1].ts_unix.saturating_sub(pair[0].ts_unix) as f64)
        .filter(|dt| *dt > 0.0)
        .collect();
    percentile_linear(&spacings, 50.0).map(|dt| (dt.round() as u64).max(1))
}

/// Linear-interpolated percentile (`p` in `0..=100`) of unsorted values.
pub(crate) fn percentile_linear(values: &[f64], p: f64) -> Option<f64> {
    let mut sorted: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    sorted.sort_by(f64::total_cmp);
    sorted_percentile(&sorted, p)
}

fn sorted_percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = (p.clamp(0.0, 100.0) / 100.0) * (sorted.len() - 1) as f64;
    let lower = rank.floor() as usize;
    let upper = rank.ceil() as usize;
    let fraction = rank - lower as f64;
    Some(sorted[lower] + (sorted[upper] - sorted[lower]) * fraction)
}

/// Rounds to two decimals, normalizing negative zero.
pub(crate) fn round2(v: f64) -> f64 {
    let r = (v * 100.0).round() / 100.0;
    if r == 0.0 { 0.0 } else { r }
}

/// Rounds to four decimals, normalizing negative zero.
pub(crate) fn round4(v: f64) -> f64 {
    let r = (v * 10_000.0).round() / 10_000.0;
    if r == 0.0 { 0.0 } else { r }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unix time of `iso(0)` (2025-12-07T09:33:20Z).
    const T0: u64 = 1_765_100_000;

    fn iso(offset: u64) -> String {
        let total = 20 + offset;
        format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
    }

    fn gpu_row(at: &str, node: &str, uuid: &str, util: &str) -> GpuDeviceSampleRow {
        serde_json::from_value(serde_json::json!({
            "sampled_at": at,
            "node": node,
            "uuid": uuid,
            "utilization_gpu": util,
            "memory_used_mib": "1024",
            "memory_total_mib": "40960",
            "power_draw_w": "100",
            "power_limit_w": "300"
        }))
        .unwrap()
    }

    /// A physical GPU row with the fields the `nvidia-smi` sampler writes.
    fn sampler_physical_row(
        at: &str,
        node: &str,
        uuid: &str,
        util: Option<&str>,
        memory_used_mib: &str,
    ) -> GpuDeviceSampleRow {
        serde_json::from_value(serde_json::json!({
            "sampled_at": at,
            "node": node,
            "rank": null,
            "local_rank": null,
            "service": null,
            "collector": "nvidia-smi",
            "vendor": "nvidia",
            "device_kind": "physical",
            "index": "0",
            "uuid": uuid,
            "name": "NVIDIA A100-SXM4-80GB",
            "utilization_gpu": util,
            "utilization_memory": null,
            "memory_used_mib": memory_used_mib,
            "memory_total_mib": "81920",
            "temperature_c": "55",
            "power_draw_w": "185.5",
            "power_limit_w": "400.0"
        }))
        .unwrap()
    }

    /// A MIG slice row exactly as the `nvidia-smi` sampler writes it: it names
    /// its physical GPU and carries no metric values.
    fn sampler_mig_row(at: &str, node: &str, parent_uuid: &str, uuid: &str) -> GpuDeviceSampleRow {
        serde_json::from_value(serde_json::json!({
            "sampled_at": at,
            "node": node,
            "rank": null,
            "local_rank": null,
            "service": null,
            "collector": "nvidia-smi",
            "vendor": "nvidia",
            "device_kind": "mig",
            "parent_uuid": parent_uuid,
            "mig_gi_id": null,
            "mig_ci_id": null,
            "mig_profile": "3g.40gb",
            "index": "0:0",
            "uuid": uuid,
            "name": "NVIDIA A100-SXM4-80GB (MIG 3g.40gb)",
            "utilization_gpu": null,
            "utilization_memory": null,
            "memory_used_mib": null,
            "memory_total_mib": null,
            "temperature_c": null,
            "power_draw_w": null,
            "power_limit_w": null
        }))
        .unwrap()
    }

    fn coverage_window(start_rel_s: f64, end_rel_s: f64, observed_fraction: f64) -> CoverageWindow {
        CoverageWindow {
            start_unix: T0 + start_rel_s as u64,
            end_unix: T0 + end_rel_s as u64,
            start_rel_s,
            end_rel_s,
            observed_fraction,
            collector: "gpu".to_string(),
            scope: if observed_fraction > 0.0 {
                "allocation".to_string()
            } else {
                "unknown".to_string()
            },
            degraded: observed_fraction < 1.0,
            reason: (observed_fraction <= 0.0).then(|| "sampler_timeout".to_string()),
        }
    }

    fn input<'a>(
        gpu_rows: &'a [GpuDeviceSampleRow],
        t_end_unix: u64,
        interval_seconds: u64,
    ) -> RunTelemetryInput<'a> {
        RunTelemetryInput {
            gpu_rows,
            cpu_rows: &[],
            coverage_events: &[],
            t0_unix: T0,
            t_end_unix,
            interval_seconds,
            sampler_interval_seconds: Some(interval_seconds),
            coverage_ratio: None,
            declared_idle_gpu_windows: &[],
        }
    }

    #[test]
    fn prebucketing_triggers_deterministically_above_threshold() {
        // Two samples 30 s apart at a 5 s interval: one explicit gap marker,
        // no pre-bucketing.
        let small = vec![
            gpu_row(&iso(0), "node-01", "gpu-01", "80"),
            gpu_row(&iso(30), "node-01", "gpu-01", "90"),
        ];
        let aligned = build_aligned_ticks(&small, &[], &[], T0, 5, Some(5));
        assert!(!aligned.prebucketed);
        assert_eq!(aligned.raw_tick_count, 2);
        assert_eq!(aligned.ticks.len(), 3);
        assert!(aligned.ticks[1].gpu_util_mean_pct.is_none());
        assert!(aligned.ticks[1].gpu_power_total_w.is_none());

        // One sample per second for longer than the threshold: the series is
        // bucketed, and the detectors run with the bucket spacing.
        let count = PREBUCKET_TICK_THRESHOLD as u64 + 50;
        let long: Vec<GpuDeviceSampleRow> = (0..count)
            .map(|second| {
                let at = format!(
                    "2025-12-07T{:02}:{:02}:{:02}Z",
                    second / 3600,
                    second / 60 % 60,
                    second % 60
                );
                gpu_row(&at, "node-01", "gpu-01", "50")
            })
            .collect();
        let first_unix = parse_rfc3339_utc_unix("2025-12-07T00:00:00Z").unwrap();
        let telemetry = derive_run_telemetry(&RunTelemetryInput {
            t0_unix: first_unix,
            ..input(&long, first_unix + count - 1, 1)
        });
        assert!(telemetry.prebucketed);
        assert_eq!(telemetry.raw_tick_count, count as usize);
        let stride = count as usize / PREBUCKET_TARGET_BUCKETS;
        assert_eq!(telemetry.ticks.len(), (count as usize).div_ceil(stride));
        assert_eq!(telemetry.pattern_interval_seconds, stride as u64);
        assert_eq!(telemetry.ticks[0].gpu_util_mean_pct, Some(50.0));
        // The sampling summary still describes the raw samples.
        assert_eq!(telemetry.sampling.sample_count, count as usize);
        assert_eq!(telemetry.sampling.median_dt_s, 1.0);
    }

    #[test]
    fn gpu_only_outage_preserves_cpu_continuity_while_bridged_outage_inserts_gap() {
        // Case 1: GPU-only outage at +10s..+20s while CPU keeps sampling every 5s.
        let gpu_rows: Vec<GpuDeviceSampleRow> = [(0, 80), (5, 85), (25, 90)]
            .into_iter()
            .map(|(offset, util)| gpu_row(&iso(offset), "node-01", "gpu-01", &util.to_string()))
            .collect();
        let cpu_rows: Vec<CpuSampleRow> = (0..=25_u64)
            .step_by(5)
            .map(|offset| {
                serde_json::from_value(serde_json::json!({
                    "sampled_at": iso(offset),
                    "node": "node-01",
                    "cpu_util_pct": 45.0
                }))
                .unwrap()
            })
            .collect();
        let cov = vec![coverage_window(10.0, 25.0, 0.0)];
        let aligned = build_aligned_ticks(&gpu_rows, &cpu_rows, &cov, T0, 5, Some(5));
        assert!(!aligned.prebucketed);
        let ticks = aligned.ticks;
        assert_eq!(ticks.len(), 6, "no synthetic null ticks should chop 5s CPU");
        assert!(ticks.iter().all(|t| t.cpu_util_mean_pct == Some(45.0)));
        assert!(ticks[2].gpu_util_mean_pct.is_none());
        assert!(ticks[3].gpu_util_mean_pct.is_none());
        assert!(ticks[4].gpu_util_mean_pct.is_none());
        let reduced = prebucket_aligned_ticks(&ticks, 6, &cov, 1.0, 2);
        assert_eq!(reduced.len(), 3);
        assert!(reduced.iter().all(|t| t.cpu_util_mean_pct == Some(45.0)));
        assert_eq!(reduced[1].gpu_util_mean_pct, None);
        assert_eq!(reduced[1].bucket.unwrap().start_unix, T0 + 10);
        assert_eq!(reduced[1].bucket.unwrap().end_unix, T0 + 20);

        // Case 2: Sub-threshold outage between two adjacent GPU ticks still inserts a None marker.
        let adj_gpu = vec![
            gpu_row(&iso(0), "node-01", "gpu-01", "80"),
            gpu_row(&iso(5), "node-01", "gpu-01", "85"),
        ];
        let short_cov = vec![coverage_window(1.0, 4.0, 0.0)];
        let adj_ticks = build_aligned_ticks(&adj_gpu, &[], &short_cov, T0, 5, Some(5)).ticks;
        assert_eq!(adj_ticks.len(), 3);
        assert!(adj_ticks[1].gpu_util_mean_pct.is_none());
    }

    #[test]
    fn pattern_inputs_flag_cpu_only_ticks_as_gaps_only_far_from_gpu_samples() {
        let tick = |ts: u64, gpu: Option<f64>, cpu: Option<f64>| AlignedTick {
            bucket: None,
            ts_unix: ts,
            rel_s: ts.saturating_sub(1000) as f64,
            gpu_util_mean_pct: gpu,
            gpu_util_min_pct: gpu,
            gpu_util_max_pct: gpu,
            vram_used_mib: None,
            gpu_power_total_w: None,
            cpu_util_mean_pct: cpu,
        };
        let ticks = vec![
            tick(1000, Some(50.0), Some(10.0)),
            tick(1002, None, Some(10.0)), // CPU off the GPU cadence: dropped
            tick(1005, Some(50.0), None),
            tick(1010, None, Some(10.0)), // GPU outage, one interval after 1005: gap
            tick(1015, None, Some(10.0)), // one interval before 1020: gap
            tick(1017, None, None),       // explicit marker: dropped
            tick(1020, Some(50.0), Some(10.0)),
        ];
        let mut capacity = BTreeMap::new();
        capacity.insert(
            1000,
            FleetCapacity {
                vram_total_mib: Some(81920.0),
                power_limit_w: Some(400.0),
            },
        );
        let devices = vec![DeviceSeries {
            node: "node-01".to_string(),
            device: "gpu-01".to_string(),
            name: "GPU 3".to_string(),
            index: Some(3),
            samples: vec![(1000, 50.0), (1005, 50.0)],
        }];
        let (pattern_ticks, points) =
            build_pattern_inputs(&ticks, &capacity, &devices, &[], 1000, 5);
        let summary: Vec<(f64, bool)> = pattern_ticks.iter().map(|t| (t.rel_s, t.is_gap)).collect();
        assert_eq!(
            summary,
            [
                (0.0, false),
                (5.0, false),
                (10.0, true),
                (15.0, true),
                (20.0, false)
            ]
        );
        assert_eq!(pattern_ticks[0].vram_total_mib, Some(81920.0));
        assert_eq!(pattern_ticks[1].power_limit_w, None);
        assert!(pattern_ticks.iter().all(|t| !t.partial_coverage));
        assert_eq!(points.len(), 2);
        assert_eq!(points[1].rel_s, 5.0);
        // Every reading carries the key, the display name and the index
        // number of its series.
        assert!(points.iter().all(|point| {
            point.device == "gpu-01" && point.name == "GPU 3" && point.index == Some(3)
        }));

        // CPU-only runs keep every observed tick and never mark gaps.
        let cpu_only = vec![tick(1000, None, Some(5.0)), tick(1005, None, Some(6.0))];
        let (cpu_ticks, _) = build_pattern_inputs(&cpu_only, &BTreeMap::new(), &[], &[], 1000, 5);
        assert_eq!(cpu_ticks.len(), 2);
        assert!(cpu_ticks.iter().all(|t| !t.is_gap));
        assert_eq!(median_tick_spacing(&ticks), Some(3));
        assert_eq!(median_tick_spacing(&ticks[..1]), None);
    }

    #[test]
    fn pattern_inputs_mark_ticks_that_fewer_nodes_reported_than_the_best_covered_windows() {
        let ticks: Vec<AlignedTick> = (0..=25_u64)
            .step_by(5)
            .map(|offset| AlignedTick {
                bucket: None,
                ts_unix: T0 + offset,
                rel_s: offset as f64,
                gpu_util_mean_pct: Some(50.0),
                gpu_util_min_pct: Some(50.0),
                gpu_util_max_pct: Some(50.0),
                vram_used_mib: Some(1024.0),
                gpu_power_total_w: Some(100.0),
                cpu_util_mean_pct: None,
            })
            .collect();
        let flags = |windows: &[CoverageWindow]| -> Vec<bool> {
            build_pattern_inputs(&ticks, &BTreeMap::new(), &[], windows, T0, 5)
                .0
                .iter()
                .map(|tick| tick.partial_coverage)
                .collect()
        };

        // One of two nodes stops reporting from +10 s to +20 s.
        let dip = [
            coverage_window(0.0, 10.0, 1.0),
            coverage_window(10.0, 20.0, 0.5),
            coverage_window(20.0, 25.0, 1.0),
        ];
        assert_eq!(flags(&dip), [false, false, true, true, false, false]);

        // A recorded outage is no partial coverage, and neither is a run
        // observed on the same share of its nodes throughout.
        let outage = [
            coverage_window(0.0, 10.0, 1.0),
            coverage_window(10.0, 20.0, 0.0),
            coverage_window(20.0, 25.0, 1.0),
        ];
        assert_eq!(flags(&outage), [false; 6]);
        assert_eq!(flags(&[coverage_window(0.0, 25.0, 0.5)]), [false; 6]);
        assert_eq!(flags(&[]), [false; 6]);

        // Never fully observed, with a dip below the usual share.
        let never_full = [
            coverage_window(0.0, 15.0, 0.6667),
            coverage_window(15.0, 25.0, 0.3333),
        ];
        assert_eq!(flags(&never_full), [false, false, false, true, true, true]);
    }

    #[test]
    fn one_node_dropping_out_does_not_hide_growing_gpu_memory() {
        // Two nodes, 60 ticks; each GPU leaks 25 MiB per tick. From +125 s
        // to +150 s only node-01 reports.
        let dip = |index: u64| (25..=30).contains(&index);
        let mut gpu_rows = Vec::new();
        let mut coverage_events: Vec<CoverageEvent> = Vec::new();
        for index in 0..60_u64 {
            let at = iso(index * 5);
            for node in ["node-01", "node-02"] {
                if node == "node-02" && dip(index) {
                    continue;
                }
                let mut row = gpu_row(&at, node, "gpu-0", "90");
                row.memory_used_mib = Some((10_000 + 25 * index).to_string());
                gpu_rows.push(row);
            }
            coverage_events.push(
                serde_json::from_value(serde_json::json!({
                    "ts": T0 + index * 5,
                    "collector": "gpu",
                    "scope": "allocation",
                    "expected_nodes": 2,
                    "observed_nodes": if dip(index) { 1 } else { 2 },
                    "degraded": dip(index)
                }))
                .unwrap(),
            );
        }
        let run = |coverage_events: &[CoverageEvent]| {
            derive_run_telemetry(&RunTelemetryInput {
                coverage_events,
                ..input(&gpu_rows, T0 + 295, 5)
            })
        };

        let telemetry = run(&coverage_events);
        let growth = telemetry
            .findings
            .iter()
            .find(|finding| finding.id == "vram_growth")
            .expect("growth reported from the fully observed ticks");
        assert!(
            growth
                .evidence
                .contains(&("growth".to_string(), "19.5 → 22.4 GiB".to_string())),
            "{:?}",
            growth.evidence
        );

        // Without coverage events nothing says the dip is a missing node, and
        // the halved sums hide the leak.
        let unmarked = run(&[]);
        assert!(unmarked.findings.iter().all(|f| f.id != "vram_growth"));
    }

    #[test]
    fn mig_capacity_and_device_series_skip_covered_parents() {
        let at = iso(0);
        let mut parent = gpu_row(&at, "node-01", "GPU-P", "40");
        parent.memory_total_mib = Some("81920".to_string());
        parent.power_limit_w = Some("400".to_string());
        let mut slice: GpuDeviceSampleRow = gpu_row(&at, "node-01", "MIG-1", "70");
        slice.device_kind = Some("mig".to_string());
        slice.parent_uuid = Some("GPU-P".to_string());
        let plain = gpu_row(&at, "node-02", "", "20");
        let rows = vec![parent, slice, plain];

        let capacity = fleet_capacity_by_ts(&rows);
        let cap = capacity.values().next().copied().unwrap();
        // Slice (40960) + node-02 GPU (40960); the covered parent is skipped.
        assert_eq!(cap.vram_total_mib, Some(81920.0));
        // Parent (400) + node-02 GPU (300); the slice carries no board power.
        assert_eq!(cap.power_limit_w, Some(700.0));

        let series = build_device_series(&rows);
        let keys: Vec<(&str, &str)> = series
            .iter()
            .map(|s| (s.node.as_str(), s.device.as_str()))
            .collect();
        assert_eq!(keys, [("node-01", "MIG-1"), ("node-02", "gpu:0")]);
        // No row records an index: the slice is named after its board's
        // key, and the device without index and UUID is GPU 0.
        let names: Vec<&str> = series.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["GPU-P slice 0", "GPU 0"]);

        // The fleet series replaces the parent's readings by the slice's:
        // utilization (70 + 20) / 2, memory 1024 + 1024, power 100 + 100.
        let ticks = build_aligned_ticks(&rows, &[], &[], T0, 5, Some(5)).ticks;
        assert_eq!(ticks.len(), 1);
        assert_eq!(ticks[0].gpu_util_mean_pct, Some(45.0));
        assert_eq!(ticks[0].gpu_util_min_pct, Some(20.0));
        assert_eq!(ticks[0].vram_used_mib, Some(2048.0));
        assert_eq!(ticks[0].gpu_power_total_w, Some(200.0));
    }

    #[test]
    fn duplicate_same_second_gpu_rows_do_not_double_count_capacity_or_power() {
        let at = iso(0);
        let mut first = gpu_row(&at, "node-01", "GPU-0", "0");
        first.memory_used_mib = Some("626".to_string());
        first.memory_total_mib = Some("24564".to_string());
        first.power_draw_w = Some("257.06".to_string());
        first.power_limit_w = Some("450.00".to_string());
        let mut second = first.clone();
        second.power_draw_w = Some("122.31".to_string());
        let rows = vec![first, second];

        let capacity = fleet_capacity_by_ts(&rows);
        let cap = capacity.values().next().copied().unwrap();
        assert_eq!(cap.vram_total_mib, Some(24564.0));
        assert_eq!(cap.power_limit_w, Some(450.0));

        let build = build_aligned_ticks(&rows, &[], &[], T0, 1, Some(1));
        assert_eq!(build.ticks.len(), 1);
        assert_eq!(build.ticks[0].vram_used_mib, Some(626.0));
        assert_eq!(build.ticks[0].gpu_power_total_w, Some(122.31));
        assert_eq!(build.percentiles.power_limit_w, Some(450.0));
        assert_eq!(build.percentiles.vram_total_gib, Some(23.9883));
        assert_eq!(build.percentiles.vram_used_peak_gib, Some(0.6113));
        assert_eq!(build.percentiles.vram_total_mib, Some(24564.0));
        assert_eq!(build.percentiles.vram_used_peak_mib, Some(626.0));
    }

    #[test]
    fn mig_slices_as_the_sampler_writes_them_count_their_parent_exactly_once() {
        // gpu01: the parent still reports utilization. gpu02: MIG mode hides
        // the parent's utilization, as `nvidia-smi` does on real hardware.
        // Either way the slices carry no metrics of their own.
        let mut rows = Vec::new();
        for offset in [0, 5] {
            let at = iso(offset);
            rows.push(sampler_physical_row(
                &at,
                "gpu01",
                "GPU-aaaa-0000",
                Some("40"),
                "20480",
            ));
            rows.push(sampler_mig_row(
                &at,
                "gpu01",
                "GPU-aaaa-0000",
                "MIG-1111-0000",
            ));
            rows.push(sampler_mig_row(
                &at,
                "gpu01",
                "GPU-aaaa-0000",
                "MIG-2222-0000",
            ));
            rows.push(sampler_physical_row(
                &at,
                "gpu02",
                "GPU-bbbb-0000",
                None,
                "10240",
            ));
            rows.push(sampler_mig_row(
                &at,
                "gpu02",
                "GPU-bbbb-0000",
                "MIG-3333-0000",
            ));
        }
        assert!(rows.iter().filter(|row| is_mig_slice_row(row)).count() == 6);

        let telemetry = derive_run_telemetry(&input(&rows, T0 + 5, 5));

        // Fleet series: each physical GPU counts once, never zero times and
        // never once per slice.
        assert_eq!(telemetry.ticks.len(), 2);
        for tick in &telemetry.ticks {
            assert_eq!(tick.gpu_util_mean_pct, Some(40.0));
            assert_eq!(tick.gpu_util_min_pct, Some(40.0));
            assert_eq!(tick.gpu_util_max_pct, Some(40.0));
            assert_eq!(tick.vram_used_mib, Some(30720.0));
            assert_eq!(tick.gpu_power_total_w, Some(371.0));
        }
        assert_eq!(
            telemetry.fleet_capacity.get(&T0).copied(),
            Some(FleetCapacity {
                vram_total_mib: Some(163_840.0),
                power_limit_w: Some(800.0),
            })
        );

        // Device series: one per physical GPU, none for the value-less slices.
        // A MIG-enabled board is named by its own index like any board.
        assert_eq!(
            telemetry.device_series,
            [
                DeviceSeries {
                    node: "gpu01".to_string(),
                    device: "GPU-aaaa-0000".to_string(),
                    name: "GPU 0".to_string(),
                    index: Some(0),
                    samples: vec![(T0, 40.0), (T0 + 5, 40.0)],
                },
                DeviceSeries {
                    node: "gpu02".to_string(),
                    device: "GPU-bbbb-0000".to_string(),
                    name: "GPU 0".to_string(),
                    index: Some(0),
                    samples: Vec::new(),
                },
            ]
        );
        assert_eq!(telemetry.sampling.observed_nodes, 2);
        assert_eq!(telemetry.sampling.sample_count, 2);

        // Both boards are MIG-enabled: slices name them as their parent. The
        // slices are counted once each, however many samples name them.
        assert_eq!(
            telemetry.mig_boards,
            [
                MigBoard {
                    node: "gpu01".to_string(),
                    device: "GPU-aaaa-0000".to_string(),
                    slices_by_profile: vec![("3g.40gb".to_string(), 2)],
                },
                MigBoard {
                    node: "gpu02".to_string(),
                    device: "GPU-bbbb-0000".to_string(),
                    slices_by_profile: vec![("3g.40gb".to_string(), 1)],
                },
            ]
        );
    }

    #[test]
    fn mig_boards_count_distinct_slices_per_profile_and_need_a_named_parent() {
        let at = iso(0);
        let slice = |parent: Option<&str>, uuid: &str, profile: Option<&str>| {
            let mut row = sampler_mig_row(&at, "gpu01", "GPU-P", uuid);
            row.parent_uuid = parent.map(str::to_string);
            row.mig_profile = profile.map(str::to_string);
            row
        };
        let rows = vec![
            sampler_physical_row(&at, "gpu01", "GPU-P", None, "1024"),
            // A physical GPU nobody names as a parent is no MIG board.
            sampler_physical_row(&at, "gpu01", "GPU-Q", Some("50"), "1024"),
            slice(Some("GPU-P"), "MIG-b", Some("1g.10gb")),
            slice(Some("GPU-P"), "MIG-a", Some("3g.40gb")),
            slice(Some("GPU-P"), "MIG-c", Some("1g.10gb")),
            // The profile of a slice may be missing from one of its rows, or
            // from all of them.
            slice(Some("GPU-P"), "MIG-c", None),
            slice(Some("GPU-P"), "MIG-d", Some("  ")),
            // A slice that names no parent describes no board.
            slice(None, "MIG-e", Some("3g.40gb")),
            slice(Some(" "), "MIG-f", Some("3g.40gb")),
        ];
        assert_eq!(
            build_mig_boards(&rows),
            [MigBoard {
                node: "gpu01".to_string(),
                device: "GPU-P".to_string(),
                slices_by_profile: vec![("1g.10gb".to_string(), 2), ("3g.40gb".to_string(), 1)],
            }]
        );
        assert!(build_mig_boards(&rows[..2]).is_empty());
    }

    #[test]
    fn declared_phase_intervals_pair_events_and_keep_open_phases_until_the_end() {
        let phase_row = |name: &str, track: &str, expect_idle: &[&str]| {
            serde_json::json!({
                "name": name,
                "track": track,
                "kind": "declared",
                "iteration_count": 1,
                "active": false,
                "overrun": false,
                "too_short": false,
                "expect_idle": expect_idle,
                "duration_seconds": 0.0,
                "observed_seconds": 0.0,
                "uncovered_seconds": 0.0,
                "degraded_coverage": false,
                "unobserved": false,
                "sub_interval": false
            })
        };
        let report = |source: &str| -> PhaseTelemetryReport {
            serde_json::from_value(serde_json::json!({
                "source": source,
                "sampler_interval_seconds": 5,
                "phases": [
                    phase_row("warmup", "main", &["gpu"]),
                    phase_row("eval", "main", &[]),
                    phase_row("checkpoint", "io", &["cpu"])
                ],
                "conservation": {
                    "main_track_duration_seconds": 0.0,
                    "unattributed_duration_seconds": 0.0,
                    "conserved_within_tolerance": true
                }
            }))
            .unwrap()
        };
        let event = |seq: u64, ts: u64, kind: &str, phase: &str, track: Option<&str>| -> JobEvent {
            let mut event = serde_json::json!({
                "seq": seq,
                "ts_unix": ts,
                "attempt": 0,
                "kind": kind,
                "phase": phase
            });
            if let Some(track) = track {
                event["track"] = serde_json::json!(track);
            }
            serde_json::from_value(event).unwrap()
        };
        let events = vec![
            event(1, 100, "phase.entered", "warmup", Some("main")),
            event(2, 110, "phase.exited", "warmup", Some("main")),
            event(3, 110, "phase.entered", "checkpoint", Some("io")),
            // No track means the `main` track; this phase never exits.
            event(4, 110, "phase.entered", "eval", None),
            event(5, 120, "phase.exited", "checkpoint", Some("io")),
            // An exit without an entry pairs with nothing.
            event(6, 130, "phase.exited", "ghost", Some("main")),
        ];

        let declared = report("declared");
        let intervals = declared_phase_intervals(Some(&declared), &events, 150);
        let interval =
            |name: &str, track: &str, start_unix: u64, end_unix: u64, gpu: bool, cpu: bool| {
                PhaseInterval {
                    name: name.to_string(),
                    track: track.to_string(),
                    start_unix,
                    end_unix,
                    expect_idle_gpu: gpu,
                    expect_idle_cpu: cpu,
                }
            };
        assert_eq!(
            intervals,
            [
                interval("warmup", "main", 100, 110, true, false),
                interval("eval", "main", 110, 150, false, false),
                interval("checkpoint", "io", 110, 120, false, true),
            ]
        );
        assert_eq!(intervals[1].rel_window(100), (10.0, 50.0));

        // Canonical lifecycle phases are not declared intervals.
        let canonical = report("canonical_builtin");
        assert!(declared_phase_intervals(Some(&canonical), &events, 150).is_empty());
        assert!(declared_phase_intervals(None, &events, 150).is_empty());
    }

    #[test]
    fn declared_idle_gpu_intervals_match_the_loaded_run_without_loading_it() {
        let snapshot_yaml = |stage_expect_idle: &str| {
            format!(
                "name: phased\nruntime:\n  backend: pyxis\n  gpu: auto\nx-slurm:\n  cache_dir: /shared/cache\n  phases:\n    - name: stage\n      enter: {{ type: marker }}\n      expect_idle: [{stage_expect_idle}]\n    - name: train\n      enter: {{ type: marker }}\n    - name: flush\n      track: io\n      enter: {{ type: marker }}\n      expect_idle: [cpu]\nservices:\n  app:\n    image: busybox\n    x-slurm:\n      failure_policy:\n        mode: fail_job\n"
            )
        };
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let mut record = write_run_with_an_outage_and_a_missed_stretch(&root, "4243");
        record.config_snapshot_yaml = Some(snapshot_yaml("gpu"));
        assert_eq!(
            load_declared_phases_for_record(None, &record, true).len(),
            3,
            "the snapshot must parse for this test to mean anything"
        );
        let event = |seq: u64, offset: u64, kind: &str, phase: &str, track: Option<&str>| {
            let mut event = serde_json::json!({
                "seq": seq,
                "ts_unix": T0 + offset,
                "attempt": 0,
                "kind": kind,
                "phase": phase
            });
            if let Some(track) = track {
                event["track"] = serde_json::json!(track);
            }
            format!("{event}\n")
        };
        let events = [
            event(1, 0, "phase.entered", "stage", Some("main")),
            event(2, 30, "phase.exited", "stage", Some("main")),
            // No track means the `main` track.
            event(3, 30, "phase.entered", "train", None),
            event(4, 40, "phase.entered", "flush", Some("io")),
            event(5, 45, "phase.exited", "flush", Some("io")),
            event(6, 60, "phase.exited", "train", None),
            // Entered a second time and still open at the end of the run.
            event(7, 60, "phase.entered", "stage", Some("main")),
        ]
        .concat();
        fs::write(
            root.join(".hpc-compose").join("4243").join("events.jsonl"),
            events,
        )
        .unwrap();

        let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
        let expected: Vec<PhaseInterval> = loaded
            .phase_intervals
            .iter()
            .filter(|interval| interval.expect_idle_gpu)
            .cloned()
            .collect();
        let intervals = declared_idle_gpu_intervals(&record, loaded.t_end_unix);
        assert_eq!(intervals, expected);
        assert_eq!(
            intervals
                .iter()
                .map(|interval| (
                    interval.name.as_str(),
                    interval.start_unix - T0,
                    interval.end_unix - T0
                ))
                .collect::<Vec<_>>(),
            [("stage", 0, 30), ("stage", 60, 90)]
        );

        // No declared phase expects an idle GPU: nothing, whatever the events.
        record.config_snapshot_yaml = Some(snapshot_yaml("cpu"));
        assert!(declared_idle_gpu_intervals(&record, loaded.t_end_unix).is_empty());
    }

    #[test]
    fn physical_gpu_count_counts_a_mig_board_once_and_skips_orphan_slices() {
        let at = iso(0);
        let mut rows = vec![
            sampler_physical_row(&at, "node01", "GPU-a", Some("80"), "1024"),
            sampler_physical_row(&at, "node01", "GPU-b", None, "1024"),
            // GPU-b is MIG-enabled: its two slices are that one board.
            sampler_mig_row(&at, "node01", "GPU-b", "MIG-b-0"),
            sampler_mig_row(&at, "node01", "GPU-b", "MIG-b-1"),
            // The same UUID on another node is another board.
            sampler_physical_row(&at, "node02", "GPU-a", Some("70"), "1024"),
            // A board that only its slices report still counts once.
            sampler_mig_row(&at, "node02", "GPU-c", "MIG-c-0"),
            sampler_mig_row(&at, "node02", "GPU-c", "MIG-c-1"),
        ];
        assert_eq!(physical_gpu_count(&rows), 4);
        // A slice that names no parent sits on an unknown board.
        rows.push(sampler_mig_row(&at, "node02", " ", "MIG-x-0"));
        assert_eq!(physical_gpu_count(&rows), 4);
        assert_eq!(physical_gpu_count(&[]), 0);
    }

    /// A physical GPU row with the given index and UUID (`None` writes
    /// `null`, as the sampler does for a value it could not read).
    fn indexed_row(
        offset: u64,
        node: &str,
        index: Option<&str>,
        uuid: Option<&str>,
        util: &str,
    ) -> GpuDeviceSampleRow {
        let mut row = gpu_row(&iso(offset), node, uuid.unwrap_or_default(), util);
        row.index = index.map(str::to_string);
        row.uuid = uuid.map(str::to_string);
        row
    }

    #[test]
    fn a_gpu_is_named_by_its_index_else_by_its_key_and_never_gpu_alone() {
        const UUID: &str = "GPU-5d3c2a1b-8f3e-4a8c-9d1e-6789abcdef01";
        let name = |index: Option<&str>, uuid: Option<&str>| {
            let row = indexed_row(0, "haicn0302", index, uuid, "50");
            device_display_name(row.index.as_deref(), &device_key_for_row(&row))
        };

        // With an index: the index, whatever the UUID is.
        assert_eq!(name(Some("2"), Some(UUID)), "GPU 2");
        assert_eq!(name(Some("2"), Some("gpu-07")), "GPU 2");
        assert_eq!(name(Some("2"), None), "GPU 2");
        assert_eq!(name(Some(" 10 "), Some("")), "GPU 10");
        // Without an index: the UUID, or the pseudonym of an export.
        assert_eq!(name(None, Some(UUID)), UUID);
        assert_eq!(name(Some("  "), Some("gpu-07")), "gpu-07");
        // With neither, the key is `gpu:0`.
        assert_eq!(name(None, None), "GPU 0");
        assert_eq!(name(Some(""), Some("")), "GPU 0");
        // The key of a device without a UUID names its index itself.
        assert_eq!(device_display_name(None, "idx:3"), "GPU 3");

        // The identity is untouched by any of this.
        let key = |index: Option<&str>, uuid: Option<&str>| {
            device_key_for_row(&indexed_row(0, "haicn0302", index, uuid, "50"))
        };
        assert_eq!(key(Some("2"), Some(UUID)), UUID);
        assert_eq!(key(Some("2"), None), "idx:2");
        assert_eq!(key(None, None), "gpu:0");

        assert_eq!(device_index_number(Some("9")), Some(9));
        assert_eq!(device_index_number(Some(" 10 ")), Some(10));
        assert_eq!(device_index_number(Some("")), None);
        assert_eq!(device_index_number(Some("1:0")), None);
        assert_eq!(device_index_number(None), None);
    }

    #[test]
    fn device_series_are_listed_by_index_number_and_keep_the_first_recorded_index() {
        let rows = vec![
            // On node-01 the UUIDs sort in the reverse order of the indices.
            indexed_row(0, "node-02", Some("0"), Some("GPU-00000000-aaaa"), "50"),
            indexed_row(0, "node-01", Some("10"), Some("GPU-11111111-aaaa"), "50"),
            indexed_row(0, "node-01", Some("9"), Some("GPU-22222222-aaaa"), "50"),
            indexed_row(0, "node-01", Some("2"), Some("GPU-99999999-aaaa"), "50"),
            // No row of this device records an index.
            indexed_row(0, "node-01", None, Some("GPU-33333333-aaaa"), "50"),
            // The rows of this device disagree: the first non-empty index
            // names it.
            indexed_row(0, "node-01", Some(""), Some("GPU-44444444-aaaa"), "50"),
            indexed_row(5, "node-01", Some("3"), Some("GPU-44444444-aaaa"), "50"),
            indexed_row(10, "node-01", Some("7"), Some("GPU-44444444-aaaa"), "50"),
        ];
        let series = build_device_series(&rows);
        let listed: Vec<(&str, &str, Option<u64>, &str)> = series
            .iter()
            .map(|s| (s.node.as_str(), s.name.as_str(), s.index, s.device.as_str()))
            .collect();
        assert_eq!(
            listed,
            [
                ("node-01", "GPU 2", Some(2), "GPU-99999999-aaaa"),
                ("node-01", "GPU 3", Some(3), "GPU-44444444-aaaa"),
                ("node-01", "GPU 9", Some(9), "GPU-22222222-aaaa"),
                // As a number: 10 comes after 9.
                ("node-01", "GPU 10", Some(10), "GPU-11111111-aaaa"),
                // Without an index: last on its node, named by its key.
                ("node-01", "GPU-33333333-aaaa", None, "GPU-33333333-aaaa"),
                ("node-02", "GPU 0", Some(0), "GPU-00000000-aaaa"),
            ]
        );
        // The rows of one device stay one series, whatever index they state.
        assert_eq!(series[1].samples.len(), 3);
    }

    #[test]
    fn uneven_gpu_finding_names_the_device_by_node_and_index_on_real_uuids() {
        // (node, index, UUID as NVIDIA reports it). Within a node the UUIDs
        // are in no index order.
        const FLEET: [(&str, &str, &str); 8] = [
            ("haicn0301", "0", "GPU-e66a7d6a-9b8c-4d7e-a6f5-123456789abc"),
            ("haicn0301", "1", "GPU-a828197f-3c1d-4e5f-8a90-0123456789ab"),
            ("haicn0301", "2", "GPU-6c420054-7d6e-4f5a-8b9c-3456789abcde"),
            ("haicn0301", "3", "GPU-47579a8b-1f2e-4c3d-b4a5-23456789abcd"),
            ("haicn0302", "0", "GPU-ff35e575-2a3b-4c4d-9e5f-456789abcdef"),
            ("haicn0302", "1", "GPU-6b8548a8-5c6d-4e7f-8091-56789abcdef0"),
            ("haicn0302", "2", "GPU-5d3c2a1b-8f3e-4a8c-9d1e-6789abcdef01"),
            ("haicn0302", "3", "GPU-2578929d-0a1b-4c2d-8e3f-789abcdef012"),
        ];
        let mut rows = Vec::new();
        for tick in 0..24_u64 {
            for (node, index, uuid) in FLEET {
                let util = if (node, index) == ("haicn0302", "2") {
                    "58"
                } else {
                    "89"
                };
                rows.push(indexed_row(tick * 5, node, Some(index), Some(uuid), util));
            }
        }
        let telemetry = derive_run_telemetry(&input(&rows, T0 + 115, 5));

        let finding = telemetry
            .findings
            .iter()
            .find(|finding| finding.id == "gpu_imbalance")
            .expect("uneven GPU utilization reported");
        assert_eq!(
            finding.summary,
            "haicn0302 GPU 2 averages 58%, 31 pp below the median GPU (89%); the typical spread \
             across GPUs is 31 pp. Check data sharding, rank placement, or a straggling node."
        );
        assert!(
            finding
                .evidence
                .contains(&("lagging".to_string(), "haicn0302 GPU 2".to_string())),
            "{:?}",
            finding.evidence
        );
        assert_eq!(
            finding.short_summary,
            "haicn0302 GPU 2 runs 31 pp below median"
        );
        for finding in &telemetry.findings {
            let text = format!("{finding:?}");
            assert!(!text.contains("GPU-"), "a device key is shown: {text}");
        }

        // The series and the per-device means are in index order, each still
        // keyed by its UUID.
        let expected: Vec<(&str, String, &str)> = FLEET
            .iter()
            .map(|(node, index, uuid)| (*node, format!("GPU {index}"), *uuid))
            .collect();
        let series: Vec<(&str, String, &str)> = telemetry
            .device_series
            .iter()
            .map(|s| (s.node.as_str(), s.name.clone(), s.device.as_str()))
            .collect();
        assert_eq!(series, expected);
        let means: Vec<(&str, String, &str)> = telemetry
            .device_active_means
            .iter()
            .map(|m| (m.node.as_str(), m.name.clone(), m.device.as_str()))
            .collect();
        assert_eq!(means, expected);
    }

    #[test]
    fn mig_slices_that_report_utilization_are_named_after_their_board() {
        let at = iso(0);
        let physical = |index: &str, uuid: &str, util: Option<&str>| {
            let mut row = sampler_physical_row(&at, "gpu01", uuid, util, "1024");
            row.index = Some(index.to_string());
            row
        };
        let slice = |parent: Option<&str>, uuid: &str, index: &str| {
            let mut row = sampler_mig_row(&at, "gpu01", "GPU-P", uuid);
            row.parent_uuid = parent.map(str::to_string);
            row.index = Some(index.to_string());
            row.utilization_gpu = Some("60".to_string());
            row
        };
        let rows = vec![
            physical("0", "GPU-zzzz", Some("80")),
            // GPU 1 is MIG-enabled; the sampler lists its slices in this
            // order.
            physical("1", "GPU-P", None),
            slice(Some("GPU-P"), "MIG-zzzz", "1:0"),
            slice(Some("GPU-P"), "MIG-aaaa", "1:1"),
            physical("2", "GPU-aaaa", Some("80")),
            // A slice that names no board cannot be named after one.
            slice(None, "MIG-orphan", "3:0"),
        ];
        let series = build_device_series(&rows);
        let listed: Vec<(&str, Option<u64>, &str)> = series
            .iter()
            .map(|s| (s.name.as_str(), s.index, s.device.as_str()))
            .collect();
        assert_eq!(
            listed,
            [
                ("GPU 0", Some(0), "GPU-zzzz"),
                // The slices stand in for their board, at its place in the
                // list. They share its index number, so their keys decide
                // which of them comes first.
                ("GPU 1 slice 1", Some(1), "MIG-aaaa"),
                ("GPU 1 slice 0", Some(1), "MIG-zzzz"),
                ("GPU 2", Some(2), "GPU-aaaa"),
                ("MIG-orphan", None, "MIG-orphan"),
            ]
        );

        // The board itself is named by its index like any other board.
        let board_only = build_device_series(&rows[..2]);
        assert_eq!(
            board_only
                .iter()
                .map(|s| (s.name.as_str(), s.device.as_str()))
                .collect::<Vec<_>>(),
            [("GPU 0", "GPU-zzzz"), ("GPU 1", "GPU-P")]
        );
    }

    #[test]
    fn coverage_windows_follow_the_gpu_collector_and_grade_each_tick() {
        let event = |ts: u64, collector: &str, scope: &str, observed: u32, degraded: bool| {
            serde_json::from_value::<CoverageEvent>(serde_json::json!({
                "ts": ts,
                "collector": collector,
                "scope": scope,
                "expected_nodes": 2,
                "observed_nodes": observed,
                "degraded": degraded
            }))
            .unwrap()
        };
        let events = vec![
            event(T0, "gpu", "allocation", 2, false),
            event(T0, "cpu", "allocation", 2, false),
            event(T0 + 5, "gpu", "allocation", 1, true),
            event(T0 + 10, "gpu", "unknown", 0, true),
            event(T0 + 15, "gpu", "allocation", 2, false),
        ];
        let windows = build_coverage_windows(&events, T0, T0 + 20, Some(5));
        let summary: Vec<(f64, f64, f64, &str)> = windows
            .iter()
            .map(|w| {
                (
                    w.start_rel_s,
                    w.end_rel_s,
                    w.observed_fraction,
                    w.collector.as_str(),
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                (0.0, 5.0, 1.0, "gpu"),
                (5.0, 10.0, 0.5, "gpu"),
                (10.0, 15.0, 0.0, "gpu"),
                (15.0, 20.0, 1.0, "gpu"),
            ]
        );
        assert!(build_coverage_windows(&[], T0, T0 + 20, Some(5)).is_empty());
    }

    #[test]
    fn a_ten_minute_hole_between_complete_ticks_is_a_not_observed_coverage_window() {
        let tick = |ts: u64| {
            serde_json::from_value::<CoverageEvent>(serde_json::json!({
                "ts": ts,
                "collector": "gpu",
                "scope": "allocation",
                "expected_nodes": 1,
                "observed_nodes": 1,
                "degraded": false
            }))
            .unwrap()
        };
        // Ticks every 5 s, except that nothing was recorded between +10 s
        // and +610 s.
        let events: Vec<CoverageEvent> = [0, 5, 10, 610, 615, 620]
            .into_iter()
            .map(|offset| tick(T0 + offset))
            .collect();
        let shape = |windows: &[CoverageWindow]| -> Vec<(f64, f64, f64)> {
            windows
                .iter()
                .map(|w| (w.start_rel_s, w.end_rel_s, w.observed_fraction))
                .collect()
        };

        let windows = build_coverage_windows(&events, T0, T0 + 620, Some(5));
        assert_eq!(
            shape(&windows),
            [
                (0.0, 5.0, 1.0),
                (5.0, 10.0, 1.0),
                // The tick at +10 s accounts for one interval ...
                (10.0, 15.0, 1.0),
                // ... and nobody observed the rest of the stretch.
                (15.0, 610.0, 0.0),
                (610.0, 615.0, 1.0),
                (615.0, 620.0, 1.0),
            ]
        );
        assert_eq!(windows[3].reason.as_deref(), Some(SAMPLER_STALL_REASON));
        assert!(windows[3].degraded);
        assert_eq!(longest_outage_seconds(&windows), 595.0);

        // A stretch of exactly two intervals is ordinary jitter, and without
        // a recorded sampler interval nothing is ever a stall.
        let jitter: Vec<CoverageEvent> = [0, 10, 15].into_iter().map(|o| tick(T0 + o)).collect();
        assert_eq!(
            shape(&build_coverage_windows(&jitter, T0, T0 + 15, Some(5))),
            [(0.0, 10.0, 1.0), (10.0, 15.0, 1.0)]
        );
        assert_eq!(
            shape(&build_coverage_windows(&events, T0, T0 + 620, None)),
            [
                (0.0, 5.0, 1.0),
                (5.0, 10.0, 1.0),
                (10.0, 610.0, 1.0),
                (610.0, 615.0, 1.0),
                (615.0, 620.0, 1.0),
            ]
        );
    }

    #[test]
    fn partial_windows_are_those_with_fewer_nodes_than_the_best_covered_ones() {
        let windows = [
            coverage_window(0.0, 10.0, 1.0),
            coverage_window(10.0, 20.0, 0.5),
            coverage_window(20.0, 30.0, 0.0),
            coverage_window(30.0, 40.0, 1.0),
        ];
        let best = best_observed_fraction(&windows);
        assert_eq!(best, 1.0);
        let partial = |offset: u64| tick_has_partial_node_coverage(&windows, best, T0 + offset);
        assert!(!partial(5));
        assert!(partial(12));
        // An outage is not observed at all, which is a different state.
        assert!(!partial(25));
        assert!(!partial(35));

        // A run seen on the same share of its nodes throughout has no
        // partial window: nothing in it was observed any better.
        let batch_node_only = [
            coverage_window(0.0, 10.0, 0.5),
            coverage_window(10.0, 20.0, 0.5),
        ];
        let best = best_observed_fraction(&batch_node_only);
        assert!(!tick_has_partial_node_coverage(
            &batch_node_only,
            best,
            T0 + 5
        ));
        assert_eq!(best_observed_fraction(&[]), 0.0);
    }

    #[test]
    fn outage_lengths_percentiles_and_rounding_are_stable() {
        let windows = [
            coverage_window(0.0, 5.0, 0.0),
            coverage_window(5.0, 10.0, 0.0),
            coverage_window(10.0, 20.0, 1.0),
            coverage_window(20.0, 23.0, 0.0),
        ];
        assert_eq!(longest_outage_seconds(&windows), 10.0);
        assert_eq!(longest_outage_seconds(&[]), 0.0);

        assert_eq!(percentile_linear(&[], 50.0), None);
        assert_eq!(percentile_linear(&[4.0, 1.0, 3.0, 2.0], 50.0), Some(2.5));
        let p95 = percentile_linear(&[1.0, 2.0, 3.0, 4.0, 5.0], 95.0).unwrap();
        assert!((p95 - 4.8).abs() < 1e-9, "{p95}");
        assert_eq!(nearest_distance(&[10, 20, 30], 24), 4);
        assert_eq!(nearest_distance(&[10, 20, 30], 5), 5);
        assert_eq!(nearest_distance(&[10, 20, 30], 40), 10);
        assert_eq!(nearest_distance(&[], 1), u64::MAX);

        assert_eq!(round2(1.005_1), 1.01);
        assert_eq!(round2(-0.001).to_bits(), 0.0_f64.to_bits());
        assert_eq!(round4(0.123_45), 0.1235);
        assert_eq!(parse_metric_f64(Some(" 85 % ")), Some(85.0));
        assert_eq!(parse_metric_f64(Some("4096 MiB")), Some(4096.0));
        assert_eq!(parse_metric_f64(Some("185.5 W")), Some(185.5));
        assert_eq!(parse_metric_f64(Some("[N/A]")), None);
        assert_eq!(parse_metric_f64(Some("N/A")), None);
        assert_eq!(parse_metric_f64(None), None);
    }

    /// Writes a 90-second single-GPU run sampled every 5 s as a tracked job
    /// under `root/.hpc-compose`, with one recorded outage (+20 s to +40 s:
    /// the sampler ran and saw no node) and one missed stretch (+45 s to
    /// +80 s: the sampler recorded nothing at all).
    fn write_run_with_an_outage_and_a_missed_stretch(
        root: &Path,
        job_id: &str,
    ) -> SubmissionRecord {
        let job_dir = root.join(".hpc-compose").join(job_id);
        let metrics_dir = job_dir.join("metrics");
        let logs_dir = job_dir.join("logs");
        for dir in [&metrics_dir, &logs_dir] {
            fs::create_dir_all(dir).unwrap();
        }
        let state = serde_json::json!({
            "state_schema_version": 1,
            "revision": 2,
            "updated_at_unix": T0 + 90,
            "backend": "slurm",
            "job_status": "completed",
            "lifecycle": "terminal",
            "job_started_at": T0,
            "job_finished_at": T0 + 90,
            "services": [{
                "service_name": "app",
                "started_at": T0,
                "finished_at": T0 + 90,
                "completed_successfully": true,
                "last_exit_code": 0
            }]
        });
        fs::write(job_dir.join("state.json"), state.to_string()).unwrap();
        let started = serde_json::json!({
            "seq": 1,
            "ts_unix": T0,
            "attempt": 0,
            "kind": "job.started"
        });
        fs::write(job_dir.join("events.jsonl"), format!("{started}\n")).unwrap();
        let meta = serde_json::json!({
            "interval_seconds": 5,
            "collectors": [{
                "name": "gpu",
                "enabled": true,
                "available": true,
                "coverage": {
                    "scope": "allocation",
                    "expected_nodes": 1,
                    "observed_nodes": 1,
                    "degraded": true,
                    "notes": []
                }
            }]
        });
        fs::write(metrics_dir.join("meta.json"), meta.to_string()).unwrap();

        let mut gpu_lines = String::new();
        let mut coverage_lines = String::new();
        for step in (0..=90_u64).step_by(5) {
            if (50..=75).contains(&step) {
                continue;
            }
            let observed = !(20..=35).contains(&step);
            let coverage = serde_json::json!({
                "sampled_at": iso(step),
                "ts": T0 + step,
                "collector": "gpu",
                "scope": if observed { "allocation" } else { "unknown" },
                "expected_nodes": 1,
                "observed_nodes": u32::from(observed),
                "degraded": !observed
            });
            coverage_lines.push_str(&format!("{coverage}\n"));
            if observed {
                let row = serde_json::json!({
                    "sampled_at": iso(step),
                    "node": "node-01",
                    "index": "0",
                    "uuid": "gpu-01",
                    "utilization_gpu": "85",
                    "memory_used_mib": "4096",
                    "memory_total_mib": "81920",
                    "power_draw_w": "200.0",
                    "power_limit_w": "400.0"
                });
                gpu_lines.push_str(&format!("{row}\n"));
            }
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
        fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).unwrap();

        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "backend": "slurm",
            "kind": "main",
            "job_id": job_id,
            "submitted_at": T0,
            "compose_file": root.join("compose.yaml"),
            "submit_dir": root,
            "script_path": root.join("job.sbatch"),
            "cache_dir": root.join("cache"),
            "batch_log": logs_dir.join("batch.out"),
            "service_logs": { "app": logs_dir.join("app.log") },
            "config_snapshot_yaml": "name: headline\nservices:\n  app:\n    image: busybox\n"
        }))
        .unwrap()
    }

    #[test]
    fn headline_states_uptime_gaps_and_sampling_of_a_run_with_an_outage_and_a_missed_stretch() {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let record = write_run_with_an_outage_and_a_missed_stretch(&root, "4242");

        let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
        assert_eq!((loaded.t0_unix, loaded.t_end_unix), (T0, T0 + 90));
        assert!(loaded.phase_intervals.is_empty());
        assert_eq!(loaded.display.gpu_rows.len(), 9);

        let headline = loaded.headline();
        assert_eq!(headline.interval_seconds, 5);
        assert_eq!(headline.sample_count, 9);
        assert_eq!(headline.observed_nodes, 1);
        assert_eq!(headline.expected_nodes, 1);
        // The missed stretch (ticks 35 s apart, so 30 s without a sampler
        // tick) is longer than the recorded outage (20 s). It is a coverage
        // window of its own, not observed, right after the one interval the
        // last tick before it accounts for.
        let stalled: Vec<(f64, f64, f64)> = loaded
            .telemetry
            .coverage_windows
            .iter()
            .filter(|window| window.reason.as_deref() == Some(SAMPLER_STALL_REASON))
            .map(|window| {
                (
                    window.start_rel_s,
                    window.end_rel_s,
                    window.observed_fraction,
                )
            })
            .collect();
        assert_eq!(stalled, [(50.0, 80.0, 0.0)]);
        assert_eq!(
            longest_outage_seconds(&loaded.telemetry.coverage_windows),
            30.0
        );
        assert_eq!(headline.largest_gap_s, 30.0);
        assert_eq!(
            headline.allocation_evidence,
            Some(AllocationEvidence::LowerBound)
        );

        // The run summary counts both as not observed: the recorded outage
        // (20 s) and the missed stretch beyond one interval (30 s), 50 of
        // 90 s. Raw observed ratio 40/90 = 44.44...% floors to 44.4%.
        assert_eq!(headline.unobserved_seconds, Some(50.0));
        assert_eq!(headline.telemetry_uptime_pct, Some(44.4));
        // The largest gap is part of the unobserved time, never more.
        assert!(headline.largest_gap_s <= headline.unobserved_seconds.unwrap());

        // The headline repeats the run summary and the sampling summary; it
        // never recomputes them.
        let summary = loaded.snapshot.summary.as_ref().unwrap();
        assert_eq!(headline.unobserved_seconds, Some(summary.uncovered_seconds));
        assert_eq!(
            headline.telemetry_uptime_pct,
            loaded.telemetry.sampling.telemetry_uptime_pct
        );
        assert_eq!(
            headline.largest_gap_s,
            loaded.telemetry.sampling.largest_gap_s
        );
    }

    #[test]
    fn largest_gap_matches_coverage_outage_when_a_timeout_arrives_with_jitter() {
        // Last healthy sample at +30s; timeout recorded 6s later (+36s, within
        // the 2*dt jitter tolerance) and recovery at +64s (+28s outage). Raw
        // sample spacing is 34s (34 - 5 = 29s), which must not exceed the
        // 28s coverage outage drawn on the chart or the run's uncovered time.
        let gpu_rows = vec![
            gpu_row(&iso(0), "node-01", "gpu-01", "80"),
            gpu_row(&iso(30), "node-01", "gpu-01", "80"),
            gpu_row(&iso(64), "node-01", "gpu-01", "80"),
        ];
        let coverage = vec![
            CoverageEvent {
                ts: T0,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 1,
                observed_nodes: 1,
                degraded: false,
                reason: None,
            },
            CoverageEvent {
                ts: T0 + 30,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 1,
                observed_nodes: 1,
                degraded: false,
                reason: None,
            },
            CoverageEvent {
                ts: T0 + 36,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::Unknown,
                expected_nodes: 1,
                observed_nodes: 0,
                degraded: true,
                reason: Some("sampler_timeout".to_string()),
            },
            CoverageEvent {
                ts: T0 + 64,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 1,
                observed_nodes: 1,
                degraded: false,
                reason: None,
            },
        ];
        let derived = derive_run_telemetry(&RunTelemetryInput {
            coverage_events: &coverage,
            ..input(&gpu_rows, T0 + 64, 5)
        });
        assert_eq!(longest_outage_seconds(&derived.coverage_windows), 28.0);
        assert_eq!(derived.sampling.largest_gap_s, 28.0);
    }

    #[test]
    fn telemetry_uptime_pct_floors_raw_ratio_and_never_rounds_gapped_run_to_100() {
        // Direct derivation caps `< 1.0` coverage ratios at 99.9%.
        let derived = derive_run_telemetry(&RunTelemetryInput {
            coverage_ratio: Some(0.9999),
            ..input(&[], T0 + 10_000, 5)
        });
        assert_eq!(derived.sampling.telemetry_uptime_pct, Some(99.9));

        let complete = derive_run_telemetry(&RunTelemetryInput {
            coverage_ratio: Some(1.0),
            ..input(&[], T0 + 10_000, 5)
        });
        assert_eq!(complete.sampling.telemetry_uptime_pct, Some(100.0));

        // End-to-end load: 10,000 s run with a 5 s outage (9995 / 10000 = 99.95%)
        // floors to 99.9% instead of rounding up to 100.0%.
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let record = write_run_with_an_outage_and_a_missed_stretch(&root, "4244");
        let job_dir = root.join(".hpc-compose").join("4244");
        let metrics_dir = job_dir.join("metrics");
        let state = serde_json::json!({
            "state_schema_version": 1,
            "revision": 2,
            "updated_at_unix": T0 + 10_000,
            "backend": "slurm",
            "job_status": "completed",
            "lifecycle": "terminal",
            "job_started_at": T0,
            "job_finished_at": T0 + 10_000,
            "services": [{
                "service_name": "app",
                "started_at": T0,
                "finished_at": T0 + 10_000,
                "completed_successfully": true,
                "last_exit_code": 0
            }]
        });
        fs::write(job_dir.join("state.json"), state.to_string()).unwrap();
        let mut cov = String::new();
        for step in (0..=10_000_u64).step_by(5) {
            let observed = step != 500;
            cov.push_str(&format!(
                "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"{}\",\"expected_nodes\":1,\
                 \"observed_nodes\":{},\"degraded\":{}}}\n",
                T0 + step,
                if observed { "allocation" } else { "unknown" },
                u32::from(observed),
                !observed
            ));
        }
        fs::write(metrics_dir.join("coverage.jsonl"), cov).unwrap();
        let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
        assert_eq!(loaded.headline().telemetry_uptime_pct, Some(99.9));
    }

    #[test]
    fn cpu_only_coverage_skips_zero_observation_gpu_collector_and_exposes_unobserved_tail() {
        let cov = |ts: u64, collector: &str, scope: &str, observed: u32, degraded: bool| {
            serde_json::from_value::<CoverageEvent>(serde_json::json!({
                "ts": ts,
                "collector": collector,
                "scope": scope,
                "expected_nodes": 1,
                "observed_nodes": observed,
                "degraded": degraded
            }))
            .unwrap()
        };
        // CPU-only run: GPU collector always reports 0 observed nodes while CPU
        // collector observes node-01 cleanly.
        let cpu_only = vec![
            cov(T0, "gpu", "unknown", 0, true),
            cov(T0, "cpu", "allocation", 1, false),
            cov(T0 + 5, "gpu", "unknown", 0, true),
            cov(T0 + 5, "cpu", "allocation", 1, false),
            cov(T0 + 10, "gpu", "unknown", 0, true),
            cov(T0 + 10, "cpu", "allocation", 1, false),
        ];
        let windows = build_coverage_windows(&cpu_only, T0, T0 + 15, Some(5));
        assert_eq!(windows.len(), 3);
        assert!(windows.iter().all(|w| w.collector == "cpu"));
        assert!(windows.iter().all(|w| w.observed_fraction == 1.0));

        // Unobserved tail (> 2 * interval): last event at +10 s, run ends at +60 s.
        // Credits [10, 15] to the last event and emits an explicit [15, 60] outage tail.
        let tail_windows = build_coverage_windows(&cpu_only, T0, T0 + 60, Some(5));
        let shape: Vec<(f64, f64, f64, Option<&str>)> = tail_windows
            .iter()
            .map(|w| {
                (
                    w.start_rel_s,
                    w.end_rel_s,
                    w.observed_fraction,
                    w.reason.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            shape,
            [
                (0.0, 5.0, 1.0, None),
                (5.0, 10.0, 1.0, None),
                (10.0, 15.0, 1.0, None),
                (15.0, 60.0, 0.0, Some(UNOBSERVED_TAIL_REASON)),
            ]
        );
        // Within 2 * interval (+10 s to +20 s), no tail gap is emitted.
        let short_tail = build_coverage_windows(&cpu_only, T0, T0 + 20, Some(5));
        assert!(short_tail.iter().all(|w| w.observed_fraction == 1.0));
    }

    #[test]
    fn fleet_percentiles_use_individual_observations() {
        let ticks = vec![AlignedTick {
            bucket: None,
            ts_unix: T0,
            rel_s: 0.0,
            gpu_util_mean_pct: Some(50.0),
            gpu_util_min_pct: None,
            gpu_util_max_pct: None,
            gpu_power_total_w: Some(200.0),
            vram_used_mib: Some(4096.0),
            cpu_util_mean_pct: Some(25.0),
        }];
        let pcts = build_metric_percentiles(&ticks, &BTreeMap::new(), None);
        assert_eq!(pcts.vram_used_peak_gib, Some(4.0));
        assert_eq!(pcts.gpu_peak, Some(50.0));
        assert_eq!(pcts.cpu_peak, Some(25.0));
        assert_eq!(pcts.power_peak, Some(200.0));
    }

    #[test]
    fn prebucketing_preserves_explicit_gaps_full_res_peak_vram_and_partial_coverage() {
        let sample_tick = |offset: u64, util: Option<f64>, vram: Option<f64>| AlignedTick {
            bucket: None,
            ts_unix: T0 + offset,
            rel_s: offset as f64,
            gpu_util_mean_pct: util,
            gpu_util_min_pct: util,
            gpu_util_max_pct: util,
            vram_used_mib: vram,
            gpu_power_total_w: util.map(|_| 200.0),
            cpu_util_mean_pct: None,
        };
        let gap_marker = |offset: u64| AlignedTick {
            bucket: None,
            ts_unix: T0 + offset,
            rel_s: offset as f64,
            gpu_util_mean_pct: None,
            gpu_util_min_pct: None,
            gpu_util_max_pct: None,
            vram_used_mib: None,
            gpu_power_total_w: None,
            cpu_util_mean_pct: None,
        };

        // Two contiguous runs separated by an explicit gap marker, plus a
        // VRAM-only tick (must NOT be classified as a gap marker).
        let mut raw = Vec::new();
        for i in 0..6_u64 {
            raw.push(sample_tick(i * 5, Some(80.0), Some(10_000.0)));
        }
        raw.push(gap_marker(50));
        for i in 0..5_u64 {
            raw.push(sample_tick(80 + i * 5, Some(70.0), Some(12_000.0)));
        }
        raw.push(sample_tick(105, None, Some(15_000.0)));
        assert!(!raw.last().unwrap().is_gap_marker());

        // Partial coverage covers only [0, 10) -> first bucket's midpoint is at
        // +5 s (or +10 s if stride=3), so bucket 0 MUST stay partial.
        let windows = [
            coverage_window(0.0, 5.0, 0.5),
            coverage_window(5.0, 120.0, 1.0),
        ];
        let bucketed = prebucket_aligned_ticks(&raw, 12, &windows, 1.0, 4);
        // Stride = (12 / 4).max(2) = 3:
        // run 1 (6 ticks) -> 2 buckets, explicit gap marker verbatim, run 2 (6 ticks) -> 2 buckets.
        assert_eq!(bucketed.len(), 5);
        assert!(bucketed[2].is_gap_marker());
        assert_eq!(bucketed[2].ts_unix, T0 + 50);
        // Bucket 0 covers raw ticks [0, 5, 10] with midpoint at +5 s (full coverage),
        // yet raw tick at +0 s was partial, so partial_coverage is preserved!
        assert!(bucketed[0].bucket.unwrap().partial_coverage);
        assert!(!bucketed[1].bucket.unwrap().partial_coverage);
        assert_eq!(bucketed[0].gpu_power_total_w, None);
        assert_eq!(bucketed[0].vram_used_mib, None);
        let (pattern_ticks, _) =
            build_pattern_inputs(&bucketed, &BTreeMap::new(), &[], &windows, T0, 15);
        assert!(pattern_ticks[0].partial_coverage);
        assert!(!pattern_ticks[1].partial_coverage);

        // Full-resolution peak VRAM survives pre-bucketing above 50k ticks.
        let count = PREBUCKET_TICK_THRESHOLD as u64 + 20;
        let spike_second = 1_000_u64;
        let long: Vec<GpuDeviceSampleRow> = (0..count)
            .map(|second| {
                let at = format!(
                    "2025-12-07T{:02}:{:02}:{:02}Z",
                    second / 3600,
                    second / 60 % 60,
                    second % 60
                );
                let mut row = gpu_row(&at, "node-01", "gpu-01", "60");
                if second == spike_second {
                    row.memory_used_mib = Some("75000".to_string());
                }
                row
            })
            .collect();
        let first_unix = parse_rfc3339_utc_unix("2025-12-07T00:00:00Z").unwrap();
        let telemetry = derive_run_telemetry(&RunTelemetryInput {
            t0_unix: first_unix,
            ..input(&long, first_unix + count - 1, 1)
        });
        assert!(telemetry.prebucketed);
        assert_eq!(telemetry.percentiles.vram_used_peak_gib, Some(73.2422));
        assert_eq!(telemetry.percentiles.vram_used_peak_mib, Some(75000.0));
        let bucketed_max = telemetry
            .ticks
            .iter()
            .filter_map(|t| t.vram_used_mib)
            .reduce(f64::max)
            .unwrap();
        assert!(
            bucketed_max < 75_000.0,
            "bucketed series averages spikes ({bucketed_max}), while full-res peak preserves 75000"
        );
    }

    #[test]
    fn pair_phase_events_closes_duplicate_and_same_track_active_phases() {
        let ev = |seq: u64, ts: u64, kind: &str, phase: &str, track: &str| -> JobEvent {
            serde_json::from_value(serde_json::json!({
                "seq": seq,
                "ts_unix": ts,
                "attempt": 0,
                "kind": kind,
                "phase": phase,
                "track": track
            }))
            .unwrap()
        };
        let events = vec![
            ev(1, 100, "phase.entered", "train", "main"),
            // Duplicate `phase.entered` for the same phase closes [100, 120].
            ev(2, 120, "phase.entered", "train", "main"),
            // Entering a peer phase on the same track closes [120, 140].
            ev(3, 140, "phase.entered", "eval", "main"),
            // A different track stays independent and does not close `eval`.
            ev(4, 150, "phase.entered", "ckpt", "io"),
            ev(5, 160, "phase.exited", "ckpt", "io"),
        ];
        let intervals = pair_phase_events(&events, 180, |_, _| &[]);
        let summary: Vec<(&str, &str, u64, u64)> = intervals
            .iter()
            .map(|iv| {
                (
                    iv.name.as_str(),
                    iv.track.as_str(),
                    iv.start_unix,
                    iv.end_unix,
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                ("train", "main", 100, 120),
                ("train", "main", 120, 140),
                ("eval", "main", 140, 180),
                ("ckpt", "io", 150, 160),
            ]
        );
    }

    #[test]
    fn load_run_telemetry_in_window_clips_series_and_supports_external_runtime_root() {
        let tmp = tempfile::tempdir().unwrap();
        let submit_dir = tmp.path().join("submit");
        let external_runtime = tmp.path().join("external-runtime");
        fs::create_dir_all(&submit_dir).unwrap();
        fs::create_dir_all(&external_runtime).unwrap();
        let mut record = write_run_with_an_outage_and_a_missed_stretch(&external_runtime, "4245");
        // Point `submit_dir` elsewhere while `runtime_root` holds the tracked job files.
        record.submit_dir = submit_dir.clone();
        record.compose_file = submit_dir.join("compose.yaml");
        record.runtime_root = Some(external_runtime.join(".hpc-compose"));
        record.config_snapshot_yaml = Some(
            "name: windowed\nruntime:\n  backend: pyxis\n  gpu: auto\nx-slurm:\n  cache_dir: /shared/cache\n  phases:\n    - name: stage\n      enter: { type: marker }\n      expect_idle: [gpu]\n    - name: train\n      enter: { type: marker }\nservices:\n  app:\n    image: busybox\n    x-slurm:\n      failure_policy:\n        mode: fail_job\n"
                .to_string(),
        );
        let events = format!(
            "{}\n{}\n{}\n",
            serde_json::json!({
                "seq": 1, "ts_unix": T0, "attempt": 0, "kind": "phase.entered",
                "phase": "stage", "track": "main"
            }),
            serde_json::json!({
                "seq": 2, "ts_unix": T0 + 30, "attempt": 0, "kind": "phase.exited",
                "phase": "stage", "track": "main"
            }),
            serde_json::json!({
                "seq": 3, "ts_unix": T0 + 30, "attempt": 0, "kind": "phase.entered",
                "phase": "train", "track": "main"
            }),
        );
        fs::write(
            external_runtime.join(".hpc-compose/4245/events.jsonl"),
            events,
        )
        .unwrap();

        // Live load (`archive_root = None`) must resolve external `runtime_root`.
        let full = load_run_telemetry(&record, None).unwrap();
        assert_eq!(full.display.gpu_rows.len(), 9);
        assert_eq!(full.telemetry.percentiles.vram_used_peak_gib, Some(4.0));

        // Windowed load clips bounds, rows, coverage events, and phase intervals.
        let windowed =
            load_run_telemetry_in_window(&record, None, Some((T0 + 10, T0 + 45))).unwrap();
        assert_eq!((windowed.t0_unix, windowed.t_end_unix), (T0 + 10, T0 + 45));
        assert!(windowed.display.gpu_rows.iter().all(|r| {
            let ts = parse_rfc3339_utc_unix(&r.sampled_at).unwrap();
            (T0 + 10..=T0 + 45).contains(&ts)
        }));
        assert!(
            windowed
                .display
                .coverage_events
                .iter()
                .all(|ev| (T0 + 10..=T0 + 45).contains(&ev.ts))
        );
        assert_eq!(windowed.phase_intervals.len(), 2);
        assert_eq!(
            (
                windowed.phase_intervals[0].start_unix,
                windowed.phase_intervals[0].end_unix
            ),
            (T0 + 10, T0 + 30)
        );
        assert_eq!(
            (
                windowed.phase_intervals[1].start_unix,
                windowed.phase_intervals[1].end_unix
            ),
            (T0 + 30, T0 + 45)
        );
    }

    #[test]
    fn telemetry_reader_rejects_directories_outside_boundary_and_fifos() {
        let tmp = tempfile::tempdir().unwrap();
        let archive = tmp.path().join("archive");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(&archive).unwrap();
        fs::create_dir_all(&outside).unwrap();
        let outside_file = outside.join("cpu.jsonl");
        fs::write(
            &outside_file,
            format!("{{\"sampled_at\":\"{}\",\"cpu_util_pct\":50.0}}\n", iso(0)),
        )
        .unwrap();
        let inside_file = archive.join("cpu.jsonl");
        fs::write(
            &inside_file,
            format!(
                "{{\"sampled_at\":\"{}\",\"cpu_util_pct\":42.0}}\nnot json\n\n",
                iso(0)
            ),
        )
        .unwrap();

        let (rows, skipped) = read_telemetry_jsonl::<CpuSampleRow>(&inside_file, Some(&archive));
        assert_eq!(skipped, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cpu_util_pct, Some(42.0));
        assert!(
            read_telemetry_jsonl::<CpuSampleRow>(&archive, Some(&archive))
                .0
                .is_empty()
        );
        assert!(
            read_telemetry_jsonl::<CpuSampleRow>(&outside_file, Some(&archive))
                .0
                .is_empty()
        );

        #[cfg(unix)]
        {
            use std::ffi::CString;
            use std::os::unix::ffi::OsStrExt;

            let fifo = archive.join("pipe.jsonl");
            let c_path = CString::new(fifo.as_os_str().as_bytes()).unwrap();
            let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
            assert_eq!(rc, 0, "mkfifo");
            assert!(
                read_telemetry_jsonl::<CpuSampleRow>(&fifo, None)
                    .0
                    .is_empty(),
                "FIFO must be rejected without blocking"
            );
        }
    }

    #[test]
    fn telemetry_brief_matches_loaded_run_uptime_and_ignores_minor_jitter() {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let record = write_run_with_an_outage_and_a_missed_stretch(&root, "4246");
        let loaded = load_run_telemetry(&record, Some(&root)).unwrap();

        let metrics_dir = root.join(".hpc-compose/4246/metrics");
        let tail_of = |name: &str| {
            let path = metrics_dir.join(name);
            let lines = fs::read_to_string(&path)
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect();
            MetricsTail {
                lines,
                reaches_file_start: true,
            }
        };
        let gpu_tail = tail_of("gpu.jsonl");
        let cpu_tail = tail_of("cpu.jsonl");
        let cov_tail = tail_of("coverage.jsonl");

        let brief = telemetry_brief(
            &gpu_tail,
            &cpu_tail,
            &cov_tail,
            &TelemetryBriefInputs {
                expected_nodes: 1,
                interval_seconds: Some(5),
                window: Some((T0, T0 + 90)),
                known_wall_seconds: Some(90),
                patterns: None,
            },
        )
        .expect("telemetry brief");
        assert_eq!(
            brief.telemetry_uptime_pct,
            loaded.headline().telemetry_uptime_pct,
            "telemetry_brief and load_run_telemetry must agree on uptime"
        );
        assert_eq!(brief.telemetry_uptime_pct, Some(44.4));

        // 1.6x interval jitter (8s spacing on a 5s nominal cadence) must NOT
        // drop uptime below 100%.
        let jitter_cov: Vec<CoverageEvent> = [0_u64, 8, 16, 24]
            .into_iter()
            .map(|offset| CoverageEvent {
                ts: T0 + offset,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 1,
                observed_nodes: 1,
                degraded: false,
                reason: None,
            })
            .collect();
        let jitter_uptime = compute_telemetry_uptime(
            &[],
            &[],
            &jitter_cov,
            Some(5),
            Some((T0, T0 + 24)),
            Some(24),
            false,
        )
        .expect("jitter uptime");
        assert_eq!(jitter_uptime.floored_pct, 100.0);
    }

    #[test]
    fn derive_run_health_covers_every_verdict_class() {
        // Active / running job.
        let active = derive_run_health(&RunHealthInput {
            scheduler_state: "RUNNING",
            terminal: false,
            failed: false,
            ..Default::default()
        });
        assert_eq!(active.tone, RunHealthTone::Progressing);
        assert_eq!(active.glyph, "◐");
        assert!(!active.show_warning_banner);

        // Failed job with failure detail.
        let failed = derive_run_health(&RunHealthInput {
            scheduler_state: "FAILED",
            terminal: true,
            failed: true,
            failure_detail: Some("client exit 1".to_string()),
            ..Default::default()
        });
        assert_eq!(failed.tone, RunHealthTone::Failed);
        assert_eq!(failed.glyph, "✗");
        assert_eq!(failed.short_reason, "FAILED · client exit 1");
        assert!(!failed.show_warning_banner);

        // Completed job whose GPU was never used -> Warning (never green).
        let wasted = derive_run_health(&RunHealthInput {
            scheduler_state: "COMPLETED",
            terminal: true,
            metrics_enabled: true,
            telemetry_uptime_pct: Some(100.0),
            allocation_evidence: Some(AllocationEvidence::Complete),
            major_gpu_waste_reason: Some("GPU never used".to_string()),
            ..Default::default()
        });
        assert_eq!(wasted.tone, RunHealthTone::Warning);
        assert_eq!(wasted.glyph, "▲");
        assert_eq!(wasted.short_reason, "COMPLETED · GPU never used");
        assert!(wasted.show_warning_banner);

        // Completed job with explicit waste flag and no custom reason string.
        let wasted_flag = derive_run_health(&RunHealthInput {
            scheduler_state: "COMPLETED",
            terminal: true,
            metrics_enabled: true,
            telemetry_uptime_pct: Some(100.0),
            allocation_evidence: Some(AllocationEvidence::Complete),
            has_major_waste_finding: true,
            ..Default::default()
        });
        assert_eq!(wasted_flag.tone, RunHealthTone::Warning);
        assert_eq!(wasted_flag.glyph, "▲");
        assert!(wasted_flag.show_warning_banner);

        // Completed job with metrics enabled and 0% / None telemetry -> not measured.
        let unmeasured = derive_run_health(&RunHealthInput {
            scheduler_state: "COMPLETED",
            terminal: true,
            metrics_enabled: true,
            telemetry_uptime_pct: Some(0.0),
            ..Default::default()
        });
        assert_eq!(unmeasured.tone, RunHealthTone::Warning);
        assert_eq!(unmeasured.glyph, "▲");
        assert_eq!(unmeasured.short_reason, "COMPLETED · not measured");
        assert!(unmeasured.show_warning_banner);

        // Completed job with metrics disabled -> healthy, no warning.
        let metrics_off = derive_run_health(&RunHealthInput {
            scheduler_state: "COMPLETED",
            terminal: true,
            metrics_enabled: false,
            telemetry_uptime_pct: None,
            ..Default::default()
        });
        assert_eq!(metrics_off.tone, RunHealthTone::Healthy);
        assert_eq!(metrics_off.glyph, "✓");
        assert_eq!(metrics_off.short_reason, "COMPLETED");
        assert!(!metrics_off.show_warning_banner);

        // Completed job with uptime < 95% -> Warning.
        let low_uptime = derive_run_health(&RunHealthInput {
            scheduler_state: "COMPLETED",
            terminal: true,
            metrics_enabled: true,
            telemetry_uptime_pct: Some(71.0),
            allocation_evidence: Some(AllocationEvidence::LowerBound),
            ..Default::default()
        });
        assert_eq!(low_uptime.tone, RunHealthTone::Warning);
        assert_eq!(low_uptime.glyph, "▲");
        assert_eq!(low_uptime.short_reason, "COMPLETED · partly measured (71%)");
        assert!(low_uptime.show_warning_banner);

        // Completed job with PartialNodeScope even at 98% uptime -> Warning.
        let partial_scope = derive_run_health(&RunHealthInput {
            scheduler_state: "COMPLETED",
            terminal: true,
            metrics_enabled: true,
            telemetry_uptime_pct: Some(98.0),
            allocation_evidence: Some(AllocationEvidence::PartialNodeScope),
            ..Default::default()
        });
        assert_eq!(partial_scope.tone, RunHealthTone::Warning);
        assert_eq!(partial_scope.glyph, "▲");
        assert_eq!(
            partial_scope.short_reason,
            "COMPLETED · partly measured (98%)"
        );
        assert!(partial_scope.show_warning_banner);

        // Complete run with small unobserved tail and >= 95% uptime -> Healthy, no amber banner.
        let healthy_tail = derive_run_health(&RunHealthInput {
            scheduler_state: "COMPLETED",
            terminal: true,
            metrics_enabled: true,
            telemetry_uptime_pct: Some(98.5),
            allocation_evidence: Some(AllocationEvidence::Complete),
            unobserved_seconds: Some(4.0),
            ..Default::default()
        });
        assert_eq!(healthy_tail.tone, RunHealthTone::Healthy);
        assert_eq!(healthy_tail.glyph, "✓");
        assert_eq!(healthy_tail.short_reason, "COMPLETED");
        assert!(!healthy_tail.show_warning_banner);
        assert!(!healthy_tail.evidence_label.contains("exact"));
    }

    #[test]
    fn sampling_adequacy_flags_coarse_short_and_bursty_runs_and_never_calls_totals_exact() {
        let mk_tick = |idx: u64, interval: u64, util: f64| AlignedTick {
            bucket: None,
            ts_unix: T0 + idx * interval,
            rel_s: (idx * interval) as f64,
            gpu_util_mean_pct: Some(util),
            gpu_util_min_pct: Some(util),
            gpu_util_max_pct: Some(util),
            vram_used_mib: Some(4096.0),
            gpu_power_total_w: Some(200.0),
            cpu_util_mean_pct: None,
        };
        let mk_sampling = |sample_count: usize, interval_seconds: u64| SamplingSummary {
            nominal_dt_s: interval_seconds,
            median_dt_s: interval_seconds as f64,
            max_dt_s: interval_seconds as f64,
            nyquist_period_s: (interval_seconds * 2) as f64,
            largest_gap_s: 0.0,
            telemetry_uptime_pct: Some(100.0),
            sample_count,
            observed_nodes: 1,
        };

        // Shared undersampling helper boundaries (`MIN_COMPARABLE_SAMPLE_COUNT = 11`,
        // `MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO = 0.15`).
        assert!(is_undersampled_for_energy(10, 5, Some(500)));
        assert!(!is_undersampled_for_energy(11, 5, Some(500)));
        assert!(is_undersampled_for_energy(20, 15, Some(100)));
        assert!(!is_undersampled_for_energy(27, 5, Some(135)));
        assert!(is_undersampled_for_energy(6, 30, Some(132)));

        // Short coarse run (5 samples at 5s over 25s -> interval/wall = 20% >= 15%).
        let short_ticks: Vec<AlignedTick> = (0..5).map(|i| mk_tick(i, 5, 80.0)).collect();
        let short = assess_sampling_adequacy(
            &short_ticks,
            &mk_sampling(5, 5),
            Some(25),
            Some(AllocationEvidence::Complete),
        );
        assert_eq!(short.tier, SamplingAdequacyTier::Coarse);
        assert!(short.too_few_samples);
        assert!(!short.rapid_burst_aliasing);
        assert!(short.warning.is_some());
        assert_eq!(short.totals_quality_label, "complete (no gaps)");
        assert!(!short.totals_quality_label.contains("exact"));

        // 30s 6-sample run (e.g., fidelity-*-30s) has too_few_samples = true.
        let thirty_s_ticks: Vec<AlignedTick> = (0..6).map(|i| mk_tick(i, 30, 50.0)).collect();
        let thirty_s = assess_sampling_adequacy(
            &thirty_s_ticks,
            &mk_sampling(6, 30),
            Some(132),
            Some(AllocationEvidence::Complete),
        );
        assert_eq!(thirty_s.tier, SamplingAdequacyTier::Coarse);
        assert!(thirty_s.too_few_samples);
        assert!(!thirty_s.rapid_burst_aliasing);

        // Bursty 5s 27-sample run has too_few_samples = false, rapid_burst_aliasing = true.
        let burst_ticks: Vec<AlignedTick> = (0..27)
            .map(|i| mk_tick(i, 5, if i % 2 == 0 { 95.0 } else { 5.0 }))
            .collect();
        let bursty = assess_sampling_adequacy(
            &burst_ticks,
            &mk_sampling(27, 5),
            Some(135),
            Some(AllocationEvidence::Complete),
        );
        assert_eq!(bursty.tier, SamplingAdequacyTier::Coarse);
        assert!(!bursty.too_few_samples);
        assert!(bursty.rapid_burst_aliasing);
        assert!(bursty.rapid_swing_reversals >= 6);
        assert!(
            bursty
                .warning
                .as_deref()
                .is_some_and(|w| w.contains("reversals") && w.contains("alias")),
            "unexpected bursty warning: {:?}",
            bursty.warning
        );

        // Dense smooth run -> Good, no warning, non-"exact" totals label.
        let smooth_ticks: Vec<AlignedTick> = (0..60).map(|i| mk_tick(i, 1, 85.0)).collect();
        let good = assess_sampling_adequacy(
            &smooth_ticks,
            &mk_sampling(60, 1),
            Some(60),
            Some(AllocationEvidence::Complete),
        );
        assert_eq!(good.tier, SamplingAdequacyTier::Good);
        assert!(!good.too_few_samples);
        assert!(!good.rapid_burst_aliasing);
        assert_eq!(good.warning, None);
        assert_eq!(good.totals_quality_label, "complete (no gaps)");

        // 0-sample run -> Insufficient.
        let empty = assess_sampling_adequacy(
            &[],
            &mk_sampling(0, 5),
            Some(60),
            Some(AllocationEvidence::LowerBound),
        );
        assert_eq!(empty.tier, SamplingAdequacyTier::Insufficient);
        assert!(empty.too_few_samples);
        assert!(!empty.rapid_burst_aliasing);
        assert!(empty.warning.is_some());
        assert_eq!(empty.totals_quality_label, "lower bounds");

        let partial = assess_sampling_adequacy(
            &smooth_ticks,
            &mk_sampling(60, 1),
            Some(60),
            Some(AllocationEvidence::PartialNodeScope),
        );
        assert_eq!(partial.totals_quality_label, "partial node coverage");
    }

    #[test]
    fn peak_vram_uses_single_rounding_and_percentiles_match_time_weighted_summary() {
        // 21042 MiB / 1024 = 20.548828... GiB -> single rounding to 1 decimal
        // MUST yield "20.5", NOT "20.6" (which old round2(20.55) -> {:.1} produced).
        assert_eq!(format_mib_as_gib(21042.0, 1), "20.5");
        let single_tick = vec![AlignedTick {
            bucket: None,
            ts_unix: T0,
            rel_s: 0.0,
            gpu_util_mean_pct: Some(50.0),
            gpu_util_min_pct: Some(50.0),
            gpu_util_max_pct: Some(50.0),
            vram_used_mib: Some(21042.0),
            gpu_power_total_w: Some(200.0),
            cpu_util_mean_pct: None,
        }];
        let pcts = build_metric_percentiles(&single_tick, &BTreeMap::new(), Some(5));
        assert_eq!(pcts.vram_used_peak_mib, Some(21042.0));
        assert_eq!(format!("{:.1}", pcts.vram_used_peak_gib.unwrap()), "20.5");

        // Irregular-cadence GPU series: long 20s stretches at 20% and one brief
        // 1s spike at 99%. Time-weighted p95 in `run_telemetry` must match
        // `RunTelemetrySummary::gpu_util_pct.p95`.
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let record = write_run_with_an_outage_and_a_missed_stretch(&root, "4247");
        let job_dir = root.join(".hpc-compose/4247");
        let metrics_dir = job_dir.join("metrics");
        let state = serde_json::json!({
            "state_schema_version": 1,
            "revision": 2,
            "updated_at_unix": T0 + 61,
            "backend": "slurm",
            "job_status": "completed",
            "lifecycle": "terminal",
            "job_started_at": T0,
            "job_finished_at": T0 + 61,
            "services": [{
                "service_name": "app",
                "started_at": T0,
                "finished_at": T0 + 61,
                "completed_successfully": true,
                "last_exit_code": 0
            }]
        });
        fs::write(job_dir.join("state.json"), state.to_string()).unwrap();
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "sampler_protocol": 1,
                "interval_seconds": 20,
                "collectors": [{
                    "name": "gpu",
                    "enabled": true,
                    "available": true,
                    "coverage": {
                        "scope": "allocation",
                        "expected_nodes": 1,
                        "observed_nodes": 1,
                        "degraded": false,
                        "notes": []
                    }
                }]
            })
            .to_string(),
        )
        .unwrap();
        let samples = [(0_u64, 20), (20, 20), (40, 20), (60, 99), (61, 20)];
        let mut gpu_lines = String::new();
        let mut cov_lines = String::new();
        for (offset, util) in samples {
            gpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{}\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"gpu-01\",\
                 \"utilization_gpu\":\"{util}\",\"memory_used_mib\":\"21042\",\"memory_total_mib\":\"81920\",\
                 \"power_draw_w\":\"200.0\",\"power_limit_w\":\"400.0\"}}\n",
                iso(offset)
            ));
            cov_lines.push_str(&format!(
                "{{\"sampled_at\":\"{}\",\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\
                 \"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                iso(offset),
                T0 + offset
            ));
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
        fs::write(metrics_dir.join("coverage.jsonl"), cov_lines).unwrap();

        let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
        let summary_p95 = loaded
            .snapshot
            .summary
            .as_ref()
            .and_then(|s| s.gpu_util_pct.as_ref())
            .and_then(|d| d.p95)
            .expect("summary gpu p95");
        let rt_p95 = loaded
            .telemetry
            .percentiles
            .gpu_p95
            .expect("run_telemetry gpu p95");
        assert!(
            (rt_p95 - summary_p95).abs() <= 0.05,
            "run_telemetry time-weighted gpu_p95 ({rt_p95}) must match summary ({summary_p95})"
        );
        assert_eq!(
            format!(
                "{:.1}",
                loaded.telemetry.percentiles.vram_used_peak_gib.unwrap()
            ),
            "20.5"
        );
    }

    #[test]
    fn cpu_breakdown_distinguishes_node_wide_proc_stat_from_slurm_job_cpu() {
        assert_eq!(node_cpu_label(Some(32)), "node CPU (all 32 cores)");
        assert_eq!(node_cpu_label(None), "node CPU");

        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let mut record = write_run_with_an_outage_and_a_missed_stretch(&root, "4248");
        record.config_snapshot_yaml = Some(
            "name: cpu-breakdown\nslurm:\n  cpus_per_task: 4\nservices:\n  app:\n    image: busybox\n"
                .to_string(),
        );
        let job_dir = root.join(".hpc-compose/4248");
        let metrics_dir = job_dir.join("metrics");
        let state = serde_json::json!({
            "state_schema_version": 1,
            "revision": 2,
            "updated_at_unix": T0 + 20,
            "backend": "slurm",
            "job_status": "completed",
            "lifecycle": "terminal",
            "job_started_at": T0,
            "job_finished_at": T0 + 20,
            "services": [{
                "service_name": "app",
                "started_at": T0,
                "finished_at": T0 + 20,
                "completed_successfully": true,
                "last_exit_code": 0
            }]
        });
        fs::write(job_dir.join("state.json"), state.to_string()).unwrap();
        fs::write(metrics_dir.join("gpu.jsonl"), "").unwrap();
        fs::write(
            metrics_dir.join("cpu.jsonl"),
            format!(
                "{{\"sampled_at\":\"{}\",\"node\":\"node-01\",\"cpu_util_pct\":6.25,\"core_count\":32}}\n\
                 {{\"sampled_at\":\"{}\",\"node\":\"node-01\",\"cpu_util_pct\":6.25,\"core_count\":32}}\n",
                iso(0),
                iso(20)
            ),
        )
        .unwrap();
        fs::write(
            metrics_dir.join("slurm.jsonl"),
            format!(
                "{{\"sampled_at\":\"{}\",\"step_id\":\"4248.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"alloc_tres\":\"cpu=4,mem=8G\"}}\n\
                 {{\"sampled_at\":\"{}\",\"step_id\":\"4248.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:40\",\"alloc_tres\":\"cpu=4,mem=8G\"}}\n",
                iso(0),
                iso(20)
            ),
        )
        .unwrap();
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            format!(
                "{{\"sampled_at\":\"{}\",\"ts\":{},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n\
                 {{\"sampled_at\":\"{}\",\"ts\":{},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                iso(0),
                T0,
                iso(20),
                T0 + 20
            ),
        )
        .unwrap();
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "sampler_protocol": 1,
                "interval_seconds": 20,
                "collectors": [
                    {
                        "name": "gpu",
                        "enabled": true,
                        "available": false,
                        "coverage": {
                            "scope": "unknown",
                            "expected_nodes": 1,
                            "observed_nodes": 0,
                            "degraded": true,
                            "notes": []
                        }
                    },
                    {
                        "name": "cpu",
                        "enabled": true,
                        "available": true,
                        "coverage": {
                            "scope": "allocation",
                            "expected_nodes": 1,
                            "observed_nodes": 1,
                            "degraded": false,
                            "notes": []
                        }
                    }
                ]
            })
            .to_string(),
        )
        .unwrap();
        fs::write(
            job_dir.join("host.json"),
            serde_json::json!({
                "schema_version": 1,
                "gpus": []
            })
            .to_string(),
        )
        .unwrap();

        let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
        // ANA-10: node CPU vs job CPU.
        assert_eq!(loaded.cpu_breakdown.node_core_count, Some(32));
        assert_eq!(
            loaded.cpu_breakdown.node_cpu_label,
            "node CPU (all 32 cores)"
        );
        assert_eq!(loaded.cpu_breakdown.requested_cpus, Some(4));
        assert_eq!(loaded.cpu_breakdown.job_busy_cores, Some(2.0));
        assert_eq!(loaded.cpu_breakdown.job_cpu_util_pct, Some(50.0));
        // ANA-21: CPU-only job must not be marked degraded due to missing GPU collector.
        assert!(loaded.cpu_only_job);
        assert_eq!(loaded.totals_evidence().0, AllocationEvidence::Complete);
        let health = loaded.run_health(None);
        assert_eq!(health.tone, RunHealthTone::Healthy);
        assert_eq!(health.glyph, "✓");
        assert!(!health.show_warning_banner);
    }

    #[test]
    fn multinode_staggered_timestamps_use_min_per_node_count_and_wall_override_drives_adequacy() {
        // 4 nodes × 8 staggered timestamps = 32 global distinct timestamps,
        // but each node only recorded 8 samples (< 11 -> Coarse / too_few_samples).
        let mut gpu_rows = Vec::new();
        for node_idx in 0..4_u64 {
            for tick in 0..8_u64 {
                gpu_rows.push(gpu_row(
                    &iso(tick * 30 + node_idx),
                    &format!("gpu-{node_idx:02}"),
                    &format!("GPU-{node_idx}"),
                    "80",
                ));
            }
        }
        let derived = derive_run_telemetry(&RunTelemetryInput {
            gpu_rows: &gpu_rows,
            cpu_rows: &[],
            coverage_events: &[],
            t0_unix: T0,
            t_end_unix: T0 + 213,
            interval_seconds: 30,
            sampler_interval_seconds: Some(30),
            coverage_ratio: Some(1.0),
            declared_idle_gpu_windows: &[],
        });
        assert_eq!(derived.sampling.observed_nodes, 4);
        assert_eq!(derived.sampling.sample_count, 8);
        let adequacy = assess_sampling_adequacy(
            &derived.ticks,
            &derived.sampling,
            Some(213),
            Some(AllocationEvidence::Complete),
        );
        assert_eq!(adequacy.tier, SamplingAdequacyTier::Coarse);
        assert!(adequacy.too_few_samples);
        assert_eq!(adequacy.sample_count, 8);

        // Live-mode authoritative wall_seconds override: 15 samples every 30s
        // has sample_count >= 11, so without wall_seconds it would look Good,
        // whereas overriding wall_seconds to Some(180) (30/180 >= 0.15) flags Coarse.
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let job_id = "88401";
        let mut record = write_run_with_an_outage_and_a_missed_stretch(&root, job_id);
        record.config_snapshot_yaml =
            Some("name: live-override\nservices:\n  app:\n    image: app:1\n".into());
        let job_dir = root.join(".hpc-compose").join(job_id);
        let metrics_dir = job_dir.join("metrics");
        let mut live_gpu = String::new();
        for tick in 0..15_u64 {
            let total = 20 + tick * 30;
            let at = format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60);
            live_gpu.push_str(&format!(
                "{{\"sampled_at\":\"{at}\",\"node\":\"gpu-00\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"75\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"200.0\",\"power_limit_w\":\"450.0\"}}\n"
            ));
        }
        fs::write(metrics_dir.join("gpu.jsonl"), live_gpu).unwrap();
        fs::write(metrics_dir.join("coverage.jsonl"), "").unwrap();
        fs::write(
            metrics_dir.join("meta.json"),
            r#"{"interval_seconds":30,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}}]}"#,
        )
        .unwrap();

        let mut loaded = load_run_telemetry(&record, Some(&root)).unwrap();
        // Simulate live snapshot where offline state.json lacked wall_seconds.
        if let Some(summary) = loaded.snapshot.summary.as_mut() {
            summary.wall_seconds = None;
        }
        let without_override = loaded.sampling_adequacy_with_wall_seconds(None);
        assert_eq!(without_override.tier, SamplingAdequacyTier::Good);
        assert!(!without_override.too_few_samples);

        let with_override = loaded.sampling_adequacy_with_wall_seconds(Some(180));
        assert_eq!(with_override.tier, SamplingAdequacyTier::Coarse);
        assert!(with_override.too_few_samples);
        assert_eq!(with_override.wall_seconds, Some(180));
    }

    #[test]
    fn mig_deduplication_matches_across_fractional_timestamps_and_partial_slices() {
        let at_z = iso(0);
        let at_ms = at_z.replace('Z', ".000Z");

        let build_rows = |slice_ts: &str| -> Vec<GpuDeviceSampleRow> {
            let mut parent = gpu_row(&at_z, "node-01", "GPU-P", "95");
            parent.memory_used_mib = Some("70000".to_string());
            parent.memory_total_mib = Some("81920".to_string());
            parent.power_draw_w = Some("280".to_string());
            parent.power_limit_w = Some("400".to_string());

            // Slice 0 carries utilization only; Slice 1 carries memory_used only.
            let mut slice_util = gpu_row(slice_ts, "node-01", "MIG-0", "40");
            slice_util.device_kind = Some("mig".to_string());
            slice_util.parent_uuid = Some("GPU-P".to_string());
            slice_util.memory_used_mib = None;
            slice_util.memory_total_mib = None;

            let mut slice_mem = gpu_row(slice_ts, "node-01", "MIG-1", "N/A");
            slice_mem.device_kind = Some("mig".to_string());
            slice_mem.parent_uuid = Some("GPU-P".to_string());
            slice_mem.memory_used_mib = Some("15000".to_string());
            slice_mem.memory_total_mib = None;

            let plain = gpu_row(&at_z, "node-02", "", "60");
            vec![parent, slice_util, slice_mem, plain]
        };

        let uniform = derive_run_telemetry(&input(&build_rows(&at_z), T0 + 5, 5));
        let fractional = derive_run_telemetry(&input(&build_rows(&at_ms), T0 + 5, 5));

        assert_eq!(fractional.ticks, uniform.ticks);
        assert_eq!(fractional.fleet_capacity, uniform.fleet_capacity);
        assert_eq!(fractional.device_series, uniform.device_series);
        assert_eq!(fractional.ticks.len(), 1);
        // Mean util = (40 + 60) / 2 = 50 (parent 95% excluded even with :00.000Z slice).
        assert_eq!(fractional.ticks[0].gpu_util_mean_pct, Some(50.0));
        // VRAM used = 15000 (slice_mem) + 1024 (plain) = 16024.
        assert_eq!(fractional.ticks[0].vram_used_mib, Some(16_024.0));
        // VRAM total retains parent 81920 + plain 40960 because neither slice reported capacity.
        assert_eq!(
            fractional.fleet_capacity.get(&T0).copied(),
            Some(FleetCapacity {
                vram_total_mib: Some(122_880.0),
                power_limit_w: Some(700.0),
            })
        );
        // Device series skips covered physical parent GPU-P and value-less MIG-1.
        let device_keys: Vec<(&str, &str)> = fractional
            .device_series
            .iter()
            .map(|d| (d.node.as_str(), d.device.as_str()))
            .collect();
        assert_eq!(device_keys, [("node-01", "MIG-0"), ("node-02", "gpu:0")]);
    }

    #[test]
    fn requested_vs_used_metrics_explicitly_off_and_work_end_unix_cover_fallbacks_and_symlinks() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = fs::canonicalize(tmp.path()).expect("canon");
        let job_id = "88910";
        let mut record = write_run_with_an_outage_and_a_missed_stretch(&root, job_id);
        record.config_snapshot_yaml = Some(
            "version: \"2\"\nslurm:\n  nodes: 2\n  time: \"01:30:00\"\n  mem: 8G\n  metrics:\n    enabled: false\nservices:\n  app:\n    image: busybox\n"
                .to_string(),
        );
        let metrics_dir = root.join(".hpc-compose").join(job_id).join("metrics");
        fs::write(
            metrics_dir.join("slurm.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"step_id\":\"88910.0\",\"ntasks\":\"2\",\"ave_rss\":\"512M\",\"max_rss\":\"768M\"}\n",
                "{\"sampled_at\":\"2025-12-07T09:33:20.000Z\",\"step_id\":\"88910.1\",\"ntasks\":\"1\",\"ave_rss\":\"256M\",\"max_rss\":\"512M\"}\n"
            ),
        )
        .unwrap();

        let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
        assert!(metrics_explicitly_off(&loaded.snapshot));

        // Explicit boolean shorthand `slurm.metrics: false` also returns true.
        let mut bool_off = loaded.snapshot.clone();
        bool_off.record.as_mut().unwrap().config_snapshot_yaml = Some(
            "version: \"2\"\nslurm:\n  metrics: false\nservices:\n  app:\n    image: busybox\n"
                .to_string(),
        );
        assert!(metrics_explicitly_off(&bool_off));

        let mut enabled_snap = loaded.snapshot.clone();
        enabled_snap.record.as_mut().unwrap().config_snapshot_yaml = Some(
            "version: \"2\"\nslurm:\n  metrics:\n    enabled: true\nservices:\n  app:\n    image: busybox\n"
                .to_string(),
        );
        assert!(!metrics_explicitly_off(&enabled_snap));

        // `LoadedRunTelemetry::requested_vs_used` uses in-memory slurm rows without disk re-reads,
        // and matches `derive_requested_vs_used` scanning `slurm.jsonl` boundedly.
        let from_loaded = loaded.requested_vs_used(true, None);
        let from_disk = derive_requested_vs_used(
            &loaded.snapshot,
            &RequestedVsUsedOptions {
                gpu_covers_allocation: true,
                cpu_only_job: false,
                expected_nodes: Some(2),
                archive_boundary: Some(&root),
                window: None,
                scan_slurm_jsonl: true,
                preloaded_slurm_peak: None,
            },
        );
        assert_eq!(from_loaded, from_disk);
        assert_eq!(from_loaded.requested_walltime_seconds, Some(5_400));
        // 8 GiB/node × 2 nodes = 16384 MiB.
        assert_eq!(from_loaded.requested_memory_mib, Some(16_384));
        // 1024 MiB (512M × 2) + 512 MiB = 1536 MiB across 2 concurrent steps.
        assert_eq!(from_loaded.peak_rss_mib, Some(1_536));
        assert_eq!(from_loaded.peak_rss_step_count, Some(2));

        // Clearing `metrics_dir` skips disk `slurm.jsonl` scans even while `record` is populated,
        // falling back to `snapshot.steps`; snapshot-only mode (`scan_slurm_jsonl: false`) takes
        // `max(accounting, steps)`.
        let mut no_dir = loaded.snapshot.clone();
        no_dir.metrics_dir = None;
        no_dir.accounting = None;
        no_dir.steps = vec![crate::job::StepStats {
            step_id: "88910.0".to_string(),
            ntasks: "2".to_string(),
            ave_cpu: "00:00:10".to_string(),
            ave_rss: "256M".to_string(),
            max_rss: "100M".to_string(),
            alloc_tres: String::new(),
            tres_usage_in_ave: String::new(),
            gpu_count: None,
            gpu_util: None,
            gpu_mem: None,
            alloc_tres_map: BTreeMap::new(),
            usage_tres_in_ave_map: BTreeMap::new(),
        }];
        let from_steps = derive_requested_vs_used(
            &no_dir,
            &RequestedVsUsedOptions {
                gpu_covers_allocation: true,
                cpu_only_job: false,
                expected_nodes: Some(2),
                archive_boundary: Some(&root),
                window: None,
                scan_slurm_jsonl: true,
                preloaded_slurm_peak: None,
            },
        );
        assert_eq!(from_steps.peak_rss_mib, Some(512));
        assert_eq!(from_steps.peak_rss_step_count, Some(1));

        no_dir.accounting = Some(crate::job::AccountingSnapshot {
            available: true,
            reason: None,
            source: "sacct".to_string(),
            summary: Some(crate::job::AccountingSummary {
                allocated_cpu_hours: None,
                total_cpu_hours: None,
                allocated_gpu_hours: None,
                allocated_memory_byte_seconds: None,
                max_rss_bytes: Some(128 * 1024 * 1024),
                memory_basis: "max_rss".to_string(),
            }),
            rows: Vec::new(),
        });
        let snapshot_only = derive_requested_vs_used(
            &no_dir,
            &RequestedVsUsedOptions {
                gpu_covers_allocation: true,
                cpu_only_job: false,
                expected_nodes: Some(2),
                archive_boundary: Some(&root),
                window: None,
                scan_slurm_jsonl: false,
                preloaded_slurm_peak: None,
            },
        );
        assert_eq!(snapshot_only.peak_rss_mib, Some(512));
        assert_eq!(snapshot_only.peak_rss_step_count, Some(1));

        // `work_end_unix` prioritizes phase teardown -> active_run -> state non-stopped -> job_finished_at,
        // honoring `snapshot.metrics_dir` even when `snapshot.record` is present.
        let mut synth = loaded.snapshot.clone();
        synth.phases = None;
        let state_path = root.join(".hpc-compose").join(job_id).join("state.json");
        fs::write(
            &state_path,
            r#"{"job_status":"COMPLETED","job_finished_at":3000,"services":[{"service_name":"worker","finished_at":2900},{"service_name":"sidecar","finished_at":2950,"stop_reason":"teardown"}]}"#,
        )
        .unwrap();
        assert_eq!(work_end_unix(&synth, None, Some(&root)), Some(2900));

        // Symlinked `state.json` adjacent to `metrics_dir` is rejected cleanly without falling back.
        #[cfg(unix)]
        {
            let target = root.join("real-state.json");
            fs::rename(&state_path, &target).unwrap();
            std::os::unix::fs::symlink(&target, &state_path).unwrap();
            assert_eq!(work_end_unix(&synth, None, Some(&root)), None);
        }
    }

    #[test]
    fn totals_evidence_overall_and_coverage_at_follow_strict_ordering() {
        let complete = AllocationEvidence::Complete;
        let lower = AllocationEvidence::LowerBound;
        let partial = AllocationEvidence::PartialNodeScope;

        assert_eq!(
            TotalsEvidence {
                gpu_energy: complete,
                idle_gpu: complete,
            }
            .overall(),
            complete
        );
        assert_eq!(
            TotalsEvidence {
                gpu_energy: lower,
                idle_gpu: complete,
            }
            .overall(),
            lower
        );
        assert_eq!(
            TotalsEvidence {
                gpu_energy: complete,
                idle_gpu: lower,
            }
            .overall(),
            lower
        );
        assert_eq!(
            TotalsEvidence {
                gpu_energy: lower,
                idle_gpu: partial,
            }
            .overall(),
            partial
        );
        assert_eq!(
            TotalsEvidence {
                gpu_energy: partial,
                idle_gpu: complete,
            }
            .overall(),
            partial
        );

        let windows = vec![
            CoverageWindow {
                start_unix: 100,
                end_unix: 120,
                start_rel_s: 0.0,
                end_rel_s: 20.0,
                observed_fraction: 1.0,
                collector: "gpu".to_string(),
                scope: "allocation".to_string(),
                degraded: false,
                reason: None,
            },
            CoverageWindow {
                start_unix: 140,
                end_unix: 160,
                start_rel_s: 40.0,
                end_rel_s: 60.0,
                observed_fraction: 0.5,
                collector: "gpu".to_string(),
                scope: "allocation".to_string(),
                degraded: true,
                reason: Some("partial".to_string()),
            },
        ];
        assert!(coverage_at(&windows, 99).is_none());
        assert_eq!(coverage_at(&windows, 100).map(|w| w.start_unix), Some(100));
        assert_eq!(coverage_at(&windows, 120).map(|w| w.start_unix), Some(100));
        assert!(coverage_at(&windows, 121).is_none());
        assert_eq!(coverage_at(&windows, 150).map(|w| w.start_unix), Some(140));
        assert!(coverage_at(&windows, 161).is_none());
    }
}
