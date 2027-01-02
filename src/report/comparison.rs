//! Multi-run comparison engine: which runs count by default and why, the
//! diff-only run matrix with a role per row (primary factor, expected
//! variation, measurement quality within tolerance, uncontrolled confounder,
//! outcome metric), factor-level contrasts (Welch 95 % CI from three runs per
//! level, the observed range below that, Hedges' g), a one-sentence verdict,
//! and phase-aligned `t = 0` resampling with per-level mean traces.
//!
//! Everything that depends on which runs are counted is one function of the
//! selection ([`analyze_selection`]). The report page carries the same
//! function as script and calls it when the reader changes the selection, so
//! both state the same numbers and the same sentence.

use std::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
use std::fs;
use std::path::Path;

use anyhow::{Result, bail};
use serde::Serialize;

use crate::insight::run_telemetry::{
    AlignedTick, MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO, MIN_COMPARABLE_SAMPLE_COUNT,
    best_observed_fraction, coverage_at, round2, round4, undersampled_comparison_reason,
};
use crate::job::{
    AllocationEvidence, JobMatrixReport, JobMatrixRow, SchedulerOptions, SubmissionRecord,
    build_job_matrix_and_project, format_uptime_pct_floor,
    load_submission_records_from_archive_root,
};
use crate::output::contract::DiffMatrixOutput;
use crate::time_util::utc_date_and_clock;

use super::series::{
    ARCHIVE_ROOT_PLACEHOLDER, ReportDataset, ReportSource, SingleRunDetail, SingleRunReportModel,
    single_run_from_measurement,
};

#[cfg(test)]
thread_local! {
    pub(super) static COMPARISON_MODELS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Smallest telemetry uptime (share of the run the sampler observed) a run
/// needs to be counted by default.
pub(crate) const DEFAULT_INCLUSION_MIN_COVERAGE: f64 = 0.95;

/// Runs each factor level needs before the difference between two levels is
/// stated with a Welch 95 % confidence interval. Below that the report states
/// the observed range and never a significance.
pub(crate) const MIN_RUNS_PER_LEVEL_FOR_CI: usize = 3;

/// An unobserved tail (time between the last telemetry sample and the end of
/// the job) of at most this many sampling intervals is measurement noise: the
/// sampler stops a little before the job does.
pub(crate) const UNOBSERVED_TAIL_TOLERANCE_INTERVALS: u64 = 2;

/// An unobserved tail of at most this many percent of the wall time is
/// measurement noise too; the larger of the two bounds applies.
pub(crate) const UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT: u64 = 1;

/// Runs whose telemetry uptime ratios lie within this spread are measured
/// alike. The spread is compared at a resolution of 0.01 percentage points.
pub(crate) const TELEMETRY_UPTIME_SPREAD_TOLERANCE: f64 = 0.05;

/// Skipped (malformed) telemetry lines of at most this many per thousand
/// parsed lines are measurement noise.
pub(crate) const SKIPPED_LINES_TOLERANCE_PER_MILLE: u64 = 1;

/// A collector that missed part of the allocation for at most this many
/// percent of the wall time is measurement noise.
pub(crate) const DEGRADED_TIME_TOLERANCE_WALL_PERCENT: u64 = 5;

/// The limits below which a difference in measurement quality between runs is
/// noise, as the report page reads them (one source for both
/// implementations).
#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
pub(crate) struct MeasurementTolerances {
    pub(crate) min_telemetry_uptime_ratio: f64,
    pub(crate) min_runs_per_level_for_ci: usize,
    pub(crate) unobserved_tail_intervals: u64,
    pub(crate) unobserved_tail_wall_percent: u64,
    pub(crate) telemetry_uptime_spread: f64,
    pub(crate) skipped_lines_per_mille: u64,
    pub(crate) degraded_time_wall_percent: u64,
    pub(crate) min_comparable_samples: usize,
    pub(crate) max_comparable_interval_wall_ratio: f64,
}

impl MeasurementTolerances {
    /// The limits this build applies.
    pub(crate) const CURRENT: Self = Self {
        min_telemetry_uptime_ratio: DEFAULT_INCLUSION_MIN_COVERAGE,
        min_runs_per_level_for_ci: MIN_RUNS_PER_LEVEL_FOR_CI,
        unobserved_tail_intervals: UNOBSERVED_TAIL_TOLERANCE_INTERVALS,
        unobserved_tail_wall_percent: UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT,
        telemetry_uptime_spread: TELEMETRY_UPTIME_SPREAD_TOLERANCE,
        skipped_lines_per_mille: SKIPPED_LINES_TOLERANCE_PER_MILLE,
        degraded_time_wall_percent: DEGRADED_TIME_TOLERANCE_WALL_PERCENT,
        min_comparable_samples: MIN_COMPARABLE_SAMPLE_COUNT,
        max_comparable_interval_wall_ratio: MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO,
    };
}

/// Role of one row of the run matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FactorRole {
    PrimaryFactor,
    ExpectedVariation,
    /// A measurement-quality fact (telemetry uptime, unobserved tail, skipped
    /// lines, collector degradation) that differs between the counted runs
    /// only within the tolerances of [`MeasurementTolerances`]: noise, not a
    /// reason to doubt a difference.
    MeasurementQuality,
    UncontrolledConfounder,
    MetricOutcome,
}

/// One annotated row of the diff-only run matrix.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct FactorMatrixRow {
    pub(crate) section: String,
    pub(crate) path: String,
    /// Plain-English name of the field; the path itself when it has none.
    pub(crate) label: String,
    pub(crate) values: Vec<Option<String>>,
    pub(crate) role: FactorRole,
    pub(crate) note: Option<String>,
    /// True when at least two counted runs disagree on the value.
    pub(crate) differs_among_included: bool,
    /// True when counted runs agree and only runs left out differ.
    pub(crate) differs_only_via_excluded: bool,
}

/// A setting other than the primary factor that differs among counted runs.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ConfounderSummary {
    /// Matrix section of the row, such as `host` or `config`.
    pub(crate) section: String,
    pub(crate) path: String,
    pub(crate) plain_label: String,
    /// Values among counted runs, such as `88003 = H100 · others = A100`.
    pub(crate) values_summary: String,
    /// True when the value mix differs between factor levels, so the factor's
    /// effect cannot be separated from this setting.
    pub(crate) differs_between_groups: bool,
}

/// Interval estimation kind for a factor-level [`MetricContrast`].
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum IntervalKind {
    /// Two-sided 95 % Welch confidence interval (`n >= 3` per level).
    WelchCi95,
    /// Pairwise min/max range (`n < 3` on at least one level, not 1 vs 1).
    PairwiseRange,
    /// Single run per level (no interval).
    SinglePair,
}

/// Percentage interval computation method for [`MetricContrast`].
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PctIntervalMethod {
    /// Log-ratio Welch 95 % CI on strictly positive non-percentage metrics.
    LogRatioWelch,
    /// Linear scaling fallback / pairwise range scaling.
    LinearApprox,
}

/// Closed identifier of the comparison verdict sentence.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum VerdictId {
    Significant,
    NoDifference,
    RangeOnly,
    SinglePair,
    Confounded,
    TooFewRuns,
    NoFactor,
    SingleLevel,
    NoMetrics,
}

/// Closed visual/semantic status of a [`ComparisonVerdict`].
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum VerdictStatus {
    Significant,
    Confounded,
    Inconclusive,
    NoDifference,
}

/// Statistical summary kind for a [`MetricAggregate`].
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AggregateSummaryKind {
    Ci95,
    RangeOnly,
    IndividualOnly,
    NotComparable,
}

/// Overlay telemetry series identifier for [`OverlapNote`].
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum OverlayMetricKind {
    GpuUtilPct,
    GpuPowerW,
    VramUsedGib,
}

/// Treatment-versus-baseline difference of one metric between two levels of
/// the primary factor, over counted runs only.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct MetricContrast {
    pub(crate) metric: String,
    pub(crate) label: String,
    /// The metric's name inside a sentence, such as `wall time`.
    pub(crate) prose_label: String,
    pub(crate) unit: String,
    pub(crate) baseline_level: String,
    pub(crate) treatment_level: String,
    pub(crate) n_base: usize,
    pub(crate) n_treat: usize,
    pub(crate) mean_base: f64,
    pub(crate) mean_treat: f64,
    /// `(treatment − baseline) / |baseline|` in percent.
    pub(crate) delta_pct: Option<f64>,
    /// Baseline mean over treatment mean for durations (above 1 means the
    /// treatment is faster).
    pub(crate) speedup_x: Option<f64>,
    /// `welch_ci95` (both levels have at least
    /// [`MIN_RUNS_PER_LEVEL_FOR_CI`] runs), `pairwise_range`, or
    /// `single_pair` (one run per level, no interval).
    pub(crate) interval_kind: IntervalKind,
    /// Bounds on `treatment − baseline` in metric units.
    pub(crate) interval_low: Option<f64>,
    pub(crate) interval_high: Option<f64>,
    /// The same bounds in percent of the baseline mean. For Welch 95 % CIs on
    /// strictly positive non-percentage metrics, computed via log-ratio Welch
    /// (`exp(diff_log ± t * se_log) − 1`) so denominator variance is respected
    /// and bounds never drop below −100 %.
    pub(crate) interval_low_pct: Option<f64>,
    pub(crate) interval_high_pct: Option<f64>,
    /// Method used for `interval_low_pct` / `interval_high_pct`:
    /// `"log_ratio_welch"` for Welch 95 % ratio intervals on positive metrics,
    /// or `"linear_approx"` for linear scaling fallback / pairwise ranges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pct_interval_method: Option<PctIntervalMethod>,
    /// Runs the baseline level lacks for a Welch 95 % interval.
    pub(crate) runs_to_add_base: usize,
    /// Runs the treatment level lacks for a Welch 95 % interval.
    pub(crate) runs_to_add_treat: usize,
    /// Bias-corrected standardized mean difference (populated only when both
    /// levels have at least [`MIN_RUNS_PER_LEVEL_FOR_CI`] runs).
    pub(crate) hedges_g: Option<f64>,
    /// True when a counted run's value of this total is a lower bound, so
    /// the means are lower bounds too.
    pub(crate) lower_bound: bool,
    /// True when any counted baseline contributor states this total as a lower
    /// bound.
    pub(crate) base_lower_bound: bool,
    /// True when any counted treatment contributor states this total as a lower
    /// bound.
    pub(crate) treat_lower_bound: bool,
    /// True when another setting's value mix differs between the two levels.
    pub(crate) confounded: bool,
}

/// One-sentence answer to "did the factor change anything?".
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ComparisonVerdict {
    /// Which sentence this is: `significant`, `no_difference`, `range_only`,
    /// `single_pair`, `confounded`, `too_few_runs`, `no_factor`,
    /// `single_level`, or `no_metrics`.
    pub(crate) id: VerdictId,
    /// `significant`, `confounded`, `inconclusive`, or `no_difference`.
    pub(crate) status: VerdictStatus,
    /// The verdict as one sentence that reads on its own.
    pub(crate) headline: String,
    /// What is missing for a firmer statement; empty when nothing is.
    pub(crate) detail: String,
    /// The evidence behind the sentence, one line each.
    pub(crate) reasons: Vec<String>,
}

/// Mean trace of the counted runs of one factor level on the overlay grid.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct GroupMeanSeries {
    pub(crate) factor_level: String,
    /// Position of the level in `PhaseAlignedOverlay::factor_levels`, which
    /// selects its color and dash pattern.
    pub(crate) series_index: usize,
    pub(crate) gpu_util_pct: Vec<Option<f64>>,
    pub(crate) gpu_power_w: Vec<Option<f64>>,
    pub(crate) vram_used_gib: Vec<Option<f64>>,
}

/// Measurement-quality facts of one run as numbers; the tolerance rules of
/// [`measurement_within_tolerance`] read them.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub(crate) struct RunMeasurementEvidence {
    pub(crate) telemetry_uptime_ratio: Option<f64>,
    pub(crate) wall_seconds: Option<u64>,
    pub(crate) sampler_interval_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sample_count: Option<usize>,
    pub(crate) unobserved_tail_seconds: Option<u64>,
    pub(crate) parsed_jsonl_lines: Option<u64>,
    pub(crate) skipped_jsonl_lines: Option<u64>,
    pub(crate) collectors: Vec<CollectorMeasurementEvidence>,
}

/// Node coverage of one collector of one run as numbers.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct CollectorMeasurementEvidence {
    pub(crate) collector: String,
    pub(crate) scope: String,
    pub(crate) expected_nodes: u32,
    pub(crate) observed_nodes: u32,
    pub(crate) degraded: bool,
    pub(crate) degraded_ticks: Option<u64>,
}

/// Default inclusion evaluation and outcome metrics of one run.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct RunInclusionStatus {
    pub(crate) job_id: String,
    pub(crate) factor_value: Option<String>,
    pub(crate) included_by_default: bool,
    /// Why the run is left out by default, in plain words.
    pub(crate) exclusion_reasons: Vec<String>,
    pub(crate) coverage_ratio: Option<f64>,
    pub(crate) supports_allocation_conclusions: bool,
    pub(crate) expected_nodes: usize,
    pub(crate) observed_nodes: usize,
    pub(crate) scheduler_state: Option<String>,
    /// How the GPU energy total may be stated: a `lower_bound` total is
    /// counted and marked `≥`.
    pub(crate) gpu_energy_evidence: AllocationEvidence,
    /// How the idle GPU time total may be stated.
    pub(crate) idle_gpu_evidence: AllocationEvidence,
    /// GPU energy total; absent when the allocation was never observed as a
    /// whole.
    pub(crate) gpu_energy_wh: Option<f64>,
    pub(crate) gpu_util_mean_pct: Option<f64>,
    /// Idle GPU time total; absent when the allocation was never observed as
    /// a whole.
    pub(crate) idle_gpu_seconds: Option<f64>,
    pub(crate) wall_seconds: Option<f64>,
    pub(crate) time_to_ready_s: Option<f64>,
    /// Peak fleet VRAM in use (sum over GPUs) in GiB; absent when the
    /// allocation was never observed as a whole.
    pub(crate) peak_vram_gib: Option<f64>,
    pub(crate) evidence: RunMeasurementEvidence,
}

/// Statistical summary for one metric across `included_count` of
/// `total_count` runs (three runs or more: 95 % Student's-t CI; two: range
/// only).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct MetricAggregate {
    pub(crate) metric: String,
    pub(crate) unit: String,
    pub(crate) group_label: String,
    pub(crate) included_count: usize,
    pub(crate) total_count: usize,
    pub(crate) comparable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) not_comparable_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) mean: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) std_dev: Option<f64>,
    /// Populated ONLY when `included_count >= 3`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) ci95_half_width: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) min: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) max: Option<f64>,
    /// `"ci95"`, `"range_only"`, `"individual_only"`, or `"not_comparable"`.
    pub(crate) summary_kind: AggregateSummaryKind,
    /// True when a counted run's value of this total is a lower bound.
    pub(crate) lower_bound: bool,
}

/// Runs whose traces of one metric are identical, so that hidden lines are
/// never mistaken for missing runs. It concerns only a chart of that metric.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct OverlapNote {
    /// The trace it is about: `gpu_util_pct`, `gpu_power_w` or
    /// `vram_used_gib`, as the field of [`AlignedOverlayRun`] is named.
    pub(crate) metric: OverlayMetricKind,
    pub(crate) text: String,
}

/// One run's phase-aligned (`t = 0`) resampled series for overlay plotting.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct AlignedOverlayRun {
    pub(crate) job_id: String,
    pub(crate) included_by_default: bool,
    pub(crate) factor_value: Option<String>,
    pub(crate) anchor_unix: u64,
    pub(crate) gpu_util_pct: Vec<Option<f64>>,
    pub(crate) gpu_power_w: Vec<Option<f64>>,
    pub(crate) vram_used_gib: Vec<Option<f64>>,
}

/// Phase-aligned overlay grid, with an explicit break at every recorded gap.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct PhaseAlignedOverlay {
    pub(crate) anchor_label: String,
    /// `job_start`, `all_services_ready`, then shared phases in declared order.
    pub(crate) available_anchors: Vec<String>,
    /// Coarsest recording cadence among the counted runs.
    pub(crate) sampler_interval_seconds: u64,
    /// Actual grid spacing, which can be longer for large spans.
    pub(crate) resample_interval_seconds: u64,
    pub(crate) grid_rel_s: Vec<f64>,
    /// Primary-factor levels in reading order: by value when every level
    /// is a plain number, otherwise by text.
    pub(crate) factor_levels: Vec<String>,
    pub(crate) runs: Vec<AlignedOverlayRun>,
    pub(crate) group_means: Vec<GroupMeanSeries>,
    /// Notices such as `Runs 1 and 2 have identical GPU % traces`, each for
    /// the chart of its own metric.
    pub(crate) overlap_notes: Vec<OverlapNote>,
    /// Job IDs omitted from this overlay because they lack the selected anchor
    /// (for example a phase or service-readiness marker), never silently
    /// aligned to job start.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) missing_anchor_job_ids: Vec<String>,
}

/// A `--factor` path the reader asked for that cannot split the runs into
/// levels, and why.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct RejectedFactor {
    pub(crate) path: String,
    /// Why, as a clause that follows the path, such as `has the same value
    /// in every run`. Never quotes a value: config values can be secrets.
    pub(crate) reason: String,
}

/// What a comparison without a primary factor tells the reader about how to
/// get one: the settings that differ, and the requested path that was not
/// usable.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct FactorHint<'a> {
    /// Config and resource settings that differ across the runs.
    pub(crate) candidates: &'a [String],
    pub(crate) rejected: Option<&'a RejectedFactor>,
    /// True when at least one run snapshot was redacted during publish export
    /// (stripping or fingerprinting environment, commands, scripts, volumes).
    pub(crate) has_redacted_snapshots: bool,
    /// True when `script_sha256` differs across the runs.
    pub(crate) script_sha256_differs: bool,
}

/// One metric the report compares, as the report page reads it.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub(crate) struct MetricSpec {
    /// Metric id, which is also the name of the value on a
    /// [`RunInclusionStatus`].
    pub(crate) metric: &'static str,
    pub(crate) label: &'static str,
    /// The metric's name inside a sentence.
    pub(crate) prose_label: &'static str,
    pub(crate) unit: &'static str,
    /// Durations also report a speedup.
    pub(crate) duration: bool,
    /// Integrated totals are only comparable between runs observed for
    /// about the same share of their time.
    pub(crate) uptime_sensitive: bool,
    /// Integrated/sampled GPU metrics (energy, idle time, utilization) are not
    /// comparable across runs recorded with different sampling intervals or
    /// when any contributing run is undersampled.
    pub(crate) sampling_sensitive: bool,
    /// Name of the [`RunInclusionStatus`] field holding the evidence class of
    /// this total, for totals summed over the whole allocation.
    pub(crate) evidence_field: Option<&'static str>,
}

/// Per-phase duration (and, when comparable, GPU energy) delta between two
/// compared groups or runs, answering "where did the wall-time difference go?".
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct PhaseDurationDelta {
    /// Semantic phase name (e.g., `model_load`, `eval`, `boot_to_ready`).
    pub(crate) phase: String,
    /// Reference level (or first job ID when comparing two runs without a factor).
    pub(crate) baseline_level: String,
    /// Treatment level (or second job ID when comparing two runs without a factor).
    pub(crate) treatment_level: String,
    /// Number of counted baseline runs with this phase.
    pub(crate) n_base: usize,
    /// Number of counted treatment runs with this phase.
    pub(crate) n_treat: usize,
    /// Mean phase duration in the baseline group (seconds).
    pub(crate) mean_base_s: f64,
    /// Mean phase duration in the treatment group (seconds).
    pub(crate) mean_treat_s: f64,
    /// `mean_treat_s - mean_base_s` in seconds.
    pub(crate) delta_s: f64,
    /// Relative duration change in percent of `mean_base_s`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) delta_pct: Option<f64>,
    /// Share of the overall wall-time delta explained by this phase (`%`),
    /// when both groups have wall times and `|wall_delta_s| >= 0.5` s.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) share_of_wall_delta_pct: Option<f64>,
    /// Mean GPU energy in the baseline group (Wh), withheld when sampling
    /// intervals or telemetry uptime are not comparable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) energy_base_wh: Option<f64>,
    /// Mean GPU energy in the treatment group (Wh), withheld when sampling
    /// intervals or telemetry uptime are not comparable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) energy_treat_wh: Option<f64>,
    /// `energy_treat_wh - energy_base_wh` (Wh).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) energy_delta_wh: Option<f64>,
}

/// Runs from which one color or one row per run no longer reads: from here on
/// the figures color by group and draw compact strips.
pub(crate) const CROWDED_RUN_COUNT: usize = 7;
/// Most groups the figures tell apart by color (`comparison_series`).
const MAX_COLOR_GROUPS: usize = 6;
/// Longest setting value that can name a group.
const MAX_GROUP_LABEL_CHARS: usize = 40;

/// How the figures color and summarize [`CROWDED_RUN_COUNT`] or more runs
/// that have no primary factor. The groups describe the runs; no verdict or
/// contrast is derived from them.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct RunGrouping {
    /// What the groups differ in: the last segment of a setting's path,
    /// `experiment`, or `runs` when nothing splits them.
    pub(crate) label: String,
    /// Group names in reading order.
    pub(crate) levels: Vec<String>,
    /// Position in `levels` of every run, aligned with `run_inclusions`.
    pub(crate) level_by_run: Vec<usize>,
    /// Mean traces per group; the report page computes its own.
    #[serde(skip)]
    pub(crate) means: Vec<GroupMeanSeries>,
    /// Aggregates per group, labelled like those of factor levels.
    #[serde(skip)]
    pub(crate) aggregates: Vec<MetricAggregate>,
}

/// One experiment of a selection that holds several: the runs that share a
/// name, with the comparison of only those runs.
#[derive(Debug, Serialize)]
pub(crate) struct ExperimentGroup {
    /// Identifier in the page's address, such as `bench-phase-eval`.
    pub(crate) slug: String,
    pub(crate) name: String,
    /// Positions of its runs in the outer model's `runs`; the inner model
    /// leaves its own `runs` out.
    pub(crate) run_indices: Vec<usize>,
    pub(crate) model: ComparisonReportModel,
}

/// Complete deterministic multi-run comparison model for `diff --html`,
/// `diff --svg`, and multi-job `jobs export --report`.
#[derive(Debug, Serialize)]
pub(crate) struct ComparisonReportModel {
    pub(crate) tool_version: String,
    pub(crate) archive_label: String,
    /// The report was rendered from tracked jobs, not from an archive: its
    /// commands omit `--archive-root`.
    pub(crate) live: bool,
    pub(crate) dataset_sha256: String,
    pub(crate) job_ids: Vec<String>,
    /// What was run: the display name the runs share, the names joined when
    /// they are few, else the number of runs.
    pub(crate) workload_name: String,
    /// UTC dates the runs span, such as `2026-12-08 – 2026-12-10 UTC`.
    pub(crate) run_date_range: String,
    pub(crate) selected_factor: Option<String>,
    /// Last segment of the selected factor's path, such as `TP_SIZE`.
    pub(crate) factor_name: Option<String>,
    pub(crate) candidate_factors: Vec<String>,
    /// The `--factor` the reader passed when it cannot split the runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) rejected_factor: Option<RejectedFactor>,
    /// True when at least one run snapshot was redacted during publish export.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) has_redacted_snapshots: bool,
    /// True when `script_sha256` differs across the runs.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) script_sha256_differs: bool,
    /// Warning when runs come from different spec names or disjoint service
    /// sets so differences reflect different workloads rather than a sweep.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) non_comparable_warning: Option<String>,
    /// Warning when counted GPU-metric-bearing runs used different telemetry
    /// sampling intervals or any such run is undersampled (withholding energy,
    /// idle GPU time, and utilization comparisons).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sampling_interval_warning: Option<String>,
    /// Dynamic error-bar legend computed from the actual counted group sizes.
    pub(crate) ci_legend: String,
    /// Uncontrolled confounder rows that differ among counted runs.
    pub(crate) confounder_count: usize,
    /// Matrix rows on which every run agrees.
    pub(crate) identical_field_count: usize,
    /// Matrix rows that differ only through runs left out by default.
    pub(crate) excluded_only_field_count: usize,
    /// Measurement-quality rows that differ among counted runs within
    /// tolerance.
    pub(crate) measurement_tolerance_count: usize,
    pub(crate) tolerances: MeasurementTolerances,
    pub(crate) metric_specs: Vec<MetricSpec>,
    pub(crate) verdict_metrics: Vec<&'static str>,
    pub(crate) confounders: Vec<ConfounderSummary>,
    pub(crate) notes: Vec<String>,
    pub(crate) diff_matrix_output: DiffMatrixOutput,
    pub(crate) factor_rows: Vec<FactorMatrixRow>,
    pub(crate) run_inclusions: Vec<RunInclusionStatus>,
    pub(crate) aggregates: Vec<MetricAggregate>,
    pub(crate) contrasts: Vec<MetricContrast>,
    /// Per-phase duration and energy breakdown ("where the time went").
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) phase_deltas: Vec<PhaseDurationDelta>,
    /// One-sentence summary naming the phase that drove the wall-time delta,
    /// when one phase accounts for at least half of a >= 1 s wall-time change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) phase_driver_summary: Option<String>,
    pub(crate) verdict: ComparisonVerdict,
    pub(crate) overlay: PhaseAlignedOverlay,
    /// Color groups of a comparison of many runs without a primary factor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) run_grouping: Option<RunGrouping>,
    /// The experiments the runs belong to, when there is more than one and
    /// the reader did not ask for one factor across them. The report then
    /// opens on an index of them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) experiment_groups: Vec<ExperimentGroup>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) runs: Vec<SingleRunReportModel>,
}

/// Rejects duplicate job IDs in a comparison request so repeated runs cannot
/// artificially inflate sample size `n` or shrink confidence intervals.
pub(crate) fn reject_duplicate_job_ids(job_ids: &[String]) -> Result<()> {
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    let mut dupes: Vec<&str> = Vec::new();
    for id in job_ids {
        if !seen.insert(id.as_str()) && !dupes.contains(&id.as_str()) {
            dupes.push(id.as_str());
        }
    }
    if !dupes.is_empty() {
        bail!(
            "multi-run comparison does not allow duplicate job IDs: {}",
            dupes.join(", ")
        );
    }
    Ok(())
}

/// Loads a [`ComparisonReportModel`] strictly read-only from `archive_root`.
/// `source` says how the report's commands reach the runs again.
pub(crate) fn load_comparison_model_from_archive(
    archive_root: &Path,
    job_ids: &[String],
    requested_factor: Option<&str>,
    source: ReportSource<'_>,
) -> Result<ComparisonReportModel> {
    if job_ids.len() < 2 {
        bail!(
            "multi-run comparison report requires at least 2 jobs; got {}",
            job_ids.len()
        );
    }
    reject_duplicate_job_ids(job_ids)?;
    let records = load_submission_records_from_archive_root(archive_root, job_ids)?;
    comparison_from_records(archive_root, &records, requested_factor, source)
}

pub(super) fn comparison_from_records(
    archive_root: &Path,
    records: &[SubmissionRecord],
    requested_factor: Option<&str>,
    source: ReportSource<'_>,
) -> Result<ComparisonReportModel> {
    #[cfg(test)]
    COMPARISON_MODELS.set(COMPARISON_MODELS.get() + 1);
    let (live, archive_label) = match source {
        ReportSource::Live => (true, ARCHIVE_ROOT_PLACEHOLDER),
        ReportSource::Archive(label) => (false, label),
    };
    let dataset = ReportDataset::load(archive_root, source)?;
    let (mut matrix, reports) = build_job_matrix_and_project(
        records,
        &SchedulerOptions::default(),
        true,
        true,
        |record, measurement| {
            single_run_from_measurement(&dataset, record, measurement, SingleRunDetail::Comparison)
        },
    );
    let runs = reports.into_iter().collect::<Result<Vec<_>>>()?;
    relabel_matrix_archive_root_paths(&mut matrix, &dataset.read_roots());
    let mut notes = matrix.notes.clone();
    let non_comparable_warning = notes
        .iter()
        .find(|n| n.starts_with("these runs come from different projects/specs"))
        .cloned();
    let has_redacted_snapshots = records.iter().any(|r| {
        r.config_snapshot_yaml.as_deref().is_some_and(|raw| {
            raw.contains("redacted_fingerprints:")
                || raw.contains(crate::redaction::REDACTED_CACHE_DIR_PLACEHOLDER)
                || raw.contains("<redacted-image:")
                || raw.contains("<redacted-wrap:")
                || raw.contains("<redacted:")
        })
    }) || notes
        .iter()
        .any(|n| n.contains("redacted during export") || n.contains("redacted in archive"));
    let script_sha256_differs = matrix
        .rows
        .iter()
        .any(|r| r.section == "provenance" && r.path == "script_sha256");

    // Candidate independent factors are differing rows in `config` or `resources`
    // (including `redacted_fingerprints.*` preserved across publish export).
    let candidate_factors: Vec<String> = matrix
        .rows
        .iter()
        .filter(|r| matches!(r.section.as_str(), "config" | "resources"))
        .map(|r| r.path.clone())
        .collect();

    let mut rejected_factor = None;
    let selected_factor = if let Some(req) = requested_factor {
        if candidate_factors.iter().any(|path| path == req) {
            Some(req.to_string())
        } else if req == "script_sha256" {
            if script_sha256_differs {
                Some("script_sha256".to_string())
            } else {
                let any_set = records.iter().any(|r| {
                    r.script_sha256
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty())
                });
                let reason = if any_set {
                    "has the same value in every run".to_string()
                } else {
                    "is not set in any of the runs".to_string()
                };
                notes.push(format!("requested --factor '{req}' {reason}"));
                rejected_factor = Some(RejectedFactor {
                    path: req.to_string(),
                    reason,
                });
                None
            }
        } else if let Some(fp_path) = candidate_factors
            .iter()
            .find(|path| path.strip_prefix("redacted_fingerprints.") == Some(req))
        {
            Some(fp_path.clone())
        } else if let Some(row) = matrix.rows.iter().find(|r| r.path == req) {
            bail!(
                "requested --factor '{req}' is in section '{}', not an eligible config or \
                 resource setting",
                row.section
            );
        } else if metric_specs().iter().any(|m| m.spec.metric == req) {
            bail!(
                "requested --factor '{req}' is a measured outcome metric, not an eligible config \
                 or resource setting"
            );
        } else {
            let reason = factor_rejection_reason(records, req, &candidate_factors);
            notes.push(format!("requested --factor '{req}' {reason}"));
            rejected_factor = Some(RejectedFactor {
                path: req.to_string(),
                reason,
            });
            None
        }
    } else if candidate_factors.len() == 1 {
        Some(candidate_factors[0].clone())
    } else {
        if candidate_factors.len() > 1 {
            notes.push(format!(
                "{} config/resource fields differ; pass --factor <path> or select a primary factor in the report",
                candidate_factors.len()
            ));
        }
        None
    };

    let factor_values_by_idx: Vec<Option<String>> = selected_factor
        .as_deref()
        .and_then(|sel| matrix.rows.iter().find(|r| r.path == sel))
        .map(|r| r.values.clone())
        .unwrap_or_else(|| vec![None; runs.len()]);

    let mut run_inclusions = Vec::with_capacity(runs.len());
    for (idx, run) in runs.iter().enumerate() {
        let snap = &run.stats_output.inner;
        let summary = snap.summary.as_ref();
        let coverage_ratio = summary.and_then(|s| s.coverage_ratio);
        let scheduler_state = snap.scheduler.state.clone();
        let failed =
            snap.scheduler.failed || !scheduler_state.trim().eq_ignore_ascii_case("COMPLETED");
        let totals = run.totals_evidence;
        let fallback_sample_count = (run.sampling.sample_count > 0
            || summary.is_some_and(|s| {
                s.gpu_energy_wh.is_some()
                    || s.gpu_util_pct.is_some()
                    || s.idle_gpu_seconds.is_some()
                    || s.cpu_util_pct.is_some()
            }))
        .then_some(run.sampling.sample_count);
        let evidence = matrix
            .evidence
            .get(idx)
            .map(|e| RunMeasurementEvidence {
                telemetry_uptime_ratio: e.telemetry_uptime_ratio,
                wall_seconds: e.wall_seconds,
                sampler_interval_seconds: e.sampler_interval_seconds,
                sample_count: e.sample_count.or(fallback_sample_count),
                unobserved_tail_seconds: e.unobserved_tail_seconds,
                parsed_jsonl_lines: e.parsed_jsonl_lines,
                skipped_jsonl_lines: e.skipped_jsonl_lines,
                collectors: e
                    .collectors
                    .iter()
                    .map(|c| CollectorMeasurementEvidence {
                        collector: c.collector.clone(),
                        scope: c.scope.clone(),
                        expected_nodes: c.expected_nodes,
                        observed_nodes: c.observed_nodes,
                        degraded: c.degraded,
                        degraded_ticks: c.degraded_ticks,
                    })
                    .collect(),
            })
            .unwrap_or_else(|| RunMeasurementEvidence {
                sample_count: fallback_sample_count,
                ..Default::default()
            });
        // The allocation is as large as the record says or as a collector
        // was told to cover, whichever is larger.
        let expected_nodes = evidence
            .collectors
            .iter()
            .map(|c| c.expected_nodes as usize)
            .fold(run.expected_nodes, usize::max);
        let reasons = default_exclusion_reasons(&InclusionFacts {
            telemetry_uptime_ratio: coverage_ratio,
            gpu_energy_evidence: totals.gpu_energy,
            idle_gpu_evidence: totals.idle_gpu,
            observed_nodes: run.sampling.observed_nodes,
            expected_nodes,
            completed: !failed,
            scheduler_state: &scheduler_state,
        });
        let stated = |evidence: AllocationEvidence, value: Option<f64>| {
            value.filter(|_| evidence != AllocationEvidence::PartialNodeScope)
        };
        run_inclusions.push(RunInclusionStatus {
            job_id: run.job_id.clone(),
            factor_value: factor_values_by_idx.get(idx).cloned().flatten(),
            included_by_default: reasons.is_empty(),
            exclusion_reasons: reasons,
            coverage_ratio,
            supports_allocation_conclusions: run.supports_allocation_conclusions,
            expected_nodes,
            observed_nodes: run.sampling.observed_nodes,
            scheduler_state: Some(scheduler_state),
            gpu_energy_evidence: totals.gpu_energy,
            idle_gpu_evidence: totals.idle_gpu,
            gpu_energy_wh: stated(totals.gpu_energy, summary.and_then(|s| s.gpu_energy_wh)),
            gpu_util_mean_pct: summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.mean),
            idle_gpu_seconds: stated(totals.idle_gpu, summary.and_then(|s| s.idle_gpu_seconds)),
            wall_seconds: run.wall_seconds,
            time_to_ready_s: summary
                .and_then(|s| s.time_to_ready_seconds)
                .map(|s| s as f64),
            peak_vram_gib: stated(totals.gpu_energy, run.percentiles.vram_used_peak_gib),
            evidence,
        });
    }

    let mut model = assemble_model(ObservedComparison {
        archive_label: archive_label.to_string(),
        live,
        dataset_sha256: dataset.dataset_sha256,
        matrix,
        candidate_factors,
        selected_factor,
        rejected_factor,
        has_redacted_snapshots,
        script_sha256_differs,
        non_comparable_warning,
        notes,
        run_inclusions,
        runs,
    });
    if requested_factor.is_none() && model.selected_factor.is_none() {
        attach_experiment_groups(&mut model);
    }
    Ok(model)
}

/// What the analysis of a set of runs starts from: the runs as observed, the
/// matrix of the fields that differ, and the factor they are compared by.
struct ObservedComparison {
    archive_label: String,
    live: bool,
    dataset_sha256: String,
    matrix: JobMatrixReport,
    candidate_factors: Vec<String>,
    selected_factor: Option<String>,
    rejected_factor: Option<RejectedFactor>,
    has_redacted_snapshots: bool,
    script_sha256_differs: bool,
    non_comparable_warning: Option<String>,
    notes: Vec<String>,
    run_inclusions: Vec<RunInclusionStatus>,
    runs: Vec<SingleRunReportModel>,
}

/// Analyzes the runs counted by default and builds the report model of them.
fn assemble_model(observed: ObservedComparison) -> ComparisonReportModel {
    let ObservedComparison {
        archive_label,
        live,
        dataset_sha256,
        matrix,
        candidate_factors,
        selected_factor,
        rejected_factor,
        has_redacted_snapshots,
        script_sha256_differs,
        non_comparable_warning,
        notes,
        run_inclusions,
        runs,
    } = observed;
    let selection: Vec<bool> = run_inclusions
        .iter()
        .map(|r| r.included_by_default)
        .collect();
    let analysis = analyze_selection(
        &matrix.rows,
        selected_factor.as_deref(),
        FactorHint {
            candidates: &candidate_factors,
            rejected: rejected_factor.as_ref(),
            has_redacted_snapshots,
            script_sha256_differs,
        },
        &run_inclusions,
        &selection,
    );
    let groups = FactorGroups::new(&run_inclusions, &selection);
    let phase_deltas = build_phase_deltas(
        &runs,
        &run_inclusions,
        &selection,
        &groups,
        selected_factor.as_deref(),
    );
    let phase_driver_summary = summarize_phase_driver(&phase_deltas);
    let levels = groups.levels;
    let overlay = build_phase_aligned_overlay(&runs, &run_inclusions, &levels);
    let run_grouping = (runs.len() >= CROWDED_RUN_COUNT && selected_factor.is_none())
        .then(|| build_run_grouping(&matrix.rows, &runs, &run_inclusions, &selection, &overlay));
    let workload_name = workload_name(&runs);
    let run_date_range = run_date_range(&runs);
    let factor_name = selected_factor.as_deref().map(factor_short_name);
    let diff_matrix_output = DiffMatrixOutput::new(matrix);

    ComparisonReportModel {
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        archive_label,
        live,
        dataset_sha256,
        job_ids: runs.iter().map(|r| r.job_id.clone()).collect(),
        workload_name,
        run_date_range,
        selected_factor,
        factor_name,
        candidate_factors,
        rejected_factor,
        has_redacted_snapshots,
        script_sha256_differs,
        non_comparable_warning,
        sampling_interval_warning: analysis.sampling_interval_warning,
        ci_legend: analysis.ci_legend,
        confounder_count: analysis.confounder_count,
        identical_field_count: analysis.identical_field_count,
        excluded_only_field_count: analysis.excluded_only_field_count,
        measurement_tolerance_count: analysis.measurement_tolerance_count,
        tolerances: MeasurementTolerances::CURRENT,
        metric_specs: metric_specs().iter().map(|m| m.spec).collect(),
        verdict_metrics: VERDICT_METRICS.to_vec(),
        confounders: analysis.confounders,
        notes,
        diff_matrix_output,
        factor_rows: analysis.factor_rows,
        run_inclusions,
        aggregates: analysis.aggregates,
        contrasts: analysis.contrasts,
        phase_deltas,
        phase_driver_summary,
        verdict: analysis.verdict,
        overlay,
        run_grouping,
        experiment_groups: Vec::new(),
        runs,
    }
}

/// The experiment a run belongs to: its name, else its compose file. A run
/// without either is displayed as its job, which names no experiment.
fn experiment_name(run: &SingleRunReportModel) -> &str {
    if run.display_name == format!("Job {}", run.job_id) {
        run.compose_file_name.as_deref().unwrap_or("unnamed runs")
    } else {
        &run.display_name
    }
}

/// Distinct experiment names in the order of the runs, each with the
/// positions of its runs.
fn runs_by_experiment(runs: &[SingleRunReportModel]) -> Vec<(String, Vec<usize>)> {
    let mut groups: Vec<(String, Vec<usize>)> = Vec::new();
    for (idx, run) in runs.iter().enumerate() {
        let name = experiment_name(run);
        match groups.iter_mut().find(|(known, _)| known == name) {
            Some((_, indices)) => indices.push(idx),
            None => groups.push((name.to_string(), vec![idx])),
        }
    }
    groups
}

/// `name` as an identifier in the page's address: lowercase letters, digits
/// and dashes. A name already `taken` gets a number.
fn experiment_slug(name: &str, taken: &[ExperimentGroup]) -> String {
    let mut base = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() {
            base.push(ch.to_ascii_lowercase());
        } else if !base.is_empty() && !base.ends_with('-') {
            base.push('-');
        }
    }
    let base = match base.trim_end_matches('-') {
        "" => "experiment",
        // The page's address of the comparison across all experiments.
        "all" => "all-runs",
        slug => slug,
    };
    let is_free = |slug: &str| taken.iter().all(|group| group.slug != slug);
    if is_free(base) {
        return base.to_string();
    }
    (2..=taken.len() + 2)
        .map(|n| format!("{base}-{n}"))
        .find(|slug| is_free(slug))
        .unwrap_or_else(|| base.to_string())
}

/// Splits a selection that holds several experiments into one comparison per
/// experiment. One run each of several names is a comparison across names,
/// not several experiments, and stays whole.
fn attach_experiment_groups(model: &mut ComparisonReportModel) {
    let groups = runs_by_experiment(&model.runs);
    if groups.len() < 2 || groups.iter().all(|(_, indices)| indices.len() < 2) {
        return;
    }
    // Each inner model borrows its runs for the analysis and gives them back,
    // so no telemetry is read, copied or stored twice.
    let mut slots: Vec<Option<SingleRunReportModel>> = std::mem::take(&mut model.runs)
        .into_iter()
        .map(Some)
        .collect();
    let mut built: Vec<ExperimentGroup> = Vec::with_capacity(groups.len());
    for (name, run_indices) in groups {
        let runs: Vec<SingleRunReportModel> = run_indices
            .iter()
            .filter_map(|&idx| slots[idx].take())
            .collect();
        let mut group_model = experiment_model(model, &run_indices, runs);
        for (&idx, run) in run_indices
            .iter()
            .zip(std::mem::take(&mut group_model.runs))
        {
            slots[idx] = Some(run);
        }
        built.push(ExperimentGroup {
            slug: experiment_slug(&name, &built),
            name,
            run_indices,
            model: group_model,
        });
    }
    model.runs = slots.into_iter().flatten().collect();
    model.experiment_groups = built;
}

/// The comparison of the runs at `indices` of `outer`, as if only they had
/// been selected: a setting on which they agree is no difference any more,
/// and a single differing setting becomes their factor.
fn experiment_model(
    outer: &ComparisonReportModel,
    indices: &[usize],
    runs: Vec<SingleRunReportModel>,
) -> ComparisonReportModel {
    let rows: Vec<JobMatrixRow> = outer
        .factor_rows
        .iter()
        .filter_map(|row| {
            let values: Vec<Option<String>> = indices
                .iter()
                .map(|&idx| row.values.get(idx).cloned().flatten())
                .collect();
            let differs = values.iter().any(|value| *value != values[0]);
            let measured = matches!(row.section.as_str(), "metrics" | "phases" | "evidence");
            (differs || (measured && values.iter().any(Option::is_some))).then(|| JobMatrixRow {
                section: row.section.clone(),
                path: row.path.clone(),
                values,
            })
        })
        .collect();
    let candidate_factors: Vec<String> = rows
        .iter()
        .filter(|row| matches!(row.section.as_str(), "config" | "resources"))
        .map(|row| row.path.clone())
        .collect();
    let selected_factor = match candidate_factors.as_slice() {
        [only] => Some(only.clone()),
        _ => None,
    };
    let factor_values = selected_factor
        .as_deref()
        .and_then(|factor| rows.iter().find(|row| row.path == factor))
        .map(|row| row.values.clone());
    let run_inclusions = indices
        .iter()
        .enumerate()
        .map(|(at, &idx)| RunInclusionStatus {
            factor_value: factor_values.as_ref().and_then(|values| values[at].clone()),
            ..outer.run_inclusions[idx].clone()
        })
        .collect();
    let script_sha256_differs = rows
        .iter()
        .any(|row| row.section == "provenance" && row.path == "script_sha256");
    assemble_model(ObservedComparison {
        archive_label: outer.archive_label.clone(),
        live: outer.live,
        dataset_sha256: outer.dataset_sha256.clone(),
        matrix: JobMatrixReport {
            runs: Vec::new(),
            rows,
            phase_summaries: Vec::new(),
            notes: Vec::new(),
            evidence: Vec::new(),
        },
        candidate_factors,
        selected_factor,
        rejected_factor: None,
        has_redacted_snapshots: outer.has_redacted_snapshots,
        script_sha256_differs,
        non_comparable_warning: None,
        notes: Vec::new(),
        run_inclusions,
        runs,
    })
}

/// The groups the figures color many runs by: the experiments when there are
/// several, else the setting that splits the runs (a resource setting such as
/// the runtime backend before another one), else all runs as one group.
fn build_run_grouping(
    rows: &[JobMatrixRow],
    runs: &[SingleRunReportModel],
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
    overlay: &PhaseAlignedOverlay,
) -> RunGrouping {
    let experiments = runs_by_experiment(runs);
    let (label, values) = if (2..=MAX_COLOR_GROUPS).contains(&experiments.len()) {
        let names = runs.iter().map(|r| experiment_name(r).to_string());
        ("experiment".to_string(), names.collect())
    } else if let Some((row, values)) = grouping_setting(rows) {
        let setting = factor_short_name(&row.path);
        // `pyxis` names a group by itself, `4` only with its setting.
        let named = |value: String| {
            if value.starts_with(|c: char| c.is_alphabetic()) {
                value
            } else {
                format!("{setting}={value}")
            }
        };
        let values = values.into_iter().map(named).collect();
        (setting, values)
    } else {
        ("runs".to_string(), vec!["all runs".to_string(); runs.len()])
    };
    let mut levels: Vec<String> = Vec::new();
    for value in &values {
        if !levels.contains(value) {
            levels.push(value.clone());
        }
    }
    sort_factor_levels(&mut levels);
    let level_by_run: Vec<usize> = values
        .iter()
        .map(|value| levels.iter().position(|level| level == value).unwrap_or(0))
        .collect();
    let grouped: Vec<RunInclusionStatus> = inclusions
        .iter()
        .zip(&values)
        .map(|(inclusion, value)| RunInclusionStatus {
            factor_value: Some(value.clone()),
            ..inclusion.clone()
        })
        .collect();
    let level_of = |job_id: &str| {
        inclusions
            .iter()
            .position(|inclusion| inclusion.job_id == job_id)
            .map(|idx| level_by_run[idx])
    };
    RunGrouping {
        label,
        means: level_means(&overlay.runs, &levels, |run| level_of(&run.job_id)),
        aggregates: build_aggregates(&grouped, selection),
        levels,
        level_by_run,
    }
}

/// The setting that splits the runs into two to [`MAX_COLOR_GROUPS`] groups
/// of at least two runs each, with its value for every run: a resource
/// setting before another one, then the one that splits most evenly.
fn grouping_setting(rows: &[JobMatrixRow]) -> Option<(&JobMatrixRow, Vec<String>)> {
    rows.iter()
        .filter(|row| matches!(row.section.as_str(), "config" | "resources"))
        .filter_map(|row| {
            let values: Vec<String> = row.values.iter().cloned().collect::<Option<_>>()?;
            let mut sizes: BTreeMap<&str, usize> = BTreeMap::new();
            for value in &values {
                *sizes.entry(value.as_str()).or_default() += 1;
            }
            let smallest = *sizes.values().min()?;
            let nameable = sizes
                .keys()
                .all(|value| (1..=MAX_GROUP_LABEL_CHARS).contains(&value.chars().count()));
            if !nameable || smallest < 2 || !(2..=MAX_COLOR_GROUPS).contains(&sizes.len()) {
                return None;
            }
            let rank = (row.section == "resources", smallest);
            Some((rank, row, values))
        })
        // The first of equally good settings, in the order of the matrix.
        .reduce(|best, next| if next.0 > best.0 { next } else { best })
        .map(|(_, row, values)| (row, values))
}

/// States every path of the matrix under the directory the runs were read
/// from (the thrown-away export of a live report, or an archive) relative to
/// the [`ARCHIVE_ROOT_PLACEHOLDER`], as the embedded single-run models do for
/// their own records: the report names neither a temporary directory nor the
/// place an archive sits, and two renderings of the same runs are the same
/// bytes. `read_roots` are the absolute spellings of that directory.
fn relabel_matrix_archive_root_paths(matrix: &mut JobMatrixReport, read_roots: &[&Path]) {
    let label = Path::new(ARCHIVE_ROOT_PLACEHOLDER);
    let relabel_text = |text: &mut String| {
        for root in read_roots {
            let root = root.to_string_lossy();
            if !root.is_empty() && text.contains(root.as_ref()) {
                *text = text.replace(root.as_ref(), ARCHIVE_ROOT_PLACEHOLDER);
            }
        }
    };
    for run in &mut matrix.runs {
        if let Some(rest) = read_roots
            .iter()
            .find_map(|root| run.compose_file.strip_prefix(root).ok())
        {
            run.compose_file = if rest.as_os_str().is_empty() {
                label.to_path_buf()
            } else {
                label.join(rest)
            };
        }
    }
    for row in &mut matrix.rows {
        row.values.iter_mut().flatten().for_each(&relabel_text);
    }
    matrix.notes.iter_mut().for_each(&relabel_text);
}

/// What was run, for the report header: the display name the runs share, the
/// names joined when there are at most three, else the number of runs (as
/// when no run has a name).
fn workload_name(runs: &[SingleRunReportModel]) -> String {
    let mut names: Vec<&str> = Vec::new();
    for run in runs {
        // A run without a name is displayed as its job, which names no workload.
        let unnamed = run.display_name == format!("Job {}", run.job_id);
        if !unnamed && !names.contains(&run.display_name.as_str()) {
            names.push(run.display_name.as_str());
        }
    }
    match names.as_slice() {
        [one] => (*one).to_string(),
        few if (2..=3).contains(&few.len()) => few.join(" / "),
        _ => format!("{} runs", runs.len()),
    }
}

/// UTC dates the runs span: `2026-12-08 UTC` or `2026-12-08 – 2026-12-10 UTC`.
fn run_date_range(runs: &[SingleRunReportModel]) -> String {
    let first = runs.iter().map(|r| r.t0_unix).min();
    let last = runs.iter().map(|r| r.t_end_unix.max(r.t0_unix)).max();
    let (Some(first), Some(last)) = (first, last) else {
        return String::new();
    };
    let (from, to) = (utc_date_and_clock(first).0, utc_date_and_clock(last).0);
    if from == to {
        format!("{from} UTC")
    } else {
        format!("{from} – {to} UTC")
    }
}

/// Last segment of a factor path: `TP_SIZE` of
/// `services.app.environment.TP_SIZE`.
pub(crate) fn factor_short_name(path: &str) -> String {
    path.rsplit('.').next().unwrap_or(path).to_string()
}

/// Why the config path `path` cannot split `records` into factor levels, as
/// a clause after "because it": it is set nowhere, has one value everywhere,
/// is missing in some runs and the same in the rest, or is a group of
/// settings whose fields differ. Values are never quoted, since a config
/// value can be a secret.
fn factor_rejection_reason(
    records: &[SubmissionRecord],
    path: &str,
    candidates: &[String],
) -> String {
    let segments: Vec<&str> = path.split('.').collect();
    let mut unset_in: Vec<&str> = Vec::new();
    let mut values: BTreeSet<String> = BTreeSet::new();
    for record in records {
        let value = record
            .config_snapshot_yaml
            .as_deref()
            .and_then(|raw| crate::spec::parse_upgraded_snapshot_yaml(raw).ok())
            .and_then(|yaml| serde_json::to_value(yaml).ok())
            .and_then(|config| {
                segments
                    .iter()
                    .try_fold(config, |node, key| node.get(*key).cloned())
            })
            .filter(|value| !value.is_null());
        match value {
            Some(value) => {
                values.insert(value.to_string());
            }
            None => unset_in.push(record.job_id.as_str()),
        }
    }
    let prefix = format!("{path}.");
    let fields: Vec<&str> = candidates
        .iter()
        .filter(|c| c.starts_with(&prefix))
        .map(String::as_str)
        .collect();
    if !fields.is_empty() {
        return format!(
            "is a group of settings; compare by one of its fields, such as {}",
            fields[0]
        );
    }
    if values.is_empty() {
        return "is not set in any of the runs".to_string();
    }
    if unset_in.is_empty() {
        return "has the same value in every run".to_string();
    }
    let listed = if unset_in.len() <= 3 {
        join_and(&unset_in.iter().map(|id| id.to_string()).collect::<Vec<_>>())
    } else {
        format!(
            "{}, {}, {} and {} more",
            unset_in[0],
            unset_in[1],
            unset_in[2],
            unset_in.len() - 3
        )
    };
    format!(
        "is not set in job{} {listed} and has one value in the other runs",
        if unset_in.len() == 1 { "" } else { "s" }
    )
}

/// `text` read as a plain decimal number (`4`, `-0.5`, `.5`, `2.`): the one
/// spelling the report page reads the same way.
fn plain_decimal(text: &str) -> Option<f64> {
    let body = text.strip_prefix('-').unwrap_or(text);
    let digits = body.chars().filter(char::is_ascii_digit).count();
    let dots = body.chars().filter(|&c| c == '.').count();
    if digits == 0 || dots > 1 || digits + dots != body.chars().count() {
        return None;
    }
    text.parse().ok()
}

/// Puts factor levels in reading order: by value when every level is a plain
/// decimal number (`1, 2, 4, 8`), otherwise by text; equal values by text.
/// The first level with a counted run is the reference of every contrast,
/// so the order of `--jobs` never decides it, and leaving runs out changes it
/// only when the reference level has no counted run left.
pub(crate) fn sort_factor_levels(levels: &mut [String]) {
    let numeric = levels.iter().all(|level| plain_decimal(level).is_some());
    levels.sort_by(|a, b| {
        let by_value = if numeric {
            plain_decimal(a)
                .unwrap_or_default()
                .total_cmp(&plain_decimal(b).unwrap_or_default())
        } else {
            std::cmp::Ordering::Equal
        };
        by_value.then_with(|| a.cmp(b))
    });
}

/// `value` with `decimals` places, halves rounded away from zero. The report
/// page rounds the same way, so both state the same digits.
pub(crate) fn fixed(value: f64, decimals: usize) -> String {
    let scale = 10_f64.powi(decimals as i32);
    let rounded = (value * scale).round() / scale;
    let rounded = if rounded == 0.0 { 0.0 } else { rounded };
    format!("{rounded:.decimals$}")
}

/// [`fixed`] with a typographic sign: `−4.2`, `+4.2`, and `0.0` for a value
/// that rounds to zero.
pub(crate) fn signed(value: f64, decimals: usize) -> String {
    let text = fixed(value.abs(), decimals);
    if text.chars().all(|c| c == '0' || c == '.') {
        text
    } else if value < 0.0 {
        format!("−{text}")
    } else {
        format!("+{text}")
    }
}

/// What decides whether a run is counted by default.
struct InclusionFacts<'a> {
    telemetry_uptime_ratio: Option<f64>,
    gpu_energy_evidence: AllocationEvidence,
    idle_gpu_evidence: AllocationEvidence,
    observed_nodes: usize,
    expected_nodes: usize,
    completed: bool,
    scheduler_state: &'a str,
}

/// Why a run is left out by default, in plain words; empty when it counts.
///
/// A run is left out when its telemetry uptime is below
/// [`DEFAULT_INCLUSION_MIN_COVERAGE`] or unknown, when its telemetry never
/// covered the whole allocation (evidence class
/// [`AllocationEvidence::PartialNodeScope`]), or when the job did not
/// complete. A run whose nodes were all observed but with gaps
/// ([`AllocationEvidence::LowerBound`]) counts: its totals are lower bounds
/// and are marked as such.
fn default_exclusion_reasons(facts: &InclusionFacts<'_>) -> Vec<String> {
    let mut reasons = Vec::new();
    match facts.telemetry_uptime_ratio {
        Some(ratio) if ratio < DEFAULT_INCLUSION_MIN_COVERAGE => reasons.push(format!(
            "telemetry uptime {} % is below the {} % needed",
            fixed(format_uptime_pct_floor(ratio * 100.0, 0.0), 1),
            fixed(DEFAULT_INCLUSION_MIN_COVERAGE * 100.0, 0)
        )),
        Some(_) => {}
        None => reasons.push("telemetry uptime unknown".to_string()),
    }
    if facts.gpu_energy_evidence == AllocationEvidence::PartialNodeScope
        || facts.idle_gpu_evidence == AllocationEvidence::PartialNodeScope
    {
        let (observed, expected) = (facts.observed_nodes, facts.expected_nodes.max(1));
        reasons.push(if observed < expected {
            format!(
                "only {observed} of {expected} nodes {} observed",
                if observed == 1 { "was" } else { "were" }
            )
        } else {
            "telemetry did not observe the whole allocation".to_string()
        });
    }
    if !facts.completed {
        reasons.push(format!("job did not complete ({})", facts.scheduler_state));
    }
    reasons
}

/// `(differs among counted runs, differs only through runs left out)`; a
/// missing value counts as its own value.
fn row_difference(values: &[Option<String>], included: &[bool]) -> (bool, bool) {
    let distinct = |include: &dyn Fn(usize) -> bool| -> usize {
        values
            .iter()
            .enumerate()
            .filter(|(idx, _)| include(*idx))
            .map(|(_, value)| value.as_deref())
            .collect::<BTreeSet<_>>()
            .len()
    };
    let among_included = distinct(&|idx| included.get(idx).copied().unwrap_or(false)) >= 2;
    let among_all = distinct(&|_| true) >= 2;
    (among_included, !among_included && among_all)
}

/// Plain-English name of a matrix field; unknown fields keep their path.
fn plain_field_label(section: &str, path: &str) -> String {
    let known = match path {
        "host.gpu_model" => "GPU model",
        "host.gpu_count" => "GPU count",
        "host.gpu_vendor" => "GPU vendor",
        "host.gpu_driver" => "GPU driver",
        "host.gpu_memory_mib" => "GPU memory",
        "host.gpu_mig_mode" => "MIG mode",
        "host.gpu_mig_profile" => "MIG profile",
        "host.node_count" => "node count",
        "host.nodelist" => "node list",
        "host.arch" => "CPU architecture",
        "host.kernel" => "kernel",
        "host.slurm_version" => "Slurm version",
        "host.runtime_backend" => "container runtime",
        "host.runtime_version" => "container runtime version",
        "scheduler.state" => "scheduler state",
        "scheduler.failed" => "job failure",
        "first_failure.service" => "first failing service",
        "first_failure.exit_code" => "first failure exit code",
        _ => "",
    };
    if !known.is_empty() {
        return known.to_string();
    }
    let outcome_field = |field: &str| -> Option<&'static str> {
        Some(match field {
            "queue_wait_s" => "queue wait (s)",
            "time_to_ready_s" => "time to ready (s)",
            "wall_s" => "wall time (s)",
            "duration_seconds" => "duration (s)",
            "cpu_util_mean_pct" => "CPU utilization (mean %)",
            "gpu_util_mean_pct" => "GPU utilization (mean %)",
            "gpu_mem_peak_mib" => "peak GPU memory (MiB)",
            "idle_gpu_s" => "idle GPU time (GPU-s)",
            "declared_idle_gpu_seconds" => "declared idle GPU time (GPU-s)",
            "undeclared_idle_gpu_seconds" => "undeclared idle GPU time (GPU-s)",
            "observed_s" => "observed time (s)",
            "uncovered_s" => "unobserved time (s)",
            "coverage_ratio" => "telemetry uptime (ratio)",
            "gpu_energy_j" => "GPU energy (J)",
            "gpu_energy_wh" => "GPU energy (Wh)",
            "gpu_power_mean_w" => "mean GPU power (W)",
            _ => return None,
        })
    };
    match section {
        "evidence" => {
            let label = match path {
                "coverage_ratio" => Some("telemetry uptime".to_string()),
                "attempt_scope" => Some("requeue attempt scope".to_string()),
                "unobserved_tail_s" => Some("unobserved tail".to_string()),
                "skipped_jsonl_lines" => Some("skipped telemetry lines".to_string()),
                _ => path.split_once('.').map(|(collector, field)| {
                    let field = match field {
                        "nodes" => "nodes observed",
                        "degraded_ticks" => "degraded samples",
                        "supports_allocation_conclusions" => "allocation-wide evidence",
                        other => other,
                    };
                    format!("{} collector {field}", collector.to_ascii_uppercase())
                }),
            };
            if let Some(label) = label {
                return label;
            }
        }
        "metrics" => {
            if let Some(label) = outcome_field(path) {
                return label.to_string();
            }
        }
        "phases" => {
            // `phases.<phase>.<field>`; a phase name may itself contain dots.
            if let Some((phase, field)) = path
                .strip_prefix("phases.")
                .and_then(|rest| rest.rsplit_once('.'))
                && let Some(label) = outcome_field(field)
            {
                return format!("{phase} · {label}");
            }
        }
        "config" | "resources" => {
            if let Some(rest) = path.strip_prefix("redacted_fingerprints.") {
                let short = rest.strip_prefix("services.").unwrap_or(rest);
                return format!("{short} (redacted fingerprint)");
            }
            // An environment variable is named by itself; the service it is
            // set on stays in the path shown next to it.
            if let Some((_, variable)) = path.rsplit_once(".environment.")
                && !variable.is_empty()
            {
                return variable.to_string();
            }
            if let Some(svc) = path
                .strip_prefix("services.")
                .and_then(|rest| rest.strip_suffix(".wrap"))
                && !svc.is_empty()
            {
                return format!("{svc} profiler wrapper");
            }
        }
        "provenance" => {
            let label = match path {
                "script_sha256" | "submitted_script_sha256" => {
                    Some("rendered script SHA-256".to_string())
                }
                "effective_config_sha256" => Some("effective config SHA-256".to_string()),
                "provenance.tool_version" => Some("hpc-compose version".to_string()),
                "provenance.git.sha" => Some("Git commit".to_string()),
                "provenance.git.dirty" => Some("Git working tree dirty".to_string()),
                "provenance.git.branch" => Some("Git branch".to_string()),
                "provenance.source_content_hash" => Some("source content SHA-256".to_string()),
                _ => path
                    .strip_prefix("provenance.image_digests.")
                    .and_then(|rest| rest.rsplit_once('.'))
                    .and_then(|(svc, field)| {
                        let desc = match field {
                            "artifact_sha256" => "container image SHA-256",
                            "registry_digest" => "registry digest",
                            "base_artifact_sha256" => "base image SHA-256",
                            "prepare_recipe_sha256" => "prepare recipe SHA-256",
                            _ => return None,
                        };
                        Some(format!("{svc} {desc}"))
                    })
                    .or_else(|| {
                        path.strip_prefix("provenance.service_wraps.")
                            .and_then(|rest| rest.rsplit_once('.'))
                            .and_then(|(svc, field)| {
                                let desc = match field {
                                    "label" => "profiler wrapper",
                                    "argv_sha256" => "profiler wrapper argv SHA-256",
                                    _ => return None,
                                };
                                Some(format!("{svc} {desc}"))
                            })
                    })
                    .or_else(|| {
                        path.strip_prefix("provenance.image_refs.")
                            .map(|svc| format!("{svc} image reference"))
                    }),
            };
            if let Some(label) = label {
                return label;
            }
        }
        _ => {}
    }
    path.to_string()
}

/// Shortens a displayed setting value.
fn short_value(value: Option<&str>) -> String {
    match value {
        None => "—".to_string(),
        Some(text) if text.chars().count() > 40 => {
            format!("{}…", text.chars().take(39).collect::<String>())
        }
        Some(text) => text.to_string(),
    }
}

/// `88003 = H100 · others = A100` when one value is shared by most counted
/// runs, else `88001 = a · 88002 = b · …`.
fn summarize_included_values(
    values: &[Option<String>],
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
) -> String {
    let mut by_value: BTreeMap<Option<&str>, Vec<&str>> = BTreeMap::new();
    let mut first_seen: Vec<Option<&str>> = Vec::new();
    for (idx, (inc, value)) in inclusions.iter().zip(values).enumerate() {
        if !selection.get(idx).copied().unwrap_or(false) {
            continue;
        }
        let key = value.as_deref();
        if !by_value.contains_key(&key) {
            first_seen.push(key);
        }
        by_value.entry(key).or_default().push(inc.job_id.as_str());
    }
    let majority = first_seen
        .iter()
        .copied()
        .max_by(|a, b| {
            by_value[a]
                .len()
                .cmp(&by_value[b].len())
                // Prefer the earliest value on ties.
                .then_with(|| {
                    let pos = |v: &Option<&str>| first_seen.iter().position(|x| x == v);
                    pos(b).cmp(&pos(a))
                })
        })
        .filter(|value| by_value[value].len() >= 2);
    let mut parts: Vec<String> = Vec::new();
    for value in &first_seen {
        if Some(*value) == majority {
            continue;
        }
        parts.push(format!(
            "{} = {}",
            by_value[value].join(", "),
            short_value(*value)
        ));
    }
    if let Some(value) = majority {
        parts.push(format!("others = {}", short_value(value)));
    }
    parts.join(" · ")
}

/// Counted runs grouped by primary-factor level.
struct FactorGroups<'a> {
    /// Levels of all runs (counted or not) in [`sort_factor_levels`] order.
    levels: Vec<String>,
    /// Counted runs of each level, aligned with `levels`.
    included: Vec<Vec<&'a RunInclusionStatus>>,
    /// Run index of every counted run of each level, aligned with `levels`.
    included_idx: Vec<Vec<usize>>,
}

impl<'a> FactorGroups<'a> {
    fn new(inclusions: &'a [RunInclusionStatus], selection: &[bool]) -> Self {
        let mut levels: Vec<String> = Vec::new();
        for inc in inclusions {
            if let Some(level) = &inc.factor_value
                && !levels.contains(level)
            {
                levels.push(level.clone());
            }
        }
        sort_factor_levels(&mut levels);
        let mut included = vec![Vec::new(); levels.len()];
        let mut included_idx = vec![Vec::new(); levels.len()];
        for (idx, inc) in inclusions.iter().enumerate() {
            let Some(level) = inc.factor_value.as_ref() else {
                continue;
            };
            if selection.get(idx).copied().unwrap_or(false)
                && let Some(pos) = levels.iter().position(|l| l == level)
            {
                included[pos].push(inc);
                included_idx[pos].push(idx);
            }
        }
        Self {
            levels,
            included,
            included_idx,
        }
    }

    /// The reference level of every contrast: the first level in reading
    /// order with a counted run. Neither the order of `--jobs` nor how many
    /// runs a level has decides it, so leaving one run out keeps the
    /// reference unless no run of that level is left.
    fn baseline(&self) -> Option<usize> {
        (0..self.levels.len()).find(|&pos| !self.included[pos].is_empty())
    }

    /// Levels with counted runs after the reference, in reading order.
    fn treatments(&self) -> Vec<usize> {
        let baseline = self.baseline();
        (0..self.levels.len())
            .filter(|&pos| Some(pos) != baseline && !self.included[pos].is_empty())
            .collect()
    }

    fn populated_level_count(&self) -> usize {
        self.included.iter().filter(|runs| !runs.is_empty()).count()
    }

    /// Whether the value mix of a row differs between the counted runs of two
    /// levels.
    fn row_mix_differs(&self, values: &[Option<String>], a: usize, b: usize) -> bool {
        row_mix_differs_for_indices(values, &self.included_idx[a], &self.included_idx[b])
    }

    fn row_mix_differs_between_any_levels(&self, values: &[Option<String>]) -> bool {
        let populated: Vec<usize> = (0..self.levels.len())
            .filter(|&pos| !self.included[pos].is_empty())
            .collect();
        populated.iter().enumerate().any(|(i, &a)| {
            populated[i + 1..]
                .iter()
                .any(|&b| self.row_mix_differs(values, a, b))
        })
    }

    /// Indices of counted runs in `level_pos` that contribute a finite value
    /// for `metric`.
    fn metric_contributor_indices(
        &self,
        inclusions: &[RunInclusionStatus],
        level_pos: usize,
        metric: &ContrastMetric,
    ) -> Vec<usize> {
        self.included_idx[level_pos]
            .iter()
            .copied()
            .filter(|&idx| {
                inclusions
                    .get(idx)
                    .and_then(|r| (metric.extract)(r))
                    .is_some_and(f64::is_finite)
            })
            .collect()
    }
}

/// Whether the value mix of `values` differs between two contributor index sets.
fn row_mix_differs_for_indices(
    values: &[Option<String>],
    indices_a: &[usize],
    indices_b: &[usize],
) -> bool {
    let (n_a, n_b) = (indices_a.len(), indices_b.len());
    if n_a == 0 || n_b == 0 {
        return false;
    }
    let mix = |indices: &[usize]| -> BTreeMap<Option<&str>, usize> {
        let mut counts = BTreeMap::new();
        for &idx in indices {
            let value = values.get(idx).and_then(|v| v.as_deref());
            *counts.entry(value).or_insert(0) += 1;
        }
        counts
    };
    let (mix_a, mix_b) = (mix(indices_a), mix(indices_b));
    let keys: BTreeSet<&Option<&str>> = mix_a.keys().chain(mix_b.keys()).collect();
    keys.into_iter().any(|key| {
        let count_a = mix_a.get(key).copied().unwrap_or(0);
        let count_b = mix_b.get(key).copied().unwrap_or(0);
        count_a * n_b != count_b * n_a
    })
}

/// Whether a confounder row confounds the contrast between two finite
/// contributor index sets. Evidence rows are re-evaluated on the pair's own
/// contributors so an outlier in a third level does not contaminate clean
/// pairwise contrasts.
fn row_confounds_pair(
    row: &FactorMatrixRow,
    base_idx: &[usize],
    treat_idx: &[usize],
    inclusions: &[RunInclusionStatus],
) -> bool {
    if !row_mix_differs_for_indices(&row.values, base_idx, treat_idx) {
        return false;
    }
    if row.section == "evidence" {
        let pair_evidence: Vec<&RunMeasurementEvidence> = base_idx
            .iter()
            .chain(treat_idx.iter())
            .filter_map(|&idx| inclusions.get(idx).map(|r| &r.evidence))
            .collect();
        return !measurement_within_tolerance(&row.path, &pair_evidence);
    }
    true
}

/// Whether an uptime-sensitive metric is comparable across `runs`. Fails closed
/// whenever two or more runs contribute and any run lacks a known telemetry
/// uptime ratio or the uptime spread exceeds tolerance.
fn uptime_comparable(runs: &[&RunInclusionStatus]) -> std::result::Result<(), String> {
    if runs.len() < 2 {
        return Ok(());
    }
    let ratios: Vec<f64> = runs.iter().filter_map(|r| r.coverage_ratio).collect();
    if ratios.len() < runs.len() {
        return Err("not comparable (telemetry uptime unknown for at least one run)".to_string());
    }
    let (low, high) = min_max(&ratios);
    if !uptime_spread_within_tolerance(low, high) {
        return Err(format!(
            "not comparable (telemetry uptime differs: {} … {} %)",
            fixed(format_uptime_pct_floor(low * 100.0, 0.0), 1),
            fixed(format_uptime_pct_floor(high * 100.0, 0.0), 1)
        ));
    }
    Ok(())
}

/// Whether sampling-sensitive metrics (GPU energy, idle GPU time, GPU
/// utilization) are comparable across `runs`. Withholds integrated telemetry
/// metrics while keeping wall time comparable whenever:
/// - two or more runs were recorded with different sampling intervals (e.g.
///   `5s` vs `30s`), or
/// - any run has too few telemetry samples (`< MIN_COMPARABLE_SAMPLE_COUNT`) or
///   a sampling interval that is too coarse relative to its wall time
///   (`dt / wall >= MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO`), checked even for
///   single-run group aggregates.
fn sampling_interval_comparable(runs: &[&RunInclusionStatus]) -> std::result::Result<(), String> {
    if runs.len() >= 2 {
        let intervals: BTreeSet<u64> = runs
            .iter()
            .filter_map(|r| r.evidence.sampler_interval_seconds)
            .collect();
        if intervals.len() >= 2 {
            let listed: Vec<String> = intervals.into_iter().map(|s| format!("{s}s")).collect();
            return Err(format!(
                "measured with different sampling ({}): energy and idle time are not comparable",
                listed.join(" vs ")
            ));
        }
    }
    if let Some(reason) = undersampled_comparison_reason(runs.iter().map(|r| {
        (
            r.evidence.sample_count,
            r.evidence.sampler_interval_seconds,
            r.evidence.wall_seconds,
        )
    })) {
        return Err(reason);
    }
    Ok(())
}

fn is_sampling_interval_factor(selected_factor: Option<&str>) -> bool {
    selected_factor.is_some_and(|f| f == "metrics.interval" || f.ends_with(".metrics.interval"))
}

fn has_sampling_sensitive_gpu_metric(run: &RunInclusionStatus) -> bool {
    run.gpu_energy_wh.is_some_and(f64::is_finite)
        || run.gpu_util_mean_pct.is_some_and(f64::is_finite)
        || run.idle_gpu_seconds.is_some_and(f64::is_finite)
}

fn pair_sampling_warning(
    base_runs: &[&RunInclusionStatus],
    treat_runs: &[&RunInclusionStatus],
    base_level: &str,
    treat_level: &str,
    selected_factor: Option<&str>,
) -> Option<String> {
    let base_gpu: Vec<&RunInclusionStatus> = base_runs
        .iter()
        .copied()
        .filter(|r| has_sampling_sensitive_gpu_metric(r))
        .collect();
    let treat_gpu: Vec<&RunInclusionStatus> = treat_runs
        .iter()
        .copied()
        .filter(|r| has_sampling_sensitive_gpu_metric(r))
        .collect();
    if base_gpu.is_empty() || treat_gpu.is_empty() {
        return None;
    }
    let combined: Vec<&RunInclusionStatus> =
        base_gpu.iter().chain(treat_gpu.iter()).copied().collect();
    sampling_interval_comparable(&combined).err().or_else(|| {
        is_sampling_interval_factor(selected_factor).then(|| {
            format!(
                "measured with different sampling ({base_level} vs {treat_level}): energy and idle time are not comparable"
            )
        })
    })
}

/// One compared metric with the way its value is read from a run.
struct ContrastMetric {
    spec: MetricSpec,
    extract: fn(&RunInclusionStatus) -> Option<f64>,
    /// Evidence class of the total, for totals summed over the allocation.
    evidence: Option<fn(&RunInclusionStatus) -> AllocationEvidence>,
}

/// The compared metrics, in the order the report lists them.
fn metric_specs() -> [ContrastMetric; 6] {
    [
        ContrastMetric {
            spec: MetricSpec {
                metric: "wall_seconds",
                label: "Wall time",
                prose_label: "wall time",
                unit: "s",
                duration: true,
                uptime_sensitive: false,
                sampling_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.wall_seconds,
            evidence: None,
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "gpu_energy_wh",
                label: "GPU energy",
                prose_label: "GPU energy",
                unit: "Wh",
                duration: false,
                uptime_sensitive: true,
                sampling_sensitive: true,
                evidence_field: Some("gpu_energy_evidence"),
            },
            extract: |r| r.gpu_energy_wh,
            evidence: Some(|r| r.gpu_energy_evidence),
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "gpu_util_mean_pct",
                label: "GPU utilization",
                prose_label: "GPU utilization",
                unit: "%",
                duration: false,
                uptime_sensitive: false,
                sampling_sensitive: true,
                evidence_field: None,
            },
            extract: |r| r.gpu_util_mean_pct,
            evidence: None,
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "idle_gpu_seconds",
                label: "Idle GPU time",
                prose_label: "idle GPU time",
                unit: "GPU-s",
                duration: false,
                uptime_sensitive: true,
                sampling_sensitive: true,
                evidence_field: Some("idle_gpu_evidence"),
            },
            extract: |r| r.idle_gpu_seconds,
            evidence: Some(|r| r.idle_gpu_evidence),
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "time_to_ready_s",
                label: "Time to ready",
                prose_label: "time to ready",
                unit: "s",
                duration: true,
                uptime_sensitive: false,
                sampling_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.time_to_ready_s,
            evidence: None,
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "peak_vram_gib",
                label: "Peak VRAM",
                prose_label: "peak VRAM",
                unit: "GiB",
                duration: false,
                uptime_sensitive: false,
                sampling_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.peak_vram_gib,
            evidence: None,
        },
    ]
}

/// Metrics whose contrasts decide the verdict.
const VERDICT_METRICS: [&str; 3] = ["wall_seconds", "gpu_energy_wh", "gpu_util_mean_pct"];

/// Whether any of `runs` states this metric as a lower bound.
fn any_lower_bound(metric: &ContrastMetric, runs: &[&RunInclusionStatus]) -> bool {
    metric.evidence.is_some_and(|evidence| {
        runs.iter()
            .any(|r| (metric.extract)(r).is_some() && evidence(r) == AllocationEvidence::LowerBound)
    })
}

/// Contrasts of every treatment level against the baseline level.
fn build_contrasts(
    inclusions: &[RunInclusionStatus],
    groups: &FactorGroups<'_>,
    confounder_rows: &[&FactorMatrixRow],
    selected_factor: Option<&str>,
) -> Vec<MetricContrast> {
    let Some(baseline) = groups.baseline() else {
        return Vec::new();
    };
    let factor_is_sampling = is_sampling_interval_factor(selected_factor);
    let mut out = Vec::new();
    for treatment in groups.treatments() {
        for metric in metric_specs() {
            let base_idx = groups.metric_contributor_indices(inclusions, baseline, &metric);
            let treat_idx = groups.metric_contributor_indices(inclusions, treatment, &metric);
            if base_idx.is_empty() || treat_idx.is_empty() {
                continue;
            }
            let base_runs: Vec<&RunInclusionStatus> =
                base_idx.iter().map(|&idx| &inclusions[idx]).collect();
            let treat_runs: Vec<&RunInclusionStatus> =
                treat_idx.iter().map(|&idx| &inclusions[idx]).collect();
            let combined: Vec<&RunInclusionStatus> =
                base_runs.iter().chain(treat_runs.iter()).copied().collect();
            if metric.spec.sampling_sensitive
                && (factor_is_sampling || sampling_interval_comparable(&combined).is_err())
            {
                continue;
            }
            if metric.spec.uptime_sensitive
                && (uptime_comparable(&base_runs).is_err()
                    || uptime_comparable(&treat_runs).is_err()
                    || uptime_comparable(&combined).is_err())
            {
                continue;
            }
            let base_vals: Vec<f64> = base_runs
                .iter()
                .filter_map(|r| (metric.extract)(r))
                .collect();
            let treat_vals: Vec<f64> = treat_runs
                .iter()
                .filter_map(|r| (metric.extract)(r))
                .collect();
            let confounded = confounder_rows
                .iter()
                .any(|row| row_confounds_pair(row, &base_idx, &treat_idx, inclusions));
            let base_lower_bound = any_lower_bound(&metric, &base_runs);
            let treat_lower_bound = any_lower_bound(&metric, &treat_runs);
            if let Some(mut contrast) = metric_contrast(
                &metric.spec,
                (&groups.levels[baseline], &base_vals),
                (&groups.levels[treatment], &treat_vals),
                confounded,
            ) {
                contrast.base_lower_bound = base_lower_bound;
                contrast.treat_lower_bound = treat_lower_bound;
                contrast.lower_bound = base_lower_bound || treat_lower_bound;
                out.push(contrast);
            }
        }
    }
    out
}

/// Mean and sample variance (`n − 1`; zero for a single value).
fn mean_and_variance(values: &[f64]) -> (f64, f64) {
    let n = values.len() as f64;
    let mean = values.iter().sum::<f64>() / n;
    let variance = if values.len() < 2 {
        0.0
    } else {
        values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (n - 1.0)
    };
    (mean, variance)
}

fn min_max(values: &[f64]) -> (f64, f64) {
    values
        .iter()
        .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), &v| {
            (lo.min(v), hi.max(v))
        })
}

/// Log-ratio Welch 95 % confidence interval for `(treatment / baseline − 1) * 100`
/// when both groups have at least [`MIN_RUNS_PER_LEVEL_FOR_CI`] strictly
/// positive observations. Respects denominator uncertainty in small groups and
/// never drops below −100 %.
fn log_ratio_welch_ci95_pct(base: &[f64], treat: &[f64]) -> Option<(f64, f64)> {
    if base.len() < MIN_RUNS_PER_LEVEL_FOR_CI
        || treat.len() < MIN_RUNS_PER_LEVEL_FOR_CI
        || !base.iter().all(|&v| v > 0.0 && v.is_finite())
        || !treat.iter().all(|&v| v > 0.0 && v.is_finite())
    {
        return None;
    }
    let log_base: Vec<f64> = base.iter().map(|v| v.ln()).collect();
    let log_treat: Vec<f64> = treat.iter().map(|v| v.ln()).collect();
    let (mean_lb, var_lb) = mean_and_variance(&log_base);
    let (mean_lt, var_lt) = mean_and_variance(&log_treat);
    let diff_log = mean_lt - mean_lb;
    let se_lb = var_lb / base.len() as f64;
    let se_lt = var_lt / treat.len() as f64;
    let se2_log = se_lb + se_lt;
    let (lo_log, hi_log) = if se2_log > 0.0 {
        let df_log = se2_log.powi(2)
            / (se_lt.powi(2) / (treat.len() - 1) as f64 + se_lb.powi(2) / (base.len() - 1) as f64);
        let half_log = student_t_975((df_log.floor() as usize).max(1)) * se2_log.sqrt();
        (diff_log - half_log, diff_log + half_log)
    } else {
        (diff_log, diff_log)
    };
    Some((
        round4((lo_log.exp() - 1.0) * 100.0),
        round4((hi_log.exp() - 1.0) * 100.0),
    ))
}

fn metric_contrast(
    spec: &MetricSpec,
    (base_level, base): (&str, &[f64]),
    (treat_level, treat): (&str, &[f64]),
    confounded: bool,
) -> Option<MetricContrast> {
    if base.is_empty() || treat.is_empty() {
        return None;
    }
    let (n_base, n_treat) = (base.len(), treat.len());
    let (mean_base, var_base) = mean_and_variance(base);
    let (mean_treat, var_treat) = mean_and_variance(treat);
    let diff = mean_treat - mean_base;
    let (interval_kind, interval_low, interval_high) = if n_base >= MIN_RUNS_PER_LEVEL_FOR_CI
        && n_treat >= MIN_RUNS_PER_LEVEL_FOR_CI
    {
        let se_base = var_base / n_base as f64;
        let se_treat = var_treat / n_treat as f64;
        let se2 = se_base + se_treat;
        if se2 > 0.0 {
            // Welch–Satterthwaite degrees of freedom, floored for the t table.
            let df = se2.powi(2)
                / (se_treat.powi(2) / (n_treat - 1) as f64 + se_base.powi(2) / (n_base - 1) as f64);
            let half = student_t_975((df.floor() as usize).max(1)) * se2.sqrt();
            (
                IntervalKind::WelchCi95,
                Some(diff - half),
                Some(diff + half),
            )
        } else {
            (IntervalKind::WelchCi95, Some(diff), Some(diff))
        }
    } else if n_base == 1 && n_treat == 1 {
        (IntervalKind::SinglePair, None, None)
    } else {
        let (base_min, base_max) = min_max(base);
        let (treat_min, treat_max) = min_max(treat);
        (
            IntervalKind::PairwiseRange,
            Some(treat_min - base_max),
            Some(treat_max - base_min),
        )
    };
    let hedges_g = if n_base >= MIN_RUNS_PER_LEVEL_FOR_CI && n_treat >= MIN_RUNS_PER_LEVEL_FOR_CI {
        let df = (n_base + n_treat - 2) as f64;
        let pooled = ((n_base - 1) as f64 * var_base + (n_treat - 1) as f64 * var_treat) / df;
        (pooled > 0.0).then(|| (1.0 - 3.0 / (4.0 * df - 1.0)) * diff / pooled.sqrt())
    } else {
        None
    };
    let as_pct = |bound: Option<f64>| {
        bound
            .filter(|_| mean_base != 0.0)
            .map(|b| round4(b / mean_base.abs() * 100.0))
    };
    let (interval_low_pct, interval_high_pct, pct_interval_method) =
        if interval_kind == IntervalKind::WelchCi95 && spec.unit != "%" {
            if let Some((lo_pct, hi_pct)) = log_ratio_welch_ci95_pct(base, treat) {
                (
                    Some(lo_pct),
                    Some(hi_pct),
                    Some(PctIntervalMethod::LogRatioWelch),
                )
            } else {
                let lo = as_pct(interval_low);
                let hi = as_pct(interval_high);
                let method = lo.and(hi).map(|_| PctIntervalMethod::LinearApprox);
                (lo, hi, method)
            }
        } else {
            let lo = as_pct(interval_low);
            let hi = as_pct(interval_high);
            let method = (spec.unit != "%" && lo.is_some() && hi.is_some())
                .then_some(PctIntervalMethod::LinearApprox);
            (lo, hi, method)
        };
    Some(MetricContrast {
        metric: spec.metric.to_string(),
        label: spec.label.to_string(),
        prose_label: spec.prose_label.to_string(),
        unit: spec.unit.to_string(),
        baseline_level: base_level.to_string(),
        treatment_level: treat_level.to_string(),
        n_base,
        n_treat,
        mean_base: round4(mean_base),
        mean_treat: round4(mean_treat),
        delta_pct: (mean_base != 0.0).then(|| round4(diff / mean_base.abs() * 100.0)),
        speedup_x: (spec.duration && mean_base > 0.0 && mean_treat > 0.0)
            .then(|| round4(mean_base / mean_treat)),
        interval_kind,
        interval_low: interval_low.map(round4),
        interval_high: interval_high.map(round4),
        interval_low_pct,
        interval_high_pct,
        pct_interval_method,
        runs_to_add_base: MIN_RUNS_PER_LEVEL_FOR_CI.saturating_sub(n_base),
        runs_to_add_treat: MIN_RUNS_PER_LEVEL_FOR_CI.saturating_sub(n_treat),
        hedges_g: hedges_g.map(round4),
        lower_bound: false,
        base_lower_bound: false,
        treat_lower_bound: false,
        confounded,
    })
}

/// `wall time, GPU energy and GPU utilization`.
fn join_and(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

/// `3 runs per level`, or `2 vs 3 runs` (treatment first) when the levels
/// have different numbers of runs.
fn runs_phrase(c: &MetricContrast) -> String {
    if c.n_treat == c.n_base {
        format!(
            "{} run{} per level",
            c.n_base,
            if c.n_base == 1 { "" } else { "s" }
        )
    } else {
        format!("{} vs {} runs", c.n_treat, c.n_base)
    }
}

/// The interval of a contrast as a reader states it: `95 % CI −28.1 … −23.7 %`
/// or `range −31.2 … −24.4 %`, in percent of the baseline mean (percentage
/// points for a metric that is itself a percentage, metric units when the
/// baseline mean is zero). `None` for a single pair, which has no interval.
pub(crate) fn interval_phrase(c: &MetricContrast) -> Option<String> {
    let lead = match c.interval_kind {
        IntervalKind::WelchCi95 => "95 % CI",
        IntervalKind::PairwiseRange => "range",
        IntervalKind::SinglePair => return None,
    };
    let (low, high) = (c.interval_low?, c.interval_high?);
    let (low, high, unit) = if c.unit == "%" {
        (signed(low, 1), signed(high, 1), "pp")
    } else if let (Some(low), Some(high)) = (c.interval_low_pct, c.interval_high_pct) {
        (signed(low, 1), signed(high, 1), "%")
    } else {
        (signed(low, 2), signed(high, 2), c.unit.as_str())
    };
    // Bounds that read the same say that the runs did not vary, not that
    // the difference is known exactly.
    if low == high {
        return Some(format!("{lead} {low} {unit} with no spread between runs"));
    }
    Some(format!("{lead} {low} … {high} {unit}"))
}

/// The runs a contrast lacks for a Welch 95 % interval, such as
/// `1 TP_SIZE=2 run` or `2 TP_SIZE=1 runs and 1 TP_SIZE=2 run`; `None` when
/// both levels have enough.
fn runs_to_add(c: &MetricContrast, factor: &str) -> Option<String> {
    let need = |count: usize, level: &str| {
        (count > 0).then(|| {
            format!(
                "{count} {factor}={level} run{}",
                if count == 1 { "" } else { "s" }
            )
        })
    };
    let parts: Vec<String> = [
        need(c.runs_to_add_base, &c.baseline_level),
        need(c.runs_to_add_treat, &c.treatment_level),
    ]
    .into_iter()
    .flatten()
    .collect();
    (!parts.is_empty()).then(|| join_and(&parts))
}

/// Size and direction of a contrast for a sentence: the size (`25.9 %`,
/// `22.9 percentage points`, or metric units when the baseline mean is zero)
/// and `-1`, `0` or `1` for lower, the same, or higher. The direction follows
/// the digits shown, so a difference that rounds to zero is "the same".
fn difference_size(c: &MetricContrast) -> (String, i8) {
    let diff = c.mean_treat - c.mean_base;
    let (value, decimals, unit) = if c.unit == "%" {
        (diff, 1, "percentage points")
    } else if let Some(pct) = c.delta_pct {
        (pct, 1, "%")
    } else {
        (diff, 2, c.unit.as_str())
    };
    let shown = fixed(value.abs(), decimals);
    let direction = if shown.chars().all(|ch| ch == '0' || ch == '.') {
        0
    } else if value < 0.0 {
        -1
    } else {
        1
    };
    (format!("{shown} {unit}"), direction)
}

/// `Wall time is 27.2 % lower with TP_SIZE=2 than with TP_SIZE=1`.
fn observed_difference(c: &MetricContrast, factor: &str) -> String {
    let (size, direction) = difference_size(c);
    let (treat, base) = (
        format!("{factor}={}", c.treatment_level),
        format!("{factor}={}", c.baseline_level),
    );
    let subject = if c.lower_bound {
        format!("Observed {}", c.prose_label)
    } else {
        c.label.clone()
    };
    match direction {
        0 => format!("{subject} is the same with {treat} and {base}"),
        d => format!(
            "{subject} is {size} {} with {treat} than with {base}",
            if d < 0 { "lower" } else { "higher" }
        ),
    }
}

/// ` (range −31.2 … −24.4 %; 2 vs 3 runs)`, or nothing for a single pair.
fn certainty_parenthesis(c: &MetricContrast) -> String {
    match interval_phrase(c) {
        Some(interval) => format!(" ({interval}; {})", runs_phrase(c)),
        None => String::new(),
    }
}

/// Whether the Welch 95 % interval of a contrast excludes zero, requiring
/// same-sign agreement between the arithmetic bounds and, for non-percentage
/// ratio CIs, the log-ratio percentage bounds so opposite-sign intervals
/// (such as strongly bimodal positive distributions) never claim significance.
fn excludes_zero(c: &MetricContrast) -> bool {
    if c.interval_kind != IntervalKind::WelchCi95 {
        return false;
    }
    let abs_bounds = c.interval_low.zip(c.interval_high);
    let pct_bounds = (c.unit != "%")
        .then(|| c.interval_low_pct.zip(c.interval_high_pct))
        .flatten();
    match (abs_bounds, pct_bounds) {
        (Some((lo, hi)), Some((lo_pct, hi_pct))) => {
            (lo > 0.0 && lo_pct > 0.0) || (hi < 0.0 && hi_pct < 0.0)
        }
        (Some((lo, hi)), None) => lo > 0.0 || hi < 0.0,
        (None, Some((lo_pct, hi_pct))) => lo_pct > 0.0 || hi_pct < 0.0,
        (None, None) => false,
    }
}

/// How many confounders the verdict sentence names; its reasons list all.
const NAMED_CONFOUNDERS: usize = 2;

/// Reading order of confounders: the hardware and software the runs had, the
/// resources they asked for, the workload settings, then provenance,
/// telemetry collection, and outcomes, which follow from the rest.
pub(crate) fn confounder_rank(section: &str) -> usize {
    match section {
        "host" => 0,
        "resources" => 1,
        "config" => 2,
        "provenance" => 3,
        "evidence" => 4,
        "outcome" => 5,
        _ => 6,
    }
}

/// `a, b, c and 4 more`: at most three paths, then a count.
fn listed_paths(paths: &[String]) -> String {
    if paths.len() <= 3 {
        join_and(paths)
    } else {
        format!("{} and {} more", paths[..3].join(", "), paths.len() - 3)
    }
}

/// The verdict without a primary factor: the `--factor` the reader passed
/// and why it cannot split the runs, or the settings to choose from.
fn no_factor_verdict(hint: FactorHint<'_>) -> ComparisonVerdict {
    let candidates = hint.candidates;
    let headline = match hint.rejected {
        Some(rejected) => format!(
            "The runs are described but not compared: --factor {} {}.",
            rejected.path, rejected.reason
        ),
        None => {
            "No primary factor is selected, so the runs are described but not compared.".to_string()
        }
    };
    let detail = match (candidates.len(), hint.rejected.is_some()) {
        (0, _) => match (hint.has_redacted_snapshots, hint.script_sha256_differs) {
            (true, true) => {
                "Visible config settings match, but redacted export fields (environment, commands, \
                 scripts, volumes) were omitted and rendered script SHA-256 differs across runs — \
                 something outside visible settings changed (pass --factor script_sha256 to group \
                 by script)."
                    .to_string()
            }
            (true, false) => {
                "Visible config settings match, but redacted export fields (environment, commands, \
                 scripts, volumes) were omitted during export and may differ."
                    .to_string()
            }
            (false, true) => {
                "Visible config and resource settings match, but rendered script SHA-256 differs \
                 across runs — something outside visible settings changed (pass --factor \
                 script_sha256 to group by script)."
                    .to_string()
            }
            (false, false) => "No config or resource setting differs across the runs.".to_string(),
        },
        (1, _) => format!("The one setting that differs is {}.", candidates[0]),
        (n, true) => format!(
            "The {n} settings that differ are {}.",
            listed_paths(candidates)
        ),
        (n, false) => format!(
            "{n} config/resource settings differ ({}); choose one with --factor to compare its \
             levels.",
            listed_paths(candidates)
        ),
    };
    verdict(
        VerdictId::NoFactor,
        VerdictStatus::Inconclusive,
        headline,
        detail,
        Vec::new(),
    )
}

struct VerdictInputs<'a> {
    selected_factor: Option<&'a str>,
    factor_hint: FactorHint<'a>,
    inclusions: &'a [RunInclusionStatus],
    selection: &'a [bool],
    groups: &'a FactorGroups<'a>,
    contrasts: &'a [MetricContrast],
    confounders: &'a [ConfounderSummary],
    confounder_rows: &'a [&'a FactorMatrixRow],
    factor_consequence_labels: &'a [String],
}

/// Appends plain-language context about factor consequences and withheld
/// sampling-sensitive metrics to an unconfounded verdict detail.
fn append_verdict_context(
    mut detail: String,
    consequence_labels: &[String],
    sampling_warning: Option<&str>,
) -> String {
    if !consequence_labels.is_empty() {
        let listed = listed_paths(consequence_labels);
        let verb = if consequence_labels.len() == 1 {
            "differs"
        } else {
            "differ"
        };
        let sentence = format!(
            "The {listed} {verb} as a result of this choice; no uncontrolled setting differs."
        );
        if detail.is_empty() {
            detail = sentence;
        } else {
            detail.push(' ');
            detail.push_str(&sentence);
        }
    }
    if let Some(warn) = sampling_warning {
        let sentence = format!(
            "{} (GPU energy, idle GPU time and GPU utilization contrasts were withheld; wall time \
             remains comparable).",
            capitalize(warn)
        );
        if detail.is_empty() {
            detail = sentence;
        } else {
            detail.push(' ');
            detail.push_str(&sentence);
        }
    }
    detail
}

fn verdict(
    id: VerdictId,
    status: VerdictStatus,
    headline: String,
    detail: String,
    reasons: Vec<String>,
) -> ComparisonVerdict {
    ComparisonVerdict {
        id,
        status,
        headline,
        detail,
        reasons,
    }
}

/// The verdict of one selection. A difference is only called significant
/// when the Welch 95 % interval of a verdict metric excludes zero and no
/// other setting differs between the two levels; with fewer than
/// [`MIN_RUNS_PER_LEVEL_FOR_CI`] runs in a level the sentence states the
/// observed range and what to add.
fn build_verdict(inputs: &VerdictInputs<'_>) -> ComparisonVerdict {
    let total = inputs.inclusions.len();
    let counted = |idx: usize| inputs.selection.get(idx).copied().unwrap_or(false);
    let included = (0..total).filter(|&idx| counted(idx)).count();
    let exclusion_reasons: Vec<String> = inputs
        .inclusions
        .iter()
        .enumerate()
        .filter(|(idx, _)| !counted(*idx))
        .map(|(_, r)| {
            if r.exclusion_reasons.is_empty() {
                format!("{}: left out of this selection", r.job_id)
            } else {
                format!("{}: {}", r.job_id, r.exclusion_reasons.join("; "))
            }
        })
        .collect();
    if included < 2 {
        return verdict(
            VerdictId::TooFewRuns,
            VerdictStatus::Inconclusive,
            format!(
                "Too few runs to compare: {included} of {total} {} counted, and at least two are \
                 needed.",
                if included == 1 { "is" } else { "are" }
            ),
            String::new(),
            exclusion_reasons,
        );
    }
    let Some(factor_path) = inputs.selected_factor else {
        return no_factor_verdict(inputs.factor_hint);
    };
    let factor = factor_short_name(factor_path);
    if inputs.groups.populated_level_count() < 2 {
        return verdict(
            VerdictId::SingleLevel,
            VerdictStatus::Inconclusive,
            format!("Every counted run uses the same {factor}, so there is nothing to compare."),
            String::new(),
            exclusion_reasons,
        );
    }
    let primary: Vec<&MetricContrast> = inputs
        .contrasts
        .iter()
        .filter(|c| VERDICT_METRICS.contains(&c.metric.as_str()))
        .collect();
    let Some(first) = primary.first().copied() else {
        return verdict(
            VerdictId::NoMetrics,
            VerdictStatus::Inconclusive,
            format!(
                "Wall time, GPU energy and GPU utilization are missing for at least one {factor} \
                 level, so the levels cannot be compared."
            ),
            String::new(),
            Vec::new(),
        );
    };
    // One pair of levels decides the sentence: the first treatment level
    // against the baseline.
    let pair: Vec<&MetricContrast> = primary
        .iter()
        .copied()
        .filter(|c| c.treatment_level == first.treatment_level)
        .collect();
    let evidence_lines: Vec<String> = pair.iter().map(|c| describe_contrast(c)).collect();
    let needed = runs_to_add(first, &factor);
    let base_pos = inputs
        .groups
        .levels
        .iter()
        .position(|l| l == &first.baseline_level);
    let treat_pos = inputs
        .groups
        .levels
        .iter()
        .position(|l| l == &first.treatment_level);

    if first.confounded {
        let specs = metric_specs();
        let first_metric = specs.iter().find(|m| m.spec.metric == first.metric);
        let pair_confounder_paths: BTreeSet<&str> = match (base_pos, treat_pos, first_metric) {
            (Some(bp), Some(tp), Some(metric)) => {
                let base_idx =
                    inputs
                        .groups
                        .metric_contributor_indices(inputs.inclusions, bp, metric);
                let treat_idx =
                    inputs
                        .groups
                        .metric_contributor_indices(inputs.inclusions, tp, metric);
                inputs
                    .confounder_rows
                    .iter()
                    .filter(|row| row_confounds_pair(row, &base_idx, &treat_idx, inputs.inclusions))
                    .map(|row| row.path.as_str())
                    .collect()
            }
            _ => BTreeSet::new(),
        };
        let mut between: Vec<&ConfounderSummary> = inputs
            .confounders
            .iter()
            .filter(|c| pair_confounder_paths.contains(c.path.as_str()))
            .collect();
        between.sort_by_key(|c| confounder_rank(&c.section));
        let named: Vec<String> = between
            .iter()
            .take(NAMED_CONFOUNDERS)
            .map(|c| {
                // A plain label reads with an article; a raw path does not.
                if c.plain_label == c.path {
                    c.plain_label.clone()
                } else {
                    format!("the {}", c.plain_label)
                }
            })
            .collect();
        let plain: Vec<String> = between
            .iter()
            .take(NAMED_CONFOUNDERS)
            .map(|c| c.plain_label.clone())
            .collect();
        let unnamed = between.len() - named.len();
        let (named_text, plain_text) = if unnamed == 0 {
            (join_and(&named), join_and(&plain))
        } else {
            let others = format!(
                "{unnamed} other recorded field{}",
                if unnamed == 1 { "" } else { "s" }
            );
            (
                format!("{} and {others}", named.join(", ")),
                format!("{} and the {others} listed", plain.join(", ")),
            )
        };
        let scope = if first.interval_kind == IntervalKind::SinglePair {
            "in this one pair of runs"
        } else {
            "in these runs"
        };
        let mut detail = format!("To attribute it, compare runs that share the same {plain_text}.");
        if let Some(needed) = &needed {
            detail.push_str(&format!(" For a 95 % CI, also add {needed}."));
        }
        return verdict(
            VerdictId::Confounded,
            VerdictStatus::Confounded,
            format!(
                "{} {scope}{}, but {named_text} also differ{} between the two groups, so the {} \
                 cannot be attributed to {factor} alone.",
                observed_difference(first, &factor),
                certainty_parenthesis(first),
                if between.len() == 1 { "s" } else { "" },
                if difference_size(first).1 == 0 {
                    "result"
                } else {
                    "difference"
                }
            ),
            detail,
            between
                .iter()
                .map(|c| format!("{}: {}", c.plain_label, c.values_summary))
                .collect(),
        );
    }

    let pair_sampling_warning = match (base_pos, treat_pos) {
        (Some(bp), Some(tp)) => pair_sampling_warning(
            &inputs.groups.included[bp],
            &inputs.groups.included[tp],
            &first.baseline_level,
            &first.treatment_level,
            inputs.selected_factor,
        ),
        _ => None,
    };

    let significant: Vec<&MetricContrast> = pair
        .iter()
        .copied()
        .filter(|c| !c.confounded && excludes_zero(c))
        .collect();
    if let Some(lead) = significant.first().copied() {
        let (size, direction) = difference_size(lead);
        let actual_dir = if direction != 0 {
            direction
        } else if lead.mean_treat < lead.mean_base {
            -1
        } else {
            1
        };
        let shown_size = if direction == 0 {
            if lead.unit == "%" {
                "< 0.1 percentage points".to_string()
            } else if lead.delta_pct.is_some() {
                "< 0.1 %".to_string()
            } else {
                format!("< 0.01 {}", lead.unit)
            }
        } else {
            size
        };
        let others: Vec<String> = significant[1..]
            .iter()
            .map(|c| {
                if c.lower_bound {
                    format!("observed {} (lower-bound telemetry)", c.prose_label)
                } else {
                    c.prose_label.clone()
                }
            })
            .collect();
        let ci_unclear: Vec<String> = pair
            .iter()
            .filter(|c| {
                !c.confounded && !excludes_zero(c) && c.interval_kind == IntervalKind::WelchCi95
            })
            .map(|c| c.prose_label.clone())
            .collect();
        let underpowered: Vec<String> = pair
            .iter()
            .filter(|c| !c.confounded && c.interval_kind != IntervalKind::WelchCi95)
            .map(|c| c.prose_label.clone())
            .collect();
        let confounded_others: Vec<String> = pair
            .iter()
            .filter(|c| c.confounded)
            .map(|c| c.prose_label.clone())
            .collect();
        let mut detail_parts: Vec<String> = Vec::new();
        let lead_in = |items: &[String], parts: &[String]| {
            if parts.is_empty() {
                capitalize(&join_and(items))
            } else {
                join_and(items)
            }
        };
        if !others.is_empty() {
            detail_parts.push(format!(
                "{} also differ{}",
                capitalize(&join_and(&others)),
                if others.len() == 1 { "s" } else { "" }
            ));
        }
        if !ci_unclear.is_empty() {
            detail_parts.push(format!(
                "{} show{} no clear difference ({} 95 % CI includes zero)",
                lead_in(&ci_unclear, &detail_parts),
                if ci_unclear.len() == 1 { "s" } else { "" },
                if ci_unclear.len() == 1 {
                    "its"
                } else {
                    "their"
                }
            ));
        }
        if !underpowered.is_empty() {
            detail_parts.push(format!(
                "{} ha{} too few runs for a 95 % CI",
                lead_in(&underpowered, &detail_parts),
                if underpowered.len() == 1 { "s" } else { "ve" }
            ));
        }
        if !confounded_others.is_empty() {
            detail_parts.push(format!(
                "{} {} confounded by another differing setting",
                lead_in(&confounded_others, &detail_parts),
                if confounded_others.len() == 1 {
                    "is"
                } else {
                    "are"
                }
            ));
        }
        let detail = if detail_parts.is_empty() {
            "The 95 % Welch interval of the difference excludes zero.".to_string()
        } else {
            format!("{}.", detail_parts.join("; "))
        };
        let detail = append_verdict_context(
            detail,
            inputs.factor_consequence_labels,
            pair_sampling_warning.as_deref(),
        );
        let headline = if lead.lower_bound {
            format!(
                "Observed {} is {shown_size} {} with {factor}={} than with {factor}={}{}; \
                 lower-bound telemetry, so total {} cannot be ordered.",
                lead.prose_label,
                if actual_dir < 0 { "lower" } else { "higher" },
                lead.treatment_level,
                lead.baseline_level,
                certainty_parenthesis(lead),
                lead.prose_label
            )
        } else {
            format!(
                "{factor}={} {} {} by {shown_size} compared with {factor}={}{}.",
                lead.treatment_level,
                if actual_dir < 0 { "lowers" } else { "raises" },
                lead.prose_label,
                lead.baseline_level,
                certainty_parenthesis(lead)
            )
        };
        return verdict(
            VerdictId::Significant,
            VerdictStatus::Significant,
            headline,
            detail,
            evidence_lines,
        );
    }
    let ci_metrics: Vec<&MetricContrast> = pair
        .iter()
        .copied()
        .filter(|c| !c.confounded && c.interval_kind == IntervalKind::WelchCi95)
        .collect();
    if first.interval_kind == IntervalKind::WelchCi95 && !ci_metrics.is_empty() {
        let labels: Vec<String> = ci_metrics.iter().map(|c| c.prose_label.clone()).collect();
        let underpowered: Vec<&MetricContrast> = pair
            .iter()
            .copied()
            .filter(|c| !c.confounded && c.interval_kind != IntervalKind::WelchCi95)
            .collect();
        let confounded_others: Vec<String> = pair
            .iter()
            .filter(|c| c.confounded)
            .map(|c| c.prose_label.clone())
            .collect();
        let mut detail_parts: Vec<String> = Vec::new();
        if !underpowered.is_empty() {
            let names: Vec<String> = underpowered.iter().map(|c| c.prose_label.clone()).collect();
            let add = runs_to_add(underpowered[0], &factor)
                .map(|n| format!(": add {n}"))
                .unwrap_or_default();
            detail_parts.push(format!(
                "{} ha{} too few runs for a 95 % CI{add}",
                capitalize(&join_and(&names)),
                if names.len() == 1 { "s" } else { "ve" }
            ));
        }
        if !confounded_others.is_empty() {
            detail_parts.push(format!(
                "{} {} confounded by another differing setting",
                if detail_parts.is_empty() {
                    capitalize(&join_and(&confounded_others))
                } else {
                    join_and(&confounded_others)
                },
                if confounded_others.len() == 1 {
                    "is"
                } else {
                    "are"
                }
            ));
        }
        let detail = if detail_parts.is_empty() {
            String::new()
        } else {
            format!("{}.", detail_parts.join("; "))
        };
        let detail = append_verdict_context(
            detail,
            inputs.factor_consequence_labels,
            pair_sampling_warning.as_deref(),
        );
        return verdict(
            VerdictId::NoDifference,
            VerdictStatus::NoDifference,
            format!(
                "No clear difference between {factor}={} and {factor}={}: the 95 % Welch \
                 interval{} for {} include{} zero ({}).",
                first.treatment_level,
                first.baseline_level,
                if labels.len() == 1 { "" } else { "s" },
                join_and(&labels),
                if labels.len() == 1 { "s" } else { "" },
                runs_phrase(first)
            ),
            detail,
            evidence_lines,
        );
    }
    if first.interval_kind == IntervalKind::SinglePair {
        let detail = match needed {
            Some(n) => format!(
                "One run per level shows a difference, not how certain it is: add {n} for a 95 % \
                 CI."
            ),
            None => "One run per level shows a difference, not how certain it is.".to_string(),
        };
        let detail = append_verdict_context(
            detail,
            inputs.factor_consequence_labels,
            pair_sampling_warning.as_deref(),
        );
        return verdict(
            VerdictId::SinglePair,
            VerdictStatus::Inconclusive,
            format!(
                "{} in this one pair of runs.",
                observed_difference(first, &factor)
            ),
            detail,
            evidence_lines,
        );
    }
    let detail = match needed {
        Some(n) => format!("Too few runs for a 95 % CI: add {n}."),
        None => "Too few runs for a 95 % CI.".to_string(),
    };
    let detail = append_verdict_context(
        detail,
        inputs.factor_consequence_labels,
        pair_sampling_warning.as_deref(),
    );
    verdict(
        VerdictId::RangeOnly,
        VerdictStatus::Inconclusive,
        format!(
            "{} in these runs{}.",
            observed_difference(first, &factor),
            certainty_parenthesis(first)
        ),
        detail,
        evidence_lines,
    )
}

/// First letter in upper case.
fn capitalize(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// `Wall time: 52.00 → 48.00 s (−7.7 %), 95 % CI −6.10 … −1.90 s`.
fn describe_contrast(c: &MetricContrast) -> String {
    // A difference between two percentages is stated in percentage points.
    let percentage = c.unit == "%";
    let delta = if percentage {
        format!(" ({} pp)", signed(c.mean_treat - c.mean_base, 1))
    } else {
        c.delta_pct
            .map(|d| format!(" ({} %)", signed(d, 1)))
            .unwrap_or_default()
    };
    let bound_unit = if percentage { "pp" } else { c.unit.as_str() };
    let interval = match (c.interval_kind, c.interval_low, c.interval_high) {
        (IntervalKind::WelchCi95, Some(lo), Some(hi)) => {
            format!(
                ", 95 % CI {} … {} {bound_unit}",
                signed(lo, 2),
                signed(hi, 2)
            )
        }
        (IntervalKind::PairwiseRange, Some(lo), Some(hi)) => {
            format!(", range {} … {} {bound_unit}", signed(lo, 2), signed(hi, 2))
        }
        _ => ", single pair".to_string(),
    };
    let (base_bound, treat_bound) = if c.base_lower_bound || c.treat_lower_bound {
        (
            if c.base_lower_bound { "≥ " } else { "" },
            if c.treat_lower_bound { "≥ " } else { "" },
        )
    } else if c.lower_bound {
        ("≥ ", "≥ ")
    } else {
        ("", "")
    };
    format!(
        "{}: {base_bound}{} → {treat_bound}{} {}{delta}{interval}",
        c.label,
        fixed(c.mean_base, 2),
        fixed(c.mean_treat, 2),
        c.unit
    )
}

/// Whether the measurement-quality fact `path` (an `evidence` row of the
/// matrix) differs between `runs` only within the tolerances of
/// [`MeasurementTolerances`], so that the difference is noise and no reason
/// to doubt a comparison.
///
/// Every rule reads numbers, never the display strings of the row. A fact a
/// run's records do not hold, a field without a rule, and the collector scope
/// are never within tolerance (fail closed):
///
/// - `coverage_ratio` (telemetry uptime): every run has a ratio and the
///   ratios lie within [`TELEMETRY_UPTIME_SPREAD_TOLERANCE`].
/// - `unobserved_tail_s`: every run's tail is at most
///   [`UNOBSERVED_TAIL_TOLERANCE_INTERVALS`] sampling intervals or
///   [`UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT`] percent of its wall time,
///   whichever is larger.
/// - `skipped_jsonl_lines`: every run skipped at most
///   [`SKIPPED_LINES_TOLERANCE_PER_MILLE`] per thousand parsed lines.
/// - `<collector>.degraded`, `<collector>.degraded_ticks`: in every run the
///   collector missed part of the allocation for at most
///   [`DEGRADED_TIME_TOLERANCE_WALL_PERCENT`] percent of the wall time.
/// - `<collector>.supports_allocation_conclusions`: the same, and the
///   collector sampled the allocation and saw all of its nodes.
/// - `<collector>.nodes`: in every run the collector saw all nodes.
pub(crate) fn measurement_within_tolerance(path: &str, runs: &[&RunMeasurementEvidence]) -> bool {
    match path {
        "coverage_ratio" => {
            let ratios: Option<Vec<f64>> = runs.iter().map(|r| r.telemetry_uptime_ratio).collect();
            ratios.is_some_and(|ratios| {
                let (low, high) = min_max(&ratios);
                ratios.is_empty() || uptime_spread_within_tolerance(low, high)
            })
        }
        "unobserved_tail_s" => runs.iter().all(|r| {
            r.unobserved_tail_seconds.is_some_and(|tail| {
                tail == 0
                    || r.sampler_interval_seconds.is_some_and(|dt| {
                        u128::from(tail)
                            <= u128::from(UNOBSERVED_TAIL_TOLERANCE_INTERVALS)
                                .saturating_mul(u128::from(dt))
                    })
                    || r.wall_seconds.is_some_and(|wall| {
                        u128::from(tail).saturating_mul(100)
                            <= u128::from(UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT)
                                .saturating_mul(u128::from(wall))
                    })
            })
        }),
        "skipped_jsonl_lines" => runs.iter().all(|r| {
            r.skipped_jsonl_lines.is_some_and(|skipped| {
                skipped == 0
                    || r.parsed_jsonl_lines.is_some_and(|parsed| {
                        u128::from(skipped).saturating_mul(1000)
                            <= u128::from(SKIPPED_LINES_TOLERANCE_PER_MILLE)
                                .saturating_mul(u128::from(parsed))
                    })
            })
        }),
        _ => {
            let Some((collector, field)) = path.split_once('.') else {
                return false;
            };
            let check: fn(&RunMeasurementEvidence, &CollectorMeasurementEvidence) -> bool =
                match field {
                    "degraded" | "degraded_ticks" => degraded_time_within_tolerance,
                    "supports_allocation_conclusions" => |run, c| {
                        degraded_time_within_tolerance(run, c)
                            && c.observed_nodes >= c.expected_nodes
                            && (c.scope == "allocation"
                                || (c.expected_nodes <= 1 && c.scope != "batch_node"))
                    },
                    "nodes" => |_, c| c.observed_nodes >= c.expected_nodes,
                    _ => return false,
                };
            runs.iter().all(|run| {
                run.collectors
                    .iter()
                    .find(|c| c.collector == collector)
                    .is_some_and(|c| check(run, c))
            })
        }
    }
}

/// Whether two telemetry uptime ratios lie within
/// [`TELEMETRY_UPTIME_SPREAD_TOLERANCE`]. Allow for floating-point subtraction
/// at the boundary, e.g. `1.00 - 0.95`.
pub(crate) fn uptime_spread_within_tolerance(low: f64, high: f64) -> bool {
    high - low <= TELEMETRY_UPTIME_SPREAD_TOLERANCE + f64::EPSILON
}

/// Whether the time a collector missed part of the allocation (degraded
/// ticks times the sampling interval) is at most
/// [`DEGRADED_TIME_TOLERANCE_WALL_PERCENT`] percent of the wall time.
fn degraded_time_within_tolerance(
    run: &RunMeasurementEvidence,
    collector: &CollectorMeasurementEvidence,
) -> bool {
    match collector.degraded_ticks {
        Some(0) => !collector.degraded,
        None => !collector.degraded,
        Some(ticks) => run
            .sampler_interval_seconds
            .zip(run.wall_seconds)
            .is_some_and(|(dt, wall)| {
                u128::from(ticks)
                    .saturating_mul(u128::from(dt))
                    .saturating_mul(100)
                    <= u128::from(DEGRADED_TIME_TOLERANCE_WALL_PERCENT)
                        .saturating_mul(u128::from(wall))
            }),
    }
}

/// Returns an explanatory note when `row` changes strictly as a consequence of
/// the chosen `selected_factor` (so it must not weaken attribution or produce
/// impossible advice like "share the same container runtime" when comparing
/// `runtime.backend`).
fn factor_consequence_note(
    row: &JobMatrixRow,
    selected_factor: Option<&str>,
) -> Option<&'static str> {
    let factor = selected_factor?;
    let is_runtime_backend = factor == "runtime.backend" || factor.ends_with(".runtime.backend");
    match row.section.as_str() {
        "provenance" => {
            if row.path == "script_sha256"
                || row.path.ends_with("submitted_script_sha256")
                || row.path.ends_with("effective_config_sha256")
            {
                return Some("follows from the chosen factor");
            }
            if is_runtime_backend
                && row.path.starts_with("provenance.image_digests.")
                && (row.path.ends_with(".artifact_sha256")
                    || row.path.ends_with(".base_artifact_sha256"))
            {
                return Some("follows from runtime.backend (image artifact format)");
            }
            if let Some(svc) = factor
                .strip_prefix("services.")
                .and_then(|rest| rest.strip_suffix(".wrap"))
                && row
                    .path
                    .starts_with(&format!("provenance.service_wraps.{svc}."))
            {
                return Some("follows from the chosen profiler wrapper");
            }
            None
        }
        "host" => {
            if is_runtime_backend
                && matches!(
                    row.path.as_str(),
                    "host.runtime_backend" | "host.runtime_version"
                )
            {
                return Some("follows from runtime.backend");
            }
            None
        }
        "config" => {
            if matches!(
                row.path.as_str(),
                "name" | "slurm.job_name" | "x-slurm.job_name"
            ) {
                return Some("cosmetic job label");
            }
            None
        }
        _ => None,
    }
}

/// Role of a matrix row whatever the selection is; `None` for a
/// measurement-quality (`evidence`) row, whose role depends on the counted
/// runs.
fn fixed_row_role(
    row: &JobMatrixRow,
    selected_factor: Option<&str>,
) -> Option<(FactorRole, Option<String>)> {
    if selected_factor.is_some_and(|sel| sel == row.path) {
        return Some((
            FactorRole::PrimaryFactor,
            Some("primary factor".to_string()),
        ));
    }
    if let Some(consequence_note) = factor_consequence_note(row, selected_factor) {
        return Some((
            FactorRole::ExpectedVariation,
            Some(consequence_note.to_string()),
        ));
    }
    let (role, note) = match row.section.as_str() {
        "evidence" => return None,
        "metrics" | "phases" => (FactorRole::MetricOutcome, None),
        "outcome" => {
            if matches!(row.path.as_str(), "submitted_at" | "job_id") {
                (
                    FactorRole::ExpectedVariation,
                    Some("expected run variation"),
                )
            } else {
                (
                    FactorRole::UncontrolledConfounder,
                    Some("outcome state differs across runs"),
                )
            }
        }
        "provenance" => {
            if row.path == "script_sha256"
                || row.path.ends_with("submitted_script_sha256")
                || row.path.ends_with("effective_config_sha256")
            {
                (
                    FactorRole::ExpectedVariation,
                    Some("reflects spec/job differences"),
                )
            } else {
                (
                    FactorRole::UncontrolledConfounder,
                    Some("uncontrolled provenance difference"),
                )
            }
        }
        "host" => {
            if row.path.contains("nodelist") || row.path == "hostname" || row.path == "nodes" {
                (
                    FactorRole::ExpectedVariation,
                    Some("expected nodelist variation"),
                )
            } else {
                (
                    FactorRole::UncontrolledConfounder,
                    Some("uncontrolled hardware/software confounder"),
                )
            }
        }
        _ => (
            FactorRole::UncontrolledConfounder,
            Some("unselected differing config/resource field"),
        ),
    };
    Some((role, note.map(str::to_string)))
}

/// Role of a matrix row for the counted runs whose measurement evidence is
/// `counted`.
fn classify_matrix_row(
    row: &JobMatrixRow,
    selected_factor: Option<&str>,
    counted: &[&RunMeasurementEvidence],
) -> (FactorRole, Option<String>) {
    if let Some(fixed) = fixed_row_role(row, selected_factor) {
        return fixed;
    }
    if measurement_within_tolerance(&row.path, counted) {
        (
            FactorRole::MeasurementQuality,
            Some("within measurement tolerance".to_string()),
        )
    } else {
        (
            FactorRole::UncontrolledConfounder,
            Some("measurement quality differs beyond tolerance".to_string()),
        )
    }
}

/// Everything the report states that depends on which runs are counted.
#[derive(Debug, Clone)]
pub(crate) struct SelectionAnalysis {
    pub(crate) factor_rows: Vec<FactorMatrixRow>,
    pub(crate) confounders: Vec<ConfounderSummary>,
    pub(crate) contrasts: Vec<MetricContrast>,
    pub(crate) aggregates: Vec<MetricAggregate>,
    pub(crate) verdict: ComparisonVerdict,
    pub(crate) sampling_interval_warning: Option<String>,
    pub(crate) ci_legend: String,
    pub(crate) confounder_count: usize,
    pub(crate) identical_field_count: usize,
    pub(crate) excluded_only_field_count: usize,
    pub(crate) measurement_tolerance_count: usize,
}

/// Analyzes the runs flagged in `selection` (one flag per entry of
/// `inclusions`): row roles, confounders, contrasts, aggregates and the
/// verdict. The default report is this function applied to the runs counted
/// by default; the report page applies its own copy to whatever the reader
/// selects.
pub(crate) fn analyze_selection(
    matrix_rows: &[JobMatrixRow],
    selected_factor: Option<&str>,
    factor_hint: FactorHint<'_>,
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
) -> SelectionAnalysis {
    let counted_runs: Vec<&RunInclusionStatus> = inclusions
        .iter()
        .enumerate()
        .filter(|(idx, _)| selection.get(*idx).copied().unwrap_or(false))
        .map(|(_, inc)| inc)
        .collect();
    let counted_evidence: Vec<&RunMeasurementEvidence> =
        counted_runs.iter().map(|inc| &inc.evidence).collect();
    let factor_rows: Vec<FactorMatrixRow> = matrix_rows
        .iter()
        .map(|row| {
            let (role, note) = classify_matrix_row(row, selected_factor, &counted_evidence);
            let (differs_among_included, differs_only_via_excluded) =
                row_difference(&row.values, selection);
            FactorMatrixRow {
                section: row.section.clone(),
                path: row.path.clone(),
                label: plain_field_label(&row.section, &row.path),
                values: row.values.clone(),
                role,
                note,
                differs_among_included,
                differs_only_via_excluded,
            }
        })
        .collect();
    let confounder_rows: Vec<&FactorMatrixRow> = factor_rows
        .iter()
        .filter(|r| r.role == FactorRole::UncontrolledConfounder && r.differs_among_included)
        .collect();
    let mut factor_consequence_labels: Vec<String> = Vec::new();
    for row in &factor_rows {
        if row.role == FactorRole::ExpectedVariation
            && row.differs_among_included
            && row
                .note
                .as_deref()
                .is_some_and(|n| n.starts_with("follows from"))
            && !factor_consequence_labels.contains(&row.label)
        {
            factor_consequence_labels.push(row.label.clone());
        }
    }
    let groups = FactorGroups::new(inclusions, selection);
    let counted_gpu_runs: Vec<&RunInclusionStatus> = counted_runs
        .iter()
        .copied()
        .filter(|r| has_sampling_sensitive_gpu_metric(r))
        .collect();
    let sampling_interval_warning = if counted_gpu_runs.is_empty() {
        None
    } else {
        sampling_interval_comparable(&counted_gpu_runs)
            .err()
            .or_else(|| {
                if is_sampling_interval_factor(selected_factor) {
                    let active_gpu_levels: Vec<String> = groups
                        .levels
                        .iter()
                        .enumerate()
                        .filter(|(pos, _)| {
                            groups.included[*pos]
                                .iter()
                                .any(|r| has_sampling_sensitive_gpu_metric(r))
                        })
                        .map(|(_, level)| level.clone())
                        .collect();
                    (active_gpu_levels.len() >= 2).then(|| {
                        format!(
                            "measured with different sampling ({}): energy and idle time are not comparable",
                            active_gpu_levels.join(" vs ")
                        )
                    })
                } else {
                    None
                }
            })
    };
    let confounders: Vec<ConfounderSummary> = confounder_rows
        .iter()
        .map(|row| ConfounderSummary {
            section: row.section.clone(),
            path: row.path.clone(),
            plain_label: row.label.clone(),
            values_summary: summarize_included_values(&row.values, inclusions, selection),
            differs_between_groups: groups.row_mix_differs_between_any_levels(&row.values),
        })
        .collect();
    let contrasts = build_contrasts(inclusions, &groups, &confounder_rows, selected_factor);
    let verdict = build_verdict(&VerdictInputs {
        selected_factor,
        factor_hint,
        inclusions,
        selection,
        groups: &groups,
        contrasts: &contrasts,
        confounders: &confounders,
        confounder_rows: &confounder_rows,
        factor_consequence_labels: &factor_consequence_labels,
    });
    let aggregates = build_aggregates(inclusions, selection);
    let ci_legend = build_ci_legend(&aggregates, selected_factor.is_some());
    SelectionAnalysis {
        confounder_count: confounder_rows.len(),
        identical_field_count: factor_rows
            .iter()
            .filter(|r| !r.differs_among_included && !r.differs_only_via_excluded)
            .count(),
        excluded_only_field_count: factor_rows
            .iter()
            .filter(|r| r.differs_only_via_excluded)
            .count(),
        measurement_tolerance_count: factor_rows
            .iter()
            .filter(|r| r.role == FactorRole::MeasurementQuality && r.differs_among_included)
            .count(),
        factor_rows,
        confounders,
        contrasts,
        aggregates,
        verdict,
        sampling_interval_warning,
        ci_legend,
    }
}

/// Builds the statistics bar legend dynamically from actual counted group sizes
/// instead of a static "from 3 runs" string.
pub(crate) fn build_ci_legend(aggregates: &[MetricAggregate], has_factor: bool) -> String {
    let prefix = if has_factor {
        "factor="
    } else {
        "all included runs"
    };
    let mut counts: Vec<usize> = aggregates
        .iter()
        .filter(|a| {
            a.metric == "wall_seconds"
                && if has_factor {
                    a.group_label.starts_with(prefix)
                } else {
                    a.group_label == prefix
                }
                && a.included_count > 0
        })
        .map(|a| a.included_count)
        .collect();
    if counts.is_empty() {
        let mut by_group: BTreeMap<&str, usize> = BTreeMap::new();
        for a in aggregates {
            let matches_scope = if has_factor {
                a.group_label.starts_with(prefix)
            } else {
                a.group_label == prefix
            };
            if matches_scope && a.included_count > 0 {
                let entry = by_group.entry(a.group_label.as_str()).or_insert(0);
                *entry = (*entry).max(a.included_count);
            }
        }
        counts = by_group.into_values().collect();
    }
    let scope = if has_factor { " per group" } else { "" };
    let Some(&min_n) = counts.iter().min() else {
        return format!(
            "no counted runs (need {MIN_RUNS_PER_LEVEL_FOR_CI} runs{scope} for 95 % CI)"
        );
    };
    let max_n = *counts.iter().max().unwrap_or(&min_n);
    if max_n <= 1 {
        format!("1 run{scope} (no interval; need {MIN_RUNS_PER_LEVEL_FOR_CI} for 95 % CI)")
    } else if min_n >= MIN_RUNS_PER_LEVEL_FOR_CI {
        if min_n == max_n {
            format!("bar: 95 % CI ({min_n} runs{scope})")
        } else {
            format!("bar: 95 % CI ({min_n}–{max_n} runs{scope})")
        }
    } else if max_n < MIN_RUNS_PER_LEVEL_FOR_CI {
        if min_n == max_n {
            format!(
                "bar: observed range ({min_n} runs{scope}; need {MIN_RUNS_PER_LEVEL_FOR_CI} for \
                 95 % CI)"
            )
        } else {
            format!(
                "bar: observed range where n = 2 ({min_n}–{max_n} runs{scope}; need \
                 {MIN_RUNS_PER_LEVEL_FOR_CI} for 95 % CI)"
            )
        }
    } else {
        format!(
            "bar: 95 % CI where n ≥ {MIN_RUNS_PER_LEVEL_FOR_CI}, range where n = 2 \
             ({min_n}–{max_n} runs{scope})"
        )
    }
}

/// Computes per-phase duration (and, where comparable, GPU energy) deltas
/// across shared main-track phases (excluding `queue`) for each compared pair
/// of factor levels — or between the two counted runs when no factor is set.
fn build_phase_deltas(
    runs: &[SingleRunReportModel],
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
    groups: &FactorGroups<'_>,
    selected_factor: Option<&str>,
) -> Vec<PhaseDurationDelta> {
    let mut pairs: Vec<(String, Vec<usize>, String, Vec<usize>)> = Vec::new();
    if let Some(baseline) = groups.baseline()
        && !groups.treatments().is_empty()
    {
        for treatment in groups.treatments() {
            pairs.push((
                groups.levels[baseline].clone(),
                groups.included_idx[baseline].clone(),
                groups.levels[treatment].clone(),
                groups.included_idx[treatment].clone(),
            ));
        }
    } else {
        let counted_idx: Vec<usize> = selection
            .iter()
            .enumerate()
            .filter_map(|(idx, &inc)| inc.then_some(idx))
            .collect();
        if counted_idx.len() == 2 {
            let (i0, i1) = (counted_idx[0], counted_idx[1]);
            pairs.push((
                inclusions[i0].job_id.clone(),
                vec![i0],
                inclusions[i1].job_id.clone(),
                vec![i1],
            ));
        }
    }
    if pairs.is_empty() {
        return Vec::new();
    }
    let factor_is_sampling = is_sampling_interval_factor(selected_factor);
    let mut out = Vec::new();
    for (base_label, base_indices, treat_label, treat_indices) in pairs {
        let mut order: Vec<String> = Vec::new();
        for &idx in base_indices.iter().chain(treat_indices.iter()) {
            let Some(run) = runs.get(idx) else { continue };
            let mut bands: Vec<_> = run
                .phase_bands
                .iter()
                .filter(|b| b.track == "main" && b.name != "queue")
                .collect();
            bands.sort_by_key(|b| b.start_unix);
            for band in bands {
                if !order.contains(&band.name) {
                    order.push(band.name.clone());
                }
            }
        }
        let mean_wall = |indices: &[usize]| -> Option<f64> {
            let vals: Vec<f64> = indices
                .iter()
                .filter_map(|&idx| inclusions.get(idx).and_then(|r| r.wall_seconds))
                .filter(|v| v.is_finite())
                .collect();
            (!vals.is_empty()).then(|| vals.iter().sum::<f64>() / vals.len() as f64)
        };
        let wall_delta_s = mean_wall(&base_indices)
            .zip(mean_wall(&treat_indices))
            .map(|(b, t)| t - b);

        let collect_phase =
            |indices: &[usize], phase_name: &str| -> (Vec<f64>, Vec<f64>, Vec<usize>) {
                let mut durs = Vec::new();
                let mut energies = Vec::new();
                let mut present_idx = Vec::new();
                for &idx in indices {
                    let Some(run) = runs.get(idx) else { continue };
                    let matching: Vec<_> = run
                        .phase_bands
                        .iter()
                        .filter(|b| b.track == "main" && b.name == phase_name)
                        .collect();
                    if matching.is_empty() {
                        continue;
                    }
                    present_idx.push(idx);
                    durs.push(matching.iter().map(|b| b.duration_seconds).sum::<f64>());
                    if matching.iter().all(|b| b.gpu_energy_wh.is_some()) {
                        energies.push(matching.iter().filter_map(|b| b.gpu_energy_wh).sum::<f64>());
                    }
                }
                (durs, energies, present_idx)
            };

        for phase_name in order {
            let (base_durs, base_e, base_present) = collect_phase(&base_indices, &phase_name);
            let (treat_durs, treat_e, treat_present) = collect_phase(&treat_indices, &phase_name);
            if base_durs.is_empty() || treat_durs.is_empty() {
                continue;
            }
            let mean_base_s = base_durs.iter().sum::<f64>() / base_durs.len() as f64;
            let mean_treat_s = treat_durs.iter().sum::<f64>() / treat_durs.len() as f64;
            let delta_s = mean_treat_s - mean_base_s;
            let delta_pct = (mean_base_s > 0.0).then(|| round2(delta_s / mean_base_s * 100.0));
            let share_of_wall_delta_pct = wall_delta_s
                .filter(|w| w.abs() >= 0.5)
                .map(|w| round2(delta_s / w * 100.0));

            let combined_present: Vec<&RunInclusionStatus> = base_present
                .iter()
                .chain(treat_present.iter())
                .filter_map(|&idx| inclusions.get(idx))
                .collect();
            let energy_comparable = !factor_is_sampling
                && sampling_interval_comparable(&combined_present).is_ok()
                && uptime_comparable(&combined_present).is_ok()
                && combined_present
                    .iter()
                    .all(|r| r.gpu_energy_evidence != AllocationEvidence::PartialNodeScope);
            let (energy_base_wh, energy_treat_wh, energy_delta_wh) = if energy_comparable
                && base_e.len() == base_present.len()
                && treat_e.len() == treat_present.len()
                && !base_e.is_empty()
                && !treat_e.is_empty()
            {
                let eb = base_e.iter().sum::<f64>() / base_e.len() as f64;
                let et = treat_e.iter().sum::<f64>() / treat_e.len() as f64;
                (Some(round4(eb)), Some(round4(et)), Some(round4(et - eb)))
            } else {
                (None, None, None)
            };

            out.push(PhaseDurationDelta {
                phase: phase_name,
                baseline_level: base_label.clone(),
                treatment_level: treat_label.clone(),
                n_base: base_durs.len(),
                n_treat: treat_durs.len(),
                mean_base_s: round2(mean_base_s),
                mean_treat_s: round2(mean_treat_s),
                delta_s: round2(delta_s),
                delta_pct,
                share_of_wall_delta_pct,
                energy_base_wh,
                energy_treat_wh,
                energy_delta_wh,
            });
        }
    }
    out
}

/// Summarizes which shared phase drove the first pair's wall-time change when
/// a single phase accounts for at least half of a >= 1 s wall-time delta.
fn summarize_phase_driver(phase_deltas: &[PhaseDurationDelta]) -> Option<String> {
    let first = phase_deltas.first()?;
    let pair_deltas: Vec<&PhaseDurationDelta> = phase_deltas
        .iter()
        .filter(|d| {
            d.baseline_level == first.baseline_level && d.treatment_level == first.treatment_level
        })
        .collect();
    let driver = pair_deltas
        .into_iter()
        .filter(|d| {
            d.delta_s.abs() >= 1.0 && d.share_of_wall_delta_pct.is_some_and(|share| share >= 50.0)
        })
        .max_by(|a, b| a.delta_s.abs().total_cmp(&b.delta_s.abs()))?;
    let share = driver.share_of_wall_delta_pct?;
    Some(format!(
        "Most of the wall-time change was in {} ({} s: {} s → {} s, {} % of wall-time delta).",
        driver.phase,
        signed(driver.delta_s, 1),
        fixed(driver.mean_base_s, 1),
        fixed(driver.mean_treat_s, 1),
        fixed(share, 0),
    ))
}

/// Aggregates of every compared metric over all counted runs
/// (`all included runs`) and per factor level (`factor=<level>`, levels in
/// reading order).
fn build_aggregates(inclusions: &[RunInclusionStatus], selection: &[bool]) -> Vec<MetricAggregate> {
    let counted = |idx: usize| selection.get(idx).copied().unwrap_or(false);
    let included: Vec<&RunInclusionStatus> = inclusions
        .iter()
        .enumerate()
        .filter(|(idx, _)| counted(*idx))
        .map(|(_, r)| r)
        .collect();
    let metrics = metric_specs();
    let mut out = Vec::new();
    for metric in &metrics {
        out.push(compute_metric_aggregate(
            metric,
            "all included runs",
            &included,
            inclusions.len(),
        ));
    }

    let groups = FactorGroups::new(inclusions, selection);
    for (pos, level) in groups.levels.iter().enumerate() {
        let level_total = inclusions
            .iter()
            .filter(|r| r.factor_value.as_ref() == Some(level))
            .count();
        for metric in &metrics {
            out.push(compute_metric_aggregate(
                metric,
                &format!("factor={level}"),
                &groups.included[pos],
                level_total,
            ));
        }
    }
    out
}

fn compute_metric_aggregate(
    metric: &ContrastMetric,
    group_label: &str,
    included: &[&RunInclusionStatus],
    total_count: usize,
) -> MetricAggregate {
    let contributors: Vec<&RunInclusionStatus> = included
        .iter()
        .copied()
        .filter(|r| (metric.extract)(r).is_some_and(f64::is_finite))
        .collect();
    let k = contributors.len();
    let blank = MetricAggregate {
        metric: metric.spec.metric.to_string(),
        unit: metric.spec.unit.to_string(),
        group_label: group_label.to_string(),
        included_count: k,
        total_count,
        comparable: true,
        not_comparable_reason: None,
        mean: None,
        std_dev: None,
        ci95_half_width: None,
        min: None,
        max: None,
        summary_kind: AggregateSummaryKind::IndividualOnly,
        lower_bound: any_lower_bound(metric, &contributors),
    };

    if metric.spec.sampling_sensitive
        && let Err(reason) = sampling_interval_comparable(&contributors)
    {
        return MetricAggregate {
            comparable: false,
            not_comparable_reason: Some(reason),
            summary_kind: AggregateSummaryKind::NotComparable,
            ..blank
        };
    }
    if metric.spec.uptime_sensitive
        && let Err(reason) = uptime_comparable(&contributors)
    {
        return MetricAggregate {
            comparable: false,
            not_comparable_reason: Some(reason),
            summary_kind: AggregateSummaryKind::NotComparable,
            ..blank
        };
    }
    if k == 0 {
        return blank;
    }

    let numbers: Vec<f64> = contributors
        .iter()
        .filter_map(|r| (metric.extract)(r))
        .collect();
    let mean = numbers.iter().sum::<f64>() / k as f64;
    let (min, max) = min_max(&numbers);
    let described = MetricAggregate {
        mean: Some(round2(mean)),
        min: Some(round2(min)),
        max: Some(round2(max)),
        ..blank
    };
    if k == 1 {
        return described;
    }
    if k < MIN_RUNS_PER_LEVEL_FOR_CI {
        // Never a 95 % CI below three runs: the range only.
        return MetricAggregate {
            summary_kind: AggregateSummaryKind::RangeOnly,
            ..described
        };
    }

    let var = numbers.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (k - 1) as f64;
    let std_dev = var.sqrt();
    let ci95 = student_t_975(k - 1) * std_dev / (k as f64).sqrt();
    MetricAggregate {
        std_dev: Some(round4(std_dev)),
        ci95_half_width: Some(round4(ci95)),
        summary_kind: AggregateSummaryKind::Ci95,
        ..described
    }
}

/// Two-sided 95% Student's-t critical value `t(0.975, df)`.
#[must_use]
pub(crate) fn student_t_975(df: usize) -> f64 {
    if df == 0 {
        return f64::NAN;
    }
    if df <= STUDENT_T_975_TABLE.len() {
        return STUDENT_T_975_TABLE[df - 1];
    }
    // Cornish-Fisher expansion around z = 1.959963984540054 (accurate to < 1e-5 for df > 30).
    let z = 1.959_963_984_540_054_f64;
    let d = df as f64;
    let g1 = (z.powi(3) + z) / 4.0;
    let g2 = (5.0 * z.powi(5) + 16.0 * z.powi(3) + 3.0 * z) / 96.0;
    z + g1 / d + g2 / (d * d)
}

/// `t(0.975, df)` for `df = 1..=30`. The report page carries the same table,
/// so its intervals are the same numbers.
pub(crate) const STUDENT_T_975_TABLE: [f64; 30] = [
    12.706_205, // df = 1
    4.302_653,  // df = 2 (n = 3)
    3.182_446,  // df = 3 (n = 4)
    2.776_445,  // df = 4
    2.570_582,  // df = 5
    2.446_912,  // df = 6
    2.364_624,  // df = 7
    2.306_004,  // df = 8
    2.262_157,  // df = 9
    2.228_139,  // df = 10
    2.200_985,  // df = 11
    2.178_813,  // df = 12
    2.160_369,  // df = 13
    2.144_787,  // df = 14
    2.131_450,  // df = 15
    2.119_905,  // df = 16
    2.109_816,  // df = 17
    2.100_922,  // df = 18
    2.093_024,  // df = 19
    2.085_963,  // df = 20
    2.079_614,  // df = 21
    2.073_873,  // df = 22
    2.068_658,  // df = 23
    2.063_899,  // df = 24
    2.059_539,  // df = 25
    2.055_529,  // df = 26
    2.051_831,  // df = 27
    2.048_407,  // df = 28
    2.045_230,  // df = 29
    2.042_272,  // df = 30
];

/// Phases that frame a run rather than do its work.
const NON_ACTIVE_PHASES: [&str; 4] = ["queue", "boot_to_ready", "teardown", "unobserved_tail"];

/// Framing phases that must never be chosen as the default timeline alignment
/// anchor (falling back to `job_start` instead of aligning unrelated runs on a
/// 4-second `teardown` window).
const EXCLUDED_DEFAULT_ANCHOR_PHASES: [&str; 3] = ["queue", "teardown", "unobserved_tail"];

/// One main-track phase seen in at least two runs.
struct SharedPhase {
    name: String,
    /// Runs (by index) that contain the phase.
    run_indices: Vec<usize>,
    mean_duration_s: f64,
}

/// Main-track phases present in at least two runs, in declared order (the
/// order in which they first start across the runs).
fn shared_phases(runs: &[SingleRunReportModel]) -> Vec<SharedPhase> {
    let mut order: Vec<String> = Vec::new();
    let mut seen_in: BTreeMap<String, Vec<(usize, f64)>> = BTreeMap::new();
    for (idx, run) in runs.iter().enumerate() {
        let mut bands: Vec<_> = run
            .phase_bands
            .iter()
            .filter(|b| b.track == "main")
            .collect();
        bands.sort_by_key(|b| b.start_unix);
        let mut seen = BTreeSet::new();
        for band in bands {
            if !seen.insert(band.name.as_str()) {
                continue;
            }
            if !order.contains(&band.name) {
                order.push(band.name.clone());
            }
            seen_in
                .entry(band.name.clone())
                .or_default()
                .push((idx, band.duration_seconds));
        }
    }
    order
        .into_iter()
        .filter_map(|name| {
            let entries = seen_in.remove(&name)?;
            (entries.len() >= 2).then(|| SharedPhase {
                mean_duration_s: entries.iter().map(|(_, d)| d).sum::<f64>() / entries.len() as f64,
                run_indices: entries.into_iter().map(|(idx, _)| idx).collect(),
                name,
            })
        })
        .collect()
}

/// Default overlay anchor: the longest shared phase that does the run's work,
/// preferring phases every included run has; `boot_to_ready` only when no
/// active phase is shared, and `job_start` when runs share only `teardown`,
/// `queue`, or `unobserved_tail`.
fn default_anchor(phases: &[SharedPhase], included: &[bool]) -> String {
    let in_all_included = |phase: &SharedPhase| {
        included
            .iter()
            .enumerate()
            .filter(|(_, inc)| **inc)
            .all(|(idx, _)| phase.run_indices.contains(&idx))
    };
    let is_active = |phase: &SharedPhase| !NON_ACTIVE_PHASES.contains(&phase.name.as_str());
    phases
        .iter()
        .enumerate()
        .filter(|(_, phase)| !EXCLUDED_DEFAULT_ANCHOR_PHASES.contains(&phase.name.as_str()))
        .max_by(|(ia, a), (ib, b)| {
            (in_all_included(a), is_active(a))
                .cmp(&(in_all_included(b), is_active(b)))
                .then_with(|| a.mean_duration_s.total_cmp(&b.mean_duration_s))
                // Earlier declared phases win ties.
                .then_with(|| ib.cmp(ia))
        })
        .map(|(_, phase)| format!("phase:{}", phase.name))
        .unwrap_or_else(|| "job_start".to_string())
}

/// Element-wise mean of several equally long traces, only where every trace
/// has a value: a line labelled "mean of 3 runs" is the mean of three runs
/// wherever it is drawn, and it ends where the shortest run ends.
fn mean_trace(traces: &[&Vec<Option<f64>>], len: usize) -> Vec<Option<f64>> {
    (0..len)
        .map(|i| {
            let values: Option<Vec<f64>> =
                traces.iter().map(|t| t.get(i).copied().flatten()).collect();
            values
                .filter(|values| !values.is_empty())
                .map(|values| round2(values.iter().sum::<f64>() / values.len() as f64))
        })
        .collect()
}

/// Mean traces of the counted runs of every level that has one drawn;
/// `level_of` names the level of a run by its position in `levels`.
fn level_means(
    aligned: &[AlignedOverlayRun],
    levels: &[String],
    level_of: impl Fn(&AlignedOverlayRun) -> Option<usize>,
) -> Vec<GroupMeanSeries> {
    levels
        .iter()
        .enumerate()
        .filter_map(|(series_index, level)| {
            let members: Vec<&AlignedOverlayRun> = aligned
                .iter()
                .filter(|run| run.included_by_default && level_of(run) == Some(series_index))
                .collect();
            let len = members.first()?.gpu_util_pct.len();
            let traces = |pick: fn(&AlignedOverlayRun) -> &Vec<Option<f64>>| {
                let picked: Vec<&Vec<Option<f64>>> = members.iter().map(|r| pick(r)).collect();
                mean_trace(&picked, len)
            };
            Some(GroupMeanSeries {
                factor_level: level.clone(),
                series_index,
                gpu_util_pct: traces(|r| &r.gpu_util_pct),
                gpu_power_w: traces(|r| &r.gpu_power_w),
                vram_used_gib: traces(|r| &r.vram_used_gib),
            })
        })
        .collect()
}

/// Notes for runs whose traces of one metric are identical (at least two
/// observed points), whose lines would otherwise hide each other.
fn overlap_notes(runs: &[AlignedOverlayRun]) -> Vec<OverlapNote> {
    type Pick = fn(&AlignedOverlayRun) -> &Vec<Option<f64>>;
    let metrics: [(OverlayMetricKind, &str, Pick); 3] = [
        (OverlayMetricKind::GpuUtilPct, "GPU %", |r| &r.gpu_util_pct),
        (OverlayMetricKind::GpuPowerW, "Power W", |r| &r.gpu_power_w),
        (OverlayMetricKind::VramUsedGib, "VRAM GiB", |r| {
            &r.vram_used_gib
        }),
    ];
    let mut notes = Vec::new();
    for (metric, label, pick) in metrics {
        let mut clusters: Vec<(&Vec<Option<f64>>, Vec<&str>)> = Vec::new();
        for run in runs {
            let trace = pick(run);
            if trace.iter().flatten().count() < 2 {
                continue;
            }
            match clusters.iter_mut().find(|(t, _)| *t == trace) {
                Some((_, ids)) => ids.push(run.job_id.as_str()),
                None => clusters.push((trace, vec![run.job_id.as_str()])),
            }
        }
        for (_, ids) in clusters.into_iter().filter(|(_, ids)| ids.len() >= 2) {
            let listed = match ids.as_slice() {
                [a, b] => format!("{a} and {b}"),
                [rest @ .., last] => format!("{}, and {last}", rest.join(", ")),
                [] => continue,
            };
            notes.push(OverlapNote {
                metric,
                text: format!("Runs {listed} have identical {label} traces; their lines overlap."),
            });
        }
    }
    notes
}

/// Find the closest observation in the sorted, disjoint sample intervals.
/// A reduced point represents its whole bucket. Outside that span the same
/// cadence limit as for raw observations applies, with ties going to the left.
/// Nothing is carried past the end of the run.
fn nearest_overlay_tick(run: &SingleRunReportModel, target: u64) -> Option<&AlignedTick> {
    if target > run.t_end_unix {
        return None;
    }
    if coverage_at(&run.coverage_windows, target)
        .is_some_and(|w| w.collector == "gpu" && w.observed_fraction <= 0.0 && target < w.end_unix)
    {
        return None;
    }
    let ticks = &run.ticks;
    let after = ticks.partition_point(|tick| tick.start_unix() <= target);
    let before = after.checked_sub(1).and_then(|i| ticks.get(i));
    let left = before.map(|tick| (target.saturating_sub(tick.end_unix()), tick));
    let right = ticks
        .get(after)
        .map(|tick| (tick.start_unix() - target, tick));
    left.into_iter()
        .chain(right)
        .min_by_key(|&(distance, _)| distance)
        .filter(|&(distance, _)| distance <= run.interval_seconds)
        .map(|(_, tick)| tick)
}

fn build_phase_aligned_overlay(
    runs: &[SingleRunReportModel],
    inclusions: &[RunInclusionStatus],
    factor_levels: &[String],
) -> PhaseAlignedOverlay {
    let phases = shared_phases(runs);
    let mut available_anchors = vec!["job_start".to_string(), "all_services_ready".to_string()];
    available_anchors.extend(phases.iter().map(|p| format!("phase:{}", p.name)));
    let included: Vec<bool> = inclusions.iter().map(|r| r.included_by_default).collect();
    let anchor_label = default_anchor(&phases, &included);

    // Coarsest interval among included runs (or all runs if none included).
    let coarsest_interval = runs
        .iter()
        .zip(inclusions.iter())
        .filter(|(_, inc)| inc.included_by_default)
        .map(|(r, _)| r.interval_seconds)
        .max()
        .or_else(|| runs.iter().map(|r| r.interval_seconds).max())
        .unwrap_or(5)
        .max(1);

    let anchors: Vec<Option<u64>> = runs
        .iter()
        .map(|r| resolve_anchor_unix(r, &anchor_label))
        .collect();
    let missing_anchor_job_ids: Vec<String> = runs
        .iter()
        .zip(anchors.iter())
        .filter(|(_, anchor)| anchor.is_none())
        .map(|(r, _)| r.job_id.clone())
        .collect();

    let max_span_s = runs
        .iter()
        .zip(anchors.iter())
        .filter_map(|(r, &a)| a.map(|anchor_unix| r.t_end_unix.saturating_sub(anchor_unix)))
        .max()
        .unwrap_or(0);

    // Keep an explicit break even if an outage falls between grid points.
    let grid_step = max_span_s.div_ceil(4_000).max(coarsest_interval);
    let steps = (max_span_s / grid_step) as usize;
    let mut grid = (0..=steps)
        .map(|i| i as u64 * grid_step)
        .collect::<Vec<_>>();
    grid.push(max_span_s);
    for (run, &anchor) in runs.iter().zip(&anchors) {
        let Some(anchor) = anchor else { continue };
        let best_cov = best_observed_fraction(&run.coverage_windows);
        let mut in_partial = false;
        for tick in &run.ticks {
            let partial = tick.has_partial_node_coverage(&run.coverage_windows, best_cov);
            if (tick.is_gap_marker() || (partial && !in_partial))
                && let Some(t) = tick.ts_unix.checked_sub(anchor)
                && t <= max_span_s
            {
                grid.push(t);
            }
            in_partial = partial;
        }
        // A CPU collector can keep writing through a GPU outage. In that case
        // there is no all-empty marker, so retain the first missed GPU tick.
        let mut in_outage = false;
        for window in &run.coverage_windows {
            let missing = window.collector == "gpu" && window.observed_fraction <= 0.0;
            if missing
                && !in_outage
                && let Some(t) = window.start_unix.checked_sub(anchor)
                && t <= max_span_s
            {
                grid.push(t);
            }
            in_outage = missing;
        }
    }
    grid.sort_unstable();
    grid.dedup();
    let grid_rel_s: Vec<f64> = grid.into_iter().map(|t| t as f64).collect();

    let aligned_runs: Vec<AlignedOverlayRun> = runs
        .iter()
        .zip(inclusions.iter())
        .zip(anchors.iter())
        .filter_map(|((run, inc), &anchor_unix)| {
            let anchor_unix = anchor_unix?;
            let mut gpu_util = Vec::with_capacity(grid_rel_s.len());
            let mut gpu_power = Vec::with_capacity(grid_rel_s.len());
            let mut vram = Vec::with_capacity(grid_rel_s.len());
            for &rel in &grid_rel_s {
                let target_ts = anchor_unix.saturating_add(rel as u64);
                let nearest = nearest_overlay_tick(run, target_ts);
                gpu_util.push(nearest.and_then(|t| t.gpu_util_mean_pct));
                gpu_power.push(nearest.and_then(|t| t.gpu_power_total_w));
                vram.push(
                    nearest
                        .and_then(|t| t.vram_used_mib)
                        .map(|mib| round2(mib / 1024.0)),
                );
            }
            Some(AlignedOverlayRun {
                job_id: run.job_id.clone(),
                included_by_default: inc.included_by_default,
                factor_value: inc.factor_value.clone(),
                anchor_unix,
                gpu_util_pct: gpu_util,
                gpu_power_w: gpu_power,
                vram_used_gib: vram,
            })
        })
        .collect();

    let group_means = level_means(&aligned_runs, factor_levels, |run| {
        factor_levels
            .iter()
            .position(|level| run.factor_value.as_ref() == Some(level))
    });
    let overlap_notes = overlap_notes(&aligned_runs);

    PhaseAlignedOverlay {
        anchor_label,
        available_anchors,
        sampler_interval_seconds: coarsest_interval,
        resample_interval_seconds: grid_step,
        grid_rel_s,
        factor_levels: factor_levels.to_vec(),
        runs: aligned_runs,
        group_means,
        overlap_notes,
        missing_anchor_job_ids,
    }
}

pub(super) fn resolve_anchor_unix(run: &SingleRunReportModel, anchor: &str) -> Option<u64> {
    if anchor == "job_start" {
        return Some(run.t0_unix);
    }
    if let Some(phase_name) = anchor.strip_prefix("phase:") {
        return run
            .phase_bands
            .iter()
            .find(|b| b.track == "main" && b.name == phase_name)
            .map(|band| band.start_unix);
    }
    if anchor == "all_services_ready" {
        // A run in which a service with a readiness probe never reported
        // ready has no such moment: it is left out of the overlay instead
        // of being aligned on the services that did come up.
        if run
            .service_lanes
            .iter()
            .any(|lane| lane.readiness_probe == Some(true) && lane.ready_rel_s.is_none())
        {
            return None;
        }
        return run
            .service_lanes
            .iter()
            .filter_map(|s| s.ready_rel_s)
            .reduce(f64::max)
            .map(|max_ready| run.t0_unix + max_ready.max(0.0) as u64);
    }
    None
}

#[cfg(test)]
#[path = "comparison_tests.rs"]
mod tests;
