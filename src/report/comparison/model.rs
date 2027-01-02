//! Core data models, tolerances, and enums for multi-run comparison reports.

use serde::Serialize;

use crate::insight::run_telemetry::{
    MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO, MIN_COMPARABLE_SAMPLE_COUNT,
};
use crate::job::{AllocationEvidence, JobMatrixReport};
use crate::output::contract::DiffMatrixOutput;

use super::super::series::SingleRunReportModel;

#[cfg(test)]
thread_local! {
    pub(in super::super) static COMPARISON_MODELS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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
pub(super) const MAX_COLOR_GROUPS: usize = 6;
/// Longest setting value that can name a group.
pub(super) const MAX_GROUP_LABEL_CHARS: usize = 40;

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

/// What the analysis of a set of runs starts from: the runs as observed, the
/// matrix of the fields that differ, and the factor they are compared by.
pub(super) struct ObservedComparison {
    pub(super) archive_label: String,
    pub(super) live: bool,
    pub(super) dataset_sha256: String,
    pub(super) matrix: JobMatrixReport,
    pub(super) candidate_factors: Vec<String>,
    pub(super) selected_factor: Option<String>,
    pub(super) rejected_factor: Option<RejectedFactor>,
    pub(super) has_redacted_snapshots: bool,
    pub(super) script_sha256_differs: bool,
    pub(super) non_comparable_warning: Option<String>,
    pub(super) notes: Vec<String>,
    pub(super) run_inclusions: Vec<RunInclusionStatus>,
    pub(super) runs: Vec<SingleRunReportModel>,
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

/// One compared metric with the way its value is read from a run.
pub(super) struct ContrastMetric {
    pub(super) spec: MetricSpec,
    pub(super) extract: fn(&RunInclusionStatus) -> Option<f64>,
    /// Evidence class of the total, for totals summed over the allocation.
    pub(super) evidence: Option<fn(&RunInclusionStatus) -> AllocationEvidence>,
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

pub(super) fn min_max(values: &[f64]) -> (f64, f64) {
    values
        .iter()
        .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), &v| {
            (lo.min(v), hi.max(v))
        })
}

/// `wall time, GPU energy and GPU utilization`.
pub(super) fn join_and(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}
