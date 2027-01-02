//! Public data models and options for local experiment trend reports.

use std::collections::BTreeMap;
use std::path::PathBuf;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::job::model::SubmissionKind;
use crate::job::telemetry_summary::AllocationEvidence;

/// Options controlling [`super::build_job_trends_report`].
#[derive(Debug, Clone)]
pub struct JobTrendsOptions {
    /// Maximum number of most recent runs to include (oldest → newest).
    pub limit: usize,
    /// Optional explicit app-metric names to highlight; when empty, automatically
    /// selects up to 4 most-frequent app metrics across the included runs.
    pub metrics: Vec<String>,
    /// Include one-off `run` and `notebook` submissions in addition to `main`.
    pub include_all_kinds: bool,
    /// Canonical archive boundary when reading from `--archive-root`.
    pub archive_boundary: Option<PathBuf>,
}

impl Default for JobTrendsOptions {
    fn default() -> Self {
        Self {
            limit: 12,
            metrics: Vec::new(),
            include_all_kinds: false,
            archive_boundary: None,
        }
    }
}

/// Period-filtering (`--since`) and aggregate-totals (`--totals`) options for
/// [`super::build_job_trends_report_with_period`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobTrendsPeriodOptions {
    /// Exclude runs with `submitted_at < since_unix` before applying `--limit`.
    pub since_unix: Option<u64>,
    /// Original user-facing `--since` filter string for display (e.g. `"30d"` or `"2026-12-01"`).
    pub since_label: Option<String>,
    /// When `true`, compute and attach [`JobTrendsReport::totals`].
    pub include_totals: bool,
}

/// Aggregate period totals across the runs included in [`JobTrendsReport`]
/// (`hpc-compose jobs trends --totals`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct JobTrendsTotals {
    /// Original user-facing `--since` period filter label, when filtered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    /// Total number of included runs in this period summary.
    pub runs: usize,
    /// Number of included runs that finished in `COMPLETED` state without failure.
    pub completed_runs: usize,
    /// Number of included runs marked failed.
    pub failed_runs: usize,
    /// Sum of allocated GPU-hours (`gpu_count * wall_seconds / 3600`) across
    /// runs with known GPU count and wall time; `None` if no run had both.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocated_gpu_hours: Option<f64>,
    /// Sum of active (non-idle) GPU-hours across runs with allocation-wide GPU
    /// usage measurements (`(observed_gpu_s - idle_gpu_s).max(0.0) / 3600` for
    /// lower-bound runs so unobserved outage hours never count as active usage);
    /// `None` if unmeasured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_gpu_hours: Option<f64>,
    /// `true` when `used_gpu_hours` is a lower bound because at least one
    /// contributing run had `AllocationEvidence::LowerBound` or fewer than all
    /// GPU runs had measured allocation-wide usage.
    #[serde(default, skip_serializing_if = "is_false")]
    pub used_gpu_hours_is_lower_bound: bool,
    /// Number of included runs that contributed measured GPU usage to `used_gpu_hours`.
    #[serde(default)]
    pub gpu_usage_measured_runs: usize,
    /// Sum of measured allocation-wide GPU energy in watt-hours across included
    /// runs (excluding `partial_node_scope` runs); `None` if unmeasured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_wh: Option<f64>,
    /// `true` when `gpu_energy_wh` is a lower bound because at least one
    /// contributing run had `AllocationEvidence::LowerBound` or fewer than all
    /// `runs` had measured allocation-wide energy.
    #[serde(default, skip_serializing_if = "is_false")]
    pub gpu_energy_is_lower_bound: bool,
    /// Number of included runs that contributed measured energy to `gpu_energy_wh`.
    #[serde(default)]
    pub energy_measured_runs: usize,
    /// Total wall-clock seconds summed across included runs with known wall time.
    pub wall_seconds_total: u64,
    /// Explicit provenance scope disclosure (`"Includes hpc-compose tracked runs only."`).
    pub scope_note: String,
}

/// Compact summary of one application-reported metric on one run.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct JobTrendAppMetric {
    /// Final observed finite numeric value.
    pub last: f64,
    /// Minimum observed finite value.
    pub min: f64,
    /// Maximum observed finite value.
    pub max: f64,
    /// Number of finite samples recorded.
    pub count: usize,
    /// Optional unit label (e.g. `tok/s`, `%`, `ms`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// Optional optimization direction (`higher_is_better` or `lower_is_better`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<String>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// One chronological run entry inside [`JobTrendsReport`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct JobTrendEntry {
    /// Tracked job identifier.
    pub job_id: String,
    /// Original submission Unix timestamp (seconds).
    pub submitted_at: u64,
    /// Submission kind (`main`, `run`, `notebook`).
    pub kind: SubmissionKind,
    /// Experiment / spec group name (derived from spec `name:`, service set,
    /// or compose file) so dissimilar experiments are not mixed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec_group: Option<String>,
    /// Job ID of the immediately preceding run in the same `spec_group`
    /// against which `config_changes_vs_prev` was computed, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compared_against_job_id: Option<String>,
    /// `true` when `script_sha256` differed from the previous run in the same
    /// group even though visible config fields matched (e.g. redacted export).
    #[serde(default, skip_serializing_if = "is_false")]
    pub script_changed_vs_prev: bool,
    /// Derived local runtime state (`COMPLETED`, `FAILED`, `RUNNING`, `UNKNOWN`).
    pub state: String,
    /// `true` when the recorded run failed or exited non-zero.
    pub failed: bool,
    /// Recorded git commit SHA at submit time, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_sha: Option<String>,
    /// Recorded git working-tree dirty flag at submit time, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_dirty: Option<bool>,
    /// Concise redacted config changes relative to the immediately preceding run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_changes_vs_prev: Vec<String>,
    /// Total number of config fields that differed relative to the previous run.
    #[serde(default)]
    pub config_change_count: usize,
    /// Wall-clock duration in seconds, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_seconds: Option<u64>,
    /// Floored telemetry uptime percentage (`0.0..=100.0`), when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry_uptime_pct: Option<f64>,
    /// Time-weighted mean GPU utilization percentage, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_mean_pct: Option<f64>,
    /// Time-weighted p95 GPU utilization percentage, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_p95_pct: Option<f64>,
    /// Peak observed GPU VRAM usage in MiB, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_gpu_memory_mib: Option<u64>,
    /// Integrated GPU energy in watt-hours, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_wh: Option<f64>,
    /// Evidence class for `gpu_energy_wh` (`complete`, `lower_bound`, `partial_node_scope`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_evidence: Option<AllocationEvidence>,
    /// Integrated idle GPU time in seconds, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_seconds: Option<f64>,
    /// Time-weighted mean CPU utilization percentage, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_mean_pct: Option<f64>,
    /// Selected application-reported numeric metrics for this run.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub app_metrics: BTreeMap<String, JobTrendAppMetric>,
}

/// One metric sparkline series across the ordered runs in [`JobTrendsReport`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct JobTrendSparkline {
    /// Metric identifier (e.g. `wall_seconds`, `gpu_util_mean_pct`, `tokens_per_sec`).
    pub name: String,
    /// Human-readable display label.
    pub label: String,
    /// `true` when sourced from application-reported metrics (`app_metrics.jsonl` / `slurm.extract`).
    pub app_reported: bool,
    /// Optional unit label (`s`, `%`, `GiB`, `Wh`, `tok/s`, ...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// Optional optimization direction (`higher_is_better` or `lower_is_better`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<String>,
    /// Chronological numeric values aligned 1:1 with `runs` (`None` = unobserved gap).
    pub values: Vec<Option<f64>>,
    /// Minimum observed finite value across runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    /// Maximum observed finite value across runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    /// Most recent observed finite value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest: Option<f64>,
    /// `true` when `latest` is a lower bound (for example, GPU energy with telemetry gaps).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub latest_lower_bound: bool,
    /// Relative percentage delta between the latest two observed finite values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_vs_prev_pct: Option<f64>,
    /// Unicode block sparkline (`▁`..`█`, `·` for unobserved runs).
    pub sparkline_unicode: String,
    /// 7-bit ASCII sparkline (`.`..`%`, `?` for unobserved runs).
    pub sparkline_ascii: String,
}

/// Per-spec experiment trend group preventing dissimilar workloads from being
/// mixed into one sparkline or compared against unrelated runs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct JobTrendGroup {
    /// Experiment / spec group label (e.g. spec `name`).
    pub name: String,
    /// Job IDs belonging to this group, ordered oldest → newest.
    pub job_ids: Vec<String>,
    /// Selected application metric columns observed in this group.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub selected_app_metrics: Vec<String>,
    /// Sparkline summaries computed strictly across the runs in this group.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sparklines: Vec<JobTrendSparkline>,
    /// Per-point lower-bound flags aligned 1:1 with `job_ids` for
    /// `gpu_energy_wh` (`true` when that run's energy is a `≥` lower bound).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpu_energy_lower_bounds: Vec<bool>,
}

/// Complete local experiment trend report emitted by `hpc-compose jobs trends`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct JobTrendsReport {
    /// Total matching tracked runs discovered before `--limit`.
    pub total_runs_found: usize,
    /// Selected application metric columns shown across the trend table.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub selected_app_metrics: Vec<String>,
    /// Chronological runs (oldest first, newest last).
    pub runs: Vec<JobTrendEntry>,
    /// Sparkline summaries across `runs` (oldest → newest) when all included
    /// runs belong to one experiment group; empty when multiple dissimilar
    /// groups exist (see [`Self::groups`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sparklines: Vec<JobTrendSparkline>,
    /// Per-spec experiment groups with isolated sparklines and per-point
    /// lower-bound indicators.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<JobTrendGroup>,
    /// Summary columns that contain at least one observed value across `runs`
    /// (omitting all-empty columns such as `git` when no commit SHA exists).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub non_empty_columns: Vec<String>,
    /// Per-point lower-bound flags aligned 1:1 with `runs` for `gpu_energy_wh`
    /// (`true` when that run's energy is a `≥` lower bound).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpu_energy_lower_bounds: Vec<bool>,
    /// Optional aggregate period totals populated when `--totals` is requested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub totals: Option<JobTrendsTotals>,
}
