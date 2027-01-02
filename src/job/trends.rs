//! Zero-cloud local experiment trend ledger (`hpc-compose jobs trends`).
//!
//! Reads tracked submissions (from `.hpc-compose/` or `--archive-root`),
//! computes deterministic telemetry rollups, extracts numeric application
//! metrics (`$HPC_COMPOSE_APP_METRICS_FILE` / `slurm.extract`), diffs
//! redacted effective-config snapshots against the previous run, and emits
//! sparkline trend summaries with honest gap placeholders (`·`) and `≥`
//! lower-bound energy indicators. Never contacts Slurm or SSH.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Result, bail};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::spec::MetricsCollector;
use crate::time_util::{SECONDS_PER_DAY, SECONDS_PER_HOUR, parse_rfc3339_utc_unix};

use super::app_metrics::load_app_metrics_for_record;
use super::config_snapshot::TypedConfigSnapshot;
use super::measurement::MeasuredRun;
use super::model::{SubmissionKind, SubmissionRecord};
use super::sampler_protocol::GpuDeviceSampleRow;
use super::telemetry_summary::{
    AllocationEvidence, allocation_totals_evidence, format_uptime_pct_floor,
};

const UNICODE_SPARK_BLOCKS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
const ASCII_SPARK_BLOCKS: [char; 8] = ['.', '_', '-', '=', '+', '*', '#', '%'];
const MAX_AUTO_APP_METRICS: usize = 4;
const MAX_CONFIG_DELTAS_PER_RUN: usize = 3;

/// Upper bound on runs accepted by `hpc-compose jobs trends --limit`.
pub const MAX_TREND_RUNS: usize = 200;

/// Explicit scope disclosure attached to [`JobTrendsTotals::scope_note`].
const TRENDS_TOTALS_SCOPE_NOTE: &str = "Includes hpc-compose tracked runs only.";

/// Parses a `jobs trends --since` cutoff expression into a Unix timestamp
/// (seconds since epoch) relative to `now_unix`.
///
/// Supported inputs:
/// - Relative durations (case-insensitive): `<N>d` (days), `<N>w` (weeks),
///   `<N>h` (hours), `<N>m` (minutes), `<N>s` (seconds), rejecting `0` or
///   arithmetic overflow.
/// - ISO-8601 calendar dates `YYYY-MM-DD` (interpreted as UTC midnight
///   `00:00:00Z`).
/// - UTC RFC-3339 timestamps `YYYY-MM-DDTHH:MM:SSZ` (or with fractional
///   seconds).
pub fn parse_since_cutoff(raw: &str, now_unix: u64) -> Result<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("--since must not be empty");
    }

    // ISO-8601 calendar date: YYYY-MM-DD (UTC midnight).
    if is_iso_date_shape(trimmed) {
        let midnight = format!("{trimmed}T00:00:00Z");
        return parse_rfc3339_utc_unix(&midnight).ok_or_else(|| {
            anyhow::anyhow!(
                "invalid --since date '{trimmed}': expected a valid ISO-8601 date YYYY-MM-DD (1970-01-01 or later)"
            )
        });
    }

    // RFC-3339 UTC timestamp: YYYY-MM-DDTHH:MM:SS[.fff]Z (also accepting lowercase t/z).
    if trimmed.contains(['T', 't', ' ']) && trimmed.contains('-') && trimmed.contains(':') {
        let mut normalized = trimmed.replace('t', "T");
        if normalized.ends_with('z') {
            normalized.pop();
            normalized.push('Z');
        }
        if !normalized.ends_with('Z') {
            bail!(
                "invalid --since timestamp '{trimmed}': expected a UTC RFC-3339 timestamp ending in 'Z' (for example 2026-12-01T00:00:00Z)"
            );
        }
        return parse_rfc3339_utc_unix(&normalized).ok_or_else(|| {
            anyhow::anyhow!(
                "invalid --since timestamp '{trimmed}': expected a valid UTC RFC-3339 timestamp YYYY-MM-DDTHH:MM:SSZ"
            )
        });
    }

    // Relative duration: <N><unit> where unit is d|w|h|m|s (case-insensitive).
    let mut chars = trimmed.chars();
    let unit = chars
        .next_back()
        .map(|ch| ch.to_ascii_lowercase())
        .unwrap_or_default();
    let digits = chars.as_str();
    let multiplier = match unit {
        's' => 1_u64,
        'm' => 60_u64,
        'h' => SECONDS_PER_HOUR,
        'd' => SECONDS_PER_DAY,
        'w' => SECONDS_PER_DAY * 7,
        _ => bail!(
            "unsupported --since value '{trimmed}': expected a relative duration (<N>s, <N>m, <N>h, <N>d, <N>w), ISO-8601 date (YYYY-MM-DD), or UTC RFC-3339 timestamp (YYYY-MM-DDTHH:MM:SSZ)"
        ),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        bail!(
            "unsupported --since value '{trimmed}': expected a positive integer followed by s, m, h, d, or w (for example 30d, 2w, 24h)"
        );
    }
    let count: u64 = digits
        .parse()
        .map_err(|_| anyhow::anyhow!("--since duration '{trimmed}' overflows supported range"))?;
    if count == 0 {
        bail!("--since duration '{trimmed}' must be greater than zero");
    }
    let delta_seconds = count
        .checked_mul(multiplier)
        .ok_or_else(|| anyhow::anyhow!("--since duration '{trimmed}' overflows supported range"))?;
    Ok(now_unix.saturating_sub(delta_seconds))
}

fn is_iso_date_shape(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..10].iter().all(u8::is_ascii_digit)
}

/// Options controlling [`build_job_trends_report`].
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
/// [`build_job_trends_report_with_period`].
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
    /// or compose file) so dissimilar experiments are not mixed (`ANA-25`).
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
/// mixed into one sparkline or compared against unrelated runs (`ANA-25`).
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
    /// lower-bound indicators (`ANA-25`).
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

/// Previous run state tracked per experiment group for same-group diffing.
struct GroupPrevState {
    job_id: String,
    flat_config: Option<BTreeMap<String, String>>,
    script_sha256: Option<String>,
}

/// Per-run totals input collected alongside [`JobTrendEntry`].
struct RunTotalsInput {
    gpu_count: Option<u32>,
    idle_gpu_evidence: AllocationEvidence,
    observed_gpu_device_seconds: Option<f64>,
}

/// Builds a deterministic, strictly local experiment trend report over `records`.
#[must_use]
pub fn build_job_trends_report(
    records: &[SubmissionRecord],
    options: &JobTrendsOptions,
) -> JobTrendsReport {
    build_job_trends_report_with_period(records, options, &JobTrendsPeriodOptions::default())
}

/// Builds a deterministic, strictly local experiment trend report over `records`
/// with optional `--since` period filtering and `--totals` aggregation.
#[must_use]
pub fn build_job_trends_report_with_period(
    records: &[SubmissionRecord],
    options: &JobTrendsOptions,
    period: &JobTrendsPeriodOptions,
) -> JobTrendsReport {
    let has_main = records.iter().any(|r| r.kind == SubmissionKind::Main);
    let mut filtered: Vec<&SubmissionRecord> = records
        .iter()
        .filter(|r| options.include_all_kinds || !has_main || r.kind == SubmissionKind::Main)
        .filter(|r| {
            period
                .since_unix
                .is_none_or(|cutoff| r.submitted_at >= cutoff)
        })
        .collect();
    // Deterministic chronological order (oldest -> newest).
    filtered.sort_by(|a, b| {
        a.submitted_at
            .cmp(&b.submitted_at)
            .then_with(|| a.job_id.cmp(&b.job_id))
    });
    let total_runs_found = filtered.len();
    let limit = options.limit.clamp(1, MAX_TREND_RUNS);
    if filtered.len() > limit {
        filtered = filtered.split_off(filtered.len() - limit);
    }

    let boundary = options.archive_boundary.as_deref();
    let mut entries = Vec::with_capacity(filtered.len());
    let mut totals_inputs = Vec::with_capacity(filtered.len());
    let mut raw_app_maps: Vec<BTreeMap<String, JobTrendAppMetric>> =
        Vec::with_capacity(filtered.len());
    let mut metric_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut prev_by_group: BTreeMap<String, GroupPrevState> = BTreeMap::new();
    let mut group_order: Vec<String> = Vec::new();
    let mut groups_for_compose: BTreeMap<PathBuf, BTreeSet<String>> = BTreeMap::new();

    for record in &filtered {
        let measured = MeasuredRun::load(record, true, boundary, false, None);
        let state_file = match &measured.observation.state {
            super::runtime_state::RuntimeStateRead::Readable { state, .. } => Some(state),
            _ => None,
        };
        let (state, failed) = derive_local_run_state(state_file);

        let summary = measured.summary.as_ref();
        let gpu_covers_allocation = measured
            .samples
            .meta
            .as_ref()
            .and_then(|meta| {
                meta.collectors
                    .iter()
                    .find(|c| c.collector_kind() == Some(MetricsCollector::Gpu))
            })
            .and_then(|c| c.coverage.as_ref())
            .is_none_or(|cov| {
                cov.scope == super::telemetry::CollectorCoverageScope::Allocation
                    && cov.observed_nodes >= cov.expected_nodes.max(1)
            });
        let (gpu_energy_evidence, idle_gpu_evidence) =
            allocation_totals_evidence(summary, gpu_covers_allocation);
        let gpu_count = derive_run_gpu_count(record, &measured, gpu_covers_allocation);
        let observed_gpu_device_seconds = if idle_gpu_evidence == AllocationEvidence::LowerBound {
            let sampler_interval_seconds = measured
                .samples
                .meta
                .as_ref()
                .map(|m| m.interval_seconds)
                .filter(|&s| s > 0);
            super::telemetry_summary::observed_gpu_utilization_device_seconds(
                &measured.samples.gpu_rows,
                &measured.samples.coverage_events,
                sampler_interval_seconds,
            )
            .filter(|v| v.is_finite() && *v >= 0.0)
        } else {
            None
        };
        totals_inputs.push(RunTotalsInput {
            gpu_count,
            idle_gpu_evidence,
            observed_gpu_device_seconds,
        });
        let wall_seconds = summary.and_then(|s| s.wall_seconds).or_else(|| {
            state_file.and_then(|st| {
                let start = st.job_started_at.unwrap_or(record.submitted_at);
                st.job_finished_at.map(|end| end.saturating_sub(start))
            })
        });
        let telemetry_uptime_pct = summary.and_then(|s| {
            s.coverage_ratio
                .map(|r| format_uptime_pct_floor(r * 100.0, s.uncovered_seconds))
        });

        let parsed_snapshot = record
            .config_snapshot_yaml
            .as_deref()
            .and_then(|raw| crate::spec::parse_upgraded_snapshot_yaml(raw).ok());
        let publish_redacted = record
            .config_snapshot_yaml
            .as_deref()
            .is_some_and(raw_yaml_looks_publish_redacted);
        let group_name = derive_spec_group(record, parsed_snapshot.as_ref());
        if !group_order.contains(&group_name) {
            group_order.push(group_name.clone());
        }
        groups_for_compose
            .entry(record.compose_file.clone())
            .or_default()
            .insert(group_name.clone());

        let flat_cfg = record
            .config_snapshot_yaml
            .as_deref()
            .and_then(flatten_yaml_snapshot);

        // When a run has no config snapshot, reset baselines for groups tied
        // to the same compose file so a later run does not silently diff across
        // an unrecorded intervening run.
        if flat_cfg.is_none()
            && let Some(related_groups) = groups_for_compose.get(&record.compose_file)
        {
            for g in related_groups {
                if let Some(prev) = prev_by_group.get_mut(g) {
                    prev.flat_config = None;
                }
            }
        }

        let (
            compared_against_job_id,
            mut config_changes_vs_prev,
            mut config_change_count,
            script_changed_vs_prev,
        ) = match prev_by_group.get(&group_name) {
            Some(prev) => {
                let (diffs, count) = match (prev.flat_config.as_ref(), flat_cfg.as_ref()) {
                    (Some(p), Some(c)) => summarize_config_deltas(p, c),
                    _ => (Vec::new(), 0),
                };
                let script_differs = prev
                    .script_sha256
                    .as_deref()
                    .zip(record.script_sha256.as_deref())
                    .is_some_and(|(a, b)| a != b);
                (Some(prev.job_id.clone()), diffs, count, script_differs)
            }
            None => (None, Vec::new(), 0, false),
        };
        if config_changes_vs_prev.is_empty() && script_changed_vs_prev {
            config_changes_vs_prev.push(if publish_redacted {
                "script changed (redacted inputs)".to_string()
            } else {
                "script changed".to_string()
            });
            config_change_count = 1;
        }
        prev_by_group.insert(
            group_name.clone(),
            GroupPrevState {
                job_id: record.job_id.clone(),
                flat_config: flat_cfg,
                script_sha256: record.script_sha256.clone(),
            },
        );

        let t0_unix = state_file
            .and_then(|st| st.job_started_at)
            .unwrap_or(record.submitted_at);
        let span_s = wall_seconds.map(|s| s as f64).unwrap_or(0.0);
        let app_series = load_app_metrics_for_record(record, t0_unix, span_s, None, boundary);
        let mut app_map = BTreeMap::new();
        for series in app_series {
            *metric_counts.entry(series.name.clone()).or_insert(0) += 1;
            app_map.insert(
                series.name,
                JobTrendAppMetric {
                    last: series.last,
                    min: series.min,
                    max: series.max,
                    count: series.count,
                    unit: series.unit,
                    direction: series.direction.map(|d| match d {
                        crate::spec::MetricDirection::HigherIsBetter => {
                            "higher_is_better".to_string()
                        }
                        crate::spec::MetricDirection::LowerIsBetter => {
                            "lower_is_better".to_string()
                        }
                    }),
                },
            );
        }
        raw_app_maps.push(app_map);

        let git = record.provenance.as_ref().and_then(|p| p.git.as_ref());
        let gpu_energy_wh = summary.and_then(|s| s.gpu_energy_wh);

        entries.push(JobTrendEntry {
            job_id: record.job_id.clone(),
            submitted_at: record.submitted_at,
            kind: record.kind,
            spec_group: Some(group_name),
            compared_against_job_id,
            script_changed_vs_prev,
            state,
            failed,
            git_sha: git.map(|g| g.sha.clone()),
            git_dirty: git.map(|g| g.dirty),
            config_changes_vs_prev,
            config_change_count,
            wall_seconds,
            telemetry_uptime_pct,
            gpu_util_mean_pct: summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.mean),
            gpu_util_p95_pct: summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.p95),
            peak_gpu_memory_mib: summary.and_then(|s| s.peak_gpu_memory_mib),
            gpu_energy_wh,
            gpu_energy_evidence: gpu_energy_wh.map(|_| gpu_energy_evidence),
            idle_gpu_seconds: summary.and_then(|s| s.idle_gpu_seconds),
            cpu_util_mean_pct: summary
                .and_then(|s| s.cpu_util_pct.as_ref())
                .and_then(|u| u.mean),
            app_metrics: BTreeMap::new(),
        });
    }

    let selected_app_metrics = select_app_metric_columns(&options.metrics, &metric_counts);
    let selected_set: BTreeSet<&str> = selected_app_metrics.iter().map(String::as_str).collect();
    for (entry, mut raw_map) in entries.iter_mut().zip(raw_app_maps) {
        if options.metrics.is_empty() {
            entry.app_metrics = raw_map;
        } else {
            raw_map.retain(|k, _| selected_set.contains(k.as_str()));
            entry.app_metrics = raw_map;
        }
    }

    // Build per-group trend summaries so dissimilar experiments never mix into
    // one sparkline (`ANA-25`).
    let mut groups = Vec::with_capacity(group_order.len());
    for group_name in &group_order {
        let group_entries: Vec<JobTrendEntry> = entries
            .iter()
            .filter(|e| e.spec_group.as_deref() == Some(group_name.as_str()))
            .cloned()
            .collect();
        if group_entries.is_empty() {
            continue;
        }
        let mut group_metric_counts: BTreeMap<String, usize> = BTreeMap::new();
        for e in &group_entries {
            for k in e.app_metrics.keys() {
                *group_metric_counts.entry(k.clone()).or_insert(0) += 1;
            }
        }
        let group_selected_app = select_app_metric_columns(&options.metrics, &group_metric_counts);
        let group_sparklines = build_sparklines(&group_entries, &group_selected_app);
        let group_energy_lb: Vec<bool> = group_entries
            .iter()
            .map(|r| {
                r.gpu_energy_wh.is_some()
                    && r.gpu_energy_evidence == Some(AllocationEvidence::LowerBound)
            })
            .collect();
        groups.push(JobTrendGroup {
            name: group_name.clone(),
            job_ids: group_entries.iter().map(|e| e.job_id.clone()).collect(),
            selected_app_metrics: group_selected_app,
            sparklines: group_sparklines,
            gpu_energy_lower_bounds: group_energy_lb,
        });
    }

    let sparklines = if groups.len() == 1 {
        groups[0].sparklines.clone()
    } else if groups.is_empty() {
        build_sparklines(&entries, &selected_app_metrics)
    } else {
        // Multiple dissimilar experiments: keep top-level sparklines empty so
        // callers never render a mixed sparkline; per-group sparklines live in
        // `groups`.
        Vec::new()
    };

    let non_empty_columns = compute_non_empty_columns(&entries);
    let gpu_energy_lower_bounds: Vec<bool> = entries
        .iter()
        .map(|r| {
            r.gpu_energy_wh.is_some()
                && r.gpu_energy_evidence == Some(AllocationEvidence::LowerBound)
        })
        .collect();
    let totals = period
        .include_totals
        .then(|| compute_job_trends_totals(&entries, &totals_inputs, period.since_label.clone()));

    JobTrendsReport {
        total_runs_found,
        selected_app_metrics,
        runs: entries,
        sparklines,
        groups,
        non_empty_columns,
        gpu_energy_lower_bounds,
        totals,
    }
}

fn round4(value: f64) -> f64 {
    (value * 10_000.0).round() / 10_000.0
}

fn compute_job_trends_totals(
    entries: &[JobTrendEntry],
    inputs: &[RunTotalsInput],
    since: Option<String>,
) -> JobTrendsTotals {
    let runs = entries.len();
    let mut completed_runs = 0_usize;
    let mut failed_runs = 0_usize;
    let mut wall_seconds_total = 0_u64;
    let mut allocated_gpu_hours_sum = 0.0_f64;
    let mut allocated_gpu_runs = 0_usize;
    let mut used_gpu_hours_sum = 0.0_f64;
    let mut gpu_usage_measured_runs = 0_usize;
    let mut any_usage_lower_bound = false;
    let mut gpu_energy_wh_sum = 0.0_f64;
    let mut energy_measured_runs = 0_usize;
    let mut any_energy_lower_bound = false;

    for (entry, input) in entries.iter().zip(inputs) {
        if entry.failed {
            failed_runs += 1;
        } else if entry.state == "COMPLETED" {
            completed_runs += 1;
        }
        if let Some(wall_s) = entry.wall_seconds {
            wall_seconds_total = wall_seconds_total.saturating_add(wall_s);
            if let Some(gpus) = input.gpu_count.filter(|&g| g > 0) {
                let alloc_gpu_s = f64::from(gpus) * wall_s as f64;
                allocated_gpu_hours_sum += alloc_gpu_s / 3600.0;
                allocated_gpu_runs += 1;
                if input.idle_gpu_evidence != AllocationEvidence::PartialNodeScope
                    && let Some(idle_s) = entry
                        .idle_gpu_seconds
                        .filter(|v| v.is_finite() && *v >= 0.0)
                {
                    let basis_gpu_s = match input.idle_gpu_evidence {
                        AllocationEvidence::Complete => Some(alloc_gpu_s),
                        AllocationEvidence::LowerBound => {
                            any_usage_lower_bound = true;
                            input
                                .observed_gpu_device_seconds
                                .map(|obs_gpu_s| obs_gpu_s.min(alloc_gpu_s))
                        }
                        AllocationEvidence::PartialNodeScope => None,
                    };
                    if let Some(basis_gpu_s) = basis_gpu_s {
                        let active_gpu_s = (basis_gpu_s - idle_s).max(0.0);
                        used_gpu_hours_sum += active_gpu_s / 3600.0;
                        gpu_usage_measured_runs += 1;
                    }
                }
            }
        }
        if entry.gpu_energy_evidence != Some(AllocationEvidence::PartialNodeScope)
            && let Some(wh) = entry.gpu_energy_wh.filter(|v| v.is_finite() && *v >= 0.0)
        {
            gpu_energy_wh_sum += wh;
            energy_measured_runs += 1;
            if entry.gpu_energy_evidence == Some(AllocationEvidence::LowerBound) {
                any_energy_lower_bound = true;
            }
        }
    }

    let gpu_energy_wh = (energy_measured_runs > 0).then(|| round4(gpu_energy_wh_sum));
    let gpu_energy_is_lower_bound =
        energy_measured_runs > 0 && (any_energy_lower_bound || energy_measured_runs < runs);
    let used_gpu_hours_is_lower_bound = gpu_usage_measured_runs > 0
        && (any_usage_lower_bound || gpu_usage_measured_runs < allocated_gpu_runs);

    JobTrendsTotals {
        since,
        runs,
        completed_runs,
        failed_runs,
        allocated_gpu_hours: (allocated_gpu_runs > 0).then(|| round4(allocated_gpu_hours_sum)),
        used_gpu_hours: (gpu_usage_measured_runs > 0).then(|| round4(used_gpu_hours_sum)),
        used_gpu_hours_is_lower_bound,
        gpu_usage_measured_runs,
        gpu_energy_wh,
        gpu_energy_is_lower_bound,
        energy_measured_runs,
        wall_seconds_total,
        scope_note: TRENDS_TOTALS_SCOPE_NOTE.to_string(),
    }
}

fn derive_run_gpu_count(
    record: &SubmissionRecord,
    measured: &MeasuredRun,
    gpu_covers_allocation: bool,
) -> Option<u32> {
    if gpu_covers_allocation && let Some(observed) = count_observed_gpus(&measured.samples.gpu_rows)
    {
        return Some(observed);
    }
    if let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref()
        && let Ok(snapshot) = TypedConfigSnapshot::from_yaml_str(snapshot_yaml)
        && let Some(requested) = requested_gpus_from_snapshot(&snapshot, measured.expected_nodes)
    {
        return Some(requested);
    }
    if let Some(facts) = measured.host_facts.as_ref()
        && !facts.gpus.is_empty()
    {
        let nodes = facts.node_count.unwrap_or(measured.expected_nodes).max(1);
        let per_node = u32::try_from(facts.gpus.len()).unwrap_or(u32::MAX);
        return Some(per_node.saturating_mul(nodes));
    }
    None
}

fn count_observed_gpus(rows: &[GpuDeviceSampleRow]) -> Option<u32> {
    if rows.is_empty() {
        return None;
    }
    // Only substitute MIG slices for their physical parent when MIG slices
    // carry numeric utilization (matching `compute_idle_gpu_seconds_parsed`).
    let mut mig_util_parents: BTreeSet<(&str, &str)> = BTreeSet::new();
    for row in rows {
        if row.is_mig()
            && row.utilization_gpu_reading().non_negative().is_some()
            && let Some(parent) = row.mig_parent_uuid()
        {
            mig_util_parents.insert((row.node.as_deref().unwrap_or_default(), parent));
        }
    }
    let mut devices: BTreeSet<(&str, bool, &str)> = BTreeSet::new();
    for row in rows {
        let node = row.node.as_deref().unwrap_or_default();
        let is_mig = row.is_mig();
        if !is_mig
            && let Some(uuid) = row.uuid.as_deref().map(str::trim).filter(|s| !s.is_empty())
            && mig_util_parents.contains(&(node, uuid))
        {
            continue;
        }
        if is_mig && row.utilization_gpu_reading().non_negative().is_none() {
            if let Some(parent) = row.mig_parent_uuid() {
                devices.insert((node, false, parent));
            }
            continue;
        }
        let id = row
            .uuid
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                row.index
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
        if let Some(id) = id {
            devices.insert((node, is_mig, id));
        }
    }
    let count = u32::try_from(devices.len()).unwrap_or(u32::MAX);
    (count > 0).then_some(count)
}

fn requested_gpus_from_snapshot(
    snapshot: &TypedConfigSnapshot,
    expected_nodes: u32,
) -> Option<u32> {
    if let Some(slurm) = snapshot.effective_slurm() {
        let nodes = slurm
            .nodes
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(expected_nodes)
            .max(1);
        if let Some(gpus) = slurm.gpus.filter(|&g| g > 0) {
            return Some(gpus);
        }
        if let Some(per_node) = slurm.gpus_per_node.filter(|&g| g > 0) {
            return Some(per_node.saturating_mul(nodes));
        }
        if let Some(gres) = slurm.gres.as_deref().and_then(parse_gres_gpu_count) {
            return Some(gres.saturating_mul(nodes));
        }
        if let Some(per_task) = slurm.gpus_per_task.filter(|&g| g > 0) {
            let tasks = slurm
                .ntasks
                .or_else(|| {
                    slurm
                        .ntasks_per_node
                        .map(|t| t.saturating_mul(u64::from(nodes)))
                })
                .and_then(|t| u32::try_from(t).ok())
                .unwrap_or(1)
                .max(1);
            return Some(per_task.saturating_mul(tasks));
        }
    }

    let mut service_gpu_sum = 0_u32;
    for svc in snapshot.services.values() {
        let Some(svc_slurm) = svc.effective_slurm() else {
            continue;
        };
        let svc_nodes = svc_slurm
            .nodes
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(1)
            .max(1);
        let svc_gpus = svc_slurm
            .gpus
            .filter(|&g| g > 0)
            .or_else(|| {
                svc_slurm
                    .gpus_per_node
                    .filter(|&g| g > 0)
                    .map(|g| g.saturating_mul(svc_nodes))
            })
            .or_else(|| {
                svc_slurm
                    .gres
                    .as_deref()
                    .and_then(parse_gres_gpu_count)
                    .map(|g| g.saturating_mul(svc_nodes))
            });
        if let Some(g) = svc_gpus {
            service_gpu_sum = service_gpu_sum.saturating_add(g);
        }
    }
    (service_gpu_sum > 0).then_some(service_gpu_sum)
}

fn parse_gres_gpu_count(raw: &str) -> Option<u32> {
    let mut total = 0_u32;
    for entry in raw.split(',') {
        let token = entry.trim();
        let token = token.split('(').next().unwrap_or(token).trim();
        let mut parts = token.split(':');
        let Some(kind) = parts.next() else {
            continue;
        };
        if !kind.eq_ignore_ascii_case("gpu") {
            continue;
        }
        let rest: Vec<&str> = parts.collect();
        let count = match rest.last().copied() {
            None => 1,
            Some(last) => match last.trim().parse::<u32>() {
                Ok(n) => n,
                Err(_) if rest.len() == 1 && !last.trim().is_empty() => 1,
                Err(_) => 0,
            },
        };
        total = total.saturating_add(count);
    }
    (total > 0).then_some(total)
}

fn raw_yaml_looks_publish_redacted(raw: &str) -> bool {
    raw.contains("redacted_fingerprints:")
        || raw.contains("<redacted-cache-dir>")
        || raw.contains("<redacted-image:")
        || raw.contains("<redacted-wrap:")
        || raw.contains("<redacted:")
}

fn derive_spec_group(record: &SubmissionRecord, snapshot: Option<&serde_norway::Value>) -> String {
    if let Some(doc) = snapshot {
        if let Some(name) = doc
            .get("name")
            .and_then(serde_norway::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return name.to_string();
        }
        if let Some(services) = doc
            .get("services")
            .and_then(serde_norway::Value::as_mapping)
        {
            let mut names: Vec<&str> = services
                .keys()
                .filter_map(serde_norway::Value::as_str)
                .collect();
            names.sort_unstable();
            if !names.is_empty() {
                return format!("services:{}", names.join(","));
            }
        }
    }
    record
        .compose_file
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("default")
        .to_string()
}

fn compute_non_empty_columns(runs: &[JobTrendEntry]) -> Vec<String> {
    let mut cols = vec!["job".to_string(), "state".to_string()];
    if runs.iter().any(|r| r.git_sha.is_some()) {
        cols.push("git".to_string());
    }
    if runs.iter().any(|r| r.wall_seconds.is_some()) {
        cols.push("wall".to_string());
    }
    if runs.iter().any(|r| r.gpu_util_mean_pct.is_some()) {
        cols.push("gpu_util".to_string());
    }
    if runs.iter().any(|r| r.peak_gpu_memory_mib.is_some()) {
        cols.push("vram".to_string());
    }
    if runs.iter().any(|r| {
        r.gpu_energy_wh.is_some()
            && r.gpu_energy_evidence != Some(AllocationEvidence::PartialNodeScope)
    }) {
        cols.push("energy".to_string());
    }
    if runs.iter().any(|r| !r.config_changes_vs_prev.is_empty()) {
        cols.push("changes_vs_prev".to_string());
    }
    cols
}

fn derive_local_run_state(
    state_file: Option<&super::runtime_state::ServiceRuntimeStateFile>,
) -> (String, bool) {
    let Some(state) = state_file else {
        return ("UNKNOWN".to_string(), false);
    };
    let status_raw = state
        .job_status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let terminal = state.job_finished_at.is_some()
        || state.lifecycle.as_ref().is_some_and(|l| l.is_terminal())
        || status_raw.is_some_and(|s| {
            matches!(
                s.to_ascii_uppercase().as_str(),
                "COMPLETED"
                    | "FAILED"
                    | "CANCELLED"
                    | "TIMEOUT"
                    | "OUT_OF_MEMORY"
                    | "NODE_FAIL"
                    | "BOOT_FAIL"
                    | "PREEMPTED"
                    | "DEADLINE"
            )
        });
    let any_svc_failed = state.services.iter().any(|svc| {
        if svc
            .assertions
            .as_ref()
            .is_some_and(|a| a.status == Some(super::runtime_state::AssertionStatus::Failed))
        {
            return true;
        }
        if svc.stop_reason.is_some()
            || svc.completed_successfully == Some(true)
            || (!terminal && svc.backoff_until_unix.is_some())
            || (svc.last_exit_code == Some(0) && state.job_exit_code == Some(0))
        {
            return false;
        }
        svc.last_exit_code.is_some_and(|c| c != 0)
            || (svc.first_failure_at.is_some() && svc.last_exit_code != Some(0))
    });
    let failed = state.job_exit_code.is_some_and(|c| c != 0)
        || any_svc_failed
        || status_raw.is_some_and(|s| {
            matches!(
                s.to_ascii_uppercase().as_str(),
                "FAILED" | "TIMEOUT" | "OUT_OF_MEMORY" | "NODE_FAIL" | "BOOT_FAIL" | "DEADLINE"
            )
        });
    let label = if let Some(raw) = status_raw {
        raw.to_ascii_uppercase()
    } else if terminal && failed {
        "FAILED".to_string()
    } else if terminal {
        "COMPLETED".to_string()
    } else {
        "RUNNING".to_string()
    };
    (label, failed)
}

fn select_app_metric_columns(explicit: &[String], counts: &BTreeMap<String, usize>) -> Vec<String> {
    if !explicit.is_empty() {
        let mut out = Vec::new();
        for name in explicit {
            let trimmed = name.trim();
            if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
                out.push(trimmed.to_string());
            }
        }
        return out;
    }
    let mut ranked: Vec<(&String, usize)> = counts.iter().map(|(k, &v)| (k, v)).collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    ranked
        .into_iter()
        .take(MAX_AUTO_APP_METRICS)
        .map(|(k, _)| k.clone())
        .collect()
}

fn build_sparklines(
    runs: &[JobTrendEntry],
    selected_app_metrics: &[String],
) -> Vec<JobTrendSparkline> {
    let mut out = Vec::new();

    let push_if_any = |out: &mut Vec<JobTrendSparkline>,
                       name: &str,
                       label: &str,
                       app_reported: bool,
                       unit: Option<String>,
                       direction: Option<String>,
                       values: Vec<Option<f64>>| {
        if values.iter().any(|v| v.is_some_and(f64::is_finite)) {
            out.push(make_sparkline(
                name,
                label,
                app_reported,
                unit,
                direction,
                values,
            ));
        }
    };

    push_if_any(
        &mut out,
        "wall_seconds",
        "wall_time",
        false,
        Some("s".to_string()),
        Some("lower_is_better".to_string()),
        runs.iter()
            .map(|r| r.wall_seconds.map(|v| v as f64))
            .collect(),
    );
    push_if_any(
        &mut out,
        "gpu_util_mean_pct",
        "gpu_util_mean",
        false,
        Some("%".to_string()),
        Some("higher_is_better".to_string()),
        runs.iter().map(|r| r.gpu_util_mean_pct).collect(),
    );
    push_if_any(
        &mut out,
        "peak_gpu_memory_gib",
        "peak_vram",
        false,
        Some("GiB".to_string()),
        None,
        runs.iter()
            .map(|r| r.peak_gpu_memory_mib.map(|m| m as f64 / 1024.0))
            .collect(),
    );
    let latest_energy_lower_bound = runs
        .iter()
        .rev()
        .find_map(|r| match r.gpu_energy_evidence {
            Some(AllocationEvidence::PartialNodeScope) => None,
            Some(AllocationEvidence::LowerBound) if r.gpu_energy_wh.is_some() => Some(true),
            _ if r.gpu_energy_wh.is_some() => Some(false),
            _ => None,
        })
        .unwrap_or(false);
    push_if_any(
        &mut out,
        "gpu_energy_wh",
        "gpu_energy",
        false,
        Some("Wh".to_string()),
        Some("lower_is_better".to_string()),
        runs.iter()
            .map(|r| match r.gpu_energy_evidence {
                Some(AllocationEvidence::PartialNodeScope) => None,
                _ => r.gpu_energy_wh,
            })
            .collect(),
    );
    if latest_energy_lower_bound
        && let Some(spark) = out.iter_mut().find(|s| s.name == "gpu_energy_wh")
    {
        spark.latest_lower_bound = true;
    }
    if !runs.iter().any(|r| r.gpu_util_mean_pct.is_some()) {
        push_if_any(
            &mut out,
            "cpu_util_mean_pct",
            "cpu_util_mean",
            false,
            Some("%".to_string()),
            None,
            runs.iter().map(|r| r.cpu_util_mean_pct).collect(),
        );
    }

    for metric_name in selected_app_metrics {
        let unit = runs
            .iter()
            .rev()
            .find_map(|r| r.app_metrics.get(metric_name).and_then(|m| m.unit.clone()));
        let direction = runs.iter().rev().find_map(|r| {
            r.app_metrics
                .get(metric_name)
                .and_then(|m| m.direction.clone())
        });
        let values = runs
            .iter()
            .map(|r| r.app_metrics.get(metric_name).map(|m| m.last))
            .collect();
        push_if_any(
            &mut out,
            metric_name,
            metric_name,
            true,
            unit,
            direction,
            values,
        );
    }

    out
}

fn make_sparkline(
    name: &str,
    label: &str,
    app_reported: bool,
    unit: Option<String>,
    direction: Option<String>,
    values: Vec<Option<f64>>,
) -> JobTrendSparkline {
    let finite: Vec<f64> = values
        .iter()
        .filter_map(|v| v.filter(|x| x.is_finite()))
        .collect();
    let min = finite.iter().copied().reduce(f64::min);
    let max = finite.iter().copied().reduce(f64::max);
    let latest = finite.last().copied();
    let delta_vs_prev_pct = if finite.len() >= 2 {
        let prev = finite[finite.len() - 2];
        let curr = finite[finite.len() - 1];
        if prev.abs() > 1e-12 {
            Some(((curr - prev) / prev.abs()) * 100.0).filter(|d| d.is_finite())
        } else {
            None
        }
    } else {
        None
    };

    let (sparkline_unicode, sparkline_ascii) = render_sparkline_glyphs(&values, min, max);

    JobTrendSparkline {
        name: name.to_string(),
        label: label.to_string(),
        app_reported,
        unit,
        direction,
        values,
        min,
        max,
        latest,
        latest_lower_bound: false,
        delta_vs_prev_pct,
        sparkline_unicode,
        sparkline_ascii,
    }
}

/// Renders paired `(unicode, ascii)` sparklines with explicit missing-value
/// placeholders (`·` / `?`) so unobserved runs never render as zero.
pub(crate) fn render_sparkline_glyphs(
    values: &[Option<f64>],
    min: Option<f64>,
    max: Option<f64>,
) -> (String, String) {
    let mut uni = String::with_capacity(values.len() * 3);
    let mut asc = String::with_capacity(values.len());
    let (Some(lo), Some(hi)) = (min, max) else {
        for _ in values {
            uni.push('·');
            asc.push('?');
        }
        return (uni, asc);
    };
    let span = hi - lo;
    for val in values {
        match val.filter(|v| v.is_finite()) {
            None => {
                uni.push('·');
                asc.push('?');
            }
            Some(v) => {
                let idx = if !span.is_finite() || span.abs() < 1e-12 {
                    3
                } else {
                    (((v - lo) / span).clamp(0.0, 1.0) * 7.0).round() as usize
                };
                uni.push(UNICODE_SPARK_BLOCKS[idx.min(7)]);
                asc.push(ASCII_SPARK_BLOCKS[idx.min(7)]);
            }
        }
    }
    (uni, asc)
}

fn flatten_yaml_snapshot(yaml: &str) -> Option<BTreeMap<String, String>> {
    let mut value = crate::spec::parse_upgraded_snapshot_yaml(yaml).ok()?;
    crate::redaction::redact_yaml_value(&mut value, &BTreeSet::new(), false);
    let mut out = BTreeMap::new();
    let mut path = Vec::new();
    flatten_yaml_value(&value, &mut path, &mut out);
    Some(out)
}

fn is_redacted_fingerprint_token(value: &str) -> bool {
    value
        .strip_prefix("<redacted:")
        .and_then(|rest| rest.strip_suffix('>'))
        .is_some_and(|hex| {
            hex.len() == 8 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

fn flatten_yaml_value<'a>(
    value: &'a serde_norway::Value,
    path: &mut Vec<&'a str>,
    out: &mut BTreeMap<String, String>,
) {
    match value {
        serde_norway::Value::Mapping(map) => {
            for (k, v) in map {
                let Some(key) = k.as_str() else {
                    continue;
                };
                path.push(key);
                flatten_yaml_value(v, path, out);
                path.pop();
            }
        }
        serde_norway::Value::Sequence(seq) => {
            if path.is_empty() {
                return;
            }
            let rendered: Vec<String> = seq.iter().map(compact_yaml_scalar).collect();
            let joined = format!("[{}]", rendered.join(", "));
            if super::model::public_config_value(path, &joined) {
                out.insert(path.join("."), joined);
            }
        }
        _ => {
            if path.is_empty() {
                return;
            }
            let rendered = compact_yaml_scalar(value);
            if rendered != crate::redaction::REDACTED_PLACEHOLDER
                && (super::model::public_config_value(path, &rendered)
                    || (path.first() == Some(&"redacted_fingerprints")
                        && is_redacted_fingerprint_token(&rendered)))
            {
                out.insert(path.join("."), rendered);
            }
        }
    }
}

fn sanitize_scalar_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if matches!(ch, '\n' | '\r' | '\t') {
            out.push(' ');
        } else if !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

fn compact_yaml_scalar(value: &serde_norway::Value) -> String {
    match value {
        serde_norway::Value::Null => "null".to_string(),
        serde_norway::Value::Bool(b) => b.to_string(),
        serde_norway::Value::Number(n) => n.to_string(),
        serde_norway::Value::String(s) => sanitize_scalar_text(s),
        _ => sanitize_scalar_text(serde_norway::to_string(value).unwrap_or_default().trim()),
    }
}

fn short_config_key(path: &str) -> &str {
    path.rsplit('.').next().unwrap_or(path)
}

fn truncate_inline(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn format_changed_pair(old: &str, new: &str, max_chars: usize) -> String {
    let old_chars: Vec<char> = old.chars().collect();
    let new_chars: Vec<char> = new.chars().collect();
    if old_chars.len() <= max_chars && new_chars.len() <= max_chars {
        return format!("{old}→{new}");
    }
    let common_prefix = old_chars
        .iter()
        .zip(&new_chars)
        .take_while(|(a, b)| a == b)
        .count();
    if common_prefix >= 6 {
        let old_tail: String = old_chars[common_prefix..].iter().collect();
        let new_tail: String = new_chars[common_prefix..].iter().collect();
        let tail_budget = max_chars.saturating_sub(1).max(4);
        return format!(
            "…{}→…{}",
            truncate_inline(&old_tail, tail_budget),
            truncate_inline(&new_tail, tail_budget)
        );
    }
    format!(
        "{}→{}",
        truncate_inline(old, max_chars),
        truncate_inline(new, max_chars)
    )
}

fn summarize_config_deltas(
    prev: &BTreeMap<String, String>,
    curr: &BTreeMap<String, String>,
) -> (Vec<String>, usize) {
    let mut keys: BTreeSet<&str> = BTreeSet::new();
    for k in prev.keys() {
        keys.insert(k.as_str());
    }
    for k in curr.keys() {
        keys.insert(k.as_str());
    }
    let mut diffs = Vec::new();
    for key in keys {
        // Ignore pure noise fields like cache_dir paths if redacted or identical.
        let p = prev.get(key);
        let c = curr.get(key);
        if p == c {
            continue;
        }
        if let Some(fp_path) = key.strip_prefix("redacted_fingerprints.") {
            let label = fp_path.strip_prefix("services.").unwrap_or(fp_path);
            let desc = match (p, c) {
                (Some(_), Some(_)) => format!("{label} (redacted changed)"),
                (None, Some(_)) => format!("+{label} (redacted)"),
                (Some(_), None) => format!("-{label} (redacted)"),
                (None, None) => continue,
            };
            diffs.push(desc);
            continue;
        }
        let short_k = short_config_key(key);
        let desc = match (p, c) {
            (Some(old), Some(new)) => format!("{short_k}={}", format_changed_pair(old, new, 14)),
            (None, Some(new)) => format!("+{short_k}={}", truncate_inline(new, 16)),
            (Some(_), None) => format!("-{short_k}"),
            (None, None) => continue,
        };
        diffs.push(desc);
    }
    let total = diffs.len();
    diffs.truncate(MAX_CONFIG_DELTAS_PER_RUN);
    (diffs, total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::model::SubmissionBackend;
    use crate::job::provenance::{GitProvenance, JobProvenance};
    use std::fs;
    use std::path::Path;

    fn write_trend_run(
        root: &Path,
        job_id: &str,
        submitted_at: u64,
        gpu_util: f64,
        tp_size: u32,
        tok_s: f64,
        git_sha: &str,
    ) -> SubmissionRecord {
        let meta = root.join(".hpc-compose");
        let job_dir = meta.join(job_id);
        let metrics_dir = job_dir.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics");
        fs::write(
            job_dir.join("state.json"),
            serde_json::json!({
                "job_status": "completed",
                "lifecycle": "terminal",
                "job_started_at": submitted_at + 5,
                "job_finished_at": submitted_at + 65,
                "job_exit_code": 0,
                "services": []
            })
            .to_string(),
        )
        .expect("state");
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "interval_seconds": 5,
                "collectors": [{
                    "name": "gpu",
                    "enabled": true,
                    "available": true,
                    "last_sampled_at": crate::time_util::format_unix_rfc3339_utc(submitted_at + 65),
                    "coverage": {
                        "scope": "allocation",
                        "expected_nodes": 1,
                        "observed_nodes": 1,
                        "degraded": false,
                        "degraded_ticks": 0
                    }
                }]
            })
            .to_string(),
        )
        .expect("meta");
        let mut gpu = String::new();
        let mut cov = String::new();
        for step in 0..=12 {
            let ts = submitted_at + 5 + step * 5;
            let iso = crate::time_util::format_unix_rfc3339_utc(ts);
            gpu.push_str(&format!(
                "{{\"sampled_at\":\"{iso}\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-0\",\"utilization_gpu\":\"{gpu_util}\",\"memory_used_mib\":\"10240\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"250.0\"}}\n"
            ));
            cov.push_str(&format!(
                "{{\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n"
            ));
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu).expect("gpu");
        fs::write(metrics_dir.join("coverage.jsonl"), cov).expect("cov");
        fs::write(
            job_dir.join("app_metrics.jsonl"),
            format!(
                "{{\"ts\":{},\"metric\":\"tokens_per_sec\",\"value\":{tok_s},\"unit\":\"tok/s\",\"direction\":\"higher_is_better\"}}\n",
                submitted_at + 30
            ),
        )
        .expect("app metrics");

        SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.to_string(),
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("hpc-compose.sbatch"),
            archived_script_path: None,
            script_sha256: None,
            cache_dir: root.join("cache"),
            runtime_root: Some(meta),
            batch_log: job_dir.join("logs/batch.log"),
            batch_log_managed: true,
            submitted_at,
            service_name: None,
            command_override: None,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: Some(format!(
                "services:\n  vllm:\n    environment:\n      TP_SIZE: \"{tp_size}\"\n"
            )),
            cached_artifacts: Vec::new(),
            cluster_profile: None,
            provenance: Some(JobProvenance {
                tool_version: "0.4.1".to_string(),
                git: Some(GitProvenance {
                    sha: git_sha.to_string(),
                    dirty: false,
                    branch: Some("main".to_string()),
                }),
                image_refs: BTreeMap::new(),
                image_digests: BTreeMap::new(),
                staged_inputs: BTreeMap::new(),
                source_content_hash: None,
                service_wraps: std::collections::BTreeMap::new(),
            }),
            lineage: None,
        }
    }

    #[test]
    fn trends_orders_runs_computes_sparklines_config_deltas_and_app_metrics() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let r2 = write_trend_run(tmp.path(), "102", 1_700_002_000, 92.0, 2, 1240.0, "beef222");
        let r1 = write_trend_run(tmp.path(), "101", 1_700_001_000, 64.0, 1, 820.0, "cafe111");
        let report = build_job_trends_report(&[r2, r1], &JobTrendsOptions::default());

        assert_eq!(report.total_runs_found, 2);
        assert_eq!(report.runs[0].job_id, "101");
        assert_eq!(report.runs[1].job_id, "102");
        assert_eq!(report.runs[0].config_change_count, 0);
        assert_eq!(report.runs[1].config_changes_vs_prev, vec!["TP_SIZE=1→2"]);
        assert_eq!(report.selected_app_metrics, vec!["tokens_per_sec"]);
        assert_eq!(report.runs[1].app_metrics["tokens_per_sec"].last, 1240.0);

        let tok_spark = report
            .sparklines
            .iter()
            .find(|s| s.name == "tokens_per_sec")
            .expect("tokens_per_sec sparkline");
        assert!(tok_spark.app_reported);
        assert_eq!(tok_spark.sparkline_unicode, "▁█");
        assert!(
            tok_spark.delta_vs_prev_pct.expect("delta") > 50.0,
            "{tok_spark:?}"
        );
    }

    #[test]
    fn sparkline_renders_explicit_gap_marker_instead_of_zero() {
        let (uni, asc) =
            render_sparkline_glyphs(&[Some(10.0), None, Some(20.0)], Some(10.0), Some(20.0));
        assert_eq!(uni, "▁·█");
        assert_eq!(asc, ".?%");
    }

    #[test]
    fn changed_pair_elides_shared_long_prefix_instead_of_hiding_diff() {
        assert_eq!(
            format_changed_pair("Qwen/Qwen2.5-3B-Instruct", "Qwen/Qwen2.5-0.5B-Instruct", 14),
            "…3B-Instruct→…0.5B-Instruct"
        );
    }

    #[test]
    fn trends_redacts_secrets_and_private_fields_and_does_not_skip_missing_snapshot() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut r1 = write_trend_run(tmp.path(), "201", 1_700_001_000, 65.0, 1, 500.0, "aaa1111");
        let mut r2 = write_trend_run(tmp.path(), "202", 1_700_002_000, 75.0, 2, 600.0, "bbb2222");
        let mut r3 = write_trend_run(tmp.path(), "203", 1_700_003_000, 85.0, 2, 700.0, "ccc3333");

        r1.config_snapshot_yaml = Some(
            concat!(
                "x-slurm:\n",
                "  cache_dir: /home/alice/private-cache\n",
                "  job_name: sweep-a\n",
                "services:\n",
                "  vllm:\n",
                "    command: [\"python\", \"train.py\", \"--api-key=secret-a\"]\n",
                "    environment:\n",
                "      TP_SIZE: \"1\"\n",
                "      HF_TOKEN: \"ghp_secret_one_123456\"\n",
                "      DATABASE_URL: \"postgres://user:pass1@db.internal/prod\"\n",
                "      FREEFORM_NOTE: \"alice-private-note\"\n",
            )
            .to_string(),
        );
        r2.config_snapshot_yaml = None;
        r3.config_snapshot_yaml = Some(
            concat!(
                "x-slurm:\n",
                "  cache_dir: /home/bob/private-cache\n",
                "  job_name: sweep-b\n",
                "services:\n",
                "  vllm:\n",
                "    command: [\"python\", \"train.py\", \"--api-key=secret-b\"]\n",
                "    environment:\n",
                "      TP_SIZE: \"2\"\n",
                "      HF_TOKEN: \"ghp_secret_two_789012\"\n",
                "      DATABASE_URL: \"postgres://user:pass2@db.internal/prod\"\n",
                "      FREEFORM_NOTE: \"bob-private-note\"\n",
            )
            .to_string(),
        );

        // Missing snapshot on run 202 must reset comparison baseline so run 203
        // does not silently diff against run 201.
        let with_gap =
            build_job_trends_report(&[r1.clone(), r2, r3.clone()], &JobTrendsOptions::default());
        assert!(
            with_gap.runs[2].config_changes_vs_prev.is_empty(),
            "run after missing snapshot must not diff against older ancestor: {:?}",
            with_gap.runs[2].config_changes_vs_prev
        );

        // Direct diff r1 -> r3 must expose safe numeric/resource fields only and
        // never leak secrets, DSNs, commands, cache paths, or arbitrary env text.
        let direct = build_job_trends_report(&[r1, r3], &JobTrendsOptions::default());
        let joined = direct.runs[1].config_changes_vs_prev.join(" ");
        assert!(joined.contains("TP_SIZE=1→2"), "{joined}");
        assert!(joined.contains("job_name=sweep-a→sweep-b"), "{joined}");
        for forbidden in [
            "ghp_secret",
            "pass1",
            "pass2",
            "alice",
            "bob",
            "api-key",
            "HF_TOKEN",
            "DATABASE_URL",
            "FREEFORM_NOTE",
            "cache_dir",
            "command",
        ] {
            assert!(
                !joined.contains(forbidden),
                "private/secret token '{forbidden}' leaked into trends diff: {joined}"
            );
        }
    }

    #[test]
    fn trends_marks_lower_bound_energy_and_normalizes_negative_zero_delta() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let r1 = write_trend_run(tmp.path(), "301", 1_700_001_000, 80.0, 1, 1000.0, "aaa1111");
        let r2 = write_trend_run(tmp.path(), "302", 1_700_002_000, 79.99, 1, 999.7, "bbb2222");
        // Drop middle GPU samples in r2 to create an uncovered 35s telemetry gap
        // inside the 60s window so gpu_energy is reported as a lower bound.
        let gpu_path = tmp.path().join(".hpc-compose/302/metrics/gpu.jsonl");
        let gpu_lines: Vec<String> = fs::read_to_string(&gpu_path)
            .expect("read gpu")
            .lines()
            .enumerate()
            .filter(|(idx, _)| *idx <= 2 || *idx >= 10)
            .map(|(_, line)| line.to_string())
            .collect();
        fs::write(&gpu_path, format!("{}\n", gpu_lines.join("\n"))).expect("rewrite gpu");

        let report = build_job_trends_report(&[r1, r2], &JobTrendsOptions::default());
        let energy = report
            .sparklines
            .iter()
            .find(|s| s.name == "gpu_energy_wh")
            .expect("gpu_energy_wh sparkline");
        assert!(
            energy.latest_lower_bound,
            "gapped latest run must mark gpu_energy_wh sparkline as lower-bound"
        );
        let tok = report
            .sparklines
            .iter()
            .find(|s| s.name == "tokens_per_sec")
            .expect("tokens_per_sec sparkline");
        let delta = tok.delta_vs_prev_pct.expect("delta");
        assert!(
            delta < 0.0 && delta.abs() < 0.05,
            "expected tiny negative delta: {delta}"
        );
        assert_eq!(report.gpu_energy_lower_bounds, vec![false, true]);
        assert_eq!(report.groups.len(), 1);
        assert_eq!(report.groups[0].gpu_energy_lower_bounds, vec![false, true]);
    }

    #[test]
    fn ana25_trends_groups_by_spec_name_compares_within_group_and_omits_empty_columns() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut b1 = write_trend_run(tmp.path(), "401", 1_700_001_000, 30.0, 1, 100.0, "");
        let mut v1 = write_trend_run(tmp.path(), "402", 1_700_002_000, 80.0, 1, 500.0, "");
        let mut b2 = write_trend_run(tmp.path(), "403", 1_700_003_000, 35.0, 2, 110.0, "");
        let mut v2 = write_trend_run(tmp.path(), "404", 1_700_004_000, 85.0, 2, 620.0, "");
        // Clear git provenance on all runs so GIT column is all-empty.
        for rec in [&mut b1, &mut v1, &mut b2, &mut v2] {
            rec.provenance = None;
        }
        b1.config_snapshot_yaml = Some(
            "name: bench-blackout\nservices:\n  driver:\n    environment:\n      TP_SIZE: \"1\"\n"
                .to_string(),
        );
        b2.config_snapshot_yaml = Some(
            "name: bench-blackout\nservices:\n  driver:\n    environment:\n      TP_SIZE: \"2\"\n"
                .to_string(),
        );
        v1.config_snapshot_yaml = Some(
            "name: bench-vllm-eval\nservices:\n  vllm:\n    environment:\n      TP_SIZE: \"1\"\n"
                .to_string(),
        );
        v2.config_snapshot_yaml = Some(
            "name: bench-vllm-eval\nservices:\n  vllm:\n    environment:\n      TP_SIZE: \"2\"\n"
                .to_string(),
        );

        let report = build_job_trends_report(&[b1, v1, b2, v2], &JobTrendsOptions::default());

        // Dissimilar experiments are separated into two groups and never mixed
        // into one top-level sparkline.
        assert_eq!(report.groups.len(), 2);
        assert_eq!(report.groups[0].name, "bench-blackout");
        assert_eq!(report.groups[0].job_ids, vec!["401", "403"]);
        assert_eq!(report.groups[1].name, "bench-vllm-eval");
        assert_eq!(report.groups[1].job_ids, vec!["402", "404"]);
        assert!(
            report.sparklines.is_empty(),
            "mixed-group top-level sparklines must be empty; each group carries its own"
        );
        assert!(!report.groups[0].sparklines.is_empty());
        assert!(!report.groups[1].sparklines.is_empty());

        // Each run compares against the previous run in the SAME group.
        assert_eq!(report.runs[0].compared_against_job_id, None);
        assert_eq!(report.runs[1].compared_against_job_id, None);
        assert_eq!(
            report.runs[2].compared_against_job_id.as_deref(),
            Some("401")
        );
        assert_eq!(report.runs[2].config_changes_vs_prev, vec!["TP_SIZE=1→2"]);
        assert_eq!(
            report.runs[3].compared_against_job_id.as_deref(),
            Some("402")
        );
        assert_eq!(report.runs[3].config_changes_vs_prev, vec!["TP_SIZE=1→2"]);

        // All-empty GIT column is omitted from non_empty_columns metadata.
        assert!(
            !report.non_empty_columns.contains(&"git".to_string()),
            "empty git column must be omitted: {:?}",
            report.non_empty_columns
        );
        assert!(report.non_empty_columns.contains(&"wall".to_string()));
        assert!(report.non_empty_columns.contains(&"energy".to_string()));
    }

    #[test]
    fn parse_since_cutoff_handles_durations_iso_dates_rfc3339_and_rejects_invalid() {
        let now = 1_765_000_000_u64;
        assert_eq!(parse_since_cutoff("30s", now).expect("30s"), now - 30);
        assert_eq!(parse_since_cutoff("15m", now).expect("15m"), now - 15 * 60);
        assert_eq!(
            parse_since_cutoff("24H", now).expect("24H"),
            now - 24 * 3600
        );
        assert_eq!(
            parse_since_cutoff("30d", now).expect("30d"),
            now - 30 * 86_400
        );
        assert_eq!(
            parse_since_cutoff("2W", now).expect("2W"),
            now - 14 * 86_400
        );
        assert_eq!(
            parse_since_cutoff("2026-12-01", now).expect("iso date"),
            parse_rfc3339_utc_unix("2026-12-01T00:00:00Z").expect("utc midnight")
        );
        assert_eq!(
            parse_since_cutoff("2026-12-01T06:30:00Z", now).expect("rfc3339"),
            parse_rfc3339_utc_unix("2026-12-01T06:30:00Z").expect("utc ts")
        );
        assert_eq!(
            parse_since_cutoff("2026-12-01t06:30:00z", now).expect("lowercase rfc3339"),
            parse_rfc3339_utc_unix("2026-12-01T06:30:00Z").expect("utc ts")
        );

        for invalid in [
            "",
            "   ",
            "0d",
            "0s",
            "-5d",
            "30",
            "1.5d",
            "2y",
            "d",
            "999999999999999999999999d",
            "18446744073709551615d",
            "2026-02-30",
            "2026-13-01",
            "1969-12-31",
            "2026-12-01T10:00:00+02:00",
        ] {
            assert!(
                parse_since_cutoff(invalid, now).is_err(),
                "expected invalid --since '{invalid}' to error"
            );
        }
    }

    #[test]
    fn since_filter_excludes_older_runs_before_limit() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let r1 = write_trend_run(tmp.path(), "501", 1_700_000_000, 60.0, 1, 500.0, "aaa1111");
        let r2 = write_trend_run(tmp.path(), "502", 1_700_100_000, 70.0, 1, 600.0, "bbb2222");
        let r3 = write_trend_run(tmp.path(), "503", 1_700_200_000, 80.0, 1, 700.0, "ccc3333");

        let report = build_job_trends_report_with_period(
            &[r1, r2, r3],
            &JobTrendsOptions {
                limit: 1,
                ..JobTrendsOptions::default()
            },
            &JobTrendsPeriodOptions {
                since_unix: Some(1_700_100_000),
                since_label: Some("2d".to_string()),
                include_totals: true,
            },
        );
        // Two runs match `--since`, and `--limit 1` keeps only the newest one.
        assert_eq!(report.total_runs_found, 2);
        assert_eq!(report.runs.len(), 1);
        assert_eq!(report.runs[0].job_id, "503");
        let totals = report.totals.expect("totals enabled");
        assert_eq!(totals.since.as_deref(), Some("2d"));
        assert_eq!(totals.runs, 1);
        assert_eq!(totals.completed_runs, 1);
        assert_eq!(totals.failed_runs, 0);
        assert_eq!(totals.scope_note, TRENDS_TOTALS_SCOPE_NOTE);
    }

    #[test]
    fn totals_aggregates_gpu_hours_energy_coverage_failures_and_zero_gpu_runs() {
        let tmp = tempfile::tempdir().expect("tempdir");
        // Run 1: completed GPU run (1 GPU, 60s wall, 80% util, complete energy).
        let r1 = write_trend_run(tmp.path(), "601", 1_700_001_000, 80.0, 1, 500.0, "aaa1111");

        // Run 2: failed GPU run (1 GPU, 60s wall, 0% util -> fully idle, gapped -> lower bound).
        let r2 = write_trend_run(tmp.path(), "602", 1_700_002_000, 0.0, 1, 100.0, "bbb2222");
        fs::write(
            tmp.path().join(".hpc-compose/602/state.json"),
            serde_json::json!({
                "job_status": "failed",
                "lifecycle": "terminal",
                "job_started_at": 1_700_002_005_u64,
                "job_finished_at": 1_700_002_065_u64,
                "job_exit_code": 1,
                "services": []
            })
            .to_string(),
        )
        .expect("rewrite failed state");
        let gpu2_path = tmp.path().join(".hpc-compose/602/metrics/gpu.jsonl");
        let gpu2_lines: Vec<String> = fs::read_to_string(&gpu2_path)
            .expect("read gpu2")
            .lines()
            .enumerate()
            .filter(|(idx, _)| *idx <= 2 || *idx >= 10)
            .map(|(_, line)| line.to_string())
            .collect();
        fs::write(&gpu2_path, format!("{}\n", gpu2_lines.join("\n"))).expect("rewrite gpu2");

        // Run 3: CPU-only (zero-GPU) completed run with 120s wall time and no GPU metrics.
        let r3_dir = tmp.path().join(".hpc-compose/603");
        fs::create_dir_all(&r3_dir).expect("r3 dir");
        fs::write(
            r3_dir.join("state.json"),
            serde_json::json!({
                "job_status": "completed",
                "lifecycle": "terminal",
                "job_started_at": 1_700_003_000_u64,
                "job_finished_at": 1_700_003_120_u64,
                "job_exit_code": 0,
                "services": []
            })
            .to_string(),
        )
        .expect("r3 state");
        let mut r3 = r1.clone();
        r3.job_id = "603".to_string();
        r3.submitted_at = 1_700_003_000;
        r3.config_snapshot_yaml = Some("services:\n  cpu_prep:\n    image: alpine\n".to_string());

        let report = build_job_trends_report_with_period(
            &[r1, r2, r3.clone()],
            &JobTrendsOptions::default(),
            &JobTrendsPeriodOptions {
                since_unix: None,
                since_label: Some("30d".to_string()),
                include_totals: true,
            },
        );
        let totals = report.totals.expect("totals");
        assert_eq!(totals.runs, 3);
        assert_eq!(totals.completed_runs, 2);
        assert_eq!(totals.failed_runs, 1);
        assert_eq!(totals.wall_seconds_total, 240);
        // 2 GPU runs * 1 GPU * 60s = 120 GPU-s = 0.0333 GPU-h.
        let alloc = totals.allocated_gpu_hours.expect("allocated_gpu_hours");
        assert!((alloc - (120.0 / 3600.0)).abs() < 1e-3, "alloc={alloc}");
        // Run 1 is active (60s -> 0.0167 GPU-h); Run 2 is idle during sampled intervals.
        let used = totals.used_gpu_hours.expect("used_gpu_hours");
        assert!(used > 0.0 && used <= alloc, "used={used} alloc={alloc}");
        assert_eq!(totals.gpu_usage_measured_runs, 2);
        // Energy measured for 2 of 3 runs (and run 2 is a lower bound).
        assert_eq!(totals.energy_measured_runs, 2);
        assert!(totals.gpu_energy_wh.is_some_and(|wh| wh > 0.0));
        assert!(totals.gpu_energy_is_lower_bound);
        assert_eq!(totals.scope_note, TRENDS_TOTALS_SCOPE_NOTE);

        // Zero-GPU-only period leaves GPU hours & energy as None.
        let cpu_only = build_job_trends_report_with_period(
            &[r3.clone()],
            &JobTrendsOptions::default(),
            &JobTrendsPeriodOptions {
                since_unix: None,
                since_label: None,
                include_totals: true,
            },
        );
        let cpu_totals = cpu_only.totals.expect("cpu totals");
        assert_eq!(cpu_totals.runs, 1);
        assert_eq!(cpu_totals.completed_runs, 1);
        assert_eq!(cpu_totals.allocated_gpu_hours, None);
        assert_eq!(cpu_totals.used_gpu_hours, None);
        assert_eq!(cpu_totals.gpu_usage_measured_runs, 0);
        assert_eq!(cpu_totals.gpu_energy_wh, None);
        assert!(!cpu_totals.gpu_energy_is_lower_bound);
        assert_eq!(cpu_totals.energy_measured_runs, 0);
        assert_eq!(cpu_totals.wall_seconds_total, 120);

        // Default report omits `totals` completely from JSON for schema backward compatibility.
        let default_report = build_job_trends_report(&[r3], &JobTrendsOptions::default());
        assert!(default_report.totals.is_none());
        let json = serde_json::to_string(&default_report).expect("serialize default report");
        assert!(!json.contains("\"totals\""), "{json}");
    }

    #[test]
    fn totals_uses_snapshot_gpu_count_without_telemetry_and_excludes_partial_node_scope_energy() {
        let tmp = tempfile::tempdir().expect("tempdir");
        // Run 1: complete GPU telemetry (1 GPU, 60s).
        let r1 = write_trend_run(tmp.path(), "701", 1_700_001_000, 75.0, 1, 400.0, "aaa1111");

        // Run 2: no telemetry files, but config snapshot declares 2 nodes x gpu:a100:2 = 4 GPUs and 180s wall.
        let r2_dir = tmp.path().join(".hpc-compose/702");
        fs::create_dir_all(&r2_dir).expect("r2 dir");
        fs::write(
            r2_dir.join("state.json"),
            serde_json::json!({
                "job_status": "completed",
                "lifecycle": "terminal",
                "job_started_at": 1_700_002_000_u64,
                "job_finished_at": 1_700_002_180_u64,
                "job_exit_code": 0,
                "services": []
            })
            .to_string(),
        )
        .expect("r2 state");
        let mut r2 = r1.clone();
        r2.job_id = "702".to_string();
        r2.submitted_at = 1_700_002_000;
        r2.config_snapshot_yaml = Some(
            "slurm:\n  nodes: 2\n  gres: gpu:a100:2\nservices:\n  train:\n    image: pytorch\n"
                .to_string(),
        );

        // Run 3: partial_node_scope GPU telemetry (batch_node on 2 expected nodes) must NOT count in energy sum.
        let r3 = write_trend_run(tmp.path(), "703", 1_700_003_000, 90.0, 1, 500.0, "ccc3333");
        let r3_metrics = tmp.path().join(".hpc-compose/703/metrics");
        fs::write(
            r3_metrics.join("meta.json"),
            serde_json::json!({
                "interval_seconds": 5,
                "collectors": [{
                    "name": "gpu",
                    "enabled": true,
                    "available": true,
                    "coverage": {
                        "scope": "batch_node",
                        "expected_nodes": 2,
                        "observed_nodes": 1,
                        "degraded": true,
                        "degraded_ticks": 12
                    }
                }]
            })
            .to_string(),
        )
        .expect("r3 meta");
        fs::write(
            r3_metrics.join("coverage.jsonl"),
            "{\"ts\":1700003005,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true}\n",
        )
        .expect("r3 cov");

        let report = build_job_trends_report_with_period(
            &[r1, r2, r3],
            &JobTrendsOptions::default(),
            &JobTrendsPeriodOptions {
                since_unix: None,
                since_label: None,
                include_totals: true,
            },
        );
        let totals = report.totals.expect("totals");
        assert_eq!(totals.runs, 3);
        // Only run 1 contributes allocation-wide measured energy; run 2 has no telemetry and run 3 is partial_node_scope.
        assert_eq!(totals.energy_measured_runs, 1);
        assert!(totals.gpu_energy_is_lower_bound);
        assert_eq!(totals.gpu_usage_measured_runs, 1);
        // Allocated GPU-hours includes run 1 (1 GPU * 60s) + run 2 (4 GPUs * 180s = 720 GPU-s) = 780 GPU-s = 0.2167 GPU-h.
        let alloc = totals.allocated_gpu_hours.expect("alloc");
        assert!((alloc - (780.0 / 3600.0)).abs() < 1e-3, "alloc={alloc}");
        assert_eq!(parse_gres_gpu_count("gpu:h100:4(S:0-3),tmp:50G"), Some(4));
        assert_eq!(parse_gres_gpu_count("gpu"), Some(1));
        assert_eq!(parse_gres_gpu_count("shard:2"), None);
    }

    #[test]
    fn totals_lower_bound_run_does_not_credit_outage_hours_as_active_gpu_hours() {
        let tmp = tempfile::tempdir().expect("tempdir");
        // Single 1-GPU run, 60s wall, 0% util everywhere observed, with a big interior outage gap
        // (only ~20s observed, all 20s idle -> LowerBound). Active used_gpu_hours MUST be 0.0,
        // NOT (60 - 20) / 3600!
        let r = write_trend_run(tmp.path(), "751", 1_700_005_000, 0.0, 1, 100.0, "ddd4444");
        let gpu_path = tmp.path().join(".hpc-compose/751/metrics/gpu.jsonl");
        let lines: Vec<String> = fs::read_to_string(&gpu_path)
            .expect("read gpu")
            .lines()
            .enumerate()
            .filter(|(idx, _)| *idx <= 2 || *idx >= 10)
            .map(|(_, line)| line.to_string())
            .collect();
        fs::write(&gpu_path, format!("{}\n", lines.join("\n"))).expect("rewrite gpu");

        let report = build_job_trends_report_with_period(
            &[r],
            &JobTrendsOptions::default(),
            &JobTrendsPeriodOptions {
                since_unix: None,
                since_label: None,
                include_totals: true,
            },
        );
        let totals = report.totals.expect("totals");
        assert_eq!(totals.gpu_usage_measured_runs, 1);
        assert!(totals.used_gpu_hours_is_lower_bound);
        assert_eq!(
            totals.used_gpu_hours,
            Some(0.0),
            "unobserved outage time in a LowerBound idle run must not count as active used_gpu_hours"
        );
    }

    #[test]
    fn count_observed_gpus_keeps_physical_count_for_non_numeric_mig_slices_and_local_state_ignores_recovered_failure()
     {
        let rows: Vec<GpuDeviceSampleRow> = vec![
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"GPU-parent","device_kind":"physical","utilization_gpu":"80"}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"MIG-0","parent_uuid":"GPU-parent","device_kind":"mig","utilization_gpu":"[N/A]"}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"MIG-1","parent_uuid":"GPU-parent","device_kind":"mig","utilization_gpu":"[N/A]"}"#,
            )
            .unwrap(),
        ];
        assert_eq!(
            count_observed_gpus(&rows),
            Some(1),
            "non-numeric MIG slices must not multiply physical GPU count"
        );

        let recovered: super::super::runtime_state::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "job_status": "COMPLETED",
                "lifecycle": "terminal",
                "job_exit_code": 0,
                "services": [{
                    "service_name": "worker",
                    "last_exit_code": 0,
                    "first_failure_at": 100
                }]
            }))
            .expect("state");
        assert_eq!(
            derive_local_run_state(Some(&recovered)),
            ("COMPLETED".to_string(), false)
        );
    }

    #[test]
    fn requested_gpus_from_snapshot_and_parse_gres_gpu_count_cover_all_spec_forms() {
        // parse_gres_gpu_count: bare gpu, model only, count, model+count, socket suffix, multi-entry, non-gpu, invalid
        assert_eq!(parse_gres_gpu_count("gpu"), Some(1));
        assert_eq!(parse_gres_gpu_count("gpu:a100"), Some(1));
        assert_eq!(parse_gres_gpu_count("gpu:4"), Some(4));
        assert_eq!(
            parse_gres_gpu_count("gpu:h100:2(S:0-1),gpu:a100:3"),
            Some(5)
        );
        assert_eq!(parse_gres_gpu_count("cpu:8,tmp:100G"), None);
        assert_eq!(parse_gres_gpu_count("gpu:a100:notanumber"), None);
        assert_eq!(parse_gres_gpu_count("GPU:2"), Some(2));

        // 1. slurm.gpus takes precedence directly
        let snap_gpus = TypedConfigSnapshot::from_yaml_str(
            "slurm:\n  nodes: 2\n  gpus: 6\nservices:\n  app:\n    image: alpine:3.21\n",
        )
        .unwrap();
        assert_eq!(requested_gpus_from_snapshot(&snap_gpus, 1), Some(6));

        // 2. slurm.gpus_per_node * nodes
        let snap_per_node = TypedConfigSnapshot::from_yaml_str(
            "slurm:\n  nodes: 3\n  gpus_per_node: 4\nservices:\n  app:\n    image: alpine:3.21\n",
        )
        .unwrap();
        assert_eq!(requested_gpus_from_snapshot(&snap_per_node, 1), Some(12));

        // 3. slurm.gres * expected_nodes when slurm.nodes omitted
        let snap_gres = TypedConfigSnapshot::from_yaml_str(
            "slurm:\n  gres: gpu:a100:2\nservices:\n  app:\n    image: alpine:3.21\n",
        )
        .unwrap();
        assert_eq!(requested_gpus_from_snapshot(&snap_gres, 2), Some(4));

        // 4. slurm.gpus_per_task with ntasks vs ntasks_per_node * nodes vs default 1
        let snap_per_task_ntasks = TypedConfigSnapshot::from_yaml_str(
            "slurm:\n  ntasks: 4\n  gpus_per_task: 2\nservices:\n  app:\n    image: alpine:3.21\n",
        )
        .unwrap();
        assert_eq!(
            requested_gpus_from_snapshot(&snap_per_task_ntasks, 1),
            Some(8)
        );

        let snap_per_task_per_node = TypedConfigSnapshot::from_yaml_str(
            "slurm:\n  nodes: 2\n  ntasks_per_node: 3\n  gpus_per_task: 1\nservices:\n  app:\n    image: alpine:3.21\n",
        )
        .unwrap();
        assert_eq!(
            requested_gpus_from_snapshot(&snap_per_task_per_node, 1),
            Some(6)
        );

        let snap_per_task_default = TypedConfigSnapshot::from_yaml_str(
            "slurm:\n  gpus_per_task: 2\nservices:\n  app:\n    image: alpine:3.21\n",
        )
        .unwrap();
        assert_eq!(
            requested_gpus_from_snapshot(&snap_per_task_default, 1),
            Some(2)
        );

        // 5. Service-level gpus, gpus_per_node, and gres summed across services
        let snap_services = TypedConfigSnapshot::from_yaml_str(
            "services:\n  a:\n    image: alpine:3.21\n    slurm:\n      gpus: 1\n  b:\n    image: alpine:3.21\n    slurm:\n      nodes: 2\n      gpus_per_node: 2\n  c:\n    image: alpine:3.21\n    slurm:\n      nodes: 2\n      gres: gpu:h100:1\n  d:\n    image: alpine:3.21\n",
        )
        .unwrap();
        assert_eq!(requested_gpus_from_snapshot(&snap_services, 1), Some(7));

        // 6. No GPUs anywhere -> None
        let snap_none =
            TypedConfigSnapshot::from_yaml_str("services:\n  app:\n    image: alpine:3.21\n")
                .unwrap();
        assert_eq!(requested_gpus_from_snapshot(&snap_none, 1), None);
    }

    #[test]
    fn derive_local_run_state_covers_missing_explicit_terminal_running_and_service_failures() {
        assert_eq!(derive_local_run_state(None), ("UNKNOWN".to_string(), false));

        // Explicit terminal failure status
        let timeout: super::super::runtime_state::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "job_status": "timeout",
                "services": []
            }))
            .unwrap();
        assert_eq!(
            derive_local_run_state(Some(&timeout)),
            ("TIMEOUT".to_string(), true)
        );

        // No job_status, job_finished_at + non-zero job_exit_code -> FAILED
        let failed_exit: super::super::runtime_state::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "job_finished_at": 200,
                "job_exit_code": 137,
                "services": []
            }))
            .unwrap();
        assert_eq!(
            derive_local_run_state(Some(&failed_exit)),
            ("FAILED".to_string(), true)
        );

        // No job_status, job_finished_at + exit 0 -> COMPLETED
        let completed_exit: super::super::runtime_state::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "job_finished_at": 200,
                "job_exit_code": 0,
                "services": []
            }))
            .unwrap();
        assert_eq!(
            derive_local_run_state(Some(&completed_exit)),
            ("COMPLETED".to_string(), false)
        );

        // Non-terminal with backoff service -> RUNNING, not failed
        let running_backoff: super::super::runtime_state::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "services": [{
                    "service_name": "worker",
                    "last_exit_code": 1,
                    "backoff_until_unix": 999
                }]
            }))
            .unwrap();
        assert_eq!(
            derive_local_run_state(Some(&running_backoff)),
            ("RUNNING".to_string(), false)
        );

        // Failed assertion forces failed = true even when job_exit_code is 0
        let failed_assertion: super::super::runtime_state::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "job_finished_at": 200,
                "job_exit_code": 0,
                "services": [{
                    "service_name": "worker",
                    "assertions": { "status": "failed" }
                }]
            }))
            .unwrap();
        assert_eq!(
            derive_local_run_state(Some(&failed_assertion)),
            ("FAILED".to_string(), true)
        );

        // Service with first_failure_at and no exit code 0 -> failed
        let first_fail: super::super::runtime_state::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "job_finished_at": 200,
                "services": [{
                    "service_name": "worker",
                    "first_failure_at": 150
                }]
            }))
            .unwrap();
        assert_eq!(
            derive_local_run_state(Some(&first_fail)),
            ("FAILED".to_string(), true)
        );

        // Service stopped intentionally (stop_reason) is not a failure
        let stopped: super::super::runtime_state::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "job_finished_at": 200,
                "services": [{
                    "service_name": "sidecar",
                    "stop_reason": "completed_trigger",
                    "last_exit_code": 143
                }]
            }))
            .unwrap();
        assert_eq!(
            derive_local_run_state(Some(&stopped)),
            ("COMPLETED".to_string(), false)
        );
    }

    #[test]
    fn count_observed_gpus_index_fallback_and_derive_run_gpu_count_host_facts_fallback() {
        assert_eq!(count_observed_gpus(&[]), None);

        // Rows without UUID fall back to device index; MIG with utilization replaces physical parent
        let rows: Vec<GpuDeviceSampleRow> = vec![
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","utilization_gpu":"20"}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"  ","index":"1","utilization_gpu":"30"}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n1","uuid":"GPU-P","device_kind":"physical","utilization_gpu":"50"}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n1","uuid":"MIG-A","parent_uuid":"GPU-P","device_kind":"mig","utilization_gpu":"40"}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n1","uuid":"MIG-B","parent_uuid":"GPU-P","device_kind":"mig","utilization_gpu":"60"}"#,
            )
            .unwrap(),
        ];
        // n0: index 0 + index 1 (2), n1: MIG-A + MIG-B replacing GPU-P (2) => 4
        assert_eq!(count_observed_gpus(&rows), Some(4));

        // derive_run_gpu_count falls back to host_facts when no observed GPUs and no snapshot GPUs
        let tmp = tempfile::tempdir().expect("tmpdir");
        let job_id = "6101";
        let job_dir = tmp.path().join(".hpc-compose").join(job_id);
        fs::create_dir_all(&job_dir).expect("job dir");
        fs::write(
            job_dir.join(crate::tracked_paths::HOST_FACTS_FILE_NAME),
            serde_json::json!({
                "node_count": 2,
                "gpus": [
                    {"name": "NVIDIA A100"},
                    {"name": "NVIDIA A100"}
                ]
            })
            .to_string(),
        )
        .expect("write host_facts");
        let record = SubmissionRecord {
            schema_version: super::super::model::SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.to_string(),
            submitted_at: 1_700_000_000,
            compose_file: tmp.path().join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: tmp.path().to_path_buf(),
            script_path: tmp.path().join("job.sbatch"),
            cache_dir: tmp.path().join("cache"),
            runtime_root: None,
            batch_log: tmp.path().join("batch.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        let measured = MeasuredRun::load(&record, false, None, false, None);
        assert_eq!(derive_run_gpu_count(&record, &measured, true), Some(4));
    }

    #[test]
    fn config_deltas_truncate_format_pair_flatten_yaml_sparkline_and_app_metric_columns() {
        // truncate_inline
        assert_eq!(truncate_inline("short", 10), "short");
        assert_eq!(truncate_inline("abcdefghij", 5), "abcd…");

        // format_changed_pair: short, long with >=6 common prefix, long without common prefix
        assert_eq!(format_changed_pair("2", "4", 10), "2→4");
        assert_eq!(
            format_changed_pair("ghcr.io/org/image:v1.0.0", "ghcr.io/org/image:v2.0.0", 14),
            "…1.0.0→…2.0.0"
        );
        assert_eq!(
            format_changed_pair("aaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbb", 6),
            "aaaaa…→bbbbb…"
        );

        // summarize_config_deltas: redacted fingerprints (+, -, changed) and non-redacted (+, -, changed, truncation)
        let prev = BTreeMap::from([
            ("slurm.nodes".to_string(), "1".to_string()),
            ("slurm.time".to_string(), "01:00:00".to_string()),
            ("slurm.same".to_string(), "keep".to_string()),
            (
                "redacted_fingerprints.services.app.command".to_string(),
                "<redacted:11111111>".to_string(),
            ),
            (
                "redacted_fingerprints.services.app.volumes".to_string(),
                "<redacted:22222222>".to_string(),
            ),
            ("a.k1".to_string(), "1".to_string()),
            ("a.k2".to_string(), "1".to_string()),
            ("a.k3".to_string(), "1".to_string()),
            ("a.k4".to_string(), "1".to_string()),
        ]);
        let curr = BTreeMap::from([
            ("slurm.nodes".to_string(), "2".to_string()),
            ("slurm.same".to_string(), "keep".to_string()),
            ("slurm.qos".to_string(), "high".to_string()),
            (
                "redacted_fingerprints.services.app.command".to_string(),
                "<redacted:33333333>".to_string(),
            ),
            (
                "redacted_fingerprints.custom_key".to_string(),
                "<redacted:44444444>".to_string(),
            ),
            ("a.k1".to_string(), "2".to_string()),
            ("a.k2".to_string(), "2".to_string()),
            ("a.k3".to_string(), "2".to_string()),
            ("a.k4".to_string(), "2".to_string()),
        ]);
        let (diffs, total) = summarize_config_deltas(&prev, &curr);
        assert_eq!(total, 10);
        assert_eq!(diffs.len(), MAX_CONFIG_DELTAS_PER_RUN);

        // Check individual redacted delta formats without truncation
        let (redacted_diffs, r_total) = summarize_config_deltas(
            &BTreeMap::from([
                (
                    "redacted_fingerprints.services.app.command".to_string(),
                    "<redacted:11111111>".to_string(),
                ),
                (
                    "redacted_fingerprints.services.app.volumes".to_string(),
                    "<redacted:22222222>".to_string(),
                ),
            ]),
            &BTreeMap::from([
                (
                    "redacted_fingerprints.services.app.command".to_string(),
                    "<redacted:33333333>".to_string(),
                ),
                (
                    "redacted_fingerprints.top".to_string(),
                    "<redacted:44444444>".to_string(),
                ),
            ]),
        );
        assert_eq!(r_total, 3);
        assert!(redacted_diffs.contains(&"app.command (redacted changed)".to_string()));
        assert!(redacted_diffs.contains(&"-app.volumes (redacted)".to_string()));
        assert!(redacted_diffs.contains(&"+top (redacted)".to_string()));

        // select_app_metric_columns: explicit (trim/dedup/skip empty) and auto-ranked
        let counts = BTreeMap::from([
            ("z_metric".to_string(), 5),
            ("a_metric".to_string(), 5),
            ("b_metric".to_string(), 3),
            ("c_metric".to_string(), 2),
            ("d_metric".to_string(), 1),
        ]);
        assert_eq!(
            select_app_metric_columns(
                &["  loss ".into(), "".into(), "loss".into(), "acc".into()],
                &counts
            ),
            vec!["loss".to_string(), "acc".to_string()]
        );
        assert_eq!(
            select_app_metric_columns(&[], &counts),
            vec![
                "a_metric".to_string(),
                "z_metric".to_string(),
                "b_metric".to_string(),
                "c_metric".to_string(),
            ]
        );

        // render_sparkline_glyphs: all-None, constant span, mixed None/NaN
        assert_eq!(
            render_sparkline_glyphs(&[None, None, None], None, None),
            ("···".to_string(), "???".to_string())
        );
        let (const_u, const_a) = render_sparkline_glyphs(
            &[Some(5.0), None, Some(f64::NAN), Some(5.0)],
            Some(5.0),
            Some(5.0),
        );
        assert_eq!(const_u, "▄··▄");
        assert_eq!(const_a, "=??=");

        // flatten_yaml_value: top-level sequence/scalar ignored, sequence joined, redacted_fingerprints token kept, invalid token skipped
        let mut out = BTreeMap::new();
        let mut path = Vec::new();
        let top_seq: serde_norway::Value = serde_norway::from_str("- a\n- b\n").unwrap();
        flatten_yaml_value(&top_seq, &mut path, &mut out);
        assert!(out.is_empty());

        let top_scalar = serde_norway::Value::String("hello".into());
        flatten_yaml_value(&top_scalar, &mut path, &mut out);
        assert!(out.is_empty());

        let doc: serde_norway::Value = serde_norway::from_str(
            "slurm:\n  nodes: 2\n  requeue: true\n  note: null\n  metrics:\n    collectors: [gpu, cpu]\nredacted_fingerprints:\n  services:\n    app:\n      command: '<redacted:deadbeef>'\n      bad: '<redacted:ZZZZ>'\n",
        )
        .unwrap();
        flatten_yaml_value(&doc, &mut path, &mut out);
        assert_eq!(out.get("slurm.nodes").map(String::as_str), Some("2"));
        assert_eq!(out.get("slurm.requeue").map(String::as_str), Some("true"));
        assert_eq!(
            out.get("slurm.metrics.collectors").map(String::as_str),
            Some("[gpu, cpu]")
        );
        assert_eq!(
            out.get("redacted_fingerprints.services.app.command")
                .map(String::as_str),
            Some("<redacted:deadbeef>")
        );
        assert!(!out.contains_key("redacted_fingerprints.services.app.bad"));
    }

    #[test]
    fn compute_job_trends_totals_and_report_publish_redacted_and_explicit_metrics() {
        // Direct unit coverage of compute_job_trends_totals across Complete, LowerBound, PartialNodeScope
        let make_entry = |id: &str,
                          state: &str,
                          failed: bool,
                          wall: Option<u64>,
                          idle: Option<f64>,
                          wh: Option<f64>,
                          e_ev: Option<AllocationEvidence>| {
            JobTrendEntry {
                job_id: id.to_string(),
                submitted_at: 100,
                kind: SubmissionKind::Main,
                spec_group: Some("g".into()),
                compared_against_job_id: None,
                state: state.to_string(),
                failed,
                git_sha: None,
                git_dirty: None,
                wall_seconds: wall,
                gpu_util_mean_pct: None,
                peak_gpu_memory_mib: None,
                cpu_util_mean_pct: None,
                idle_gpu_seconds: idle,
                gpu_energy_wh: wh,
                gpu_energy_evidence: e_ev,
                telemetry_uptime_pct: None,
                gpu_util_p95_pct: None,
                config_changes_vs_prev: Vec::new(),
                config_change_count: 0,
                script_changed_vs_prev: false,
                app_metrics: BTreeMap::new(),
            }
        };
        let entries = vec![
            make_entry(
                "1",
                "COMPLETED",
                false,
                Some(3600),
                Some(600.0),
                Some(100.0),
                Some(AllocationEvidence::Complete),
            ),
            make_entry(
                "2",
                "FAILED",
                true,
                Some(3600),
                Some(100.0),
                Some(50.0),
                Some(AllocationEvidence::LowerBound),
            ),
            make_entry(
                "3",
                "RUNNING",
                false,
                Some(1800),
                Some(50.0),
                Some(999.0),
                Some(AllocationEvidence::PartialNodeScope),
            ),
        ];
        let inputs = vec![
            RunTotalsInput {
                gpu_count: Some(2),
                idle_gpu_evidence: AllocationEvidence::Complete,
                observed_gpu_device_seconds: None,
            },
            RunTotalsInput {
                gpu_count: Some(1),
                idle_gpu_evidence: AllocationEvidence::LowerBound,
                observed_gpu_device_seconds: Some(1800.0),
            },
            RunTotalsInput {
                gpu_count: Some(2),
                idle_gpu_evidence: AllocationEvidence::PartialNodeScope,
                observed_gpu_device_seconds: None,
            },
        ];
        let totals = compute_job_trends_totals(&entries, &inputs, Some("7d".into()));
        assert_eq!(totals.runs, 3);
        assert_eq!(totals.completed_runs, 1);
        assert_eq!(totals.failed_runs, 1);
        assert_eq!(totals.wall_seconds_total, 9000);
        assert_eq!(totals.allocated_gpu_hours, Some(4.0));
        assert_eq!(totals.gpu_usage_measured_runs, 2);
        assert!(totals.used_gpu_hours_is_lower_bound);
        assert_eq!(totals.energy_measured_runs, 2);
        assert_eq!(totals.gpu_energy_wh, Some(150.0));
        assert!(totals.gpu_energy_is_lower_bound);

        // build_job_trends_report_with_period with publish_redacted script change & explicit app_metrics
        let tmp = tempfile::tempdir().expect("tmpdir");
        let mut r1 = write_trend_run(tmp.path(), "701", 1_700_000_000, 80.0, 2, 100.0, "aaaa111");
        let mut r2 = write_trend_run(tmp.path(), "702", 1_700_000_100, 82.0, 2, 120.0, "aaaa111");
        let redacted_yaml = "name: red-exp\nslurm:\n  cache_dir: <redacted-cache-dir>\nservices:\n  app:\n    image: pytorch:2.5\n";
        r1.config_snapshot_yaml = Some(redacted_yaml.to_string());
        r2.config_snapshot_yaml = Some(redacted_yaml.to_string());
        r1.script_sha256 = Some("1111".into());
        r2.script_sha256 = Some("2222".into());

        // Write a second app metric so explicit `metrics` selection is exercised
        let app_metrics_path = tmp
            .path()
            .join(".hpc-compose/702")
            .join(crate::tracked_paths::APP_METRICS_FILE_NAME);
        fs::write(
            &app_metrics_path,
            "{\"ts\":1700000130,\"metric\":\"tok_s\",\"value\":120.0,\"unit\":\"tok/s\",\"direction\":\"higher_is_better\"}\n{\"ts\":1700000130,\"metric\":\"loss\",\"value\":0.42,\"direction\":\"lower_is_better\"}\n",
        )
        .expect("app_metrics");

        let report = build_job_trends_report_with_period(
            &[r1, r2],
            &JobTrendsOptions {
                limit: 10,
                metrics: vec!["loss".into()],
                include_all_kinds: false,
                archive_boundary: None,
            },
            &JobTrendsPeriodOptions {
                since_unix: Some(1_699_999_000),
                since_label: Some("1d".into()),
                include_totals: true,
            },
        );
        assert_eq!(report.runs.len(), 2);
        assert_eq!(report.selected_app_metrics, vec!["loss".to_string()]);
        assert_eq!(
            report.runs[1].config_changes_vs_prev,
            vec!["script changed (redacted inputs)".to_string()]
        );
        assert!(report.runs[1].app_metrics.contains_key("loss"));
        assert!(!report.runs[1].app_metrics.contains_key("tok_s"));
    }

    #[test]
    fn parse_since_cutoff_covers_extra_edge_cases() {
        let now = 1_700_000_000;
        assert!(parse_since_cutoff("   ", now).is_err());
        assert!(parse_since_cutoff("2026-99-99", now).is_err());
        assert!(parse_since_cutoff("2026-04-10T10:00:00", now).is_err());
        assert!(parse_since_cutoff("2026-99-99T00:00:00Z", now).is_err());
        assert_eq!(
            parse_since_cutoff("2026-04-10t10:00:00z", now).unwrap(),
            parse_since_cutoff("2026-04-10T10:00:00Z", now).unwrap()
        );
        assert_eq!(parse_since_cutoff("10s", now).unwrap(), now - 10);
        assert_eq!(parse_since_cutoff("2m", now).unwrap(), now - 120);
        assert_eq!(parse_since_cutoff("3h", now).unwrap(), now - 10_800);
        assert_eq!(parse_since_cutoff("1w", now).unwrap(), now - 604_800);
        assert!(parse_since_cutoff("0d", now).is_err());
        assert!(parse_since_cutoff("5x", now).is_err());
        assert!(parse_since_cutoff("abch", now).is_err());
        assert!(parse_since_cutoff("99999999999999999999w", now).is_err());
    }
}
