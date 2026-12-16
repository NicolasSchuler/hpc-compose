//! Zero-cloud local experiment trend ledger (`hpc-compose jobs trends`).
//!
//! Reads tracked submissions (from `.hpc-compose/` or `--archive-root`),
//! computes deterministic telemetry rollups, extracts numeric application
//! metrics (`$HPC_COMPOSE_APP_METRICS_FILE` / `x-slurm.extract`), diffs
//! redacted effective-config snapshots against the previous run, and emits
//! sparkline trend summaries with honest gap placeholders (`·`) and `≥`
//! lower-bound energy indicators. Never contacts Slurm or SSH.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::app_metrics::load_app_metrics_for_record;
use super::measurement::MeasuredRun;
use super::model::{SubmissionKind, SubmissionRecord};
use super::telemetry_summary::{
    AllocationEvidence, allocation_totals_evidence, format_uptime_pct_floor,
};

const UNICODE_SPARK_BLOCKS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
const ASCII_SPARK_BLOCKS: [char; 8] = ['.', '_', '-', '=', '+', '*', '#', '%'];
const MAX_AUTO_APP_METRICS: usize = 4;
const MAX_CONFIG_DELTAS_PER_RUN: usize = 3;

/// Upper bound on runs accepted by `hpc-compose jobs trends --limit`.
pub const MAX_TREND_RUNS: usize = 200;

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

/// One chronological run entry inside [`JobTrendsReport`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct JobTrendEntry {
    /// Tracked job identifier.
    pub job_id: String,
    /// Original submission Unix timestamp (seconds).
    pub submitted_at: u64,
    /// Submission kind (`main`, `run`, `notebook`).
    pub kind: SubmissionKind,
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
    /// `true` when sourced from application-reported metrics (`app_metrics.jsonl` / `x-slurm.extract`).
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
    /// Sparkline summaries across `runs` (oldest → newest).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sparklines: Vec<JobTrendSparkline>,
}

/// Builds a deterministic, strictly local experiment trend report over `records`.
#[must_use]
pub fn build_job_trends_report(
    records: &[SubmissionRecord],
    options: &JobTrendsOptions,
) -> JobTrendsReport {
    let has_main = records.iter().any(|r| r.kind == SubmissionKind::Main);
    let mut filtered: Vec<&SubmissionRecord> = records
        .iter()
        .filter(|r| options.include_all_kinds || !has_main || r.kind == SubmissionKind::Main)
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
    let mut raw_app_maps: Vec<BTreeMap<String, JobTrendAppMetric>> =
        Vec::with_capacity(filtered.len());
    let mut metric_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut prev_flat_config: Option<BTreeMap<String, String>> = None;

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
            .and_then(|meta| meta.collectors.iter().find(|c| c.name == "gpu"))
            .and_then(|c| c.coverage.as_ref())
            .is_none_or(|cov| {
                cov.scope == super::telemetry::CollectorCoverageScope::Allocation
                    && cov.observed_nodes >= cov.expected_nodes.max(1)
            });
        let (gpu_energy_evidence, _) = allocation_totals_evidence(summary, gpu_covers_allocation);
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

        let flat_cfg = record
            .config_snapshot_yaml
            .as_deref()
            .and_then(flatten_yaml_snapshot);
        let (config_changes_vs_prev, config_change_count) =
            match (prev_flat_config.as_ref(), flat_cfg.as_ref()) {
                (Some(prev), Some(curr)) => summarize_config_deltas(prev, curr),
                _ => (Vec::new(), 0),
            };
        prev_flat_config = flat_cfg;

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

    let sparklines = build_sparklines(&entries, &selected_app_metrics);

    JobTrendsReport {
        total_runs_found,
        selected_app_metrics,
        runs: entries,
        sparklines,
    }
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
    let any_svc_failed = state.services.iter().any(|svc| {
        svc.stop_reason.is_none()
            && (svc.last_exit_code.is_some_and(|c| c != 0) || svc.first_failure_at.is_some())
    });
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
                && super::model::public_config_value(path, &rendered)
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
    }
}
