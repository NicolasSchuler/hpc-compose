//! Zero-cloud local experiment trend ledger (`hpc-compose jobs trends`).
//!
//! Reads tracked submissions (from `.hpc-compose/` or `--archive-root`),
//! computes deterministic telemetry rollups, extracts numeric application
//! metrics (`$HPC_COMPOSE_APP_METRICS_FILE` / `slurm.extract`), diffs
//! redacted effective-config snapshots against the previous run, and emits
//! sparkline trend summaries with honest gap placeholders (`·`) and `≥`
//! lower-bound energy indicators. Never contacts Slurm or SSH.

mod config_delta;
mod sparkline;
mod totals;
mod types;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Result, bail};

use crate::spec::MetricsCollector;
use crate::time_util::{SECONDS_PER_DAY, SECONDS_PER_HOUR, parse_rfc3339_utc_unix};

use super::app_metrics::load_app_metrics_for_record;
use super::measurement::MeasuredRun;
use super::model::{SubmissionKind, SubmissionRecord};
use super::runtime_state::{AssertionStatus, RuntimeStateRead, ServiceRuntimeStateFile};
use super::telemetry::CollectorCoverageScope;
use super::telemetry_summary::{
    AllocationEvidence, allocation_totals_evidence, format_uptime_pct_floor,
    observed_gpu_utilization_device_seconds,
};

use self::config_delta::{
    flatten_yaml_snapshot, raw_yaml_looks_publish_redacted, summarize_config_deltas,
};
use self::sparkline::build_sparklines;
use self::totals::{RunTotalsInput, compute_job_trends_totals, derive_run_gpu_count};
pub use self::types::{
    JobTrendAppMetric, JobTrendEntry, JobTrendGroup, JobTrendSparkline, JobTrendsOptions,
    JobTrendsPeriodOptions, JobTrendsReport, JobTrendsTotals,
};

const MAX_AUTO_APP_METRICS: usize = 4;

/// Upper bound on runs accepted by `hpc-compose jobs trends --limit`.
pub const MAX_TREND_RUNS: usize = 200;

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

/// Previous run state tracked per experiment group for same-group diffing.
struct GroupPrevState {
    job_id: String,
    flat_config: Option<BTreeMap<String, String>>,
    script_sha256: Option<String>,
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
            RuntimeStateRead::Readable { state, .. } => Some(state),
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
                cov.scope == CollectorCoverageScope::Allocation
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
            observed_gpu_utilization_device_seconds(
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
    // one sparkline.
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

fn derive_local_run_state(state_file: Option<&ServiceRuntimeStateFile>) -> (String, bool) {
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
            .is_some_and(|a| a.status == Some(AssertionStatus::Failed))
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

#[cfg(test)]
mod tests;
