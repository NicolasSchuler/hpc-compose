//! Read-side application-metric extraction and sidecar ingestion.
//!
//! Collects purely numeric application metrics (such as training loss,
//! throughput, or evaluation accuracy) from two deterministic sources:
//!
//! 1. **Structured JSONL sidecar (`$HPC_COMPOSE_APP_METRICS_FILE` -> `app_metrics.jsonl`):**
//!    Lines such as `{"ts":1765798005.2,"metric":"train_loss","value":1.42,"step":100}`.
//! 2. **Declarative `slurm.extract` regex rules** evaluated read-side over
//!    service logs (`logs/<service>.log`).
//!
//! Timestamps are handled honestly: log lines carrying an ISO-8601/RFC-3339 or
//! Unix-epoch timestamp align directly onto the job clock (`log_timestamp`),
//! while untimestamped logs remain `step_indexed` and never fabricate fake
//! wall-clock timestamps. Every series carries `AppReported` provenance.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::Read;
use std::path::{Component, Path, PathBuf};

use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};

use crate::spec::{ExtractRuleSpec, MetricDirection, extract_value_capture_index};
use crate::time_util::parse_rfc3339_utc_unix;
use crate::tracked_paths;

use super::model::SubmissionRecord;
use super::record::{
    app_metrics_path_for_record_bounded, is_regular_file_within_boundary,
    latest_or_attempt_child_bounded, log_dir_for_record, runtime_job_root_for_record,
};

/// Upper bound on bytes read from `app_metrics.jsonl`.
const MAX_SIDECAR_BYTES: u64 = 8 * 1024 * 1024;
/// Upper bound on bytes read from a single service log during `slurm.extract`.
const MAX_LOG_SCAN_BYTES: u64 = 16 * 1024 * 1024;
/// Upper bound on raw samples retained per metric before downsampling.
const MAX_RAW_SAMPLES_PER_METRIC: usize = 50_000;
/// Upper bound on points emitted per series into offline reports.
const MAX_REPORT_POINTS_PER_SERIES: usize = 600;
/// Maximum number of distinct metrics kept per run.
const MAX_METRICS_PER_RUN: usize = 32;
/// Sentinel value substituted for `pattern` in publish-safe config snapshots.
const REDACTED_PATTERN: &str = "<redacted>";

/// How an application metric series was obtained.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AppMetricSource {
    /// Emitted directly by application code to `$HPC_COMPOSE_APP_METRICS_FILE`.
    Sidecar,
    /// Extracted read-side from a service log via `slurm.extract`.
    LogExtract,
}

/// How the horizontal axis of an application metric series relates to wall-clock time.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AppMetricTimeBasis {
    /// Explicit Unix timestamp written to the structured sidecar.
    WallClock,
    /// Timestamp parsed directly from each matching log line.
    LogTimestamp,
    /// Ordered by captured `(?P<step>...)` or 1-based match index; no wall-clock timestamp.
    StepIndexed,
}

/// One numeric observation of an application metric.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct AppMetricPoint {
    /// Unix epoch seconds (when recorded or parsed from the log).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ts_unix: Option<f64>,
    /// Seconds relative to the report's `t0_unix` (when time-aligned).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rel_s: Option<f64>,
    /// Explicit step/epoch number when captured or written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) step: Option<f64>,
    /// Observed finite numeric metric value.
    pub(crate) value: f64,
}

/// Complete summarized + bounded point series for one application-reported metric.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct AppMetricSeries {
    pub(crate) name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) direction: Option<MetricDirection>,
    pub(crate) source: AppMetricSource,
    pub(crate) time_basis: AppMetricTimeBasis,
    /// Total finite observations seen before downsampling.
    pub(crate) count: usize,
    pub(crate) first: f64,
    pub(crate) last: f64,
    pub(crate) min: f64,
    pub(crate) max: f64,
    pub(crate) mean: f64,
    /// True when `points` was deterministically downsampled for display.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) downsampled: bool,
    pub(crate) points: Vec<AppMetricPoint>,
}

/// Publish-safe wire row persisted in `app_metrics.jsonl` (written either
/// directly by application code or materialized during `jobs export`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AppMetricWireRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ts: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ts_unix: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) metric: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    pub(crate) value: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) step: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) direction: Option<MetricDirection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) source: Option<AppMetricSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) time_basis: Option<AppMetricTimeBasis>,
}

#[derive(Debug, Clone)]
struct RawSample {
    ts_unix: Option<f64>,
    step: Option<f64>,
    value: f64,
}

#[derive(Debug, Clone)]
struct RawSeriesBuilder {
    name: String,
    service: Option<String>,
    unit: Option<String>,
    direction: Option<MetricDirection>,
    source: AppMetricSource,
    explicit_time_basis: Option<AppMetricTimeBasis>,
    samples: Vec<RawSample>,
}

impl RawSeriesBuilder {
    fn resolve_time_basis(&self) -> AppMetricTimeBasis {
        let has_timestamps = self.samples.iter().any(|s| s.ts_unix.is_some());
        match self.explicit_time_basis {
            Some(basis) if basis != AppMetricTimeBasis::StepIndexed && has_timestamps => basis,
            Some(AppMetricTimeBasis::StepIndexed) => AppMetricTimeBasis::StepIndexed,
            _ if has_timestamps => match self.source {
                AppMetricSource::Sidecar => AppMetricTimeBasis::WallClock,
                AppMetricSource::LogExtract => AppMetricTimeBasis::LogTimestamp,
            },
            _ => AppMetricTimeBasis::StepIndexed,
        }
    }

    fn normalize_samples(&mut self) -> AppMetricTimeBasis {
        let time_basis = self.resolve_time_basis();
        if time_basis != AppMetricTimeBasis::StepIndexed {
            self.samples.retain(|s| s.ts_unix.is_some());
            self.samples.sort_by(|a, b| {
                a.ts_unix
                    .unwrap_or(0.0)
                    .total_cmp(&b.ts_unix.unwrap_or(0.0))
            });
        }
        time_basis
    }

    fn finalize(
        mut self,
        t0_unix: u64,
        span_s: f64,
        window: Option<(u64, u64)>,
    ) -> Option<AppMetricSeries> {
        if self.samples.is_empty() {
            return None;
        }
        let time_basis = self.normalize_samples();
        if let Some((w0, w1)) = window
            && time_basis != AppMetricTimeBasis::StepIndexed
        {
            let w0_f = w0 as f64;
            let w1_f = w1 as f64;
            self.samples
                .retain(|s| s.ts_unix.is_some_and(|ts| ts >= w0_f && ts <= w1_f));
        }
        if self.samples.is_empty() {
            return None;
        }

        let count = self.samples.len();
        let first = self.samples[0].value;
        let last = self.samples[count - 1].value;
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        let mut sum = 0.0_f64;
        for s in &self.samples {
            if s.value < min {
                min = s.value;
            }
            if s.value > max {
                max = s.value;
            }
            sum += s.value;
        }
        let mean = sum / (count as f64);

        let raw_points: Vec<AppMetricPoint> = self
            .samples
            .iter()
            .enumerate()
            .map(|(idx, s)| {
                let rel_s = s.ts_unix.map(|ts| {
                    let rel = ts - (t0_unix as f64);
                    // Clamp tiny floating-point rounding drift at the boundaries.
                    if rel > -0.5 && rel < 0.0 {
                        0.0
                    } else if span_s > 0.0 && rel > span_s && rel < span_s + 0.5 {
                        round4(span_s)
                    } else {
                        round4(rel)
                    }
                });
                let step = s.step.or(if time_basis == AppMetricTimeBasis::StepIndexed {
                    Some((idx + 1) as f64)
                } else {
                    None
                });
                AppMetricPoint {
                    ts_unix: s.ts_unix.map(round4),
                    rel_s,
                    step,
                    value: round6(s.value),
                }
            })
            .collect();

        let (points, downsampled) = downsample_preserving_extrema(raw_points);
        Some(AppMetricSeries {
            name: self.name,
            service: self.service,
            unit: self.unit.filter(|u| !u.is_empty()),
            direction: self.direction,
            source: self.source,
            time_basis,
            count,
            first: round6(first),
            last: round6(last),
            min: round6(min),
            max: round6(max),
            mean: round6(mean),
            downsampled,
            points,
        })
    }
}

/// Parses `app_metrics.jsonl` sidecar content directly in memory and finalizes
/// each metric series against `t0_unix`/`span_s` and an optional time window.
#[cfg(any(test, feature = "fuzzing"))]
pub(super) fn parse_app_metrics_sidecar_str(
    content: &str,
    t0_unix: u64,
    span_s: f64,
    window: Option<(u64, u64)>,
) -> Vec<AppMetricSeries> {
    let mut builders: BTreeMap<String, RawSeriesBuilder> = BTreeMap::new();
    parse_sidecar_jsonl(content, &mut builders);
    builders
        .into_values()
        .take(MAX_METRICS_PER_RUN)
        .filter_map(|builder| builder.finalize(t0_unix, span_s, window))
        .collect()
}

/// Loads all application-reported metrics for a tracked or archived job:
/// 1. Structured rows from `app_metrics.jsonl` (sidecar or materialized export).
/// 2. Any unredacted `slurm.extract` rules applied read-side to the service log.
///
/// Metrics already present in `app_metrics.jsonl` take precedence over log
/// extraction so exported bundles never double-count materialized rules.
/// When `window` is `Some((w0, w1))`, timestamped series are clipped to
/// `[w0, w1]` before summary statistics and extrema-preserving downsampling.
pub(crate) fn load_app_metrics_for_record(
    record: &SubmissionRecord,
    t0_unix: u64,
    span_s: f64,
    window: Option<(u64, u64)>,
    archive_boundary: Option<&Path>,
) -> Vec<AppMetricSeries> {
    let builders = collect_raw_series_for_record(record, archive_boundary);
    builders
        .into_values()
        .take(MAX_METRICS_PER_RUN)
        .filter_map(|builder| builder.finalize(t0_unix, span_s, window))
        .collect()
}

/// Collects purely numeric, publish-safe [`AppMetricWireRow`] rows from both
/// `app_metrics.jsonl` and live `slurm.extract` rules so `jobs export` can
/// materialize extracted series cleanly even when raw logs are omitted.
pub(crate) fn materialize_wire_rows_for_export(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> Vec<AppMetricWireRow> {
    let builders = collect_raw_series_for_record(record, archive_boundary);
    let mut rows = Vec::new();
    for mut builder in builders.into_values().take(MAX_METRICS_PER_RUN) {
        let basis = builder.normalize_samples();
        for sample in builder.samples {
            rows.push(AppMetricWireRow {
                ts: sample.ts_unix,
                ts_unix: None,
                metric: Some(builder.name.clone()),
                name: None,
                value: sample.value,
                step: sample.step,
                unit: builder.unit.clone(),
                service: builder.service.clone(),
                direction: builder.direction,
                source: Some(builder.source),
                time_basis: Some(basis),
            });
        }
    }
    rows
}

fn resolve_bounded_log_dir(record: &SubmissionRecord, archive_boundary: Option<&Path>) -> PathBuf {
    let job_root = runtime_job_root_for_record(record);
    let default_logs = job_root.join(tracked_paths::LOGS_DIR_NAME);
    let raw_log_dir = log_dir_for_record(record);
    if raw_log_dir == default_logs {
        latest_or_attempt_child_bounded(&job_root, archive_boundary, tracked_paths::LOGS_DIR_NAME)
    } else {
        raw_log_dir
    }
}

fn resolve_service_log_path(record: &SubmissionRecord, service: &str, log_dir: &Path) -> PathBuf {
    let job_root = runtime_job_root_for_record(record);
    let default_logs = job_root.join(tracked_paths::LOGS_DIR_NAME);
    if let Some(recorded) = record.service_logs.get(service) {
        if log_dir != default_logs
            && let Ok(rel) = recorded.strip_prefix(&default_logs)
            && rel.components().all(|c| matches!(c, Component::Normal(_)))
            && !rel.as_os_str().is_empty()
        {
            return log_dir.join(rel);
        }
        return recorded.clone();
    }
    log_dir.join(tracked_paths::log_file_name_for_service(service))
}

fn collect_raw_series_for_record(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> BTreeMap<String, RawSeriesBuilder> {
    let mut series: BTreeMap<String, RawSeriesBuilder> = BTreeMap::new();

    // 1. Read structured sidecar / previously materialized `app_metrics.jsonl`.
    let sidecar_path = app_metrics_path_for_record_bounded(record, archive_boundary);
    if is_regular_file_within_boundary(&sidecar_path, archive_boundary)
        && let Some(content) = read_bounded_utf8(&sidecar_path, MAX_SIDECAR_BYTES)
    {
        parse_sidecar_jsonl(&content, &mut series);
    }

    // 2. Apply any unredacted `slurm.extract` rules against service logs for
    // metrics not already present from `app_metrics.jsonl`.
    let rules = parse_extract_rules_from_snapshot(record.config_snapshot_yaml.as_deref());
    if !rules.is_empty() {
        let existing_names: BTreeSet<String> = series.keys().cloned().collect();
        let log_dir = resolve_bounded_log_dir(record, archive_boundary);
        // Group rules by service so each log file is scanned at most once.
        let mut by_service: BTreeMap<&str, Vec<&ExtractRuleSpec>> = BTreeMap::new();
        for rule in &rules {
            if rule.pattern == REDACTED_PATTERN || existing_names.contains(&rule.name) {
                continue;
            }
            by_service.entry(&rule.service).or_default().push(rule);
        }
        for (service, svc_rules) in by_service {
            let log_path = resolve_service_log_path(record, service, &log_dir);
            // Confine reads strictly inside BOTH the job's log directory and
            // any explicit archive boundary so a crafted config snapshot cannot
            // traverse outside the run's logs.
            if !is_regular_file_within_boundary(&log_path, Some(&log_dir))
                || !is_regular_file_within_boundary(&log_path, archive_boundary)
            {
                continue;
            }
            let Some(log_text) = read_bounded_utf8(&log_path, MAX_LOG_SCAN_BYTES) else {
                continue;
            };
            extract_rules_from_log(&log_text, &svc_rules, &mut series);
        }
    }

    series
}

fn sanitize_optional_label(raw: Option<String>, max_chars: usize) -> Option<String> {
    raw.map(|s| s.trim().to_string()).filter(|s| {
        !s.is_empty() && s.chars().count() <= max_chars && !s.chars().any(char::is_control)
    })
}

fn parse_sidecar_jsonl(content: &str, out: &mut BTreeMap<String, RawSeriesBuilder>) {
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(row) = serde_json::from_str::<AppMetricWireRow>(trimmed) else {
            continue;
        };
        if !row.value.is_finite() {
            continue;
        }
        let Some(metric_name) = sanitize_optional_label(row.metric.or(row.name), 64) else {
            continue;
        };
        if !out.contains_key(&metric_name) && out.len() >= MAX_METRICS_PER_RUN {
            continue;
        }
        let unit = sanitize_optional_label(row.unit, 32);
        let service = sanitize_optional_label(row.service, 64);
        let ts_unix = row.ts.or(row.ts_unix).filter(|t| t.is_finite() && *t > 0.0);
        let step = row.step.filter(|s| s.is_finite());
        let entry = out
            .entry(metric_name.clone())
            .or_insert_with(|| RawSeriesBuilder {
                name: metric_name,
                service: service.clone(),
                unit: unit.clone(),
                direction: row.direction,
                source: row.source.unwrap_or(AppMetricSource::Sidecar),
                explicit_time_basis: row.time_basis,
                samples: Vec::new(),
            });
        if entry.unit.is_none() && unit.is_some() {
            entry.unit = unit;
        }
        if entry.service.is_none() && service.is_some() {
            entry.service = service;
        }
        if entry.direction.is_none() && row.direction.is_some() {
            entry.direction = row.direction;
        }
        if entry.samples.len() < MAX_RAW_SAMPLES_PER_METRIC {
            entry.samples.push(RawSample {
                ts_unix,
                step,
                value: row.value,
            });
        }
    }
}

fn parse_extract_rules_from_snapshot(snapshot_yaml: Option<&str>) -> Vec<ExtractRuleSpec> {
    snapshot_yaml
        .map(crate::spec::EffectiveComposeConfig::snapshot_extract_rules)
        .unwrap_or_default()
}

fn extract_rules_from_log(
    log_text: &str,
    rules: &[&ExtractRuleSpec],
    out: &mut BTreeMap<String, RawSeriesBuilder>,
) {
    let compiled: Vec<(&ExtractRuleSpec, Regex, usize)> = rules
        .iter()
        .filter_map(|rule| {
            let re = RegexBuilder::new(&rule.pattern)
                .size_limit(64 * 1024)
                .dfa_size_limit(64 * 1024)
                .build()
                .ok()?;
            let value_idx = extract_value_capture_index(&re)?;
            Some((*rule, re, value_idx))
        })
        .collect();
    if compiled.is_empty() {
        return;
    }

    for raw_line in log_text.lines().take(100_000) {
        let line = strip_ansi_simple(raw_line);
        let line_ts = detect_iso_timestamp_in_line(&line);
        for (rule, re, value_idx) in &compiled {
            let Some(caps) = re.captures(&line) else {
                continue;
            };
            let Some(val_str) = caps.get(*value_idx).map(|m| m.as_str()) else {
                continue;
            };
            let Ok(value) = val_str.trim().parse::<f64>() else {
                continue;
            };
            if !value.is_finite() {
                continue;
            }
            let step = caps
                .name("step")
                .and_then(|m| m.as_str().trim().parse::<f64>().ok())
                .filter(|v| v.is_finite());
            let ts_unix = caps
                .name("ts")
                .and_then(|m| parse_captured_timestamp(m.as_str()))
                .or(line_ts);
            if !out.contains_key(&rule.name) && out.len() >= MAX_METRICS_PER_RUN {
                continue;
            }
            let entry = out
                .entry(rule.name.clone())
                .or_insert_with(|| RawSeriesBuilder {
                    name: rule.name.clone(),
                    service: Some(rule.service.clone()),
                    unit: rule.unit.clone(),
                    direction: rule.direction,
                    source: AppMetricSource::LogExtract,
                    explicit_time_basis: None,
                    samples: Vec::new(),
                });
            if entry.samples.len() < MAX_RAW_SAMPLES_PER_METRIC {
                entry.samples.push(RawSample {
                    ts_unix,
                    step,
                    value,
                });
            }
        }
    }
}

fn parse_captured_timestamp(raw: &str) -> Option<f64> {
    let trimmed = raw.trim();
    if let Ok(epoch) = trimmed.parse::<f64>()
        && epoch.is_finite()
        && epoch > 1_000_000_000.0
    {
        return Some(epoch);
    }
    parse_iso_timestamp_prefix(trimmed.as_bytes())
        .and_then(|(ts, consumed)| (consumed == trimmed.len()).then_some(ts))
}

/// Parses an ISO-8601 / RFC 3339 timestamp prefix (`YYYY-MM-DD[T ]HH:MM:SS`
/// plus optional fractional seconds `.fff` / `,fff` and optional `Z` or
/// `[+-]HH:MM` / `[+-]HHMM` timezone offset) strictly over ASCII bytes so
/// multi-byte UTF-8 input can never panic on slicing.
fn parse_iso_timestamp_prefix(bytes: &[u8]) -> Option<(f64, usize)> {
    if bytes.len() < 19 {
        return None;
    }
    let digit_positions = [0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18];
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
        || !digit_positions.iter().all(|&p| bytes[p].is_ascii_digit())
    {
        return None;
    }
    // All 19 bytes are guaranteed ASCII, so UTF-8 conversion cannot fail.
    let base_str = std::str::from_utf8(&bytes[..19]).ok()?;
    let base_secs = parse_rfc3339_utc_unix(base_str)?;

    let mut pos = 19;
    let mut frac = 0.0_f64;
    if pos < bytes.len() && (bytes[pos] == b'.' || bytes[pos] == b',') {
        let frac_start = pos + 1;
        let mut frac_end = frac_start;
        while frac_end < bytes.len() && bytes[frac_end].is_ascii_digit() {
            frac_end += 1;
        }
        if frac_end > frac_start {
            let digits =
                std::str::from_utf8(&bytes[frac_start..frac_end.min(frac_start + 6)]).ok()?;
            if let Ok(n) = digits.parse::<u64>() {
                frac = (n as f64) / 10_f64.powi(digits.len() as i32);
            }
            pos = frac_end;
        }
    }

    let mut offset_secs: i64 = 0;
    if pos < bytes.len() {
        match bytes[pos] {
            b'Z' | b'z' => {
                pos += 1;
            }
            b'+' | b'-' => {
                let sign: i64 = if bytes[pos] == b'+' { 1 } else { -1 };
                let rest = &bytes[pos + 1..];
                let (hh_bytes, mm_bytes, len) = if rest.len() >= 5
                    && rest[0].is_ascii_digit()
                    && rest[1].is_ascii_digit()
                    && rest[2] == b':'
                    && rest[3].is_ascii_digit()
                    && rest[4].is_ascii_digit()
                {
                    (&rest[0..2], &rest[3..5], 6)
                } else if rest.len() >= 4
                    && rest[0].is_ascii_digit()
                    && rest[1].is_ascii_digit()
                    && rest[2].is_ascii_digit()
                    && rest[3].is_ascii_digit()
                {
                    (&rest[0..2], &rest[2..4], 5)
                } else {
                    return None;
                };
                let hh: i64 = std::str::from_utf8(hh_bytes).ok()?.parse().ok()?;
                let mm: i64 = std::str::from_utf8(mm_bytes).ok()?.parse().ok()?;
                if hh > 23 || mm > 59 {
                    return None;
                }
                offset_secs = sign * (hh * 3600 + mm * 60);
                pos += len;
            }
            _ => {}
        }
    }

    let utc_secs = (base_secs as i64).checked_sub(offset_secs)?;
    if utc_secs < 0 {
        return None;
    }
    Some(((utc_secs as f64) + frac, pos))
}

/// Detects an embedded ISO-8601 / RFC 3339 timestamp (`YYYY-MM-DD[T ]HH:MM:SS[.fff][Z|±HH:MM]`)
/// anywhere near the start of a log line (first 64 bytes).
fn detect_iso_timestamp_in_line(line: &str) -> Option<f64> {
    let bytes = line.as_bytes();
    let scan_end = bytes.len().min(64);
    if scan_end < 19 {
        return None;
    }
    for i in 0..=(scan_end - 19) {
        if let Some((ts, _)) = parse_iso_timestamp_prefix(&bytes[i..]) {
            return Some(ts);
        }
    }
    None
}

fn strip_ansi_simple(input: &str) -> String {
    if !input.as_bytes().contains(&0x1b) {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn read_bounded_utf8(path: &Path, limit: u64) -> Option<String> {
    let file = File::open(path).ok()?;
    let mut buf = Vec::new();
    // Read up to `limit + 1` bytes so we can detect truncation and drop any
    // half-read trailing line instead of parsing a truncated number.
    file.take(limit.saturating_add(1))
        .read_to_end(&mut buf)
        .ok()?;
    if (buf.len() as u64) > limit {
        buf.truncate(limit as usize);
        if let Some(last_nl) = buf.iter().rposition(|&b| b == b'\n') {
            buf.truncate(last_nl + 1);
        }
    }
    Some(String::from_utf8_lossy(&buf).into_owned())
}

/// Downsamples long series to at most [`MAX_REPORT_POINTS_PER_SERIES`] points
/// while preserving first, last, and per-bucket min/max extrema in index order.
fn downsample_preserving_extrema(points: Vec<AppMetricPoint>) -> (Vec<AppMetricPoint>, bool) {
    let n = points.len();
    if n <= MAX_REPORT_POINTS_PER_SERIES {
        return (points, false);
    }
    let buckets = (MAX_REPORT_POINTS_PER_SERIES - 2) / 2;
    let interior = n - 2;
    let mut out = Vec::with_capacity(MAX_REPORT_POINTS_PER_SERIES);
    out.push(points[0].clone());
    for b in 0..buckets {
        let start = 1 + (b * interior) / buckets;
        let end = 1 + ((b + 1) * interior) / buckets;
        if start >= end {
            continue;
        }
        let mut min_idx = start;
        let mut max_idx = start;
        for (offset, p) in points[start..end].iter().enumerate() {
            let idx = start + offset;
            if p.value < points[min_idx].value {
                min_idx = idx;
            }
            if p.value > points[max_idx].value {
                max_idx = idx;
            }
        }
        if min_idx == max_idx {
            out.push(points[min_idx].clone());
        } else if min_idx < max_idx {
            out.push(points[min_idx].clone());
            out.push(points[max_idx].clone());
        } else {
            out.push(points[max_idx].clone());
            out.push(points[min_idx].clone());
        }
    }
    out.push(points[n - 1].clone());
    (out, true)
}

fn round4(v: f64) -> f64 {
    let r = (v * 10_000.0).round() / 10_000.0;
    if r == 0.0 { 0.0 } else { r }
}

fn round6(v: f64) -> f64 {
    let r = (v * 1_000_000.0).round() / 1_000_000.0;
    if r == 0.0 { 0.0 } else { r }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sidecar_wall_clock_and_step_indexed_log_extracts() {
        let mut series = BTreeMap::new();
        parse_sidecar_jsonl(
            "{\"ts\":1700000005.5,\"metric\":\"train_loss\",\"value\":2.5,\"step\":10,\"direction\":\"lower_is_better\"}\n\
             not json at all\n\
             {\"ts\":1700000015.5,\"metric\":\"train_loss\",\"value\":1.25,\"step\":20}\n",
            &mut series,
        );
        let loss = series
            .remove("train_loss")
            .expect("train_loss")
            .finalize(1_700_000_000, 30.0, None)
            .expect("finalized");
        assert_eq!(loss.source, AppMetricSource::Sidecar);
        assert_eq!(loss.time_basis, AppMetricTimeBasis::WallClock);
        assert_eq!(loss.count, 2);
        assert_eq!(loss.first, 2.5);
        assert_eq!(loss.last, 1.25);
        assert_eq!(loss.points[0].rel_s, Some(5.5));
        assert_eq!(loss.points[1].rel_s, Some(15.5));

        // Log extraction with ISO-8601 timestamps aligns to the job clock.
        let rule_ts = ExtractRuleSpec {
            name: "eval_acc".to_string(),
            service: "trainer".to_string(),
            pattern: r"step=(?P<step>\d+)\s+acc=(?P<value>[0-9.]+)".to_string(),
            unit: Some("%".to_string()),
            direction: Some(MetricDirection::HigherIsBetter),
        };
        let mut ts_series = BTreeMap::new();
        extract_rules_from_log(
            "2026-12-15T10:00:05Z INFO step=10 acc=62.5\n\
             2026-12-15T10:00:15Z INFO step=20 acc=78.0\n",
            &[&rule_ts],
            &mut ts_series,
        );
        let t0 = parse_rfc3339_utc_unix("2026-12-15T10:00:00Z").expect("t0");
        let acc = ts_series
            .remove("eval_acc")
            .expect("eval_acc")
            .finalize(t0, 30.0, None)
            .expect("finalized");
        assert_eq!(acc.source, AppMetricSource::LogExtract);
        assert_eq!(acc.time_basis, AppMetricTimeBasis::LogTimestamp);
        assert_eq!(acc.points[0].rel_s, Some(5.0));
        assert_eq!(acc.points[1].rel_s, Some(15.0));
        assert_eq!(acc.points[1].step, Some(20.0));

        // Log extraction WITHOUT timestamps stays honestly step-indexed.
        let mut step_series = BTreeMap::new();
        extract_rules_from_log(
            "step=100 acc=60.0\nstep=200 acc=80.0\n",
            &[&rule_ts],
            &mut step_series,
        );
        let step_acc = step_series
            .remove("eval_acc")
            .expect("step acc")
            .finalize(t0, 30.0, None)
            .expect("finalized");
        assert_eq!(step_acc.time_basis, AppMetricTimeBasis::StepIndexed);
        assert_eq!(step_acc.points[0].rel_s, None);
        assert_eq!(step_acc.points[0].step, Some(100.0));
        assert_eq!(step_acc.points[1].step, Some(200.0));
    }

    #[test]
    fn downsampling_preserves_spikes_and_bounds_length() {
        let mut pts = Vec::new();
        for i in 0..2000 {
            let v = if i == 777 { 999.0 } else { 1.0 };
            pts.push(AppMetricPoint {
                ts_unix: Some(1_700_000_000.0 + i as f64),
                rel_s: Some(i as f64),
                step: Some(i as f64),
                value: v,
            });
        }
        let (out, downsampled) = downsample_preserving_extrema(pts);
        assert!(downsampled);
        assert!(out.len() <= MAX_REPORT_POINTS_PER_SERIES);
        assert!(
            out.iter().any(|p| (p.value - 999.0).abs() < 1e-6),
            "spike value must be preserved by extrema-preserving downsampling"
        );
    }

    #[test]
    fn utf8_log_lines_timezone_offsets_unnamed_captures_and_window_clipping_are_safe() {
        // Multi-byte UTF-8 characters near pseudo-timestamp separators must never panic.
        assert_eq!(
            detect_iso_timestamp_in_line("0éé-éé-ééTéé:éé:éé loss=1.0"),
            None
        );

        // Non-UTC RFC 3339 offsets must normalize accurately to UTC epoch seconds.
        let utc_base = parse_rfc3339_utc_unix("2026-12-15T10:00:05Z").expect("utc") as f64;
        assert_eq!(
            detect_iso_timestamp_in_line("2026-12-15T11:00:05.250+01:00 INFO loss=1.0"),
            Some(utc_base + 0.25)
        );
        assert_eq!(
            parse_captured_timestamp("2026-12-15T05:00:05.500-05:00"),
            Some(utc_base + 0.5)
        );

        // Named `step` group must never be extracted as the metric value when an unnamed group follows.
        let rule = ExtractRuleSpec {
            name: "loss".to_string(),
            service: "trainer".to_string(),
            pattern: r"step=(?P<step>\d+)\s+loss=([0-9.]+)".to_string(),
            unit: None,
            direction: Some(MetricDirection::LowerIsBetter),
        };
        let mut out = BTreeMap::new();
        extract_rules_from_log("step=42 loss=0.75\n", &[&rule], &mut out);
        let s = out.remove("loss").unwrap().finalize(0, 10.0, None).unwrap();
        assert_eq!(s.last, 0.75);
        assert_eq!(s.points[0].step, Some(42.0));

        // Window clipping runs BEFORE downsampling so windowed stats keep full precision.
        let builder = RawSeriesBuilder {
            name: "metric".to_string(),
            service: None,
            unit: None,
            direction: None,
            source: AppMetricSource::Sidecar,
            explicit_time_basis: Some(AppMetricTimeBasis::WallClock),
            samples: (0..2_000)
                .map(|i| RawSample {
                    ts_unix: Some(1_700_000_000.0 + i as f64),
                    step: None,
                    value: i as f64,
                })
                .collect(),
        };
        let _ = builder.resolve_time_basis();
        let clipped = builder
            .finalize(1_700_000_000, 2_000.0, Some((1_700_000_100, 1_700_000_199)))
            .expect("clipped");
        assert_eq!(clipped.count, 100);
        assert!(!clipped.downsampled);
        assert_eq!(clipped.first, 100.0);
        assert_eq!(clipped.last, 199.0);
    }

    #[test]
    fn extract_confines_log_reads_inside_job_log_dir_even_without_archive_boundary() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path();
        let secret_log = root.join("secret.log");
        std::fs::write(&secret_log, "2026-12-15T10:00:05Z val=999.0\n").expect("write secret");
        let job_root = root.join(".hpc-compose/42");
        std::fs::create_dir_all(job_root.join("logs")).expect("logs");
        let record = SubmissionRecord {
            schema_version: 3,
            backend: super::super::model::SubmissionBackend::Slurm,
            kind: super::super::model::SubmissionKind::Main,
            job_id: "42".into(),
            submitted_at: 1_700_000_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join(".hpc-compose/jobs/42.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log: root.join(".hpc-compose/logs/hpc-compose-42.out"),
            batch_log_managed: true,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: Some(
                "name: evil\nx-slurm:\n  extract:\n    - name: leak\n      service: '../../../secret'\n      pattern: 'val=([0-9.]+)'\nservices:\n  app:\n    image: busybox\n"
                    .to_string(),
            ),
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        let series = load_app_metrics_for_record(&record, 1_700_000_000, 30.0, None, None);
        assert!(
            series.is_empty(),
            "path traversal outside log_dir must be rejected: {series:?}"
        );
    }

    #[test]
    fn parse_app_metrics_sidecar_str_finalizes_valid_rows_and_ignores_corrupt_lines() {
        let content = concat!(
            "{\"metric\":\"loss\",\"step\":1,\"value\":2.5,\"unit\":\"nats\"}\n",
            "not-json\n",
            "{\"metric\":\"loss\",\"step\":2,\"value\":1.25}\n"
        );
        let series = parse_app_metrics_sidecar_str(content, 1_700_000_000, 60.0, None);
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].name, "loss");
        assert_eq!(series[0].count, 2);
        assert_eq!(series[0].min, 1.25);
        assert_eq!(series[0].max, 2.5);
    }
}
