//! Deterministic, timestamp-delta-integrated run-level telemetry rollups.
//!
//! Shared lower rollup layer consumed by both `job::stats` (`stats --summary`)
//! and `job::diff` (measured columns in `diff --jobs --format csv`). Depends
//! strictly on lower `job` modules (`analytics`, `model`, `record`,
//! `runtime_state`, `sampler_protocol`, `telemetry`) so `stats` and `diff`
//! remain independent top-level consumers.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::time_util::parse_rfc3339_utc_unix;

use super::analytics::{parse_f64, parse_u64};
use super::metadata_io::read_json_optional;
use super::model::SubmissionRecord;
use super::record::path_within_boundary;
use super::runtime_state::{ServiceRuntimeStateFile, load_runtime_state_bounded};
use super::sampler_protocol::{CpuSampleRow, GpuDeviceSampleRow, SamplerMetaFile};
use super::telemetry::{
    CollectorCoverageScope, CoverageEvent, HostFacts, load_coverage_events_bounded,
    load_host_facts_bounded, metrics_dir_for_record_bounded,
};

/// Default GPU utilization threshold (percent) at or below which an observed
/// interval counts toward `idle_gpu_seconds`.
pub const DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT: f64 = 5.0;

/// Time-weighted utilization percentiles across observed intervals.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct UtilizationSummary {
    pub min: Option<f64>,
    pub mean: Option<f64>,
    pub p95: Option<f64>,
    pub max: Option<f64>,
    pub sample_count: usize,
}

/// Deterministic run-level telemetry and phase-timing rollup.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct RunTelemetrySummary {
    pub observed_seconds: f64,
    pub uncovered_seconds: f64,
    pub coverage_ratio: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_pct: Option<UtilizationSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<UtilizationSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_gpu_memory_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_seconds: Option<f64>,
    pub idle_gpu_threshold_pct: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_basis: Option<String>,
    /// Time-integrated physical-GPU energy across covered sampling intervals (joules).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_joules: Option<f64>,
    /// Time-integrated physical-GPU energy across covered sampling intervals (watt-hours).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_wh: Option<f64>,
    /// Time-weighted mean per-device physical GPU power draw across covered intervals (watts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_power_mean_w: Option<f64>,
    /// Methodology and device/interval basis for `gpu_energy_joules` / `gpu_energy_wh`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_basis: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_wait_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_to_ready_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_seconds: Option<u64>,
}

/// Computes a run-level telemetry summary from persisted `state.json` and
/// `metrics/` files for a tracked record.
#[must_use]
pub fn summarize_run_telemetry(record: &SubmissionRecord) -> Option<RunTelemetrySummary> {
    summarize_run_telemetry_bounded(record, None)
}

/// Computes a run-level telemetry summary bounded by an optional canonical archive root.
#[must_use]
pub(super) fn summarize_run_telemetry_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> Option<RunTelemetrySummary> {
    let runtime_state = load_runtime_state_bounded(record, archive_boundary);
    let host_facts = load_host_facts_bounded(record, archive_boundary);
    build_run_telemetry_summary_bounded(
        record,
        runtime_state.as_ref(),
        host_facts.as_ref(),
        None,
        None,
        archive_boundary,
    )
}

/// Computes a run-level telemetry summary reusing an already-loaded runtime
/// state, host facts, and optional scheduler start/end timestamps.
#[must_use]
pub(super) fn build_run_telemetry_summary_bounded(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    host_facts: Option<&HostFacts>,
    scheduler_start_unix: Option<u64>,
    scheduler_end_unix: Option<u64>,
    archive_boundary: Option<&Path>,
) -> Option<RunTelemetrySummary> {
    let metrics_dir = metrics_dir_for_record_bounded(record, archive_boundary);
    let meta_path = metrics_dir.join("meta.json");
    let meta = path_within_boundary(&meta_path, archive_boundary)
        .then(|| read_json_optional::<SamplerMetaFile>(&meta_path))
        .flatten();
    let coverage_events = load_coverage_events_bounded(record, archive_boundary);
    let gpu_path = metrics_dir.join("gpu.jsonl");
    let gpu_rows = if path_within_boundary(&gpu_path, archive_boundary) {
        read_jsonl::<GpuDeviceSampleRow>(&gpu_path)
    } else {
        Vec::new()
    };
    let cpu_path = metrics_dir.join("cpu.jsonl");
    let cpu_rows = if path_within_boundary(&cpu_path, archive_boundary) {
        read_jsonl::<CpuSampleRow>(&cpu_path)
    } else {
        Vec::new()
    };

    let (gpu_series, peak_gpu_memory_mib) = aggregate_gpu_ticks(&gpu_rows);
    let cpu_series = aggregate_cpu_ticks(&cpu_rows);

    let (queue_wait_seconds, time_to_ready_seconds, wall_seconds) = derive_phase_timings(
        record,
        runtime_state,
        host_facts,
        (scheduler_start_unix, scheduler_end_unix),
        &coverage_events,
        &gpu_series,
        &cpu_series,
    );

    let has_any_evidence = meta.is_some()
        || !coverage_events.is_empty()
        || !gpu_rows.is_empty()
        || !cpu_rows.is_empty()
        || queue_wait_seconds.is_some()
        || time_to_ready_seconds.is_some()
        || wall_seconds.is_some();
    if !has_any_evidence {
        return None;
    }

    let (observed_seconds, uncovered_seconds) = integrate_coverage(
        &coverage_events,
        meta.as_ref(),
        &gpu_series,
        &cpu_series,
        wall_seconds,
    );
    let total_coverage_window = observed_seconds + uncovered_seconds;
    let coverage_ratio = if total_coverage_window > 0.0 {
        Some(round2(
            (observed_seconds / total_coverage_window).clamp(0.0, 1.0),
        ))
    } else {
        None
    };

    let cpu_util_pct = summarize_cpu_utilization(&cpu_rows);
    let gpu_util_pct = summarize_series(&gpu_series);
    let (idle_gpu_seconds, idle_gpu_basis) = compute_idle_gpu_seconds(
        &gpu_rows,
        &coverage_events,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
    );
    let (gpu_energy_joules, gpu_energy_wh, gpu_power_mean_w, gpu_energy_basis) =
        compute_gpu_energy(&gpu_rows, &coverage_events);

    Some(RunTelemetrySummary {
        observed_seconds: round2(observed_seconds),
        uncovered_seconds: round2(uncovered_seconds),
        coverage_ratio,
        cpu_util_pct,
        gpu_util_pct,
        peak_gpu_memory_mib,
        idle_gpu_seconds,
        idle_gpu_threshold_pct: DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        idle_gpu_basis,
        gpu_energy_joules,
        gpu_energy_wh,
        gpu_power_mean_w,
        gpu_energy_basis,
        queue_wait_seconds,
        time_to_ready_seconds,
        wall_seconds,
    })
}

fn read_jsonl<T: for<'de> Deserialize<'de>>(path: &Path) -> Vec<T> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    raw.lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                return None;
            }
            serde_json::from_str::<T>(trimmed).ok()
        })
        .collect()
}

fn is_mig_slice_row(row: &GpuDeviceSampleRow) -> bool {
    row.device_kind.as_deref() == Some("mig")
}

type MigParentKeySet = std::collections::BTreeSet<(String, String, String)>;

/// Identifies `(timestamp, node, parent_uuid)` physical GPUs whose child MIG
/// slices supply utilization or memory metrics at the same timestamp, so
/// aggregate rollups do not double-count parent + MIG slice rows.
fn mig_covered_parents_with_compute(
    rows: &[GpuDeviceSampleRow],
) -> (MigParentKeySet, MigParentKeySet) {
    let mut util_parents = std::collections::BTreeSet::new();
    let mut mem_parents = std::collections::BTreeSet::new();
    for row in rows {
        if !is_mig_slice_row(row) {
            continue;
        }
        let Some(parent) = row.parent_uuid.as_deref().filter(|s| !s.trim().is_empty()) else {
            continue;
        };
        let key = (
            row.sampled_at.clone(),
            row.node.clone().unwrap_or_default(),
            parent.to_string(),
        );
        if parse_f64(row.utilization_gpu.as_deref()).is_some_and(f64::is_finite) {
            util_parents.insert(key.clone());
        }
        if parse_u64(row.memory_used_mib.as_deref()).is_some() {
            mem_parents.insert(key);
        }
    }
    (util_parents, mem_parents)
}

fn aggregate_gpu_ticks(rows: &[GpuDeviceSampleRow]) -> (Vec<(u64, f64)>, Option<u64>) {
    let (util_parents, mem_parents) = mig_covered_parents_with_compute(rows);
    let mut by_ts: BTreeMap<u64, Vec<f64>> = BTreeMap::new();
    let mut peak_mem: Option<u64> = None;
    for row in rows {
        let parent_key = (!is_mig_slice_row(row))
            .then(|| {
                row.uuid
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .map(|uuid| {
                        (
                            row.sampled_at.clone(),
                            row.node.clone().unwrap_or_default(),
                            uuid.to_string(),
                        )
                    })
            })
            .flatten();
        let skip_mem = parent_key
            .as_ref()
            .is_some_and(|key| mem_parents.contains(key));
        let skip_util = parent_key
            .as_ref()
            .is_some_and(|key| util_parents.contains(key));
        if !skip_mem && let Some(mem) = parse_u64(row.memory_used_mib.as_deref()) {
            peak_mem = Some(peak_mem.map_or(mem, |curr| curr.max(mem)));
        }
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        if !skip_util
            && let Some(util) = parse_f64(row.utilization_gpu.as_deref())
            && util.is_finite()
        {
            by_ts.entry(ts).or_default().push(util);
        }
    }
    let series = by_ts
        .into_iter()
        .filter_map(|(ts, values)| {
            if values.is_empty() {
                None
            } else {
                let mean = values.iter().sum::<f64>() / values.len() as f64;
                Some((ts, mean))
            }
        })
        .collect();
    (series, peak_mem)
}

fn aggregate_cpu_ticks(rows: &[CpuSampleRow]) -> Vec<(u64, f64)> {
    let mut by_ts: BTreeMap<u64, Vec<f64>> = BTreeMap::new();
    for row in rows {
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        if let Some(util) = row.cpu_util_pct
            && util.is_finite()
        {
            by_ts.entry(ts).or_default().push(util);
        }
    }
    by_ts
        .into_iter()
        .filter_map(|(ts, values)| {
            if values.is_empty() {
                None
            } else {
                let mean = values.iter().sum::<f64>() / values.len() as f64;
                Some((ts, mean))
            }
        })
        .collect()
}

fn derive_phase_timings(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    host_facts: Option<&HostFacts>,
    scheduler_bounds: (Option<u64>, Option<u64>),
    coverage_events: &[CoverageEvent],
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
) -> (Option<u64>, Option<u64>, Option<u64>) {
    let (scheduler_start_unix, scheduler_end_unix) = scheduler_bounds;
    let min_started = runtime_state
        .and_then(|state| state.services.iter().filter_map(|s| s.started_at).min())
        .or(scheduler_start_unix);
    let alloc_start = scheduler_start_unix
        .or_else(|| host_facts.and_then(|facts| facts.captured_at_unix))
        .or(min_started);
    let max_ready =
        runtime_state.and_then(|state| state.services.iter().filter_map(|s| s.ready_at).max());
    let max_finished = runtime_state
        .and_then(|state| {
            let all_finished = !state.services.is_empty()
                && state.services.iter().all(|s| s.finished_at.is_some());
            if all_finished {
                state.services.iter().filter_map(|s| s.finished_at).max()
            } else {
                None
            }
        })
        .or(scheduler_end_unix);

    let queue_wait_seconds = alloc_start.and_then(|started| {
        if record.submitted_at > 0 {
            started.checked_sub(record.submitted_at)
        } else {
            None
        }
    });
    let time_to_ready_seconds = match (min_started, max_ready) {
        (Some(started), Some(ready)) => Some(ready.saturating_sub(started)),
        _ => None,
    };
    let wall_seconds = match (min_started, max_finished) {
        (Some(started), Some(finished)) => Some(finished.saturating_sub(started)),
        _ => telemetry_span_seconds(coverage_events, gpu_series, cpu_series),
    };

    (queue_wait_seconds, time_to_ready_seconds, wall_seconds)
}

fn telemetry_span_seconds(
    coverage_events: &[CoverageEvent],
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
) -> Option<u64> {
    let mut min_ts: Option<u64> = None;
    let mut max_ts: Option<u64> = None;
    for ts in coverage_events
        .iter()
        .map(|e| e.ts)
        .chain(gpu_series.iter().map(|(ts, _)| *ts))
        .chain(cpu_series.iter().map(|(ts, _)| *ts))
    {
        min_ts = Some(min_ts.map_or(ts, |curr| curr.min(ts)));
        max_ts = Some(max_ts.map_or(ts, |curr| curr.max(ts)));
    }
    match (min_ts, max_ts) {
        (Some(lo), Some(hi)) if hi > lo => Some(hi - lo),
        _ => None,
    }
}

fn integrate_coverage(
    coverage_events: &[CoverageEvent],
    meta: Option<&SamplerMetaFile>,
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
    wall_seconds: Option<u64>,
) -> (f64, f64) {
    if !coverage_events.is_empty() {
        let mut by_collector: BTreeMap<&str, Vec<&CoverageEvent>> = BTreeMap::new();
        for event in coverage_events {
            by_collector
                .entry(event.collector.as_str())
                .or_default()
                .push(event);
        }
        let any_collector_observed = by_collector
            .values()
            .any(|evts| evts.iter().any(|e| e.observed_nodes > 0));
        let mut best: Option<(f64, f64, bool)> = None;
        for (collector, mut events) in by_collector {
            let collector_observed = events.iter().any(|e| e.observed_nodes > 0);
            // On CPU-only nodes using default collectors `[gpu, slurm, cpu]`,
            // an unavailable GPU collector emits `observed_nodes: 0` ticks.
            // Ignore collectors that never observed any node when another
            // collector did capture real coverage.
            if any_collector_observed && !collector_observed {
                continue;
            }
            events.sort_by_key(|event| event.ts);
            let mut observed = 0.0;
            let mut uncovered = 0.0;
            for window in events.windows(2) {
                let left = window[0];
                let right = window[1];
                if right.ts <= left.ts {
                    continue;
                }
                let dt = (right.ts - left.ts) as f64;
                let expected = left.expected_nodes.max(1) as f64;
                let obs_nodes = (left.observed_nodes as f64).min(expected);
                let frac = if !left.degraded && obs_nodes >= expected {
                    1.0
                } else if obs_nodes <= 0.0 || left.scope == CollectorCoverageScope::Unknown {
                    0.0
                } else {
                    (obs_nodes / expected).clamp(0.0, 1.0)
                };
                observed += dt * frac;
                uncovered += dt * (1.0 - frac);
            }
            let is_gpu = collector == "gpu";
            let replace = match best {
                None => true,
                Some((best_obs, best_unc, best_gpu)) => {
                    let best_tot = best_obs + best_unc;
                    let cur_tot = observed + uncovered;
                    let best_ratio = if best_tot > 0.0 {
                        best_obs / best_tot
                    } else {
                        1.0
                    };
                    let cur_ratio = if cur_tot > 0.0 {
                        observed / cur_tot
                    } else {
                        1.0
                    };
                    // Prefer the collector that reveals lower coverage (conservative);
                    // break ties by preferring GPU if available, then longer span.
                    cur_ratio < best_ratio - 1e-9
                        || ((cur_ratio - best_ratio).abs() <= 1e-9
                            && ((is_gpu && !best_gpu)
                                || (is_gpu == best_gpu && cur_tot > best_tot)))
                }
            };
            if replace {
                best = Some((observed, uncovered, is_gpu));
            }
        }
        if let Some((observed, mut uncovered, _)) = best {
            if let Some(wall) = wall_seconds {
                let wall_f = wall as f64;
                let accounted = observed + uncovered;
                if wall_f > accounted {
                    uncovered += wall_f - accounted;
                }
            }
            return (observed, uncovered);
        }
    }

    // Fallback when `coverage.jsonl` is absent (legacy archives): derive span
    // from actual sample timestamps and split by `meta.json` coverage ratio.
    let series = if !gpu_series.is_empty() {
        gpu_series
    } else {
        cpu_series
    };
    let span = if series.len() >= 2 {
        series
            .last()
            .expect("non-empty")
            .0
            .saturating_sub(series.first().expect("non-empty").0) as f64
    } else {
        0.0
    };
    let frac = meta
        .and_then(|m| {
            let preferred = if !gpu_series.is_empty() { "gpu" } else { "cpu" };
            m.collectors
                .iter()
                .find(|c| c.name == preferred)
                .and_then(|c| c.coverage.as_ref())
        })
        .map_or(if span > 0.0 { 1.0 } else { 0.0 }, |cov| {
            let expected = cov.expected_nodes.max(1) as f64;
            let obs = (cov.observed_nodes as f64).min(expected);
            if !cov.degraded && obs >= expected {
                1.0
            } else if obs <= 0.0 {
                0.0
            } else {
                (obs / expected).clamp(0.0, 1.0)
            }
        });
    let observed = span * frac;
    let mut uncovered = span * (1.0 - frac);
    if let Some(wall) = wall_seconds {
        let wall_f = wall as f64;
        let accounted = observed + uncovered;
        if wall_f > accounted {
            uncovered += wall_f - accounted;
        }
    }
    (observed, uncovered)
}

/// Summarizes CPU utilization weighting each `/proc/stat` delta sample by the
/// **preceding** interval `[t_{k-1}, t_k]` (preserving the initial `null`
/// baseline timestamp per node so the first measured interval is weighted
/// accurately).
fn summarize_cpu_utilization(rows: &[CpuSampleRow]) -> Option<UtilizationSummary> {
    let mut by_node: BTreeMap<&str, Vec<(u64, Option<f64>)>> = BTreeMap::new();
    let mut numeric_values = Vec::new();
    for row in rows {
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        let util = row.cpu_util_pct.filter(|v| v.is_finite());
        if let Some(val) = util {
            numeric_values.push(val);
        }
        by_node
            .entry(row.node.as_deref().unwrap_or(""))
            .or_default()
            .push((ts, util));
    }
    if numeric_values.is_empty() {
        return None;
    }

    let min = numeric_values.iter().copied().fold(f64::INFINITY, f64::min);
    let max = numeric_values
        .iter()
        .copied()
        .fold(f64::NEG_INFINITY, f64::max);

    let mut weighted: Vec<(f64, f64)> = Vec::new();
    let mut total_weight = 0.0;
    for samples in by_node.values_mut() {
        samples.sort_by_key(|(ts, _)| *ts);
        for pair in samples.windows(2) {
            let dt = pair[1].0.saturating_sub(pair[0].0) as f64;
            if dt > 0.0
                && let Some(util) = pair[1].1
            {
                weighted.push((util, dt));
                total_weight += dt;
            }
        }
    }

    let (mean, p95) = if total_weight > 0.0 {
        let mean = weighted.iter().map(|(v, w)| v * w).sum::<f64>() / total_weight;
        weighted.sort_by(|a, b| a.0.total_cmp(&b.0));
        let target = 0.95 * total_weight;
        let mut acc = 0.0;
        let mut p95_val = weighted.last().map_or(max, |(v, _)| *v);
        for (val, weight) in &weighted {
            acc += weight;
            if acc >= target {
                p95_val = *val;
                break;
            }
        }
        (mean, p95_val)
    } else {
        let mean = numeric_values.iter().sum::<f64>() / numeric_values.len() as f64;
        numeric_values.sort_by(f64::total_cmp);
        let idx = ((numeric_values.len() as f64 * 0.95).ceil() as usize)
            .saturating_sub(1)
            .min(numeric_values.len() - 1);
        (mean, numeric_values[idx])
    };

    Some(UtilizationSummary {
        min: Some(round2(min)),
        mean: Some(round2(mean)),
        p95: Some(round2(p95)),
        max: Some(round2(max)),
        sample_count: numeric_values.len(),
    })
}

fn summarize_series(series: &[(u64, f64)]) -> Option<UtilizationSummary> {
    if series.is_empty() {
        return None;
    }
    let min = series.iter().map(|(_, v)| *v).fold(f64::INFINITY, f64::min);
    let max = series
        .iter()
        .map(|(_, v)| *v)
        .fold(f64::NEG_INFINITY, f64::max);

    if series.len() == 1 {
        let v = round2(series[0].1);
        return Some(UtilizationSummary {
            min: Some(v),
            mean: Some(v),
            p95: Some(v),
            max: Some(v),
            sample_count: 1,
        });
    }

    let mut weighted: Vec<(f64, f64)> = Vec::with_capacity(series.len() - 1);
    let mut total_weight = 0.0;
    for pair in series.windows(2) {
        let dt = pair[1].0.saturating_sub(pair[0].0) as f64;
        if dt > 0.0 {
            weighted.push((pair[0].1, dt));
            total_weight += dt;
        }
    }

    let (mean, p95) = if total_weight > 0.0 {
        let mean = weighted.iter().map(|(v, w)| v * w).sum::<f64>() / total_weight;
        weighted.sort_by(|a, b| a.0.total_cmp(&b.0));
        let target = 0.95 * total_weight;
        let mut acc = 0.0;
        let mut p95_val = weighted.last().map_or(max, |(v, _)| *v);
        for (val, weight) in &weighted {
            acc += weight;
            if acc >= target {
                p95_val = *val;
                break;
            }
        }
        (mean, p95_val)
    } else {
        let mean = series.iter().map(|(_, v)| *v).sum::<f64>() / series.len() as f64;
        let mut vals: Vec<f64> = series.iter().map(|(_, v)| *v).collect();
        vals.sort_by(f64::total_cmp);
        let idx = ((vals.len() as f64 * 0.95).ceil() as usize)
            .saturating_sub(1)
            .min(vals.len() - 1);
        (mean, vals[idx])
    };

    Some(UtilizationSummary {
        min: Some(round2(min)),
        mean: Some(round2(mean)),
        p95: Some(round2(p95)),
        max: Some(round2(max)),
        sample_count: series.len(),
    })
}

fn node_sample_timestamps_from_gpu_rows(
    gpu_rows: &[GpuDeviceSampleRow],
) -> BTreeMap<String, BTreeSet<u64>> {
    let mut by_node: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for row in gpu_rows {
        if let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) {
            let node = row.node.clone().unwrap_or_default();
            by_node.entry(node).or_default().insert(ts);
        }
    }
    by_node
}

fn node_observed_near(timestamps: Option<&BTreeSet<u64>>, target_ts: u64) -> bool {
    let Some(set) = timestamps else {
        return false;
    };
    let lo = target_ts.saturating_sub(2);
    let hi = target_ts.saturating_add(2);
    set.range(lo..=hi).next().is_some()
}

/// Returns `(outage_intervals, unobserved_degraded_ticks)` for `node`.
///
/// Full-allocation outages (`observed_nodes == 0` or `scope == Unknown`) apply
/// to every node. Partial/degraded ticks (such as `batch_node` fallback when
/// multi-node fanout fails) are treated as unobserved gaps for any node that did
/// not emit a sample near that tick, breaking integration across the gap.
fn gpu_node_coverage_gaps(
    node: &str,
    node_timestamps: &BTreeMap<String, BTreeSet<u64>>,
    coverage_events: &[CoverageEvent],
) -> (Vec<(u64, u64)>, Vec<u64>) {
    let mut events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|e| e.collector == "gpu")
        .collect();
    events.sort_by_key(|e| e.ts);
    let observed = node_timestamps.get(node);
    let mut outages = Vec::new();
    let mut unobserved_ticks = Vec::new();
    for event in &events {
        let is_full_outage =
            event.observed_nodes == 0 || event.scope == CollectorCoverageScope::Unknown;
        let is_partial_for_node = (event.scope == CollectorCoverageScope::BatchNode
            || event.degraded
            || (event.expected_nodes > 1 && event.observed_nodes < event.expected_nodes))
            && !node_observed_near(observed, event.ts);
        if is_full_outage || is_partial_for_node {
            unobserved_ticks.push(event.ts);
        }
    }
    for pair in events.windows(2) {
        let left = pair[0];
        let right = pair[1];
        if right.ts <= left.ts {
            continue;
        }
        let is_full_outage =
            left.observed_nodes == 0 || left.scope == CollectorCoverageScope::Unknown;
        let is_partial_for_node = (left.scope == CollectorCoverageScope::BatchNode
            || left.degraded
            || (left.expected_nodes > 1 && left.observed_nodes < left.expected_nodes))
            && !node_observed_near(observed, left.ts);
        if is_full_outage || is_partial_for_node {
            outages.push((left.ts, right.ts));
        }
    }
    (outages, unobserved_ticks)
}

fn has_interior_gap(start: u64, end: u64, unobserved_ticks: &[u64]) -> bool {
    unobserved_ticks.iter().any(|&ts| ts > start && ts < end)
}

fn uncovered_overlap_seconds(start: u64, end: u64, outages: &[(u64, u64)]) -> u64 {
    let mut overlap = 0u64;
    for &(out_start, out_end) in outages {
        let lo = start.max(out_start);
        let hi = end.min(out_end);
        if hi > lo {
            overlap = overlap.saturating_add(hi - lo);
        }
    }
    overlap.min(end.saturating_sub(start))
}

fn compute_idle_gpu_seconds(
    gpu_rows: &[GpuDeviceSampleRow],
    coverage_events: &[CoverageEvent],
    threshold_pct: f64,
) -> (Option<f64>, Option<String>) {
    let (util_parents, _) = mig_covered_parents_with_compute(gpu_rows);
    let mut by_device: BTreeMap<(String, String), BTreeMap<u64, f64>> = BTreeMap::new();
    for row in gpu_rows {
        if !is_mig_slice_row(row)
            && let Some(uuid) = row.uuid.as_deref().filter(|s| !s.trim().is_empty())
            && util_parents.contains(&(
                row.sampled_at.clone(),
                row.node.clone().unwrap_or_default(),
                uuid.to_string(),
            ))
        {
            continue;
        }
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        let Some(util) = parse_f64(row.utilization_gpu.as_deref()).filter(|v| v.is_finite()) else {
            continue;
        };
        let node = row.node.clone().unwrap_or_default();
        let dev = row
            .uuid
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| row.index.clone().filter(|s| !s.trim().is_empty()))
            .unwrap_or_else(|| "0".to_string());
        by_device.entry((node, dev)).or_default().insert(ts, util);
    }

    let node_timestamps = node_sample_timestamps_from_gpu_rows(gpu_rows);
    let mut idle_seconds = 0.0;
    let mut interval_count = 0usize;
    let device_count = by_device.len();
    for ((node, _), samples) in &by_device {
        let (outages, unobserved_ticks) =
            gpu_node_coverage_gaps(node, &node_timestamps, coverage_events);
        let series: Vec<(u64, f64)> = samples.iter().map(|(&ts, &u)| (ts, u)).collect();
        for pair in series.windows(2) {
            let start = pair[0].0;
            let end = pair[1].0;
            if end <= start {
                continue;
            }
            if has_interior_gap(start, end, &unobserved_ticks) {
                continue;
            }
            let covered =
                (end - start).saturating_sub(uncovered_overlap_seconds(start, end, &outages));
            if covered == 0 {
                continue;
            }
            interval_count += 1;
            if pair[0].1 <= threshold_pct {
                idle_seconds += covered as f64;
            }
        }
    }
    if interval_count == 0 {
        return (None, None);
    }
    (
        Some(round2(idle_seconds)),
        Some(format!(
            "observed_gpu_intervals (util <= {threshold_pct:.0}%, per-device time-weighted across {device_count} GPU(s) and {interval_count} intervals)"
        )),
    )
}

/// Integrates physical-GPU board power (`power_draw_w`) over covered sampling
/// intervals via the trapezoidal rule (`0.5 * (p0 + p1) * dt_covered`).
///
/// MIG slice rows (`device_kind == "mig"`) are explicitly excluded because
/// board wattage is reported at physical-GPU granularity; skipping slice rows
/// prevents multiplying board energy by the number of MIG instances.
fn compute_gpu_energy(
    gpu_rows: &[GpuDeviceSampleRow],
    coverage_events: &[CoverageEvent],
) -> (Option<f64>, Option<f64>, Option<f64>, Option<String>) {
    let mut by_device: BTreeMap<(String, String), BTreeMap<u64, f64>> = BTreeMap::new();
    for row in gpu_rows {
        if is_mig_slice_row(row) {
            continue;
        }
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        let Some(power_w) =
            parse_f64(row.power_draw_w.as_deref()).filter(|v| v.is_finite() && *v >= 0.0)
        else {
            continue;
        };
        let node = row.node.clone().unwrap_or_default();
        let dev = row
            .uuid
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| row.index.clone().filter(|s| !s.trim().is_empty()))
            .unwrap_or_else(|| "0".to_string());
        by_device
            .entry((node, dev))
            .or_default()
            .insert(ts, power_w);
    }

    let node_timestamps = node_sample_timestamps_from_gpu_rows(gpu_rows);
    let mut total_joules = 0.0_f64;
    let mut total_covered_device_seconds = 0.0_f64;
    let mut interval_count = 0usize;
    let mut excluded_outage = false;
    let device_count = by_device.len();

    for ((node, _), samples) in &by_device {
        let (outages, unobserved_ticks) =
            gpu_node_coverage_gaps(node, &node_timestamps, coverage_events);
        let series: Vec<(u64, f64)> = samples.iter().map(|(&ts, &p)| (ts, p)).collect();
        for pair in series.windows(2) {
            let start = pair[0].0;
            let end = pair[1].0;
            if end <= start {
                continue;
            }
            if has_interior_gap(start, end, &unobserved_ticks) {
                excluded_outage = true;
                continue;
            }
            let overlap = uncovered_overlap_seconds(start, end, &outages);
            if overlap > 0 {
                excluded_outage = true;
            }
            let covered = (end - start).saturating_sub(overlap);
            if covered == 0 {
                continue;
            }
            let covered_f = covered as f64;
            total_joules += 0.5 * (pair[0].1 + pair[1].1) * covered_f;
            total_covered_device_seconds += covered_f;
            interval_count += 1;
        }
    }

    if interval_count == 0 || total_covered_device_seconds <= 0.0 {
        return (None, None, None, None);
    }

    let wh = total_joules / 3600.0;
    let mean_w = total_joules / total_covered_device_seconds;
    let outage_suffix = if excluded_outage {
        ", outage_excluded"
    } else {
        ""
    };
    (
        Some(round2(total_joules)),
        Some(round4(wh)),
        Some(round2(mean_w)),
        Some(format!(
            "trapezoidal_power_draw_w_covered ({device_count} physical GPU(s), {interval_count} intervals{outage_suffix})"
        )),
    )
}

fn round2(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

fn round4(value: f64) -> f64 {
    (value * 10_000.0).round() / 10_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::model::{SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind};
    use crate::job::record::write_submission_record;

    fn sample_record(tmpdir: &Path, job_id: &str, submitted_at: u64) -> SubmissionRecord {
        let compose = tmpdir.join("compose.yaml");
        fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
        let record = SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.into(),
            submitted_at,
            compose_file: compose,
            overlay_files: Vec::new(),
            submit_dir: tmpdir.to_path_buf(),
            script_path: tmpdir.join("job.sbatch"),
            cache_dir: tmpdir.join("cache"),
            runtime_root: None,
            batch_log: tmpdir.join(format!("hpc-compose-{job_id}.out")),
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
        write_submission_record(&record).expect("write record");
        record
    }

    #[test]
    fn telemetry_summary_integrates_transient_coverage_and_time_weighted_gpu_metrics() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9001", 1_765_100_000);
        let job_root = tmpdir.path().join(".hpc-compose/9001");
        let metrics_dir = job_root.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");

        fs::write(
            job_root.join("state.json"),
            serde_json::json!({
                "backend": "slurm",
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "services": [
                    {
                        "service_name": "server",
                        "started_at": 1_765_100_010u64,
                        "ready_at": 1_765_100_025u64,
                        "finished_at": 1_765_100_050u64,
                        "stop_reason": "completed_trigger"
                    },
                    {
                        "service_name": "client",
                        "started_at": 1_765_100_025u64,
                        "finished_at": 1_765_100_045u64,
                        "completed_successfully": true
                    }
                ]
            })
            .to_string(),
        )
        .expect("state");

        // full (10s) -> partial 1/2 (10s) -> full (20s) = 35s observed, 5s uncovered
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765100010,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false,\"reason\":null}\n",
                "{\"ts\":1765100020,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true,\"reason\":\"GPU samples covered 1/2 allocation nodes\"}\n",
                "{\"ts\":1765100030,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false,\"reason\":null}\n",
                "{\"ts\":1765100050,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false,\"reason\":null}\n"
            ),
        )
        .expect("coverage.jsonl");

        // GPU samples at t=10 (2% idle for 15s), t=25 (80% busy for 20s), t=45 (90%)
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"utilization_gpu\":\"2\",\"memory_used_mib\":\"1024\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:05Z\",\"node\":\"n0\",\"utilization_gpu\":\"80\",\"memory_used_mib\":\"12000\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:25Z\",\"node\":\"n0\",\"utilization_gpu\":\"90\",\"memory_used_mib\":\"10000\"}\n"
            ),
        )
        .expect("gpu.jsonl");

        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.queue_wait_seconds, Some(10));
        assert_eq!(summary.time_to_ready_seconds, Some(15));
        assert_eq!(summary.wall_seconds, Some(40));
        assert_eq!(summary.observed_seconds, 35.0);
        assert_eq!(summary.uncovered_seconds, 5.0);
        assert_eq!(summary.coverage_ratio, Some(0.88)); // 35/40 = 0.875 -> 0.88
        assert_eq!(summary.peak_gpu_memory_mib, Some(12000));
        assert_eq!(summary.idle_gpu_seconds, Some(15.0));
        assert!(
            summary
                .idle_gpu_basis
                .as_deref()
                .is_some_and(|b| b.contains("observed_gpu_intervals"))
        );
        let gpu = summary.gpu_util_pct.expect("gpu util");
        assert_eq!(gpu.min, Some(2.0));
        assert_eq!(gpu.max, Some(90.0));
        // time-weighted mean = (2*15 + 80*20) / 35 = 1630 / 35 = 46.57
        assert_eq!(gpu.mean, Some(46.57));
        assert_eq!(gpu.p95, Some(80.0));
        assert_eq!(gpu.sample_count, 3);
    }

    #[test]
    fn telemetry_summary_returns_none_when_no_data_exists() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9002", 0);
        assert_eq!(summarize_run_telemetry(&record), None);
    }

    #[test]
    fn telemetry_summary_cpu_interval_weighting_uses_preceding_delta_interval() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9003", 1_765_100_000);
        let metrics_dir = tmpdir.path().join(".hpc-compose/9003/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        // (0, null), (1, 100), (31, 0) -> 1s at 100%, 30s at 0% => mean = 100/31 = 3.23%, p95 = 0.0%
        fs::write(
            metrics_dir.join("cpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"cpu_util_pct\":null}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:41Z\",\"node\":\"n0\",\"cpu_util_pct\":100.0}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:11Z\",\"node\":\"n0\",\"cpu_util_pct\":0.0}\n"
            ),
        )
        .expect("cpu.jsonl");
        let summary = summarize_run_telemetry(&record).expect("summary");
        let cpu = summary.cpu_util_pct.expect("cpu summary");
        assert_eq!(cpu.mean, Some(3.23));
        assert_eq!(cpu.p95, Some(0.0));
        assert_eq!(cpu.min, Some(0.0));
        assert_eq!(cpu.max, Some(100.0));
        assert_eq!(cpu.sample_count, 2);
    }

    #[test]
    fn telemetry_summary_multi_gpu_idle_seconds_sums_per_device_and_excludes_outages() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9004", 1_765_100_000);
        let metrics_dir = tmpdir.path().join(".hpc-compose/9004/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        // 2 GPUs over [t=0, t=10]: GPU-0 at 0% (idle 10s), GPU-1 at 100% (idle 0s) => 10.0 idle GPU-s.
        // Then [t=10, t=20] is a recorded GPU outage (observed_nodes=0) so must NOT count as idle.
        // Then [t=20, t=30]: both GPUs at 0% => +20.0 idle GPU-s => total 30.0 idle GPU-s.
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093610,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093630,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"100\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\"}\n"
            ),
        )
        .expect("gpu.jsonl");
        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.idle_gpu_seconds, Some(30.0));
    }

    #[test]
    fn telemetry_summary_cpu_only_node_ignores_unobserved_gpu_collector_and_handles_clock_skew() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9005", 1_765_100_100);
        let job_root = tmpdir.path().join(".hpc-compose/9005");
        let metrics_dir = job_root.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        // Clock skew: started_at (100050) < submitted_at (100100) must not panic!
        fs::write(
            job_root.join("state.json"),
            r#"{"services":[{"service_name":"app","started_at":1765100050,"finished_at":1765100070}]}"#,
        )
        .expect("state");
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765100050,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true}\n",
                "{\"ts\":1765100070,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true}\n",
                "{\"ts\":1765100050,\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765100070,\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.queue_wait_seconds, None);
        assert_eq!(summary.observed_seconds, 20.0);
        assert_eq!(summary.uncovered_seconds, 0.0);
        assert_eq!(summary.coverage_ratio, Some(1.0));
    }

    #[test]
    fn telemetry_summary_uses_host_captured_at_over_delayed_service_start_for_queue_wait() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9006", 1_765_100_000);
        let job_root = tmpdir.path().join(".hpc-compose/9006");
        fs::create_dir_all(&job_root).expect("job root");
        // Allocation started at +12s (host.json), stage-in took 60s, service started at +72s.
        fs::write(
            job_root.join("host.json"),
            r#"{"schema_version":1,"captured_at_unix":1765100012}"#,
        )
        .expect("host.json");
        fs::write(
            job_root.join("state.json"),
            r#"{"services":[{"service_name":"app","started_at":1765100072,"finished_at":1765100102}]}"#,
        )
        .expect("state");
        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.queue_wait_seconds, Some(12));
    }

    #[test]
    fn telemetry_summary_integrates_trapezoidal_gpu_energy_excludes_outages_and_deduplicates_mig() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9007", 1_765_093_600);
        let metrics_dir = tmpdir.path().join(".hpc-compose/9007/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");

        // Coverage: [0,10] covered, [10,20] outage (observed_nodes=0), [20,30] covered.
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093610,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true,\"reason\":\"sampler_timeout\"}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093630,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");

        // Physical board GPU-0 has power_draw_w 100 -> 200 -> 300 -> 300 W.
        // Two child MIG slices also emit synthetic power_draw_w that MUST be ignored
        // so board energy is never multiplied by MIG slice count.
        // Energy: [0,10] = 0.5*(100+200)*10 = 1500 J; [10,20] excluded (outage);
        // [20,30] = 0.5*(300+300)*10 = 3000 J => total 4500.0 J (1.25 Wh), mean 225.0 W.
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"300.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.gpu_energy_joules, Some(4500.0));
        assert_eq!(summary.gpu_energy_wh, Some(1.25));
        assert_eq!(summary.gpu_power_mean_w, Some(225.0));
        let basis = summary.gpu_energy_basis.as_deref().unwrap_or_default();
        assert!(
            basis.contains("trapezoidal_power_draw_w_covered")
                && basis.contains("1 physical GPU(s)")
                && basis.contains("outage_excluded"),
            "unexpected gpu_energy_basis: {basis}"
        );
        // MIG deduplication: parent physical GPU's util/mem are skipped when child MIG slices report them.
        assert_eq!(summary.peak_gpu_memory_mib, Some(20000));
        let util = summary.gpu_util_pct.expect("gpu util");
        assert_eq!(util.mean, Some(50.0));
    }

    #[test]
    fn gpu_energy_and_idle_break_unobserved_remote_node_across_batch_only_fallback_tick() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9902", 1_765_093_600);
        let metrics_dir = record
            .submit_dir
            .join(".hpc-compose")
            .join(&record.job_id)
            .join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            metrics_dir.join("sampler_meta.json"),
            r#"{"schema_version":1,"interval_seconds":10,"collectors":["gpu"]}"#,
        )
        .expect("sampler_meta.json");

        // 2-node job:
        // t=0: n0 + n1 observed (allocation)
        // t=10: n0 only (batch_node degraded fallback -> n1 unobserved!)
        // t=20: n0 + n1 observed (allocation)
        // t=30: n0 + n1 observed (allocation)
        //
        // Expected energy:
        // - n0 (100W continuously over 0..10..20..30 = 30s): 3000 J
        // - n1 (200W at 0, gap at 10 so [0,20] is EXCLUDED, then [20,30] = 10s): 2000 J
        // Total = 5000 J (NOT 9000 J which would erroneously integrate n1 over [0,20]!).
        // Idle GPU seconds (all samples at 1% util <= 5%):
        // - n0: 30s, n1: 10s => total 40s (NOT 60s!).
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1765093610,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1765093630,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n1\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n1\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n1\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"200.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.gpu_energy_joules, Some(5000.0));
        assert_eq!(summary.idle_gpu_seconds, Some(40.0));
        assert!(
            summary
                .gpu_energy_basis
                .as_deref()
                .unwrap_or_default()
                .contains("outage_excluded")
        );
    }
}
