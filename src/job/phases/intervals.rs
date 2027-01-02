//! Pure interval algebra and per-device/per-node telemetry series extraction
//! and interval summarization for phase attribution.

use std::collections::BTreeMap;

use crate::job::analytics::parse_f64;
use crate::job::sampler_protocol::{
    CpuSampleRow, GpuDeviceSampleRow, MigCoveredParents, SamplerMetaFile,
};
use crate::job::telemetry_summary::{
    UtilizationSummary, is_mig_slice_row, round2, time_weighted_quantile,
};
use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;

pub(super) fn clip_intervals_to_window(
    intervals: &[(u64, u64)],
    window: (u64, u64),
) -> Vec<(u64, u64)> {
    let (w_start, w_end) = window;
    intervals
        .iter()
        .filter_map(|&(a, b)| {
            let lo = a.max(w_start);
            let hi = b.min(w_end);
            (hi > lo).then_some((lo, hi))
        })
        .collect()
}

pub(super) fn merge_intervals(raw: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut sorted: Vec<(u64, u64)> = raw.iter().copied().filter(|&(a, b)| b > a).collect();
    if sorted.is_empty() {
        return Vec::new();
    }
    sorted.sort_unstable();
    let mut merged = vec![sorted[0]];
    for (start, end) in sorted.into_iter().skip(1) {
        let last = merged.last_mut().expect("non-empty");
        if start <= last.1 {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }
    merged
}

pub(super) fn subtract_intervals(base: (u64, u64), excluded: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let (start, end) = base;
    if end <= start {
        return Vec::new();
    }
    let merged = merge_intervals(excluded);
    let mut out = Vec::new();
    let mut cursor = start;
    for (ex_s, ex_e) in merged {
        if ex_e <= cursor {
            continue;
        }
        if ex_s >= end {
            break;
        }
        if ex_s > cursor {
            out.push((cursor, ex_s.min(end)));
        }
        cursor = cursor.max(ex_e);
        if cursor >= end {
            break;
        }
    }
    if cursor < end {
        out.push((cursor, end));
    }
    out
}

pub(super) fn overlap_seconds(base: (u64, u64), merged_set: &[(u64, u64)]) -> u64 {
    let (start, end) = base;
    if end <= start {
        return 0;
    }
    let mut total = 0u64;
    for &(s, e) in merged_set {
        let lo = start.max(s);
        let hi = end.min(e);
        if hi > lo {
            total = total.saturating_add(hi - lo);
        }
    }
    total.min(end - start)
}

pub(super) fn nearest_power(series: &[(u64, f64)], target: u64) -> Option<f64> {
    series
        .iter()
        .min_by_key(|(ts, _)| ts.abs_diff(target))
        .map(|(_, p)| *p)
}

pub(super) fn build_physical_gpu_power_series(
    gpu_rows: &[GpuDeviceSampleRow],
) -> BTreeMap<(String, String), Vec<(u64, f64)>> {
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
    by_device
        .into_iter()
        .map(|(k, map)| (k, map.into_iter().collect()))
        .collect()
}

pub(super) fn build_gpu_util_series(
    gpu_rows: &[GpuDeviceSampleRow],
) -> BTreeMap<(String, String), Vec<(u64, f64)>> {
    let covered = MigCoveredParents::from_rows(gpu_rows);
    let mut by_device: BTreeMap<(String, String), BTreeMap<u64, f64>> = BTreeMap::new();
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        if covered.covers_utilization(row) {
            continue;
        }
        let Some(util) = row.utilization_gpu_reading().non_negative() else {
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
    by_device
        .into_iter()
        .map(|(k, map)| (k, map.into_iter().collect()))
        .collect()
}

pub(super) fn build_cpu_node_series(
    cpu_rows: &[CpuSampleRow],
) -> BTreeMap<String, Vec<(u64, Option<f64>)>> {
    let mut by_node: BTreeMap<String, Vec<(u64, Option<f64>)>> = BTreeMap::new();
    for row in cpu_rows {
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        let util = row.cpu_util_pct.filter(|v| v.is_finite());
        by_node
            .entry(row.node.clone().unwrap_or_default())
            .or_default()
            .push((ts, util));
    }
    for samples in by_node.values_mut() {
        samples.sort_by_key(|(ts, _)| *ts);
    }
    by_node
}

pub(super) fn integrate_phase_coverage(
    intervals: &[(u64, u64)],
    duration_s: f64,
    cov_windows: &[(u64, u64, f64)],
    meta: Option<&SamplerMetaFile>,
) -> Option<(f64, f64)> {
    if !cov_windows.is_empty() {
        let mut observed = 0.0;
        let mut uncovered = 0.0;
        for &(a, b) in intervals {
            for &(w_start, w_end, frac) in cov_windows {
                let lo = a.max(w_start);
                let hi = b.min(w_end);
                if hi > lo {
                    let dt = (hi - lo) as f64;
                    observed += dt * frac;
                    uncovered += dt * (1.0 - frac);
                }
            }
        }
        let accounted = observed + uncovered;
        if duration_s > accounted {
            uncovered += duration_s - accounted;
        }
        return Some((observed, uncovered));
    }

    // Legacy archive fallback without `coverage.jsonl`: only synthesize
    // coverage when `meta.json` actually recorded collector coverage; never
    // fabricate `1.0` (100% observed) when neither coverage events nor
    // collector coverage telemetry exist.
    let cov = meta.and_then(|m| {
        m.collectors
            .iter()
            .find(|c| c.collector_kind() == Some(MetricsCollector::Gpu))
            .or_else(|| {
                m.collectors
                    .iter()
                    .find(|c| c.collector_kind() == Some(MetricsCollector::Cpu))
            })
            .and_then(|c| c.coverage.as_ref())
    })?;
    let expected = cov.expected_nodes.max(1) as f64;
    let obs = (cov.observed_nodes as f64).min(expected);
    let frac = if !cov.degraded && obs >= expected {
        1.0
    } else if obs <= 0.0 {
        0.0
    } else {
        (obs / expected).clamp(0.0, 1.0)
    };
    Some((duration_s * frac, duration_s * (1.0 - frac)))
}

pub(super) fn peak_gpu_memory_in_intervals(
    gpu_rows: &[GpuDeviceSampleRow],
    intervals: &[(u64, u64)],
) -> Option<u64> {
    if intervals.is_empty() {
        return None;
    }
    let covered = MigCoveredParents::from_rows(gpu_rows);
    let mut peak: Option<u64> = None;
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        if !intervals.iter().any(|&(a, b)| ts >= a && ts <= b) {
            continue;
        }
        if covered.covers_memory_used(row) {
            continue;
        }
        if let Some(mem) = row.memory_used_mib_reading().as_u64_rounded() {
            peak = Some(peak.map_or(mem, |curr| curr.max(mem)));
        }
    }
    peak
}

pub(super) fn summarize_cpu_in_intervals(
    cpu_by_node: &BTreeMap<String, Vec<(u64, Option<f64>)>>,
    intervals: &[(u64, u64)],
) -> Option<UtilizationSummary> {
    if intervals.is_empty() {
        return None;
    }
    let mut weighted: Vec<(f64, f64)> = Vec::new();
    let mut min_v = f64::INFINITY;
    let mut max_v = f64::NEG_INFINITY;
    let mut sample_values: Vec<f64> = Vec::new();
    for samples in cpu_by_node.values() {
        for &(ts, util_opt) in samples {
            if let Some(u) = util_opt
                && intervals.iter().any(|&(a, b)| ts >= a && ts <= b)
            {
                min_v = min_v.min(u);
                max_v = max_v.max(u);
                sample_values.push(u);
            }
        }
        for pair in samples.windows(2) {
            let t0 = pair[0].0;
            let t1 = pair[1].0;
            if t1 <= t0 {
                continue;
            }
            let Some(u) = pair[1].1 else {
                continue;
            };
            for &(a, b) in intervals {
                let lo = t0.max(a);
                let hi = t1.min(b);
                if hi > lo {
                    weighted.push((u, (hi - lo) as f64));
                    min_v = min_v.min(u);
                    max_v = max_v.max(u);
                }
            }
        }
    }
    summarize_weighted(weighted, min_v, max_v, sample_values)
}

pub(super) fn summarize_weighted(
    weighted: Vec<(f64, f64)>,
    min_v: f64,
    max_v: f64,
    mut sample_values: Vec<f64>,
) -> Option<UtilizationSummary> {
    let total_weight: f64 = weighted.iter().map(|(_, w)| *w).sum();
    if total_weight <= 0.0 {
        if sample_values.is_empty() || !min_v.is_finite() || !max_v.is_finite() {
            return None;
        }
        let mean = sample_values.iter().sum::<f64>() / sample_values.len() as f64;
        sample_values.sort_by(f64::total_cmp);
        let idx = ((sample_values.len() as f64 * 0.95).ceil() as usize)
            .saturating_sub(1)
            .min(sample_values.len() - 1);
        return Some(UtilizationSummary {
            min: Some(round2(min_v)),
            mean: Some(round2(mean)),
            p95: Some(round2(sample_values[idx])),
            max: Some(round2(max_v)),
            sample_count: sample_values.len(),
        });
    }
    let mean = weighted.iter().map(|(v, w)| v * w).sum::<f64>() / total_weight;
    let p95 = time_weighted_quantile(&weighted, 0.95).unwrap_or(max_v);
    Some(UtilizationSummary {
        min: Some(round2(min_v)),
        mean: Some(round2(mean)),
        p95: Some(round2(p95)),
        max: Some(round2(max_v)),
        sample_count: sample_values.len().max(weighted.len()),
    })
}
