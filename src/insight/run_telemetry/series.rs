//! Time-aligned fleet series assembly, deterministic pre-bucketing,
//! time-weighted metric percentiles, sampling density summaries, and pattern
//! detector input projection.

use std::collections::{BTreeMap, BTreeSet};

use crate::insight::patterns::{DevicePoint, PatternTick};
use crate::job::{
    CpuSampleRow, GpuDeviceSampleRow, coverage_event_credited_seconds, credited_stretch_f64,
    primary_collector_sample_count, time_weighted_quantile,
};
use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;

use super::uptime::longest_outage_seconds;
use super::{
    AlignedTick, CoverageWindow, DeviceSeries, FleetCapacity, MetricPercentiles, SamplingSummary,
    TickBucket, best_observed_fraction, coverage_at, percentile_linear, round2, round4,
    sorted_percentile, tick_has_partial_node_coverage,
};

/// Number of distinct sample timestamps above which the aligned series is
/// deterministically pre-bucketed to `(min, mean, max)` buckets, so a long
/// run stays small on every surface.
pub(super) const PREBUCKET_TICK_THRESHOLD: usize = 50_000;
pub(super) const PREBUCKET_TARGET_BUCKETS: usize = 4_000;

/// Plotted ticks and the full-resolution measurements from which they came.
pub(super) struct AlignedTicksBuild {
    pub(super) ticks: Vec<AlignedTick>,
    pub(super) prebucketed: bool,
    pub(super) raw_tick_count: usize,
    pub(super) percentiles: MetricPercentiles,
    pub(super) fleet_capacity: BTreeMap<u64, FleetCapacity>,
}

/// Aggregates GPU and CPU rows into one fleet tick per sample timestamp via
/// `sampler_protocol::FleetTick`, inserting explicit all-`None` markers where
/// samples are missing or an outage lies between two ticks.
pub(super) fn build_aligned_ticks(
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
pub(super) fn prebucket_aligned_ticks(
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

/// Time-weighted percentile matching `job::telemetry_summary::summarize_series`:
/// pairs consecutive observed ticks with weight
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

pub(super) fn build_metric_percentiles(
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
    // from the MiB measurement rather than double-rounding.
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
pub(super) fn fleet_capacity_by_ts(
    gpu_rows: &[GpuDeviceSampleRow],
) -> BTreeMap<u64, FleetCapacity> {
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
pub(super) fn build_sampling_summary(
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
pub(super) fn build_pattern_inputs(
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
pub(super) fn nearest_distance(stamps: &[u64], ts: u64) -> u64 {
    let idx = stamps.partition_point(|&stamp| stamp < ts);
    let after = stamps.get(idx).map(|&stamp| stamp - ts);
    let before = idx.checked_sub(1).map(|i| ts - stamps[i]);
    after.into_iter().chain(before).min().unwrap_or(u64::MAX)
}

/// Median spacing of observed ticks in whole seconds (for pre-bucketed runs,
/// whose ticks are coarser than the sampler interval).
pub(super) fn median_tick_spacing(ticks: &[AlignedTick]) -> Option<u64> {
    let spacings: Vec<f64> = ticks
        .windows(2)
        .map(|pair| pair[1].ts_unix.saturating_sub(pair[0].ts_unix) as f64)
        .filter(|dt| *dt > 0.0)
        .collect();
    percentile_linear(&spacings, 50.0).map(|dt| (dt.round() as u64).max(1))
}
