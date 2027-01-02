//! Per-device idle GPU time and trapezoidal physical-GPU energy integration
//! excluding interior coverage gaps and stalled sample intervals.

use std::collections::{BTreeMap, BTreeSet};

use crate::job::sampler_protocol::GpuDeviceSampleRow;
use crate::job::telemetry::CoverageEvent;
use crate::spec::MetricsCollector;

use super::coverage::{
    credited_sample_pair, has_interior_gap, subtract_outage_intervals, uncovered_overlap_seconds,
};
use super::gpu_table::{NodeCoverageGaps, ParsedGpuTable, sort_dedup_last_by_ts};
use super::{DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, clip_interval, round2, round4};

pub(super) struct IdleGpuRollup {
    pub(super) idle_gpu_seconds: Option<f64>,
    pub(super) observed_gpu_device_seconds: Option<f64>,
    pub(super) idle_gpu_basis: Option<String>,
    pub(super) idle_samples_stalled: bool,
}

/// Total observed GPU device-seconds across the exact same covered intervals
/// integrated for `idle_gpu_seconds`. Used by trend totals so `LowerBound` runs
/// never credit GPU outage gaps as active GPU-hours even when other collectors
/// (such as `coverage.jsonl` or `cpu.jsonl`) kept emitting rows.
pub(in crate::job) fn observed_gpu_utilization_device_seconds(
    gpu_rows: &[GpuDeviceSampleRow],
    coverage_events: &[CoverageEvent],
    sampler_interval_seconds: Option<u64>,
) -> Option<f64> {
    let parsed_gpu = ParsedGpuTable::from_rows(gpu_rows);
    compute_idle_gpu_seconds_parsed(
        &parsed_gpu,
        coverage_events,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        sampler_interval_seconds,
        None,
    )
    .observed_gpu_device_seconds
}

pub(super) fn compute_idle_gpu_seconds_parsed(
    parsed_gpu: &ParsedGpuTable<'_>,
    coverage_events: &[CoverageEvent],
    threshold_pct: f64,
    sampler_interval_seconds: Option<u64>,
    window: Option<(u64, u64)>,
) -> IdleGpuRollup {
    let mut by_device: BTreeMap<(u32, u32), Vec<(u64, f64)>> = BTreeMap::new();
    for row in &parsed_gpu.rows {
        let Some(ts) = row.ts else {
            continue;
        };
        if row.skip_util {
            continue;
        }
        let Some(util) = row.util else {
            continue;
        };
        by_device
            .entry((row.node, row.device))
            .or_default()
            .push((ts, util));
    }

    let mut sorted_gpu_events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|e| e.collector_kind() == Some(MetricsCollector::Gpu))
        .collect();
    sorted_gpu_events.sort_by_key(|e| e.ts);
    let mut node_gaps_cache: BTreeMap<u32, NodeCoverageGaps> = BTreeMap::new();

    let mut idle_seconds = 0.0;
    let mut observed_device_seconds = 0.0;
    let mut interval_count = 0usize;
    let mut stalled_stretch = false;
    let mut active_devices: BTreeSet<(u32, u32)> = BTreeSet::new();
    let total_devices = by_device.len();
    for ((node_id, dev_id), mut series) in by_device {
        sort_dedup_last_by_ts(&mut series);
        let (outages, unobserved_ticks) = node_gaps_cache
            .entry(node_id)
            .or_insert_with(|| parsed_gpu.node_coverage_gaps(node_id, &sorted_gpu_events));
        for pair in series.windows(2) {
            let start = pair[0].0;
            let end = pair[1].0;
            if end <= start {
                continue;
            }
            if has_interior_gap(start, end, unobserved_ticks) {
                continue;
            }
            let (credited_end, stalled) =
                credited_sample_pair(start, end, sampler_interval_seconds);
            if stalled && clip_interval(credited_end, end, window).is_some() {
                stalled_stretch = true;
            }
            let Some((seg_start, seg_end)) = clip_interval(start, credited_end, window) else {
                continue;
            };
            let covered = (seg_end - seg_start)
                .saturating_sub(uncovered_overlap_seconds(seg_start, seg_end, outages));
            if covered == 0 {
                continue;
            }
            interval_count += 1;
            active_devices.insert((node_id, dev_id));
            observed_device_seconds += covered as f64;
            if pair[0].1 <= threshold_pct {
                idle_seconds += covered as f64;
            }
        }
    }
    if interval_count == 0 {
        return IdleGpuRollup {
            idle_gpu_seconds: None,
            observed_gpu_device_seconds: None,
            idle_gpu_basis: None,
            idle_samples_stalled: stalled_stretch,
        };
    }
    let device_count = if window.is_some() {
        active_devices.len()
    } else {
        total_devices
    };
    IdleGpuRollup {
        idle_gpu_seconds: Some(round2(idle_seconds)),
        observed_gpu_device_seconds: Some(round2(observed_device_seconds)),
        idle_gpu_basis: Some(format!(
            "observed_gpu_intervals (util <= {threshold_pct:.0}%, per-device time-weighted across {device_count} GPU(s) and {interval_count} intervals)"
        )),
        idle_samples_stalled: stalled_stretch,
    }
}

pub(super) struct GpuEnergyRollup {
    pub(super) gpu_energy_joules: Option<f64>,
    pub(super) gpu_energy_wh: Option<f64>,
    pub(super) gpu_power_mean_w: Option<f64>,
    pub(super) gpu_power_paired_wall_seconds: Option<f64>,
    pub(super) gpu_energy_basis: Option<String>,
    pub(super) power_samples_stalled: bool,
}

fn union_interval_seconds(intervals: &mut [(u64, u64)]) -> f64 {
    if intervals.is_empty() {
        return 0.0;
    }
    intervals.sort_by_key(|&(start, end)| (start, end));
    let mut total = 0_u64;
    let mut cur_start = intervals[0].0;
    let mut cur_end = intervals[0].1;
    for &(start, end) in &intervals[1..] {
        if end <= start {
            continue;
        }
        if start <= cur_end {
            cur_end = cur_end.max(end);
        } else {
            total = total.saturating_add(cur_end.saturating_sub(cur_start));
            cur_start = start;
            cur_end = end;
        }
    }
    total = total.saturating_add(cur_end.saturating_sub(cur_start));
    total as f64
}

pub(super) fn compute_gpu_energy_parsed(
    parsed_gpu: &ParsedGpuTable<'_>,
    coverage_events: &[CoverageEvent],
    sampler_interval_seconds: Option<u64>,
    window: Option<(u64, u64)>,
) -> GpuEnergyRollup {
    let mut by_device: BTreeMap<(u32, u32), Vec<(u64, f64)>> = BTreeMap::new();
    for row in &parsed_gpu.rows {
        if row.is_mig {
            continue;
        }
        let Some(ts) = row.ts else {
            continue;
        };
        let Some(power_w) = row.power_w else {
            continue;
        };
        by_device
            .entry((row.node, row.device))
            .or_default()
            .push((ts, power_w));
    }

    let mut sorted_gpu_events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|e| e.collector_kind() == Some(MetricsCollector::Gpu))
        .collect();
    sorted_gpu_events.sort_by_key(|e| e.ts);
    let mut node_gaps_cache: BTreeMap<u32, NodeCoverageGaps> = BTreeMap::new();

    let mut total_joules = 0.0_f64;
    let mut total_covered_device_seconds = 0.0_f64;
    let mut paired_wall_intervals: Vec<(u64, u64)> = Vec::new();
    let mut interval_count = 0usize;
    let mut excluded_outage = false;
    let mut stalled_stretch = false;
    let mut active_devices: BTreeSet<(u32, u32)> = BTreeSet::new();
    let total_devices = by_device.len();

    for ((node_id, dev_id), mut series) in by_device {
        sort_dedup_last_by_ts(&mut series);
        let (outages, unobserved_ticks) = node_gaps_cache
            .entry(node_id)
            .or_insert_with(|| parsed_gpu.node_coverage_gaps(node_id, &sorted_gpu_events));
        for pair in series.windows(2) {
            let start = pair[0].0;
            let end = pair[1].0;
            if end <= start {
                continue;
            }
            if has_interior_gap(start, end, unobserved_ticks) {
                if clip_interval(start, end, window).is_some() {
                    excluded_outage = true;
                }
                continue;
            }
            let (credited_end, stalled) =
                credited_sample_pair(start, end, sampler_interval_seconds);
            let stall_in_window = stalled && clip_interval(credited_end, end, window).is_some();
            if stall_in_window {
                excluded_outage = true;
                stalled_stretch = true;
            }
            let Some((seg_start, seg_end)) = clip_interval(start, credited_end, window) else {
                continue;
            };
            if window.is_none() {
                let covered_segs = subtract_outage_intervals(start, credited_end, outages);
                let covered: u64 = covered_segs.iter().map(|(a, b)| b - a).sum();
                if covered < (credited_end - start) {
                    excluded_outage = true;
                }
                if covered == 0 {
                    continue;
                }
                let covered_f = covered as f64;
                // Nobody saw the power during a stall, so the earlier sample is
                // held instead of drawing a line to the sample after it.
                let later_power = if stalled { pair[0].1 } else { pair[1].1 };
                total_joules += 0.5 * (pair[0].1 + later_power) * covered_f;
                total_covered_device_seconds += covered_f;
                paired_wall_intervals.extend(covered_segs);
                interval_count += 1;
                active_devices.insert((node_id, dev_id));
            } else {
                let covered_segs = subtract_outage_intervals(seg_start, seg_end, outages);
                let covered_len: u64 = covered_segs.iter().map(|(a, b)| b - a).sum();
                if covered_len < (seg_end - seg_start) {
                    excluded_outage = true;
                }
                if covered_len == 0 {
                    continue;
                }
                let span_f = (end - start) as f64;
                for &(a, b) in &covered_segs {
                    let dt = (b - a) as f64;
                    let (pa, pb) = if stalled {
                        (pair[0].1, pair[0].1)
                    } else {
                        let fa = (a - start) as f64 / span_f;
                        let fb = (b - start) as f64 / span_f;
                        (
                            pair[0].1 + (pair[1].1 - pair[0].1) * fa,
                            pair[0].1 + (pair[1].1 - pair[0].1) * fb,
                        )
                    };
                    total_joules += 0.5 * (pa + pb) * dt;
                    total_covered_device_seconds += dt;
                }
                paired_wall_intervals.extend(covered_segs);
                interval_count += 1;
                active_devices.insert((node_id, dev_id));
            }
        }
    }

    if interval_count == 0 || total_covered_device_seconds <= 0.0 {
        return GpuEnergyRollup {
            gpu_energy_joules: None,
            gpu_energy_wh: None,
            gpu_power_mean_w: None,
            gpu_power_paired_wall_seconds: None,
            gpu_energy_basis: None,
            power_samples_stalled: stalled_stretch,
        };
    }

    let device_count = if window.is_some() {
        active_devices.len()
    } else {
        total_devices
    };
    let wh = total_joules / 3600.0;
    let mean_w = total_joules / total_covered_device_seconds;
    let paired_wall_s = union_interval_seconds(&mut paired_wall_intervals);
    let outage_suffix = if excluded_outage {
        ", outage_excluded"
    } else {
        ""
    };
    GpuEnergyRollup {
        gpu_energy_joules: Some(round2(total_joules)),
        gpu_energy_wh: Some(round4(wh)),
        gpu_power_mean_w: Some(round2(mean_w)),
        gpu_power_paired_wall_seconds: Some(round2(paired_wall_s)),
        gpu_energy_basis: Some(format!(
            "trapezoidal_power_draw_w_covered ({device_count} physical GPU(s), {interval_count} intervals{outage_suffix})"
        )),
        power_samples_stalled: stalled_stretch,
    }
}
