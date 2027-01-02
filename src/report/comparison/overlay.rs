//! Phase-aligned telemetry overlay resampling, shared-phase anchor selection,
//! per-level mean traces, and run-overlap diagnostics.

use std::collections::{BTreeMap, BTreeSet};

use crate::insight::run_telemetry::{AlignedTick, best_observed_fraction, coverage_at, round2};

use super::super::series::SingleRunReportModel;
use super::model::{
    AlignedOverlayRun, GroupMeanSeries, OverlapNote, OverlayMetricKind, PhaseAlignedOverlay,
    RunInclusionStatus,
};

/// Phases that frame a run rather than do its work.
const NON_ACTIVE_PHASES: [&str; 4] = ["queue", "boot_to_ready", "teardown", "unobserved_tail"];

/// Framing phases that must never be chosen as the default timeline alignment
/// anchor (falling back to `job_start` instead of aligning unrelated runs on a
/// 4-second `teardown` window).
const EXCLUDED_DEFAULT_ANCHOR_PHASES: [&str; 3] = ["queue", "teardown", "unobserved_tail"];

/// One main-track phase seen in at least two runs.
pub(super) struct SharedPhase {
    pub(super) name: String,
    /// Runs (by index) that contain the phase.
    pub(super) run_indices: Vec<usize>,
    pub(super) mean_duration_s: f64,
}

/// Main-track phases present in at least two runs, in declared order (the
/// order in which they first start across the runs).
pub(super) fn shared_phases(runs: &[SingleRunReportModel]) -> Vec<SharedPhase> {
    let mut order: Vec<String> = Vec::new();
    let mut seen_in: BTreeMap<String, Vec<(usize, f64)>> = BTreeMap::new();
    for (idx, run) in runs.iter().enumerate() {
        let mut bands: Vec<_> = run
            .phase_bands
            .iter()
            .filter(|b| b.track == "main")
            .collect();
        bands.sort_by_key(|b| b.start_unix);
        let mut seen = BTreeSet::new();
        for band in bands {
            if !seen.insert(band.name.as_str()) {
                continue;
            }
            if !order.contains(&band.name) {
                order.push(band.name.clone());
            }
            seen_in
                .entry(band.name.clone())
                .or_default()
                .push((idx, band.duration_seconds));
        }
    }
    order
        .into_iter()
        .filter_map(|name| {
            let entries = seen_in.remove(&name)?;
            (entries.len() >= 2).then(|| SharedPhase {
                mean_duration_s: entries.iter().map(|(_, d)| d).sum::<f64>() / entries.len() as f64,
                run_indices: entries.into_iter().map(|(idx, _)| idx).collect(),
                name,
            })
        })
        .collect()
}

/// Default overlay anchor: the longest shared phase that does the run's work,
/// preferring phases every included run has; `boot_to_ready` only when no
/// active phase is shared, and `job_start` when runs share only `teardown`,
/// `queue`, or `unobserved_tail`.
pub(super) fn default_anchor(phases: &[SharedPhase], included: &[bool]) -> String {
    let in_all_included = |phase: &SharedPhase| {
        included
            .iter()
            .enumerate()
            .filter(|(_, inc)| **inc)
            .all(|(idx, _)| phase.run_indices.contains(&idx))
    };
    let is_active = |phase: &SharedPhase| !NON_ACTIVE_PHASES.contains(&phase.name.as_str());
    phases
        .iter()
        .enumerate()
        .filter(|(_, phase)| !EXCLUDED_DEFAULT_ANCHOR_PHASES.contains(&phase.name.as_str()))
        .max_by(|(ia, a), (ib, b)| {
            (in_all_included(a), is_active(a))
                .cmp(&(in_all_included(b), is_active(b)))
                .then_with(|| a.mean_duration_s.total_cmp(&b.mean_duration_s))
                // Earlier declared phases win ties.
                .then_with(|| ib.cmp(ia))
        })
        .map(|(_, phase)| format!("phase:{}", phase.name))
        .unwrap_or_else(|| "job_start".to_string())
}

/// Element-wise mean of several equally long traces, only where every trace
/// has a value: a line labelled "mean of 3 runs" is the mean of three runs
/// wherever it is drawn, and it ends where the shortest run ends.
pub(super) fn mean_trace(traces: &[&Vec<Option<f64>>], len: usize) -> Vec<Option<f64>> {
    (0..len)
        .map(|i| {
            let values: Option<Vec<f64>> =
                traces.iter().map(|t| t.get(i).copied().flatten()).collect();
            values
                .filter(|values| !values.is_empty())
                .map(|values| round2(values.iter().sum::<f64>() / values.len() as f64))
        })
        .collect()
}

/// Mean traces of the counted runs of every level that has one drawn;
/// `level_of` names the level of a run by its position in `levels`.
pub(super) fn level_means(
    aligned: &[AlignedOverlayRun],
    levels: &[String],
    level_of: impl Fn(&AlignedOverlayRun) -> Option<usize>,
) -> Vec<GroupMeanSeries> {
    levels
        .iter()
        .enumerate()
        .filter_map(|(series_index, level)| {
            let members: Vec<&AlignedOverlayRun> = aligned
                .iter()
                .filter(|run| run.included_by_default && level_of(run) == Some(series_index))
                .collect();
            let len = members.first()?.gpu_util_pct.len();
            let traces = |pick: fn(&AlignedOverlayRun) -> &Vec<Option<f64>>| {
                let picked: Vec<&Vec<Option<f64>>> = members.iter().map(|r| pick(r)).collect();
                mean_trace(&picked, len)
            };
            Some(GroupMeanSeries {
                factor_level: level.clone(),
                series_index,
                gpu_util_pct: traces(|r| &r.gpu_util_pct),
                gpu_power_w: traces(|r| &r.gpu_power_w),
                vram_used_gib: traces(|r| &r.vram_used_gib),
            })
        })
        .collect()
}

/// Notes for runs whose traces of one metric are identical (at least two
/// observed points), whose lines would otherwise hide each other.
pub(super) fn overlap_notes(runs: &[AlignedOverlayRun]) -> Vec<OverlapNote> {
    type Pick = fn(&AlignedOverlayRun) -> &Vec<Option<f64>>;
    let metrics: [(OverlayMetricKind, &str, Pick); 3] = [
        (OverlayMetricKind::GpuUtilPct, "GPU %", |r| &r.gpu_util_pct),
        (OverlayMetricKind::GpuPowerW, "Power W", |r| &r.gpu_power_w),
        (OverlayMetricKind::VramUsedGib, "VRAM GiB", |r| {
            &r.vram_used_gib
        }),
    ];
    let mut notes = Vec::new();
    for (metric, label, pick) in metrics {
        let mut clusters: Vec<(&Vec<Option<f64>>, Vec<&str>)> = Vec::new();
        for run in runs {
            let trace = pick(run);
            if trace.iter().flatten().count() < 2 {
                continue;
            }
            match clusters.iter_mut().find(|(t, _)| *t == trace) {
                Some((_, ids)) => ids.push(run.job_id.as_str()),
                None => clusters.push((trace, vec![run.job_id.as_str()])),
            }
        }
        for (_, ids) in clusters.into_iter().filter(|(_, ids)| ids.len() >= 2) {
            let listed = match ids.as_slice() {
                [a, b] => format!("{a} and {b}"),
                [rest @ .., last] => format!("{}, and {last}", rest.join(", ")),
                [] => continue,
            };
            notes.push(OverlapNote {
                metric,
                text: format!("Runs {listed} have identical {label} traces; their lines overlap."),
            });
        }
    }
    notes
}

/// Find the closest observation in the sorted, disjoint sample intervals.
/// A reduced point represents its whole bucket. Outside that span the same
/// cadence limit as for raw observations applies, with ties going to the left.
/// Nothing is carried past the end of the run.
fn nearest_overlay_tick(run: &SingleRunReportModel, target: u64) -> Option<&AlignedTick> {
    if target > run.t_end_unix {
        return None;
    }
    if coverage_at(&run.coverage_windows, target)
        .is_some_and(|w| w.collector == "gpu" && w.observed_fraction <= 0.0 && target < w.end_unix)
    {
        return None;
    }
    let ticks = &run.ticks;
    let after = ticks.partition_point(|tick| tick.start_unix() <= target);
    let before = after.checked_sub(1).and_then(|i| ticks.get(i));
    let left = before.map(|tick| (target.saturating_sub(tick.end_unix()), tick));
    let right = ticks
        .get(after)
        .map(|tick| (tick.start_unix() - target, tick));
    left.into_iter()
        .chain(right)
        .min_by_key(|&(distance, _)| distance)
        .filter(|&(distance, _)| distance <= run.interval_seconds)
        .map(|(_, tick)| tick)
}

pub(super) fn build_phase_aligned_overlay(
    runs: &[SingleRunReportModel],
    inclusions: &[RunInclusionStatus],
    factor_levels: &[String],
) -> PhaseAlignedOverlay {
    let phases = shared_phases(runs);
    let mut available_anchors = vec!["job_start".to_string(), "all_services_ready".to_string()];
    available_anchors.extend(phases.iter().map(|p| format!("phase:{}", p.name)));
    let included: Vec<bool> = inclusions.iter().map(|r| r.included_by_default).collect();
    let anchor_label = default_anchor(&phases, &included);

    // Coarsest interval among included runs (or all runs if none included).
    let coarsest_interval = runs
        .iter()
        .zip(inclusions.iter())
        .filter(|(_, inc)| inc.included_by_default)
        .map(|(r, _)| r.interval_seconds)
        .max()
        .or_else(|| runs.iter().map(|r| r.interval_seconds).max())
        .unwrap_or(5)
        .max(1);

    let anchors: Vec<Option<u64>> = runs
        .iter()
        .map(|r| resolve_anchor_unix(r, &anchor_label))
        .collect();
    let missing_anchor_job_ids: Vec<String> = runs
        .iter()
        .zip(anchors.iter())
        .filter(|(_, anchor)| anchor.is_none())
        .map(|(r, _)| r.job_id.clone())
        .collect();

    let max_span_s = runs
        .iter()
        .zip(anchors.iter())
        .filter_map(|(r, &a)| a.map(|anchor_unix| r.t_end_unix.saturating_sub(anchor_unix)))
        .max()
        .unwrap_or(0);

    // Keep an explicit break even if an outage falls between grid points.
    let grid_step = max_span_s.div_ceil(4_000).max(coarsest_interval);
    let steps = (max_span_s / grid_step) as usize;
    let mut grid = (0..=steps)
        .map(|i| i as u64 * grid_step)
        .collect::<Vec<_>>();
    grid.push(max_span_s);
    for (run, &anchor) in runs.iter().zip(&anchors) {
        let Some(anchor) = anchor else { continue };
        let best_cov = best_observed_fraction(&run.coverage_windows);
        let mut in_partial = false;
        for tick in &run.ticks {
            let partial = tick.has_partial_node_coverage(&run.coverage_windows, best_cov);
            if (tick.is_gap_marker() || (partial && !in_partial))
                && let Some(t) = tick.ts_unix.checked_sub(anchor)
                && t <= max_span_s
            {
                grid.push(t);
            }
            in_partial = partial;
        }
        // A CPU collector can keep writing through a GPU outage. In that case
        // there is no all-empty marker, so retain the first missed GPU tick.
        let mut in_outage = false;
        for window in &run.coverage_windows {
            let missing = window.collector == "gpu" && window.observed_fraction <= 0.0;
            if missing
                && !in_outage
                && let Some(t) = window.start_unix.checked_sub(anchor)
                && t <= max_span_s
            {
                grid.push(t);
            }
            in_outage = missing;
        }
    }
    grid.sort_unstable();
    grid.dedup();
    let grid_rel_s: Vec<f64> = grid.into_iter().map(|t| t as f64).collect();

    let aligned_runs: Vec<AlignedOverlayRun> = runs
        .iter()
        .zip(inclusions.iter())
        .zip(anchors.iter())
        .filter_map(|((run, inc), &anchor_unix)| {
            let anchor_unix = anchor_unix?;
            let mut gpu_util = Vec::with_capacity(grid_rel_s.len());
            let mut gpu_power = Vec::with_capacity(grid_rel_s.len());
            let mut vram = Vec::with_capacity(grid_rel_s.len());
            for &rel in &grid_rel_s {
                let target_ts = anchor_unix.saturating_add(rel as u64);
                let nearest = nearest_overlay_tick(run, target_ts);
                gpu_util.push(nearest.and_then(|t| t.gpu_util_mean_pct));
                gpu_power.push(nearest.and_then(|t| t.gpu_power_total_w));
                vram.push(
                    nearest
                        .and_then(|t| t.vram_used_mib)
                        .map(|mib| round2(mib / 1024.0)),
                );
            }
            Some(AlignedOverlayRun {
                job_id: run.job_id.clone(),
                included_by_default: inc.included_by_default,
                factor_value: inc.factor_value.clone(),
                anchor_unix,
                gpu_util_pct: gpu_util,
                gpu_power_w: gpu_power,
                vram_used_gib: vram,
            })
        })
        .collect();

    let group_means = level_means(&aligned_runs, factor_levels, |run| {
        factor_levels
            .iter()
            .position(|level| run.factor_value.as_ref() == Some(level))
    });
    let overlap_notes = overlap_notes(&aligned_runs);

    PhaseAlignedOverlay {
        anchor_label,
        available_anchors,
        sampler_interval_seconds: coarsest_interval,
        resample_interval_seconds: grid_step,
        grid_rel_s,
        factor_levels: factor_levels.to_vec(),
        runs: aligned_runs,
        group_means,
        overlap_notes,
        missing_anchor_job_ids,
    }
}

pub(in super::super) fn resolve_anchor_unix(
    run: &SingleRunReportModel,
    anchor: &str,
) -> Option<u64> {
    if anchor == "job_start" {
        return Some(run.t0_unix);
    }
    if let Some(phase_name) = anchor.strip_prefix("phase:") {
        return run
            .phase_bands
            .iter()
            .find(|b| b.track == "main" && b.name == phase_name)
            .map(|band| band.start_unix);
    }
    if anchor == "all_services_ready" {
        // A run in which a service with a readiness probe never reported
        // ready has no such moment: it is left out of the overlay instead
        // of being aligned on the services that did come up.
        if run
            .service_lanes
            .iter()
            .any(|lane| lane.readiness_probe == Some(true) && lane.ready_rel_s.is_none())
        {
            return None;
        }
        return run
            .service_lanes
            .iter()
            .filter_map(|s| s.ready_rel_s)
            .reduce(f64::max)
            .map(|max_ready| run.t0_unix + max_ready.max(0.0) as u64);
    }
    None
}
