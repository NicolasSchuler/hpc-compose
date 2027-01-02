//! Per-device GPU utilization heatmap bucketing and MIG board annotations.

use std::collections::{BTreeMap, BTreeSet};

use crate::insight::patterns::{
    DeviceActiveMean, IMBALANCE_LAG_PP, PatternFinding, device_on_node,
};
use crate::insight::run_telemetry::{
    CoverageWindow, DeviceSeries, MigBoard, percentile_linear, round2,
};

use super::model::DeviceHeatmapRow;

/// Upper bound on time buckets per row of the node × GPU heatmap.
const HEATMAP_MAX_BUCKETS: usize = 96;

/// One heatmap row per device series, in the order of `series`. The mean,
/// the p95 and the below-median lagging test come from `active_means`, the
/// per-device statistics the uneven-GPU-utilization finding is built on, so
/// the heatmap and the finding never state different means for one GPU. A row
/// is labelled with the display name of its device, the name the finding
/// uses.
pub(super) fn build_device_heatmap(
    series: &[DeviceSeries],
    active_means: &[DeviceActiveMean],
    coverage_windows: &[CoverageWindow],
    t0_unix: u64,
    t_end_unix: u64,
    interval_seconds: u64,
    diagnostics: &[PatternFinding],
) -> Vec<DeviceHeatmapRow> {
    if series.is_empty() {
        return Vec::new();
    }
    let span = t_end_unix.saturating_sub(t0_unix).max(1) as f64;
    let interval = interval_seconds.max(1) as f64;
    let bucket_count = ((span / interval).ceil() as usize).clamp(1, HEATMAP_MAX_BUCKETS);
    let outages: Vec<(f64, f64)> = coverage_windows
        .iter()
        .filter(|w| w.observed_fraction <= 0.0)
        .map(|w| (w.start_rel_s, w.end_rel_s))
        .collect();
    let flagged: BTreeSet<&str> = diagnostics
        .iter()
        .filter(|finding| finding.id == "gpu_imbalance")
        .flat_map(|finding| finding.evidence.iter())
        .filter(|(label, _)| label == "lagging")
        .map(|(_, value)| value.as_str())
        .collect();
    let active_by_device: BTreeMap<(&str, &str), &DeviceActiveMean> = active_means
        .iter()
        .map(|active| ((active.node.as_str(), active.device.as_str()), active))
        .collect();
    let observed_means: Vec<f64> = active_means.iter().map(|active| active.mean_pct).collect();
    let median_mean = if observed_means.len() >= 2 {
        percentile_linear(&observed_means, 50.0)
    } else {
        None
    };
    let grid = HeatmapGrid {
        t0_unix,
        span,
        bucket_count,
        interval,
    };
    series
        .iter()
        .map(|device| {
            let active = active_by_device.get(&(device.node.as_str(), device.device.as_str()));
            let mean_pct = active.map(|active| active.mean_pct);
            let below_median = matches!(
                (median_mean, mean_pct),
                (Some(median), Some(mean)) if median - mean >= IMBALANCE_LAG_PP
            );
            DeviceHeatmapRow {
                label: heatmap_device_label(&device.node, &device.name),
                buckets: grid.bucket(&device.samples, &outages),
                mean_pct: mean_pct.map(round2),
                p95_pct: active.map(|active| round2(active.p95_pct)),
                lagging: below_median
                    || flagged.contains(device_on_node(&device.node, &device.name).as_str()),
                mig_board: false,
                mig_slices: None,
            }
        })
        .collect()
}

/// Marks the heatmap rows of the MIG-enabled boards and states their slices.
/// `rows` are the rows [`build_device_heatmap`] gave for `series`, in the same
/// order.
pub(super) fn mark_mig_boards(
    rows: &mut [DeviceHeatmapRow],
    series: &[DeviceSeries],
    mig_boards: &[MigBoard],
) {
    for (row, device) in rows.iter_mut().zip(series) {
        let Some(board) = mig_boards
            .iter()
            .find(|board| board.node == device.node && board.device == device.device)
        else {
            continue;
        };
        row.mig_board = true;
        row.mig_slices = format_mig_slices(&board.slices_by_profile);
    }
}

/// The slices of a MIG-enabled board by profile, such as `2 × 3g.40gb` or
/// `1 × 3g.40gb + 2 × 1g.10gb`; `None` when no profile was recorded.
pub(super) fn format_mig_slices(slices_by_profile: &[(String, usize)]) -> Option<String> {
    if slices_by_profile.is_empty() {
        return None;
    }
    Some(
        slices_by_profile
            .iter()
            .map(|(profile, count)| format!("{count} × {profile}"))
            .collect::<Vec<_>>()
            .join(" + "),
    )
}

/// Equal-width time buckets over `[0, span]` seconds after `t0_unix`.
pub(super) struct HeatmapGrid {
    pub(super) t0_unix: u64,
    pub(super) span: f64,
    pub(super) bucket_count: usize,
    pub(super) interval: f64,
}

impl HeatmapGrid {
    /// Time-weighted mean utilization per bucket. A sample holds until the
    /// next sample when that follows within two intervals without an outage in
    /// between; otherwise it holds for one interval.
    pub(super) fn bucket(
        &self,
        samples: &[(u64, f64)],
        outages: &[(f64, f64)],
    ) -> Vec<Option<f64>> {
        let n = self.bucket_count;
        let width = self.span / n as f64;
        let mut weighted = vec![0.0_f64; n];
        let mut weights = vec![0.0_f64; n];
        let mut point_sums = vec![0.0_f64; n];
        let mut point_counts = vec![0_usize; n];
        for (i, &(ts, value)) in samples.iter().enumerate() {
            let start = ts.saturating_sub(self.t0_unix) as f64;
            if start > self.span {
                continue;
            }
            let hold_end = samples
                .get(i + 1)
                .map(|&(next_ts, _)| next_ts.saturating_sub(self.t0_unix) as f64)
                .filter(|next| {
                    next - start <= 2.0 * self.interval
                        && !outages.iter().any(|(a, b)| *a < *next && *b > start)
                })
                .unwrap_or(start + self.interval);
            let end = hold_end.min(self.span);
            if end <= start {
                let idx = ((start / width) as usize).min(n - 1);
                point_sums[idx] += value;
                point_counts[idx] += 1;
                continue;
            }
            let first = ((start / width) as usize).min(n - 1);
            let last = ((end / width).ceil() as usize).clamp(first + 1, n);
            for b in first..last {
                let lo = (b as f64 * width).max(start);
                let hi = ((b + 1) as f64 * width).min(end);
                if hi > lo {
                    weighted[b] += value * (hi - lo);
                    weights[b] += hi - lo;
                }
            }
        }
        (0..n)
            .map(|b| {
                if weights[b] > 0.0 {
                    Some(round2(weighted[b] / weights[b]))
                } else if point_counts[b] > 0 {
                    Some(round2(point_sums[b] / point_counts[b] as f64))
                } else {
                    None
                }
            })
            .collect()
    }
}

/// `node-01 · GPU 2`, and `GPU 2` alone for a job without a node name.
/// `name` is the display name of the device ([`DeviceSeries::name`]); the
/// long raw identifier of a device without a recorded index is shortened.
pub(super) fn heatmap_device_label(node: &str, name: &str) -> String {
    let name = if name.chars().count() > 16 {
        format!("{}…", name.chars().take(12).collect::<String>())
    } else {
        name.to_string()
    };
    if node.is_empty() {
        name
    } else {
        format!("{node} · {name}")
    }
}
