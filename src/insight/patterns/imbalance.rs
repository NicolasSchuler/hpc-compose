//! Multi-GPU pattern detectors: completely unused devices in a multi-GPU
//! allocation and per-device utilization imbalance / spread.

use std::collections::{BTreeMap, BTreeSet};

use super::summary::{ShortSummaryFacts, device_on_node, short_summary};
use super::{
    Context, DeviceActiveMean, DevicePoint, PatternFinding, PatternSeverity, device_means, mean,
    percentile,
};

/// A device whose mean is this far below the median device mean lags. The
/// report's heatmap flags a lagging device with the same margin.
pub(crate) const IMBALANCE_LAG_PP: f64 = 15.0;
/// A per-tick max − min spread above this counts as imbalanced.
pub(super) const IMBALANCE_SPREAD_PP: f64 = 20.0;
/// ...when it happens in at least this share of active ticks.
const IMBALANCE_SPREAD_TICK_FRACTION: f64 = 0.35;

/// Formats a slice of devices concisely, collapsing contiguous GPU indices on
/// the same node into ranges (`GPU 1-3` or `node02 GPU 0-3`).
fn format_device_group(devices: &[&DeviceActiveMean], multi_node: bool) -> String {
    let mut by_node: BTreeMap<&str, Vec<&DeviceActiveMean>> = BTreeMap::new();
    for &dev in devices {
        by_node.entry(dev.node.as_str()).or_default().push(dev);
    }
    let mut parts = Vec::new();
    for (node, devs) in by_node {
        let mut indices: Vec<u64> = Vec::new();
        let mut unindexed: Vec<&str> = Vec::new();
        for dev in devs {
            if let Some(idx) = dev.index {
                indices.push(idx);
            } else {
                unindexed.push(dev.name.as_str());
            }
        }
        indices.sort_unstable();
        indices.dedup();
        let mut node_parts = Vec::new();
        let mut i = 0;
        while i < indices.len() {
            let start = indices[i];
            let mut end = start;
            while i + 1 < indices.len() && indices[i + 1] == end + 1 {
                i += 1;
                end = indices[i];
            }
            let label = if start == end {
                format!("GPU {start}")
            } else {
                format!("GPU {start}-{end}")
            };
            node_parts.push(if multi_node && !node.is_empty() {
                format!("{node} {label}")
            } else {
                label
            });
            i += 1;
        }
        for name in unindexed {
            node_parts.push(if multi_node && !node.is_empty() {
                device_on_node(node, name)
            } else {
                name.to_string()
            });
        }
        parts.extend(node_parts);
    }
    parts.join(", ")
}

pub(super) fn detect_gpu_imbalance(
    context: &Context<'_>,
    devices: &[DevicePoint],
) -> Option<(PatternFinding, f64)> {
    let points = context.active_device_points(devices);
    let device_means = device_means(&points);
    if device_means.len() < 2 {
        return None;
    }
    let window = match (
        points.iter().map(|p| p.rel_s).reduce(f64::min),
        points.iter().map(|p| p.rel_s).reduce(f64::max),
    ) {
        (Some(start), Some(end)) => Some((start, end)),
        _ => None,
    };

    // Detect when one or more GPUs are busy while other GPU(s) did no work
    // (all observed active-window samples <= idle threshold) before checking
    // spread or lagging means.
    let mut max_by_device: BTreeMap<(&str, &str), f64> = BTreeMap::new();
    for point in &points {
        let entry = max_by_device
            .entry((point.node.as_str(), point.device.as_str()))
            .or_insert(f64::NEG_INFINITY);
        *entry = entry.max(point.util_pct);
    }
    let idle_devices: Vec<&DeviceActiveMean> = device_means
        .iter()
        .filter(|dev| {
            max_by_device
                .get(&(dev.node.as_str(), dev.device.as_str()))
                .is_some_and(|&max_u| max_u <= context.idle_threshold_pct)
        })
        .collect();
    let busy_devices: Vec<&DeviceActiveMean> = device_means
        .iter()
        .filter(|dev| dev.mean_pct > context.idle_threshold_pct)
        .collect();
    if !idle_devices.is_empty() && !busy_devices.is_empty() {
        let multi_node = device_means
            .iter()
            .map(|d| d.node.as_str())
            .collect::<BTreeSet<_>>()
            .len()
            > 1;
        let idle_list = format_device_group(&idle_devices, multi_node);
        let busy_list = format_device_group(&busy_devices, multi_node);
        let idle_mean = mean(idle_devices.iter().map(|d| d.mean_pct)).unwrap_or(0.0);
        let busy_mean = mean(busy_devices.iter().map(|d| d.mean_pct)).unwrap_or(0.0);
        let n_idle = idle_devices.len();
        let n_busy = busy_devices.len();
        let total = device_means.len();
        let summary = if n_busy == 1 {
            format!(
                "{n_idle} of {total} GPUs did no work ({idle_list} at {idle_mean:.0}%); only \
                 {busy_list} was busy ({busy_mean:.0}%). Your program probably uses one GPU: \
                 request `gpus: 1`, or start it with a multi-GPU launcher (torchrun, accelerate, \
                 tensor parallel)."
            )
        } else {
            format!(
                "{n_idle} of {total} GPUs did no work ({idle_list} at {idle_mean:.0}%); only \
                 {busy_list} were busy (mean {busy_mean:.0}%). Request `gpus: {n_busy}`, or \
                 check your multi-GPU launcher configuration."
            )
        };
        let active_span_s = window
            .map(|(s, e)| (e - s).max(context.interval))
            .unwrap_or(context.interval);
        let gpu_seconds_lost = n_idle as f64 * active_span_s;
        let severity = if n_idle * 2 >= total {
            PatternSeverity::Critical
        } else {
            PatternSeverity::Warn
        };
        return Some((
            PatternFinding {
                id: "gpu_unused_devices".to_string(),
                severity,
                title: "Unused GPUs".to_string(),
                short_summary: short_summary(ShortSummaryFacts::UnusedGpus {
                    idle_count: n_idle,
                    total,
                }),
                summary,
                window_rel_s: window,
                evidence: vec![
                    (
                        "idle GPUs".to_string(),
                        format!("{idle_list} ({idle_mean:.0}%)"),
                    ),
                    (
                        "busy GPUs".to_string(),
                        format!("{busy_list} ({busy_mean:.0}%)"),
                    ),
                    ("devices".to_string(), total.to_string()),
                ],
            },
            gpu_seconds_lost,
        ));
    }

    let mut by_tick: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    for point in &points {
        by_tick
            .entry((point.rel_s * 1000.0).round() as i64)
            .or_default()
            .push(point.util_pct);
    }
    let means: Vec<f64> = device_means.iter().map(|device| device.mean_pct).collect();
    let median_mean = percentile(&means, 50.0)?;
    // `device_means` is in listing order, and `min_by` keeps the first of
    // equal minima, so ties resolve to the device listed first.
    let lagging_device = device_means
        .iter()
        .min_by(|a, b| a.mean_pct.total_cmp(&b.mean_pct))?;
    let lag_mean = lagging_device.mean_pct;
    let lag_name = device_on_node(&lagging_device.node, &lagging_device.name);
    let lag_gap = median_mean - lag_mean;

    let spreads: Vec<f64> = by_tick
        .values()
        .filter(|values| {
            values.len() >= 2
                && values
                    .iter()
                    .any(|value| *value > context.idle_threshold_pct)
        })
        .map(|values| {
            let max = values.iter().copied().fold(f64::MIN, f64::max);
            let min = values.iter().copied().fold(f64::MAX, f64::min);
            max - min
        })
        .collect();
    let wide_fraction = if spreads.is_empty() {
        0.0
    } else {
        spreads
            .iter()
            .filter(|spread| **spread > IMBALANCE_SPREAD_PP)
            .count() as f64
            / spreads.len() as f64
    };
    let lagging = lag_gap >= IMBALANCE_LAG_PP;
    let spread_wide = wide_fraction >= IMBALANCE_SPREAD_TICK_FRACTION;
    if !lagging && !spread_wide {
        return None;
    }
    let typical_spread = percentile(&spreads, 50.0).unwrap_or(0.0);
    let (short_facts, summary, mut evidence) = if lagging {
        (
            ShortSummaryFacts::LaggingGpu {
                node: &lagging_device.node,
                name: &lagging_device.name,
                lag_pp: lag_gap,
            },
            format!(
                "{lag_name} averages {lag_mean:.0}%, {lag_gap:.0} pp below the median \
                 GPU ({median_mean:.0}%); the typical spread across GPUs is \
                 {typical_spread:.0} pp. Check data sharding, rank placement, or a straggling \
                 node."
            ),
            vec![
                // The report's heatmap finds the row to flag by this value, the
                // `device_on_node` name of the device.
                ("lagging".to_string(), lag_name),
                ("lag".to_string(), format!("{lag_gap:.0} pp below median")),
            ],
        )
    } else {
        (
            ShortSummaryFacts::GpuSpread {
                wide_tick_fraction: wide_fraction,
            },
            format!(
                "GPUs differed by more than {IMBALANCE_SPREAD_PP:.0} percentage points in {:.0}% \
                 of active samples (typical spread {typical_spread:.0} percentage points across {} \
                 GPUs), with no single device consistently lagging. Check dynamic batching, data \
                 sharding, or synchronization barriers.",
                wide_fraction * 100.0,
                device_means.len()
            ),
            Vec::new(),
        )
    };
    evidence.extend([
        (
            "median spread".to_string(),
            format!("{typical_spread:.0} pp"),
        ),
        (
            "ticks over 20 pp".to_string(),
            format!("{:.0}%", wide_fraction * 100.0),
        ),
        ("devices".to_string(), device_means.len().to_string()),
    ]);
    Some((
        PatternFinding {
            id: "gpu_imbalance".to_string(),
            severity: PatternSeverity::Warn,
            title: "Uneven GPU utilization".to_string(),
            short_summary: short_summary(short_facts),
            summary,
            window_rel_s: window,
            evidence,
        },
        0.0,
    ))
}
