//! Heuristic detectors for common GPU telemetry patterns in one run:
//! unused/mostly-idle GPUs, startup idle, end-of-run idle, periodic utilization
//! dips, unused multi-GPU devices / GPU imbalance, VRAM growth, and telemetry
//! gaps.
//!
//! Detectors only see what the sampler recorded. They never read files and
//! never claim more than the sampling interval can resolve: a dip shorter than
//! two sampling intervals is invisible (Nyquist), and every finding says so.

mod idle;
mod imbalance;
mod signals;
mod summary;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::job::measurements::credited_stretch_f64;

pub(crate) use imbalance::IMBALANCE_LAG_PP;
pub(crate) use summary::{device_listing_order, device_on_node, format_run_offset};

/// How urgently a finding deserves attention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PatternSeverity {
    Info,
    Warn,
    Critical,
}

/// One detected pattern with the evidence that triggered it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct PatternFinding {
    /// Stable detector id such as `startup_idle` or `periodic_dips`.
    pub(crate) id: String,
    pub(crate) severity: PatternSeverity,
    pub(crate) title: String,
    /// One phrase of at most [`summary::SHORT_SUMMARY_MAX_CHARS`] characters for a
    /// one-line row, stating the detector's key numbers (see
    /// [`summary::short_summary`]).
    pub(crate) short_summary: String,
    pub(crate) summary: String,
    /// Affected window in seconds relative to the first tick.
    pub(crate) window_rel_s: Option<(f64, f64)>,
    /// Ordered `(label, value)` pairs that back the summary.
    pub(crate) evidence: Vec<(String, String)>,
}

impl PatternFinding {
    /// True for a finding that only a series beginning at the first sample of
    /// the run supports: startup idle measures from the first sample, and
    /// growing GPU memory needs the level the run started from. A surface that
    /// analyzes only the tail of a run drops these unless its tail reaches the
    /// start.
    #[must_use]
    pub(crate) fn needs_run_start(&self) -> bool {
        matches!(self.id.as_str(), "startup_idle" | "vram_growth")
    }
}

/// One aggregated sampler tick (all GPUs of the job).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub(crate) struct PatternTick {
    /// Seconds since the first tick of the run.
    pub(crate) rel_s: f64,
    pub(crate) gpu_util_pct: Option<f64>,
    pub(crate) vram_used_mib: Option<f64>,
    pub(crate) vram_total_mib: Option<f64>,
    pub(crate) power_w: Option<f64>,
    pub(crate) power_limit_w: Option<f64>,
    /// True when the sampler recorded nothing usable for this tick.
    pub(crate) is_gap: bool,
    /// True when only some of the expected nodes reported at this tick, so
    /// its fleet-wide sums are not comparable with fully observed ticks.
    pub(crate) partial_coverage: bool,
}

/// One per-device utilization reading.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DevicePoint {
    pub(crate) rel_s: f64,
    pub(crate) node: String,
    /// Device key: readings with the same node and key belong to one device.
    pub(crate) device: String,
    /// Name a person reads for the device, such as `GPU 2`. Findings name
    /// the device by it, never by the key.
    pub(crate) name: String,
    /// Recorded index of the device on its node as a number, when it has
    /// one: where the device is listed ([`device_listing_order`]).
    pub(crate) index: Option<u64>,
    pub(crate) util_pct: f64,
}

/// Utilization of one device over the active window of the run, see
/// [`device_active_means`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DeviceActiveMean {
    /// Node the device sits on.
    pub(crate) node: String,
    /// Device key as given in the [`DevicePoint`]s.
    pub(crate) device: String,
    /// Display name as given in the first [`DevicePoint`] of the device.
    pub(crate) name: String,
    /// Index number as given in the first [`DevicePoint`] of the device.
    pub(crate) index: Option<u64>,
    /// Mean utilization in percent.
    pub(crate) mean_pct: f64,
    /// 95th-percentile utilization in percent, over the same readings.
    pub(crate) p95_pct: f64,
    /// Readings the two statistics are computed from.
    pub(crate) sample_count: usize,
}

/// Internal ranking metadata pairing a detected finding with its estimated
/// GPU-seconds lost so utilization waste findings rank above telemetry findings
/// and by impact at equal severity.
struct ScoredFinding {
    finding: PatternFinding,
    gpu_seconds_lost: f64,
    is_telemetry_gap: bool,
    order: usize,
}

/// Runs every detector and returns findings, most severe first. At equal
/// severity, GPU utilization findings rank above telemetry findings and by
/// estimated GPU-seconds lost (detector order breaks remaining ties).
///
/// `interval_s` is the sampling interval, `idle_threshold_pct` the GPU
/// utilization at or below which a GPU counts as idle, and
/// `declared_idle_windows` the `(start, end)` windows (relative seconds) of
/// phases that declared GPU idle as expected; those windows never count
/// against the run.
#[must_use]
pub(crate) fn analyze_telemetry_patterns(
    ticks: &[PatternTick],
    devices: &[DevicePoint],
    interval_s: u64,
    idle_threshold_pct: f64,
    declared_idle_windows: &[(f64, f64)],
) -> Vec<PatternFinding> {
    let ticks = sorted_finite_ticks(ticks);
    let interval = interval_s.max(1) as f64;
    let device_count = distinct_device_count(devices);
    let context = Context {
        ticks: &ticks,
        interval,
        idle_threshold_pct,
        declared_idle_windows,
        device_count,
    };
    let activation = context.activation_rel_s();

    let mut scored: Vec<ScoredFinding> = Vec::new();
    let mut push = |item: Option<(PatternFinding, f64)>, is_telemetry_gap: bool| {
        if let Some((finding, gpu_seconds_lost)) = item {
            let order = scored.len();
            scored.push(ScoredFinding {
                finding,
                gpu_seconds_lost,
                is_telemetry_gap,
                order,
            });
        }
    };

    let never_used = idle::detect_gpu_never_used(&context, devices);
    if never_used.is_some() {
        push(never_used, false);
    } else {
        let startup = idle::detect_startup_idle(&context, activation);
        let startup_idle_s = startup.as_ref().map_or(0.0, |(_, s)| *s);
        let end_idle = idle::detect_gpu_idle_at_end(&context, activation);
        let end_idle_s = end_idle.as_ref().map_or(0.0, |(_, s)| *s);
        let mostly_idle = idle::detect_gpu_mostly_idle(&context, startup_idle_s, end_idle_s);
        push(mostly_idle, false);
        push(startup, false);
        push(end_idle, false);
        push(
            signals::detect_periodic_dips(&context, activation).map(|f| (f, 0.0)),
            false,
        );
        push(imbalance::detect_gpu_imbalance(&context, devices), false);
        push(
            signals::detect_vram_growth(&context).map(|f| (f, 0.0)),
            false,
        );
    }
    push(
        signals::detect_telemetry_gaps(&context).map(|f| (f, 0.0)),
        true,
    );

    scored.sort_by(|a, b| {
        b.finding
            .severity
            .cmp(&a.finding.severity)
            .then_with(|| a.is_telemetry_gap.cmp(&b.is_telemetry_gap))
            .then_with(|| b.gpu_seconds_lost.total_cmp(&a.gpu_seconds_lost))
            .then_with(|| a.order.cmp(&b.order))
    });
    scored.into_iter().map(|s| s.finding).collect()
}

fn distinct_device_count(devices: &[DevicePoint]) -> usize {
    let unique: BTreeSet<(&str, &str)> = devices
        .iter()
        .filter(|p| p.rel_s.is_finite() && p.util_pct.is_finite())
        .map(|p| (p.node.as_str(), p.device.as_str()))
        .collect();
    unique.len().max(1)
}

/// Mean and p95 utilization of every device over the active window of the
/// run, in listing order ([`device_listing_order`]).
///
/// The active window runs from activation (the first of two consecutive
/// fleet ticks above `idle_threshold_pct`) to the last fleet tick above the
/// threshold, so neither start-up nor shutdown idling dilutes a device's
/// mean. Readings inside `declared_idle_windows` and non-finite readings are
/// dropped. A run whose fleet never becomes active has no active window; its
/// devices are averaged over every remaining reading instead.
///
/// The uneven-GPU-utilization finding quotes exactly these means, so any
/// surface that shows a per-device mean next to that finding must take it
/// from here.
#[must_use]
pub(crate) fn device_active_means(
    ticks: &[PatternTick],
    devices: &[DevicePoint],
    idle_threshold_pct: f64,
    declared_idle_windows: &[(f64, f64)],
) -> Vec<DeviceActiveMean> {
    let ticks = sorted_finite_ticks(ticks);
    let context = Context {
        ticks: &ticks,
        interval: 1.0,
        idle_threshold_pct,
        declared_idle_windows,
        device_count: distinct_device_count(devices),
    };
    device_means(&context.active_device_points(devices))
}

fn sorted_finite_ticks(ticks: &[PatternTick]) -> Vec<PatternTick> {
    let mut ticks: Vec<PatternTick> = ticks
        .iter()
        .copied()
        .filter(|tick| tick.rel_s.is_finite())
        .collect();
    ticks.sort_by(|a, b| a.rel_s.total_cmp(&b.rel_s));
    ticks
}

/// Per-device statistics of `points`, in listing order
/// ([`device_listing_order`]). Readings are grouped by node and device key;
/// the first reading of a device gives its display name and index number.
pub(super) fn device_means(points: &[&DevicePoint]) -> Vec<DeviceActiveMean> {
    let mut by_device: BTreeMap<(&str, &str), (&DevicePoint, Vec<f64>)> = BTreeMap::new();
    for &point in points {
        by_device
            .entry((point.node.as_str(), point.device.as_str()))
            .or_insert_with(|| (point, Vec::new()))
            .1
            .push(point.util_pct);
    }
    let mut means: Vec<DeviceActiveMean> = by_device
        .into_values()
        .filter_map(|(first, values)| {
            Some(DeviceActiveMean {
                node: first.node.clone(),
                device: first.device.clone(),
                name: first.name.clone(),
                index: first.index,
                mean_pct: mean(values.iter().copied())?,
                p95_pct: percentile(&values, 95.0)?,
                sample_count: values.len(),
            })
        })
        .collect();
    means.sort_by(|a, b| {
        device_listing_order((&a.node, a.index, &a.device), (&b.node, b.index, &b.device))
    });
    means
}

pub(super) struct Context<'a> {
    pub(super) ticks: &'a [PatternTick],
    pub(super) interval: f64,
    pub(super) idle_threshold_pct: f64,
    pub(super) declared_idle_windows: &'a [(f64, f64)],
    pub(super) device_count: usize,
}

/// Summary of observed GPU time and idle time across the run under the
/// stall-capped interval rule.
pub(super) struct ObservedGpuTotals {
    pub(super) observed_ticks: usize,
    pub(super) any_busy: bool,
    pub(super) first_observed: f64,
    pub(super) last_observed: f64,
    pub(super) observed_s: f64,
    pub(super) undeclared_idle_s: f64,
    pub(super) declared_idle_s: f64,
    pub(super) mean_util_pct: f64,
    pub(super) peak_vram_mib: Option<f64>,
    pub(super) idle_power_w: Option<f64>,
    pub(super) idle_power_limit_w: Option<f64>,
}

impl Context<'_> {
    pub(super) fn span(&self) -> f64 {
        match (self.ticks.first(), self.ticks.last()) {
            (Some(first), Some(last)) => (last.rel_s - first.rel_s).max(0.0),
            _ => 0.0,
        }
    }

    pub(super) fn in_declared_idle(&self, rel_s: f64) -> bool {
        self.declared_idle_windows
            .iter()
            .any(|(start, end)| rel_s >= *start && rel_s <= *end)
    }

    pub(super) fn observed_util(tick: &PatternTick) -> Option<f64> {
        if tick.is_gap {
            return None;
        }
        tick.gpu_util_pct.filter(|value| value.is_finite())
    }

    /// True when the tick's observed GPU utilization is above the idle
    /// threshold.
    pub(super) fn is_busy(&self, tick: &PatternTick) -> bool {
        Self::observed_util(tick).is_some_and(|util| util > self.idle_threshold_pct)
    }

    /// First tick of the first pair of consecutive observed ticks whose GPU
    /// utilization is above the idle threshold.
    pub(super) fn activation_rel_s(&self) -> Option<f64> {
        self.ticks.windows(2).find_map(|pair| {
            (self.is_busy(&pair[0]) && self.is_busy(&pair[1])).then_some(pair[0].rel_s)
        })
    }

    /// `(activation, last tick above the idle threshold)`: the part of the
    /// run in which the GPUs worked. `None` when the fleet never activates.
    pub(super) fn active_window(&self) -> Option<(f64, f64)> {
        let activation = self.activation_rel_s()?;
        let last_active = self
            .ticks
            .iter()
            .rev()
            .find(|tick| self.is_busy(tick))?
            .rel_s;
        Some((activation, last_active.max(activation)))
    }

    /// Finite device readings inside the active window and outside declared
    /// idle phases; without an active window, every such reading of the run.
    pub(super) fn active_device_points<'d>(
        &self,
        devices: &'d [DevicePoint],
    ) -> Vec<&'d DevicePoint> {
        let window = self.active_window();
        devices
            .iter()
            .filter(|point| {
                point.rel_s.is_finite()
                    && point.util_pct.is_finite()
                    && !self.in_declared_idle(point.rel_s)
                    && window.is_none_or(|(start, end)| point.rel_s >= start && point.rel_s <= end)
            })
            .collect()
    }

    /// Observed ticks at or after activation, outside declared idle phases.
    pub(super) fn steady_state(&self, activation: f64) -> impl Iterator<Item = &PatternTick> {
        self.ticks.iter().filter(move |tick| {
            tick.rel_s >= activation && !tick.is_gap && !self.in_declared_idle(tick.rel_s)
        })
    }

    /// Seconds of `[start, end]` covered by declared idle windows.
    pub(super) fn declared_overlap(&self, start: f64, end: f64) -> f64 {
        let mut windows: Vec<(f64, f64)> = self
            .declared_idle_windows
            .iter()
            .map(|(a, b)| (a.max(start), b.min(end)))
            .filter(|(a, b)| b > a)
            .collect();
        windows.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut covered = 0.0;
        let mut cursor = start;
        for (a, b) in windows {
            let from = a.max(cursor);
            if b > from {
                covered += b - from;
                cursor = b;
            }
        }
        covered
    }

    pub(super) fn observed_gpu_totals(&self) -> Option<ObservedGpuTotals> {
        let mut observed_ticks = 0usize;
        let mut any_busy = false;
        let mut first_observed: Option<f64> = None;
        let mut last_observed: Option<f64> = None;
        let mut util_sum = 0.0;
        let mut non_partial_peak_vram: Option<f64> = None;
        let mut any_peak_vram: Option<f64> = None;
        let mut idle_power_sum = 0.0;
        let mut idle_power_count = 0usize;
        let mut idle_limit_sum = 0.0;
        let mut idle_limit_count = 0usize;

        for tick in self.ticks {
            let Some(util) = Self::observed_util(tick) else {
                continue;
            };
            observed_ticks += 1;
            util_sum += util;
            if util > self.idle_threshold_pct {
                any_busy = true;
            } else {
                if let Some(p) = tick.power_w.filter(|v| v.is_finite()) {
                    idle_power_sum += p;
                    idle_power_count += 1;
                }
                if let Some(l) = tick.power_limit_w.filter(|v| v.is_finite()) {
                    idle_limit_sum += l;
                    idle_limit_count += 1;
                }
            }
            first_observed.get_or_insert(tick.rel_s);
            last_observed = Some(tick.rel_s);
            if let Some(vram) = tick.vram_used_mib.filter(|v| v.is_finite() && *v >= 0.0) {
                any_peak_vram = Some(any_peak_vram.map_or(vram, |p| p.max(vram)));
                if !tick.partial_coverage {
                    non_partial_peak_vram =
                        Some(non_partial_peak_vram.map_or(vram, |p| p.max(vram)));
                }
            }
        }
        if observed_ticks < 2 {
            return None;
        }
        let mut observed_s = 0.0;
        let mut idle_s = 0.0;
        let mut declared_idle_s = 0.0;
        for pair in self.ticks.windows(2) {
            let left = &pair[0];
            let right = &pair[1];
            let Some(util) = Self::observed_util(left) else {
                continue;
            };
            let credited = credited_stretch_f64(right.rel_s - left.rel_s, self.interval);
            if credited <= 0.0 {
                continue;
            }
            observed_s += credited;
            if util <= self.idle_threshold_pct {
                idle_s += credited;
                declared_idle_s += self.declared_overlap(left.rel_s, left.rel_s + credited);
            }
        }
        if observed_s <= 0.0 {
            return None;
        }
        let undeclared_idle_s = (idle_s - declared_idle_s).max(0.0);
        Some(ObservedGpuTotals {
            observed_ticks,
            any_busy,
            first_observed: first_observed?,
            last_observed: last_observed?,
            observed_s,
            undeclared_idle_s,
            declared_idle_s,
            mean_util_pct: util_sum / observed_ticks as f64,
            peak_vram_mib: non_partial_peak_vram.or(any_peak_vram),
            idle_power_w: (idle_power_count > 0).then(|| idle_power_sum / idle_power_count as f64),
            idle_power_limit_w: (idle_limit_count > 0)
                .then(|| idle_limit_sum / idle_limit_count as f64),
        })
    }
}

pub(super) fn mean(values: impl Iterator<Item = f64>) -> Option<f64> {
    let (sum, count) = values
        .filter(|value| value.is_finite())
        .fold((0.0, 0usize), |(sum, count), value| {
            (sum + value, count + 1)
        });
    (count > 0).then(|| sum / count as f64)
}

/// Linear-interpolated percentile (`pct` in 0..=100) of finite values.
pub(super) fn percentile(values: &[f64], pct: f64) -> Option<f64> {
    let mut sorted: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    if sorted.is_empty() {
        return None;
    }
    sorted.sort_by(f64::total_cmp);
    let rank = (pct.clamp(0.0, 100.0) / 100.0) * (sorted.len() - 1) as f64;
    let lower = rank.floor() as usize;
    let upper = rank.ceil() as usize;
    let weight = rank - lower as f64;
    Some(sorted[lower] + (sorted[upper] - sorted[lower]) * weight)
}
