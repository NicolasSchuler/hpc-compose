//! Heuristic detectors for common GPU telemetry patterns in one run:
//! startup idle, periodic utilization dips, GPU imbalance, VRAM growth, and
//! telemetry gaps.
//!
//! Detectors only see what the sampler recorded. They never read files and
//! never claim more than the sampling interval can resolve: a dip shorter than
//! two sampling intervals is invisible (Nyquist), and every finding says so.

use std::collections::BTreeMap;

use serde::Serialize;

use crate::memory::format_memory_mib;
use crate::time_util::format_duration_human;

/// A duration in seconds as every text of a finding states it: rounded to
/// whole seconds and printed through [`format_duration_human`].
fn human_duration(seconds: f64) -> String {
    format_duration_human(seconds.max(0.0).round() as u64)
}

/// Two amounts of memory in MiB joined by `joiner`, each printed through
/// [`format_memory_mib`]. The unit is written once when both amounts share
/// it: `451.3 to 492.6 GiB`, but `900 MiB to 1.1 GiB`.
fn memory_range(first_mib: f64, last_mib: f64, joiner: &str) -> String {
    let first = format_memory_mib(first_mib);
    let last = format_memory_mib(last_mib);
    match (first.rsplit_once(' '), last.rsplit_once(' ')) {
        (Some((first_amount, first_unit)), Some((_, last_unit))) if first_unit == last_unit => {
            format!("{first_amount} {joiner} {last}")
        }
        _ => format!("{first} {joiner} {last}"),
    }
}

/// Startup idle must last at least this long to be reported.
const STARTUP_IDLE_MIN_SECONDS: f64 = 10.0;
/// ...and cover at least this share of the run span.
const STARTUP_IDLE_MIN_SPAN_FRACTION: f64 = 0.10;
/// Startup idle above this share of the run span is critical.
const STARTUP_IDLE_CRITICAL_SPAN_FRACTION: f64 = 0.50;
/// Minimum normalized autocorrelation at the dominant lag.
const PERIODIC_MIN_AUTOCORRELATION: f64 = 0.40;
/// Minimum p90 − p10 utilization swing, in percentage points.
const PERIODIC_MIN_SWING_PP: f64 = 18.0;
/// Minimum number of full periods inside the steady-state window.
const PERIODIC_MIN_CYCLES: usize = 2;
/// Maximum steady-state samples examined directly by autocorrelation before
/// anti-aliased block downsampling bounds the lag scan.
const PERIODIC_MAX_POINTS: usize = 2_048;
/// Maximum lag (in points) evaluated in one autocorrelation pass.
const PERIODIC_MAX_LAG: usize = PERIODIC_MAX_POINTS / 3;
/// A device whose mean is this far below the median device mean lags. The
/// report's heatmap flags a lagging device with the same margin.
pub(crate) const IMBALANCE_LAG_PP: f64 = 15.0;
/// A per-tick max − min spread above this counts as imbalanced.
const IMBALANCE_SPREAD_PP: f64 = 20.0;
/// ...when it happens in at least this share of active ticks.
const IMBALANCE_SPREAD_TICK_FRACTION: f64 = 0.35;
/// VRAM growth of at least this share of total VRAM is reportable.
const VRAM_GROWTH_MIN_TOTAL_FRACTION: f64 = 0.05;
/// Minimum robust (Theil–Sen) VRAM slope, in MiB per minute.
const VRAM_GROWTH_MIN_SLOPE_MIB_PER_MIN: f64 = 10.0;
/// Theil–Sen is quadratic; longer series are evenly thinned to this size.
const THEIL_SEN_MAX_POINTS: usize = 240;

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
    /// One phrase of at most [`SHORT_SUMMARY_MAX_CHARS`] characters for a
    /// one-line row, stating the detector's key numbers (see
    /// [`short_summary`]).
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

/// Longest [`PatternFinding::short_summary`], in characters.
pub(crate) const SHORT_SUMMARY_MAX_CHARS: usize = 40;
/// Characters a node name keeps at least while the device name next to it
/// stays whole in a short summary: one on each side of the ellipsis.
const SHORT_SUMMARY_NODE_MIN_CHARS: usize = 3;
/// Characters a device name keeps at least when it is too long to stay whole
/// and is shortened together with the node name.
const SHORT_SUMMARY_DEVICE_MIN_CHARS: usize = 5;

/// The numbers of one detector that its one-line phrase states.
enum ShortSummaryFacts<'a> {
    /// Undeclared idle seconds before the GPUs became active.
    StartupIdle { idle_seconds: f64 },
    /// Low end of the utilization swing and the period of the dips.
    PeriodicDips { low_pct: f64, period_seconds: f64 },
    /// The device whose mean lags the median device mean by `lag_pp`, by its
    /// node and its display name ([`DevicePoint::name`]).
    LaggingGpu {
        node: &'a str,
        name: &'a str,
        lag_pp: f64,
    },
    /// No device lags, but this share (`0.0..=1.0`) of the active ticks has
    /// a spread across GPUs above [`IMBALANCE_SPREAD_PP`].
    GpuSpread { wide_tick_fraction: f64 },
    /// Robust growth rate of GPU memory.
    VramGrowth { slope_mib_per_min: f64 },
    /// Number of gaps and their total length.
    TelemetryGaps { count: usize, total_seconds: f64 },
}

/// The one-line phrase of a finding: at most [`SHORT_SUMMARY_MAX_CHARS`]
/// characters, no trailing period, built from the numbers the detector
/// computed and never from the long summary. Durations go through
/// [`format_duration_human`] and memory amounts through
/// [`format_memory_mib`], percentages are integers. A node name that
/// would not fit is shortened with a middle ellipsis ([`fit_device_name`]);
/// `GPU <index>` and the numbers never are.
fn short_summary(facts: ShortSummaryFacts<'_>) -> String {
    let duration = human_duration;
    let phrase = match facts {
        ShortSummaryFacts::StartupIdle { idle_seconds } => {
            format!("GPUs idle for the first {}", duration(idle_seconds))
        }
        ShortSummaryFacts::PeriodicDips {
            low_pct,
            period_seconds,
        } => format!(
            "dips to {low_pct:.0}% about every {}",
            duration(period_seconds)
        ),
        ShortSummaryFacts::LaggingGpu { node, name, lag_pp } => {
            let statement = format!(" runs {lag_pp:.0} pp below median");
            let name_budget = SHORT_SUMMARY_MAX_CHARS.saturating_sub(statement.chars().count());
            format!("{}{statement}", fit_device_name(node, name, name_budget))
        }
        ShortSummaryFacts::GpuSpread { wide_tick_fraction } => format!(
            "GPUs over {IMBALANCE_SPREAD_PP:.0} pp apart in {:.0}% of ticks",
            wide_tick_fraction * 100.0
        ),
        ShortSummaryFacts::VramGrowth { slope_mib_per_min } => {
            format!("GPU memory +{}/min", format_memory_mib(slope_mib_per_min))
        }
        ShortSummaryFacts::TelemetryGaps {
            count,
            total_seconds,
        } => format!(
            "{count} gap{}, {} unobserved",
            if count == 1 { "" } else { "s" },
            duration(total_seconds)
        ),
    };
    // Every phrase above fits with numbers a run can produce; this keeps the
    // length limit a guarantee for any input.
    middle_ellipsis(&phrase, SHORT_SUMMARY_MAX_CHARS)
}

/// How prose names a device on a node: `node-02 GPU 2`, and the device name
/// alone for a job whose sampler recorded no node name. `name` is the display
/// name of the device ([`DevicePoint::name`]).
#[must_use]
pub(crate) fn device_on_node(node: &str, name: &str) -> String {
    if node.is_empty() {
        name.to_string()
    } else {
        format!("{node} {name}")
    }
}

/// [`device_on_node`] in at most `budget` characters.
///
/// What does not fit is taken from the middle of the node name first: the
/// device name stays whole as long as the node keeps
/// [`SHORT_SUMMARY_NODE_MIN_CHARS`], which every `GPU <index>` name allows.
/// Only a device name too long for that (the UUID of a device without a
/// recorded index) is shortened as well: the node then keeps its full name
/// while the device still gets [`SHORT_SUMMARY_DEVICE_MIN_CHARS`], and beyond
/// that both lose their middle.
fn fit_device_name(node: &str, name: &str, budget: usize) -> String {
    if node.is_empty() {
        return middle_ellipsis(name, budget);
    }
    let (node_len, name_len) = (node.chars().count(), name.chars().count());
    if node_len + 1 + name_len <= budget {
        return device_on_node(node, name);
    }
    // One character joins the two names.
    let available = budget.saturating_sub(1);
    let name_budget = if name_len + SHORT_SUMMARY_NODE_MIN_CHARS <= available {
        name_len
    } else {
        available
            .saturating_sub(node_len)
            .max(SHORT_SUMMARY_DEVICE_MIN_CHARS.min(available / 2))
            .min(name_len)
    };
    device_on_node(
        &middle_ellipsis(node, available - name_budget),
        &middle_ellipsis(name, name_budget),
    )
}

/// The order devices are listed in: by node name, then by recorded index as a
/// number (`GPU 10` after `GPU 9`), then by device key. A device without an
/// index number comes after the devices of its node that have one.
///
/// Both sides are `(node, index number, device key)`.
#[must_use]
pub(crate) fn device_listing_order(
    a: (&str, Option<u64>, &str),
    b: (&str, Option<u64>, &str),
) -> std::cmp::Ordering {
    fn rank<'a>(
        (node, index, key): (&'a str, Option<u64>, &'a str),
    ) -> (&'a str, bool, Option<u64>, &'a str) {
        (node, index.is_none(), index, key)
    }
    rank(a).cmp(&rank(b))
}

/// `text` in at most `max_chars` characters: when it is longer, its middle is
/// replaced by `…` so both ends stay readable.
fn middle_ellipsis(text: &str, max_chars: usize) -> String {
    let len = text.chars().count();
    if len <= max_chars {
        return text.to_string();
    }
    if max_chars == 0 {
        return String::new();
    }
    let kept = max_chars - 1;
    let head = kept.div_ceil(2);
    let tail = kept - head;
    text.chars()
        .take(head)
        .chain(std::iter::once('…'))
        .chain(text.chars().skip(len - tail))
        .collect()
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

/// Runs every detector and returns findings, most severe first (detector
/// order breaks ties).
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
    let context = Context {
        ticks: &ticks,
        interval,
        idle_threshold_pct,
        declared_idle_windows,
    };
    let activation = context.activation_rel_s();

    let mut findings: Vec<PatternFinding> = [
        detect_startup_idle(&context, activation),
        detect_periodic_dips(&context, activation),
        detect_gpu_imbalance(&context, devices),
        detect_vram_growth(&context),
        detect_telemetry_gaps(&context),
    ]
    .into_iter()
    .flatten()
    .collect();
    findings.sort_by_key(|finding| std::cmp::Reverse(finding.severity));
    findings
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
fn device_means(points: &[&DevicePoint]) -> Vec<DeviceActiveMean> {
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

struct Context<'a> {
    ticks: &'a [PatternTick],
    interval: f64,
    idle_threshold_pct: f64,
    declared_idle_windows: &'a [(f64, f64)],
}

impl Context<'_> {
    fn span(&self) -> f64 {
        match (self.ticks.first(), self.ticks.last()) {
            (Some(first), Some(last)) => (last.rel_s - first.rel_s).max(0.0),
            _ => 0.0,
        }
    }

    fn in_declared_idle(&self, rel_s: f64) -> bool {
        self.declared_idle_windows
            .iter()
            .any(|(start, end)| rel_s >= *start && rel_s <= *end)
    }

    fn observed_util(tick: &PatternTick) -> Option<f64> {
        if tick.is_gap {
            return None;
        }
        tick.gpu_util_pct.filter(|value| value.is_finite())
    }

    /// True when the tick's observed GPU utilization is above the idle
    /// threshold.
    fn is_busy(&self, tick: &PatternTick) -> bool {
        Self::observed_util(tick).is_some_and(|util| util > self.idle_threshold_pct)
    }

    /// First tick of the first pair of consecutive observed ticks whose GPU
    /// utilization is above the idle threshold.
    fn activation_rel_s(&self) -> Option<f64> {
        self.ticks.windows(2).find_map(|pair| {
            (self.is_busy(&pair[0]) && self.is_busy(&pair[1])).then_some(pair[0].rel_s)
        })
    }

    /// `(activation, last tick above the idle threshold)`: the part of the
    /// run in which the GPUs worked. `None` when the fleet never activates.
    fn active_window(&self) -> Option<(f64, f64)> {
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
    fn active_device_points<'d>(&self, devices: &'d [DevicePoint]) -> Vec<&'d DevicePoint> {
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
    fn steady_state(&self, activation: f64) -> impl Iterator<Item = &PatternTick> {
        self.ticks.iter().filter(move |tick| {
            tick.rel_s >= activation && !tick.is_gap && !self.in_declared_idle(tick.rel_s)
        })
    }

    /// Seconds of `[start, end]` covered by declared idle windows.
    fn declared_overlap(&self, start: f64, end: f64) -> f64 {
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
}

fn detect_startup_idle(context: &Context<'_>, activation: Option<f64>) -> Option<PatternFinding> {
    let activation = activation?;
    let first_observed = context
        .ticks
        .iter()
        .find(|tick| Context::observed_util(tick).is_some())?
        .rel_s;
    let span = context.span();
    if span <= 0.0 || activation <= first_observed {
        return None;
    }
    // Credit only observed pre-activation intervals under the sampler-stall
    // rule (`dt > 2 * interval` credits at most one interval), so an
    // unobserved gap before activation never reads as startup idle.
    let stall_threshold = 2.0 * context.interval;
    let mut idle = 0.0;
    let mut declared = 0.0;
    for pair in context.ticks.windows(2) {
        let left = &pair[0];
        let right = &pair[1];
        if left.rel_s < first_observed || left.rel_s >= activation {
            continue;
        }
        if Context::observed_util(left).is_none() {
            continue;
        }
        let seg_end = right.rel_s.min(activation);
        let stretch = (seg_end - left.rel_s).max(0.0);
        if stretch <= 0.0 {
            continue;
        }
        let credited = if stretch > stall_threshold {
            context.interval
        } else {
            stretch
        };
        let credited_end = left.rel_s + credited;
        idle += credited;
        declared += context.declared_overlap(left.rel_s, credited_end);
    }
    if idle <= 0.0 {
        return None;
    }
    let undeclared = (idle - declared).max(0.0);
    let fraction = undeclared / span;
    if undeclared < STARTUP_IDLE_MIN_SECONDS || fraction < STARTUP_IDLE_MIN_SPAN_FRACTION {
        return None;
    }
    let severity = if fraction >= STARTUP_IDLE_CRITICAL_SPAN_FRACTION {
        PatternSeverity::Critical
    } else {
        PatternSeverity::Warn
    };
    let mut evidence = vec![
        ("idle".to_string(), human_duration(undeclared)),
        (
            "share of run".to_string(),
            format!("{:.0}%", fraction * 100.0),
        ),
        (
            "idle threshold".to_string(),
            format!("<= {:.0}%", context.idle_threshold_pct),
        ),
    ];
    if declared > 0.0 {
        evidence.push((
            "declared idle".to_string(),
            format!("{} excluded", human_duration(declared)),
        ));
    }
    let idle_ticks: Vec<&PatternTick> = context
        .ticks
        .iter()
        .filter(|tick| tick.rel_s >= first_observed && tick.rel_s < activation && !tick.is_gap)
        .collect();
    if let Some(power) = mean(idle_ticks.iter().filter_map(|tick| tick.power_w)) {
        let limit = mean(idle_ticks.iter().filter_map(|tick| tick.power_limit_w));
        evidence.push((
            "idle power".to_string(),
            match limit {
                Some(limit) => format!("{power:.0} W of {limit:.0} W"),
                None => format!("{power:.0} W"),
            },
        ));
    }
    Some(PatternFinding {
        id: "startup_idle".to_string(),
        severity,
        title: "Slow GPU start".to_string(),
        short_summary: short_summary(ShortSummaryFacts::StartupIdle {
            idle_seconds: undeclared,
        }),
        summary: format!(
            "GPUs stayed idle for {} ({:.0}% of the run) before utilization rose \
             above {:.0}%; model loading, data staging, or compilation held the allocation.",
            human_duration(undeclared),
            fraction * 100.0,
            context.idle_threshold_pct
        ),
        window_rel_s: Some((first_observed, activation)),
        evidence,
    })
}

/// Strongest local autocorrelation maximum in `2..=max_lag` of a regularly
/// sampled series, returning `(lag, peak, cycles)`.
fn dominant_autocorrelation_peak(values: &[f64]) -> Option<(usize, f64, usize)> {
    let n = values.len();
    let max_lag = (n / 3).min(PERIODIC_MAX_LAG);
    if max_lag < 2 {
        return None;
    }
    let mean_value = values.iter().sum::<f64>() / n as f64;
    let centered: Vec<f64> = values.iter().map(|value| value - mean_value).collect();
    let energy: f64 = centered.iter().map(|value| value * value).sum();
    if energy <= f64::EPSILON {
        return None;
    }
    let autocorrelation = |lag: usize| -> f64 {
        centered
            .iter()
            .zip(&centered[lag..])
            .map(|(a, b)| a * b)
            .sum::<f64>()
            / energy
    };
    let correlations: Vec<f64> = (0..=max_lag + 1)
        .map(|lag| if lag < n { autocorrelation(lag) } else { 0.0 })
        .collect();
    // A periodic signal has a local autocorrelation peak at its period; a slow
    // drift only decays from lag 0, so requiring a local maximum rejects it.
    let (lag, peak) = (2..=max_lag)
        .filter(|&lag| {
            correlations[lag] >= correlations[lag - 1] && correlations[lag] >= correlations[lag + 1]
        })
        .map(|lag| (lag, correlations[lag]))
        .max_by(|a, b| a.1.total_cmp(&b.1))?;
    let cycles = n / lag;
    if peak < PERIODIC_MIN_AUTOCORRELATION || cycles < PERIODIC_MIN_CYCLES {
        return None;
    }
    Some((lag, peak, cycles))
}

fn detect_periodic_dips(context: &Context<'_>, activation: Option<f64>) -> Option<PatternFinding> {
    let activation = activation?;
    // Split steady-state ticks into contiguous regular observed runs so missing
    // time across telemetry gaps or declared-idle phases is never compressed.
    let max_step = 2.0 * context.interval;
    let mut runs: Vec<Vec<(f64, f64)>> = Vec::new();
    let mut current: Vec<(f64, f64)> = Vec::new();
    for tick in context.ticks.iter().filter(|tick| tick.rel_s >= activation) {
        if tick.is_gap || context.in_declared_idle(tick.rel_s) {
            if !current.is_empty() {
                runs.push(std::mem::take(&mut current));
            }
            continue;
        }
        let Some(util) = Context::observed_util(tick) else {
            if !current.is_empty() {
                runs.push(std::mem::take(&mut current));
            }
            continue;
        };
        if let Some(&(prev_t, _)) = current.last() {
            let dt = tick.rel_s - prev_t;
            if dt <= 0.0 {
                continue;
            }
            if dt > max_step {
                runs.push(std::mem::take(&mut current));
            }
        }
        current.push((tick.rel_s, util));
    }
    if !current.is_empty() {
        runs.push(current);
    }
    let steady = runs.into_iter().max_by_key(Vec::len)?;
    let n = steady.len();
    if n / 3 < 2 {
        return None;
    }
    let sample_dt = (steady[n - 1].0 - steady[0].0) / (n - 1) as f64;
    if !sample_dt.is_finite() || sample_dt <= 0.0 {
        return None;
    }
    let values: Vec<f64> = steady.iter().map(|(_, util)| *util).collect();
    let p10 = percentile(&values, 10.0)?;
    let p90 = percentile(&values, 90.0)?;
    let swing = p90 - p10;
    if swing < PERIODIC_MIN_SWING_PP {
        return None;
    }
    // Bound autocorrelation work on long runs: inspect a centered full-rate
    // slice for short periods and an anti-aliased downsampled pass for long
    // periods across the entire contiguous run.
    let full_start = n.saturating_sub(PERIODIC_MAX_POINTS) / 2;
    let full_end = (full_start + PERIODIC_MAX_POINTS).min(n);
    let full_candidate =
        dominant_autocorrelation_peak(&values[full_start..full_end]).map(|(lag, peak, cycles)| {
            (
                lag as f64 * sample_dt,
                peak,
                cycles,
                (steady[full_start].0, steady[full_end - 1].0),
            )
        });
    let decimated_candidate = if n > PERIODIC_MAX_POINTS {
        let stride = n.div_ceil(PERIODIC_MAX_POINTS).max(2);
        let binned: Vec<f64> = values
            .chunks_exact(stride)
            .map(|chunk| chunk.iter().sum::<f64>() / stride as f64)
            .collect();
        dominant_autocorrelation_peak(&binned).map(|(lag, peak, cycles)| {
            (
                (lag * stride) as f64 * sample_dt,
                peak,
                cycles,
                (steady[0].0, steady[n - 1].0),
            )
        })
    } else {
        None
    };
    let (period_seconds, peak, cycles, window_rel_s) = match (full_candidate, decimated_candidate) {
        (Some(full), Some(decimated)) => {
            if decimated.1 > full.1 {
                decimated
            } else {
                full
            }
        }
        (Some(full), None) => full,
        (None, Some(decimated)) => decimated,
        (None, None) => return None,
    };
    let period = human_duration(period_seconds);
    // The shortest period the sampling interval can resolve (2×Δt).
    let nyquist = human_duration(2.0 * context.interval);
    Some(PatternFinding {
        id: "periodic_dips".to_string(),
        severity: PatternSeverity::Warn,
        title: "Periodic GPU utilization dips".to_string(),
        short_summary: short_summary(ShortSummaryFacts::PeriodicDips {
            low_pct: p10,
            period_seconds,
        }),
        summary: format!(
            "GPU utilization swings between {p10:.0}% and {p90:.0}% about every {period}, \
             a sawtooth typical of data-loader or I/O starvation. Periods shorter than \
             {nyquist} (2×Δt) cannot be resolved at this sampling interval."
        ),
        window_rel_s: Some(window_rel_s),
        evidence: vec![
            ("period".to_string(), format!("~{period}")),
            ("swing".to_string(), format!("{p10:.0}–{p90:.0}%")),
            ("autocorrelation".to_string(), format!("{peak:.2}")),
            ("cycles".to_string(), cycles.to_string()),
            (
                "resolution".to_string(),
                format!("periods < {nyquist} (2×Δt) unresolvable"),
            ),
        ],
    })
}

fn detect_gpu_imbalance(context: &Context<'_>, devices: &[DevicePoint]) -> Option<PatternFinding> {
    let points = context.active_device_points(devices);
    let device_means = device_means(&points);
    if device_means.len() < 2 {
        return None;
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
    let window = match (
        points.iter().map(|p| p.rel_s).reduce(f64::min),
        points.iter().map(|p| p.rel_s).reduce(f64::max),
    ) {
        (Some(start), Some(end)) => Some((start, end)),
        _ => None,
    };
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
                "GPUs differed by more than {IMBALANCE_SPREAD_PP:.0} pp in {:.0}% of active ticks \
                 (median spread {typical_spread:.0} pp across {} GPUs; median mean \
                 {median_mean:.0}%), with no single device consistently lagging. Check dynamic \
                 batching, data sharding, or synchronization barriers.",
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
    Some(PatternFinding {
        id: "gpu_imbalance".to_string(),
        severity: PatternSeverity::Warn,
        title: "Uneven GPU utilization".to_string(),
        short_summary: short_summary(short_facts),
        summary,
        window_rel_s: window,
        evidence,
    })
}

/// Reports GPU memory that keeps growing while the GPUs work.
///
/// The series ends at the last tick above the idle threshold, so memory freed
/// at shutdown does not cancel growth that lasted the whole run. Ticks with
/// partial coverage are skipped: a fleet-wide sum over fewer nodes is not
/// comparable with the sum over all of them.
fn detect_vram_growth(context: &Context<'_>) -> Option<PatternFinding> {
    let (activation, last_active) = context.active_window()?;
    let series: Vec<(f64, f64)> = context
        .steady_state(activation)
        .filter(|tick| tick.rel_s <= last_active && !tick.partial_coverage)
        .filter_map(|tick| {
            tick.vram_used_mib
                .filter(|value| value.is_finite())
                .map(|used| (tick.rel_s, used))
        })
        .collect();
    if series.len() < 4 {
        return None;
    }
    let (start_s, first) = series[0];
    let (end_s, last) = series[series.len() - 1];
    let growth = last - first;
    if growth <= 0.0 || end_s <= start_s {
        return None;
    }
    let monotonic = series.windows(2).all(|pair| pair[1].1 >= pair[0].1);
    let totals: Vec<f64> = context
        .ticks
        .iter()
        .filter(|tick| !tick.partial_coverage)
        .filter_map(|tick| tick.vram_total_mib)
        .filter(|total| total.is_finite() && *total > 0.0)
        .collect();
    let total = percentile(&totals, 50.0);
    let large = total.is_some_and(|total| growth >= VRAM_GROWTH_MIN_TOTAL_FRACTION * total);
    let slope_per_min = theil_sen_slope(&series)? * 60.0;
    if !(monotonic || large) || slope_per_min < VRAM_GROWTH_MIN_SLOPE_MIB_PER_MIN {
        return None;
    }
    let share = total.map(|total| growth / total * 100.0);
    let slope = format!("{}/min", format_memory_mib(slope_per_min));
    let mut evidence = vec![
        ("slope".to_string(), slope.clone()),
        ("growth".to_string(), memory_range(first, last, "→")),
        (
            "monotonic".to_string(),
            if monotonic { "yes" } else { "no" }.to_string(),
        ),
    ];
    if let (Some(total), Some(share)) = (total, share) {
        evidence.push((
            "share of VRAM".to_string(),
            format!("{share:.1}% of {}", format_memory_mib(total)),
        ));
    }
    Some(PatternFinding {
        id: "vram_growth".to_string(),
        severity: PatternSeverity::Warn,
        title: "Growing GPU memory".to_string(),
        short_summary: short_summary(ShortSummaryFacts::VramGrowth {
            slope_mib_per_min: slope_per_min,
        }),
        summary: format!(
            "GPU memory grew from {} at about {slope} \
             after warm-up{}; a leak or an unbounded cache can end in an out-of-memory failure.",
            memory_range(first, last, "to"),
            share
                .map(|share| format!(" ({share:.1}% of VRAM)"))
                .unwrap_or_default()
        ),
        window_rel_s: Some((start_s, end_s)),
        evidence,
    })
}

fn detect_telemetry_gaps(context: &Context<'_>) -> Option<PatternFinding> {
    let min_gap = 2.0 * context.interval;
    let mut gaps: Vec<(f64, f64)> = Vec::new();
    let mut open: Option<f64> = None;
    let mut previous: Option<&PatternTick> = None;
    for tick in context.ticks {
        // Check for missing ticks before branching on `tick.is_gap` so a
        // blackout immediately preceding a gap marker opens at
        // `prev.rel_s + interval` and is never hidden by the marker.
        if let Some(prev) = previous
            && !prev.is_gap
            && tick.rel_s - prev.rel_s > min_gap
        {
            open.get_or_insert(prev.rel_s + context.interval);
        }
        if tick.is_gap {
            open.get_or_insert(tick.rel_s);
        } else if let Some(start) = open.take() {
            gaps.push((start, tick.rel_s));
        }
        previous = Some(tick);
    }
    if let (Some(start), Some(last)) = (open, context.ticks.last()) {
        gaps.push((start, last.rel_s + context.interval));
    }
    gaps.retain(|(start, end)| end - start >= min_gap);
    if gaps.is_empty() {
        return None;
    }
    let total: f64 = gaps.iter().map(|(start, end)| end - start).sum();
    let largest = gaps
        .iter()
        .copied()
        .max_by(|a, b| (a.1 - a.0).total_cmp(&(b.1 - b.0)))?;
    let span = context.span().max(context.interval);
    let share = (total / span).min(1.0);
    let severity = if share >= 0.10 {
        PatternSeverity::Warn
    } else {
        PatternSeverity::Info
    };
    let duration = human_duration;
    let largest_duration = duration(largest.1 - largest.0);
    Some(PatternFinding {
        id: "telemetry_gaps".to_string(),
        severity,
        title: "Telemetry gaps".to_string(),
        short_summary: short_summary(ShortSummaryFacts::TelemetryGaps {
            count: gaps.len(),
            total_seconds: total,
        }),
        summary: format!(
            "{} gap{} without samples totalling {} ({:.0}% of the run); the largest lasted \
             {largest_duration}. Conclusions about those windows are not supported.",
            gaps.len(),
            if gaps.len() == 1 { "" } else { "s" },
            duration(total),
            share * 100.0,
        ),
        window_rel_s: Some(largest),
        evidence: vec![
            ("gaps".to_string(), gaps.len().to_string()),
            ("total".to_string(), duration(total)),
            (
                "largest".to_string(),
                format!(
                    "{largest_duration} at {}",
                    format_run_offset(largest.0, context.span())
                ),
            ),
            // Share of the run with samples from at least one node; the
            // report's telemetry uptime is node-time, a different measure.
            (
                "time with any samples".to_string(),
                format!("{:.0}%", (1.0 - share) * 100.0),
            ),
        ],
    })
}

/// An offset into the run as a clock reading, `+35:00`, or `+1:05:00` in a
/// run of an hour or more: the form every surface uses for a window of the
/// run.
pub(crate) fn format_run_offset(rel_s: f64, span_s: f64) -> String {
    let total = rel_s.max(0.0).round() as u64;
    if span_s >= 3600.0 {
        format!(
            "+{}:{:02}:{:02}",
            total / 3600,
            total % 3600 / 60,
            total % 60
        )
    } else {
        format!("+{:02}:{:02}", total / 60, total % 60)
    }
}

fn mean(values: impl Iterator<Item = f64>) -> Option<f64> {
    let (sum, count) = values
        .filter(|value| value.is_finite())
        .fold((0.0, 0usize), |(sum, count), value| {
            (sum + value, count + 1)
        });
    (count > 0).then(|| sum / count as f64)
}

/// Linear-interpolated percentile (`pct` in 0..=100) of finite values.
fn percentile(values: &[f64], pct: f64) -> Option<f64> {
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

/// Median of pairwise slopes (units of y per unit of x), robust to the
/// occasional outlier sample.
fn theil_sen_slope(points: &[(f64, f64)]) -> Option<f64> {
    let step = points.len().div_ceil(THEIL_SEN_MAX_POINTS).max(1);
    let thinned: Vec<(f64, f64)> = points.iter().copied().step_by(step).collect();
    let mut slopes = Vec::with_capacity(thinned.len() * thinned.len() / 2);
    for (i, (x1, y1)) in thinned.iter().enumerate() {
        for (x2, y2) in &thinned[i + 1..] {
            if x2 > x1 {
                slopes.push((y2 - y1) / (x2 - x1));
            }
        }
    }
    percentile(&slopes, 50.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DT: u64 = 5;
    const IDLE: f64 = 5.0;

    fn tick(index: usize, util: f64) -> PatternTick {
        PatternTick {
            rel_s: (index as u64 * DT) as f64,
            gpu_util_pct: Some(util),
            vram_used_mib: Some(20_000.0),
            vram_total_mib: Some(80_000.0),
            power_w: Some(300.0),
            power_limit_w: Some(700.0),
            is_gap: false,
            partial_coverage: false,
        }
    }

    fn series(utils: &[f64]) -> Vec<PatternTick> {
        utils
            .iter()
            .enumerate()
            .map(|(i, util)| tick(i, *util))
            .collect()
    }

    fn ids(findings: &[PatternFinding]) -> Vec<&str> {
        findings.iter().map(|f| f.id.as_str()).collect()
    }

    fn find<'a>(findings: &'a [PatternFinding], id: &str) -> &'a PatternFinding {
        findings
            .iter()
            .find(|f| f.id == id)
            .unwrap_or_else(|| panic!("missing {id} in {:?}", ids(findings)))
    }

    fn evidence<'a>(finding: &'a PatternFinding, label: &str) -> &'a str {
        finding
            .evidence
            .iter()
            .find(|(key, _)| key == label)
            .map(|(_, value)| value.as_str())
            .unwrap_or_else(|| panic!("missing evidence {label} in {:?}", finding.evidence))
    }

    fn steady(count: usize, util: f64) -> Vec<f64> {
        vec![util; count]
    }

    #[test]
    fn startup_idle_reports_seconds_share_and_idle_power() {
        // 12 idle ticks (60 s) then 48 busy ticks: 60 s of a 295 s run.
        let mut utils = steady(12, 1.0);
        utils.extend(steady(48, 90.0));
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        let finding = find(&findings, "startup_idle");
        assert_eq!(finding.severity, PatternSeverity::Warn);
        assert_eq!(evidence(finding, "idle"), "1m");
        assert_eq!(evidence(finding, "share of run"), "20%");
        assert_eq!(evidence(finding, "idle power"), "300 W of 700 W");
        assert_eq!(finding.window_rel_s, Some((0.0, 60.0)));
        // The sentence states the duration the way the evidence and the
        // one-line form do.
        assert!(
            finding
                .summary
                .starts_with("GPUs stayed idle for 1m (20% of the run) before utilization rose"),
            "{}",
            finding.summary
        );
        assert_eq!(finding.short_summary, "GPUs idle for the first 1m");
    }

    #[test]
    fn startup_idle_states_idle_and_declared_idle_as_durations() {
        // 25 idle ticks (125 s) then busy; the first 60 s are a declared idle
        // phase, which leaves 65 s of undeclared idle.
        let mut utils = steady(25, 1.0);
        utils.extend(steady(48, 90.0));
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[(0.0, 60.0)]);
        let finding = find(&findings, "startup_idle");
        assert_eq!(evidence(finding, "idle"), "1m 05s");
        assert_eq!(evidence(finding, "declared idle"), "1m excluded");
        assert!(
            finding
                .summary
                .starts_with("GPUs stayed idle for 1m 05s (18% of the run) "),
            "{}",
            finding.summary
        );
        assert_eq!(finding.short_summary, "GPUs idle for the first 1m 05s");
    }

    #[test]
    fn startup_idle_is_critical_when_it_dominates_and_silent_when_short_or_declared() {
        let mut utils = steady(40, 0.0);
        utils.extend(steady(20, 80.0));
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        assert_eq!(
            find(&findings, "startup_idle").severity,
            PatternSeverity::Critical
        );

        // 5 s of idle is below the 10 s floor.
        let mut utils = steady(1, 0.0);
        utils.extend(steady(59, 80.0));
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        assert!(!ids(&findings).contains(&"startup_idle"));

        // 15 s of idle in a 595 s run is under 10% of the span.
        let mut utils = steady(3, 0.0);
        utils.extend(steady(117, 80.0));
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        assert!(!ids(&findings).contains(&"startup_idle"));

        // A declared `model_load` idle phase covering the startup is expected.
        let mut utils = steady(12, 1.0);
        utils.extend(steady(48, 90.0));
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[(0.0, 60.0)]);
        assert!(!ids(&findings).contains(&"startup_idle"));

        // One busy blip does not count as activation; two consecutive ticks do.
        let mut utils = steady(6, 0.0);
        utils.push(90.0);
        utils.extend(steady(5, 0.0));
        utils.extend(steady(48, 90.0));
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        assert_eq!(evidence(find(&findings, "startup_idle"), "idle"), "1m");
    }

    #[test]
    fn periodic_dips_estimate_the_period_swing_and_nyquist_limit() {
        // Busy for 4 ticks, starved for 2: a 30 s sawtooth at Δt = 5 s.
        let utils: Vec<f64> = (0..72)
            .map(|i| if i % 6 < 4 { 95.0 } else { 30.0 })
            .collect();
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        let finding = find(&findings, "periodic_dips");
        assert_eq!(evidence(finding, "period"), "~30s");
        assert_eq!(evidence(finding, "swing"), "30–95%");
        assert_eq!(
            evidence(finding, "resolution"),
            "periods < 10s (2×Δt) unresolvable"
        );
        assert!(finding.summary.contains("every 30s"));
        assert!(
            finding
                .summary
                .contains("Periods shorter than 10s (2×Δt) cannot be resolved"),
            "{}",
            finding.summary
        );
    }

    #[test]
    fn periodic_dips_state_the_period_as_a_duration_in_every_form() {
        // Busy for 8 ticks, starved for 4: a 60 s sawtooth at Δt = 5 s. The
        // sentence, the evidence and the one-line form state the same period.
        let utils: Vec<f64> = (0..144)
            .map(|i| if i % 12 < 8 { 95.0 } else { 30.0 })
            .collect();
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        let finding = find(&findings, "periodic_dips");
        assert_eq!(evidence(finding, "period"), "~1m");
        assert!(
            finding.summary.contains("% about every 1m, a sawtooth"),
            "{}",
            finding.summary
        );
        assert_eq!(finding.short_summary, "dips to 30% about every 1m");

        // 13 ticks per period: 65 s, with the seconds padded.
        let utils: Vec<f64> = (0..156)
            .map(|i| if i % 13 < 9 { 95.0 } else { 30.0 })
            .collect();
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        let finding = find(&findings, "periodic_dips");
        assert_eq!(evidence(finding, "period"), "~1m 05s");
        assert!(
            finding.summary.contains("% about every 1m 05s, a sawtooth"),
            "{}",
            finding.summary
        );
        assert_eq!(finding.short_summary, "dips to 30% about every 1m 05s");

        // A 45 s sampling interval resolves no period under 1m 30s.
        let ticks: Vec<PatternTick> = (0..72)
            .map(|i| PatternTick {
                rel_s: (i * 45) as f64,
                ..tick(i, if i % 6 < 4 { 95.0 } else { 30.0 })
            })
            .collect();
        let findings = analyze_telemetry_patterns(&ticks, &[], 45, IDLE, &[]);
        let finding = find(&findings, "periodic_dips");
        assert_eq!(evidence(finding, "period"), "~4m 30s");
        assert_eq!(
            evidence(finding, "resolution"),
            "periods < 1m 30s (2×Δt) unresolvable"
        );
        assert!(
            finding
                .summary
                .contains("Periods shorter than 1m 30s (2×Δt) cannot be resolved"),
            "{}",
            finding.summary
        );
    }

    #[test]
    fn periodic_dips_ignore_flat_noisy_drifting_and_short_series() {
        // Flat utilization.
        let findings = analyze_telemetry_patterns(&series(&steady(60, 92.0)), &[], DT, IDLE, &[]);
        assert!(!ids(&findings).contains(&"periodic_dips"));

        // Periodic but shallow (swing below 18 pp).
        let utils: Vec<f64> = (0..72)
            .map(|i| if i % 6 < 4 { 95.0 } else { 85.0 })
            .collect();
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        assert!(!ids(&findings).contains(&"periodic_dips"));

        // A slow monotonic ramp correlates with itself but has no period.
        let utils: Vec<f64> = (0..60).map(|i| 20.0 + i as f64).collect();
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        assert!(!ids(&findings).contains(&"periodic_dips"));

        // Pseudo-random jitter with a wide swing but no repeating structure.
        let mut state: u64 = 0x2545_f491_4f6c_dd1d;
        let utils: Vec<f64> = (0..90)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                40.0 + (state % 600) as f64 / 10.0
            })
            .collect();
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        assert!(!ids(&findings).contains(&"periodic_dips"));

        // Too few steady-state ticks for two full periods.
        let utils = [95.0, 30.0, 95.0, 30.0, 95.0];
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        assert!(!ids(&findings).contains(&"periodic_dips"));
    }

    /// One reading of the device a sampler recorded under `index` on `node`.
    /// Its key is the index, so two devices never share one in these tests.
    fn point(rel_s: f64, node: &str, index: &str, util_pct: f64) -> DevicePoint {
        DevicePoint {
            rel_s,
            node: node.to_string(),
            device: index.to_string(),
            name: format!("GPU {index}"),
            index: index.parse().ok(),
            util_pct,
        }
    }

    fn device_points(per_device: &[(&str, &str, f64)], ticks: usize) -> Vec<DevicePoint> {
        (0..ticks)
            .flat_map(|i| {
                per_device.iter().map(move |(node, index, util)| {
                    point((i as u64 * DT) as f64, node, index, *util)
                })
            })
            .collect()
    }

    #[test]
    fn gpu_imbalance_names_the_lagging_device_and_spread() {
        let devices = device_points(
            &[
                ("node01", "0", 92.0),
                ("node01", "1", 90.0),
                ("node02", "0", 91.0),
                ("node02", "1", 55.0),
            ],
            20,
        );
        let findings =
            analyze_telemetry_patterns(&series(&steady(20, 85.0)), &devices, DT, IDLE, &[]);
        let finding = find(&findings, "gpu_imbalance");
        assert_eq!(evidence(finding, "lagging"), "node02 GPU 1");
        assert_eq!(evidence(finding, "lag"), "36 pp below median");
        assert_eq!(evidence(finding, "median spread"), "37 pp");
        assert_eq!(evidence(finding, "ticks over 20 pp"), "100%");
        assert_eq!(evidence(finding, "devices"), "4");
        assert!(
            finding
                .summary
                .starts_with("node02 GPU 1 averages 55%, 36 pp below the median GPU ("),
            "{}",
            finding.summary
        );
    }

    #[test]
    fn gpu_imbalance_names_a_device_by_its_display_name_and_never_by_its_key() {
        // Two nodes with four GPUs each, keyed by UUIDs of the length NVIDIA
        // reports. GPU 2 of the second node lags.
        const UUIDS: [&str; 8] = [
            "GPU-a828197f-3c1d-4e5f-8a90-0123456789ab",
            "GPU-e66a7d6a-9b8c-4d7e-a6f5-123456789abc",
            "GPU-47579a8b-1f2e-4c3d-b4a5-23456789abcd",
            "GPU-6c420054-7d6e-4f5a-8b9c-3456789abcde",
            "GPU-ff35e575-2a3b-4c4d-9e5f-456789abcdef",
            "GPU-6b8548a8-5c6d-4e7f-8091-56789abcdef0",
            "GPU-1356caa1-8f3e-4a8c-9d1e-6789abcdef01",
            "GPU-2578929d-0a1b-4c2d-8e3f-789abcdef012",
        ];
        let devices: Vec<DevicePoint> = (0..20)
            .flat_map(|tick| {
                UUIDS.iter().enumerate().map(move |(position, uuid)| {
                    let (node, index) = if position < 4 {
                        ("haicn0301", position)
                    } else {
                        ("haicn0302", position - 4)
                    };
                    DevicePoint {
                        rel_s: (tick * DT) as f64,
                        node: node.to_string(),
                        device: uuid.to_string(),
                        name: format!("GPU {index}"),
                        index: Some(index as u64),
                        util_pct: if position == 6 { 58.0 } else { 89.0 },
                    }
                })
            })
            .collect();
        let findings =
            analyze_telemetry_patterns(&series(&steady(20, 85.0)), &devices, DT, IDLE, &[]);
        let finding = find(&findings, "gpu_imbalance");
        assert_eq!(
            finding.summary,
            "haicn0302 GPU 2 averages 58%, 31 pp below the median GPU (89%); the typical spread \
             across GPUs is 31 pp. Check data sharding, rank placement, or a straggling node."
        );
        assert_eq!(evidence(finding, "lagging"), "haicn0302 GPU 2");
        assert_eq!(
            finding.short_summary,
            "haicn0302 GPU 2 runs 31 pp below median"
        );
        let text = format!("{finding:?}");
        assert!(!text.contains("GPU-"), "a device key is shown: {text}");

        // A job on one node whose sampler recorded no node name.
        let unnamed: Vec<DevicePoint> = devices
            .iter()
            .filter(|point| point.node == "haicn0302")
            .cloned()
            .map(|point| DevicePoint {
                node: String::new(),
                ..point
            })
            .collect();
        let findings =
            analyze_telemetry_patterns(&series(&steady(20, 85.0)), &unnamed, DT, IDLE, &[]);
        let finding = find(&findings, "gpu_imbalance");
        assert!(
            finding.summary.starts_with("GPU 2 averages 58%, "),
            "{}",
            finding.summary
        );
        assert_eq!(evidence(finding, "lagging"), "GPU 2");
        assert_eq!(finding.short_summary, "GPU 2 runs 31 pp below median");
    }

    #[test]
    fn devices_are_listed_by_node_then_index_number_then_key() {
        use std::cmp::Ordering;

        // (node, key, index number), given out of order.
        let given: [(&str, &str, Option<u64>); 8] = [
            ("node-02", "GPU-b", Some(0)),
            ("node-01", "GPU-z", None),
            ("node-01", "GPU-k", Some(10)),
            ("node-01", "GPU-a", None),
            ("node-01", "GPU-m", Some(9)),
            ("node-01", "GPU-y", Some(2)),
            // Two devices that claim one index stay apart, in key order.
            ("node-01", "GPU-x", Some(2)),
            ("node-01", "GPU-q", Some(0)),
        ];
        let devices: Vec<DevicePoint> = (0..20)
            .flat_map(|tick| {
                given.iter().map(move |(node, key, index)| DevicePoint {
                    rel_s: (tick * DT) as f64,
                    node: node.to_string(),
                    device: key.to_string(),
                    name: index.map_or_else(|| key.to_string(), |index| format!("GPU {index}")),
                    index: *index,
                    util_pct: 80.0,
                })
            })
            .collect();
        let means = device_active_means(&series(&steady(20, 80.0)), &devices, IDLE, &[]);
        let listed: Vec<(&str, &str)> = means
            .iter()
            .map(|mean| (mean.node.as_str(), mean.name.as_str()))
            .collect();
        assert_eq!(
            listed,
            [
                ("node-01", "GPU 0"),
                ("node-01", "GPU 2"),
                ("node-01", "GPU 2"),
                ("node-01", "GPU 9"),
                // As a number, not as text: 10 comes after 9.
                ("node-01", "GPU 10"),
                // Without an index: after the others, by key.
                ("node-01", "GPU-a"),
                ("node-01", "GPU-z"),
                ("node-02", "GPU 0"),
            ]
        );
        assert_eq!(
            means[1..3]
                .iter()
                .map(|mean| mean.device.as_str())
                .collect::<Vec<_>>(),
            ["GPU-x", "GPU-y"]
        );
        assert!(means.iter().all(|mean| mean.sample_count == 20));

        // Two devices tie for the lowest mean: the one listed first is named
        // (GPU 9, although the key of GPU 10 sorts before its key).
        let mut tied = devices.clone();
        for point in &mut tied {
            if matches!(point.index, Some(9 | 10)) {
                point.util_pct = 40.0;
            }
        }
        let findings = analyze_telemetry_patterns(&series(&steady(20, 80.0)), &tied, DT, IDLE, &[]);
        assert_eq!(
            evidence(find(&findings, "gpu_imbalance"), "lagging"),
            "node-01 GPU 9"
        );

        let order = device_listing_order;
        assert_eq!(
            order(("n", Some(9), "b"), ("n", Some(10), "a")),
            Ordering::Less
        );
        assert_eq!(
            order(("n", Some(99), "a"), ("n", None, "a")),
            Ordering::Less
        );
        assert_eq!(order(("n", None, "a"), ("n", None, "b")), Ordering::Less);
        assert_eq!(
            order(("a", None, "z"), ("b", Some(0), "a")),
            Ordering::Less,
            "the node comes first"
        );
        assert_eq!(
            order(("n", Some(1), "a"), ("n", Some(1), "a")),
            Ordering::Equal
        );
    }

    #[test]
    fn gpu_imbalance_triggers_on_alternating_spread_without_a_lagging_mean() {
        // Two GPUs trade places every tick: equal means, 40 pp spread.
        let devices: Vec<DevicePoint> = (0..20)
            .flat_map(|i| {
                let (a, b) = if i % 2 == 0 {
                    (90.0, 50.0)
                } else {
                    (50.0, 90.0)
                };
                [
                    point((i * DT) as f64, "n", "0", a),
                    point((i * DT) as f64, "n", "1", b),
                ]
            })
            .collect();
        let findings =
            analyze_telemetry_patterns(&series(&steady(20, 70.0)), &devices, DT, IDLE, &[]);
        let finding = find(&findings, "gpu_imbalance");
        assert_eq!(evidence(finding, "ticks over 20 pp"), "100%");
        assert_eq!(evidence(finding, "median spread"), "40 pp");
        assert_eq!(evidence(finding, "devices"), "2");
        assert!(
            finding
                .evidence
                .iter()
                .all(|(k, _)| k != "lagging" && k != "lag"),
            "spread-only imbalance must not blame a lagging device: {:?}",
            finding.evidence
        );
        assert!(
            finding
                .summary
                .starts_with("GPUs differed by more than 20 pp in 100% of active ticks"),
            "{}",
            finding.summary
        );
    }

    #[test]
    fn gpu_imbalance_needs_two_devices_and_a_real_gap() {
        let single = device_points(&[("node01", "0", 40.0)], 20);
        let findings =
            analyze_telemetry_patterns(&series(&steady(20, 40.0)), &single, DT, IDLE, &[]);
        assert!(!ids(&findings).contains(&"gpu_imbalance"));

        let balanced = device_points(
            &[
                ("node01", "0", 90.0),
                ("node01", "1", 84.0),
                ("node02", "0", 88.0),
            ],
            20,
        );
        let findings =
            analyze_telemetry_patterns(&series(&steady(20, 88.0)), &balanced, DT, IDLE, &[]);
        assert!(!ids(&findings).contains(&"gpu_imbalance"));

        // Idle-but-unequal devices inside a declared idle phase do not count.
        let idle = device_points(&[("n", "0", 0.0), ("n", "1", 60.0)], 20);
        let findings = analyze_telemetry_patterns(
            &series(&steady(20, 30.0)),
            &idle,
            DT,
            IDLE,
            &[(0.0, 1_000.0)],
        );
        assert!(!ids(&findings).contains(&"gpu_imbalance"));
    }

    fn with_vram(utils: &[f64], vram: impl Fn(usize) -> f64) -> Vec<PatternTick> {
        utils
            .iter()
            .enumerate()
            .map(|(i, util)| PatternTick {
                vram_used_mib: Some(vram(i)),
                ..tick(i, *util)
            })
            .collect()
    }

    #[test]
    fn vram_growth_reports_a_steady_leak_with_robust_slope() {
        // +50 MiB per 5 s tick = 600 MiB/min, monotonic.
        let ticks = with_vram(&steady(60, 90.0), |i| 20_000.0 + 50.0 * i as f64);
        let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
        let finding = find(&findings, "vram_growth");
        assert_eq!(evidence(finding, "slope"), "600 MiB/min");
        assert_eq!(evidence(finding, "monotonic"), "yes");
        assert_eq!(evidence(finding, "growth"), "19.5 → 22.4 GiB");
        assert_eq!(evidence(finding, "share of VRAM"), "3.7% of 78.1 GiB");
        assert!(
            finding.summary.starts_with(
                "GPU memory grew from 19.5 to 22.4 GiB at about 600 MiB/min after warm-up \
                 (3.7% of VRAM); "
            ),
            "{}",
            finding.summary
        );

        // Non-monotonic but large growth (>= 5% of VRAM) with one outlier.
        let ticks = with_vram(&steady(60, 90.0), |i| {
            if i == 30 {
                10_000.0
            } else {
                20_000.0 + 100.0 * i as f64
            }
        });
        let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
        let finding = find(&findings, "vram_growth");
        assert_eq!(evidence(finding, "monotonic"), "no");
        assert_eq!(evidence(finding, "slope"), "1.2 GiB/min");
    }

    #[test]
    fn vram_growth_prints_memory_in_gib_from_one_gib_on_and_in_mib_below() {
        let growth_of = |vram: &dyn Fn(usize) -> f64, total_mib: f64| {
            let ticks: Vec<PatternTick> = with_vram(&steady(60, 90.0), vram)
                .into_iter()
                .map(|tick| PatternTick {
                    vram_total_mib: Some(total_mib),
                    ..tick
                })
                .collect();
            let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
            find(&findings, "vram_growth").clone()
        };

        // Eight 80 GiB devices: 462097 MiB growing by 96 MiB per 5 s tick.
        let fleet = growth_of(&|i| 462_097.0 + 96.0 * i as f64, 655_360.0);
        assert_eq!(evidence(&fleet, "slope"), "1.1 GiB/min");
        assert_eq!(evidence(&fleet, "growth"), "451.3 → 456.8 GiB");
        assert_eq!(evidence(&fleet, "share of VRAM"), "0.9% of 640 GiB");
        assert!(
            fleet.summary.starts_with(
                "GPU memory grew from 451.3 to 456.8 GiB at about 1.1 GiB/min after warm-up \
                 (0.9% of VRAM); "
            ),
            "{}",
            fleet.summary
        );
        assert_eq!(fleet.short_summary, "GPU memory +1.1 GiB/min");

        // Under one GiB everything stays in MiB.
        let small = growth_of(&|i| 300.0 + 10.0 * i as f64, 1_000.0);
        assert_eq!(evidence(&small, "slope"), "120 MiB/min");
        assert_eq!(evidence(&small, "growth"), "300 → 890 MiB");
        assert_eq!(evidence(&small, "share of VRAM"), "59.0% of 1000 MiB");
        assert!(
            small
                .summary
                .starts_with("GPU memory grew from 300 to 890 MiB at about 120 MiB/min after "),
            "{}",
            small.summary
        );
        assert_eq!(small.short_summary, "GPU memory +120 MiB/min");

        // Growth that crosses one GiB names both units.
        let crossing = growth_of(&|i| 900.0 + 5.0 * i as f64, 81_920.0);
        assert_eq!(evidence(&crossing, "growth"), "900 MiB → 1.2 GiB");
        assert_eq!(evidence(&crossing, "share of VRAM"), "0.4% of 80 GiB");
        assert!(
            crossing
                .summary
                .starts_with("GPU memory grew from 900 MiB to 1.2 GiB at about 60 MiB/min after "),
            "{}",
            crossing.summary
        );
    }

    #[test]
    fn vram_growth_ignores_flat_shrinking_slow_and_warmup_allocations() {
        let flat = with_vram(&steady(60, 90.0), |_| 30_000.0);
        assert!(
            !ids(&analyze_telemetry_patterns(&flat, &[], DT, IDLE, &[])).contains(&"vram_growth")
        );

        let shrinking = with_vram(&steady(60, 90.0), |i| 30_000.0 - 10.0 * i as f64);
        assert!(
            !ids(&analyze_telemetry_patterns(&shrinking, &[], DT, IDLE, &[]))
                .contains(&"vram_growth")
        );

        // Monotonic, but 0.5 MiB per 5 s tick is 6 MiB/min, under the
        // 10 MiB/min floor.
        let slow = with_vram(&steady(60, 90.0), |i| 30_000.0 + 0.5 * i as f64);
        assert!(
            !ids(&analyze_telemetry_patterns(&slow, &[], DT, IDLE, &[])).contains(&"vram_growth")
        );

        // Model weights loading during startup idle is not steady-state growth.
        let mut utils = steady(10, 0.0);
        utils.extend(steady(50, 90.0));
        let warmup = with_vram(
            &utils,
            |i| if i < 10 { 2_000.0 * i as f64 } else { 40_000.0 },
        );
        assert!(
            !ids(&analyze_telemetry_patterns(&warmup, &[], DT, IDLE, &[])).contains(&"vram_growth")
        );
    }

    #[test]
    fn vram_growth_survives_the_release_at_shutdown_and_ends_at_the_last_active_tick() {
        // 50 busy ticks leaking 50 MiB each, then 10 idle ticks after the
        // process exited and returned its memory.
        let mut utils = steady(50, 90.0);
        utils.extend(steady(10, 0.0));
        let ticks = with_vram(&utils, |i| {
            if i < 50 {
                20_000.0 + 50.0 * i as f64
            } else {
                500.0
            }
        });
        let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
        let finding = find(&findings, "vram_growth");
        assert_eq!(evidence(finding, "growth"), "19.5 → 21.9 GiB");
        assert_eq!(evidence(finding, "slope"), "600 MiB/min");
        assert_eq!(evidence(finding, "monotonic"), "yes");
        assert_eq!(finding.window_rel_s, Some((0.0, 245.0)));

        // A flat run that releases its memory at shutdown stays silent.
        let flat = with_vram(&utils, |i| if i < 50 { 30_000.0 } else { 500.0 });
        assert!(
            !ids(&analyze_telemetry_patterns(&flat, &[], DT, IDLE, &[])).contains(&"vram_growth")
        );
    }

    /// Marks `range` as observed on one of two nodes: half the fleet's memory
    /// in use and half its capacity.
    fn one_node_missing(ticks: &mut [PatternTick], range: std::ops::Range<usize>, flagged: bool) {
        for tick in &mut ticks[range] {
            tick.vram_used_mib = tick.vram_used_mib.map(|used| used / 2.0);
            tick.vram_total_mib = tick.vram_total_mib.map(|total| total / 2.0);
            tick.partial_coverage = flagged;
        }
    }

    #[test]
    fn vram_growth_skips_ticks_that_only_part_of_the_fleet_reported() {
        // Flat memory use; one of two nodes stops reporting mid-run.
        let mut dip = with_vram(&steady(60, 90.0), |_| 40_000.0);
        one_node_missing(&mut dip, 25..31, true);
        assert!(
            !ids(&analyze_telemetry_patterns(&dip, &[], DT, IDLE, &[])).contains(&"vram_growth")
        );

        // Flat memory use; one node reports late. Read as a fleet-wide sum,
        // the first half of the run would look like 20 GiB of growth.
        let mut late_node = with_vram(&steady(60, 90.0), |_| 40_000.0);
        one_node_missing(&mut late_node, 0..30, true);
        assert!(
            !ids(&analyze_telemetry_patterns(&late_node, &[], DT, IDLE, &[]))
                .contains(&"vram_growth")
        );
        let mut unflagged = with_vram(&steady(60, 90.0), |_| 40_000.0);
        one_node_missing(&mut unflagged, 0..30, false);
        assert!(
            ids(&analyze_telemetry_patterns(&unflagged, &[], DT, IDLE, &[]))
                .contains(&"vram_growth"),
            "without the coverage flag the same series reads as growth"
        );

        // A real leak with the same mid-run dip is still reported, from the
        // fully observed ticks alone.
        let mut leak = with_vram(&steady(60, 90.0), |i| 20_000.0 + 50.0 * i as f64);
        one_node_missing(&mut leak, 25..31, true);
        let findings = analyze_telemetry_patterns(&leak, &[], DT, IDLE, &[]);
        let finding = find(&findings, "vram_growth");
        assert_eq!(evidence(finding, "slope"), "600 MiB/min");
        assert_eq!(evidence(finding, "monotonic"), "yes");
        assert_eq!(evidence(finding, "growth"), "19.5 → 22.4 GiB");
        assert_eq!(evidence(finding, "share of VRAM"), "3.7% of 78.1 GiB");
        let mut unflagged_leak = with_vram(&steady(60, 90.0), |i| 20_000.0 + 50.0 * i as f64);
        one_node_missing(&mut unflagged_leak, 25..31, false);
        assert!(
            !ids(&analyze_telemetry_patterns(
                &unflagged_leak,
                &[],
                DT,
                IDLE,
                &[]
            ))
            .contains(&"vram_growth"),
            "without the coverage flag the dip hides the leak"
        );
    }

    #[test]
    fn imbalance_finding_quotes_the_shared_active_window_mean() {
        // 10 idle ticks, 40 active ticks (GPU 0 at 90 %, GPU 1 at 50 %), then
        // 10 idle ticks at shutdown.
        let active = |i: usize| (10..50).contains(&i);
        let utils: Vec<f64> = (0..60)
            .map(|i| if active(i) { 70.0 } else { 1.0 })
            .collect();
        let ticks = series(&utils);
        let devices: Vec<DevicePoint> = (0..60)
            .flat_map(|i| {
                let (first, second) = if active(i) { (90.0, 50.0) } else { (1.0, 1.0) };
                [("0", first), ("1", second)]
                    .map(|(index, util_pct)| point((i as u64 * DT) as f64, "n", index, util_pct))
            })
            .collect();

        let means = device_active_means(&ticks, &devices, IDLE, &[]);
        let summary: Vec<(&str, &str, &str, f64, f64, usize)> = means
            .iter()
            .map(|m| {
                (
                    m.node.as_str(),
                    m.device.as_str(),
                    m.name.as_str(),
                    m.mean_pct,
                    m.p95_pct,
                    m.sample_count,
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                ("n", "0", "GPU 0", 90.0, 90.0, 40),
                ("n", "1", "GPU 1", 50.0, 50.0, 40)
            ]
        );

        let findings = analyze_telemetry_patterns(&ticks, &devices, DT, IDLE, &[]);
        let finding = find(&findings, "gpu_imbalance");
        assert_eq!(evidence(finding, "lagging"), "n GPU 1");
        let lagging = means.iter().find(|m| m.device == "1").unwrap();
        assert!(
            finding
                .summary
                .starts_with(&format!("n GPU 1 averages {:.0}%, ", lagging.mean_pct)),
            "{}",
            finding.summary
        );
        assert_eq!(evidence(finding, "lag"), "20 pp below median");
        // The finding covers the active window, not the idle head and tail.
        assert_eq!(finding.window_rel_s, Some((50.0, 245.0)));
    }

    #[test]
    fn device_active_means_drop_declared_idle_and_non_finite_readings() {
        let ticks = series(&steady(20, 80.0));
        let mut devices = device_points(&[("n", "0", 80.0), ("n", "1", 40.0)], 20);
        // The first 10 ticks (0 s..45 s) lie in a declared idle phase.
        for point in devices.iter_mut().filter(|p| p.rel_s < 50.0) {
            point.util_pct = 10.0;
        }
        devices.push(point(60.0, "n", "0", f64::NAN));
        let means = device_active_means(&ticks, &devices, IDLE, &[(0.0, 45.0)]);
        assert_eq!(means.len(), 2);
        assert_eq!((means[0].mean_pct, means[0].sample_count), (80.0, 10));
        assert_eq!((means[1].mean_pct, means[1].sample_count), (40.0, 10));

        // A fleet that never becomes active has no active window: the mean
        // covers every reading of the run.
        let idle_ticks = series(&steady(20, 2.0));
        let idle_devices = device_points(&[("n", "0", 3.0), ("n", "1", 1.0)], 20);
        let idle_means = device_active_means(&idle_ticks, &idle_devices, IDLE, &[]);
        assert_eq!(
            idle_means.iter().map(|m| m.mean_pct).collect::<Vec<_>>(),
            [3.0, 1.0]
        );
        assert!(device_active_means(&ticks, &[], IDLE, &[]).is_empty());
    }

    #[test]
    fn telemetry_gaps_merge_spans_and_count_missing_ticks() {
        let mut ticks = series(&steady(60, 90.0));
        for tick in &mut ticks[10..14] {
            tick.is_gap = true; // 4 ticks: 50 s..70 s, closed by the tick at 70 s
        }
        ticks[30].is_gap = true; // a single 5 s gap is below 2×Δt
        ticks.retain(|tick| !(200.0..=240.0).contains(&tick.rel_s)); // 200..240 never written
        let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
        let finding = find(&findings, "telemetry_gaps");
        assert_eq!(evidence(finding, "gaps"), "2");
        // Durations go through `format_duration_human` (`1m 05s`, not `65s`),
        // and the offset is a clock reading into the run.
        assert_eq!(evidence(finding, "total"), "1m 05s");
        assert_eq!(evidence(finding, "largest"), "45s at +03:20");
        assert_eq!(
            finding.summary,
            "2 gaps without samples totalling 1m 05s (22% of the run); the largest lasted 45s. \
             Conclusions about those windows are not supported."
        );
        assert_eq!(finding.window_rel_s, Some((200.0, 245.0)));
        assert_eq!(finding.severity, PatternSeverity::Warn);

        // In a run of an hour or more the offset carries the hour.
        let mut long_run = series(&steady(800, 90.0));
        long_run.retain(|tick| !(3700.0..=3790.0).contains(&tick.rel_s));
        let findings = analyze_telemetry_patterns(&long_run, &[], DT, IDLE, &[]);
        let finding = find(&findings, "telemetry_gaps");
        assert_eq!(evidence(finding, "total"), "1m 35s");
        assert_eq!(evidence(finding, "largest"), "1m 35s at +1:01:40");

        let clean = series(&steady(60, 90.0));
        assert!(
            !ids(&analyze_telemetry_patterns(&clean, &[], DT, IDLE, &[]))
                .contains(&"telemetry_gaps")
        );
    }

    #[test]
    fn short_summaries_state_each_detectors_numbers_within_forty_characters() {
        use ShortSummaryFacts as Facts;

        assert_eq!(
            short_summary(Facts::StartupIdle {
                idle_seconds: 252.0
            }),
            "GPUs idle for the first 4m 12s"
        );
        assert_eq!(
            short_summary(Facts::PeriodicDips {
                low_pct: 45.2,
                period_seconds: 60.0
            }),
            "dips to 45% about every 1m"
        );
        assert_eq!(
            short_summary(Facts::LaggingGpu {
                node: "node-02",
                name: "GPU 2",
                lag_pp: 30.4
            }),
            "node-02 GPU 2 runs 30 pp below median"
        );
        assert_eq!(
            short_summary(Facts::GpuSpread {
                wide_tick_fraction: 0.4
            }),
            "GPUs over 20 pp apart in 40% of ticks"
        );
        assert_eq!(
            short_summary(Facts::VramGrowth {
                slope_mib_per_min: 1152.3
            }),
            "GPU memory +1.1 GiB/min"
        );
        assert_eq!(
            short_summary(Facts::VramGrowth {
                slope_mib_per_min: 599.6
            }),
            "GPU memory +600 MiB/min"
        );
        // Two units pad the minor one; the phrase is the same in the long
        // summary and in the evidence.
        assert_eq!(
            short_summary(Facts::StartupIdle { idle_seconds: 65.0 }),
            "GPUs idle for the first 1m 05s"
        );
        assert_eq!(
            short_summary(Facts::PeriodicDips {
                low_pct: 34.0,
                period_seconds: 3_900.0
            }),
            "dips to 34% about every 1h 05m"
        );
        assert_eq!(
            short_summary(Facts::TelemetryGaps {
                count: 3,
                total_seconds: 113.0
            }),
            "3 gaps, 1m 53s unobserved"
        );
        assert_eq!(
            short_summary(Facts::TelemetryGaps {
                count: 1,
                total_seconds: 45.0
            }),
            "1 gap, 45s unobserved"
        );

        // The longest phrases a run can produce still fit: with two-digit
        // and with padded one-digit minor units, and with memory in MiB and
        // in GiB.
        let longest = [
            short_summary(Facts::StartupIdle {
                idle_seconds: 400.0 * 86_400.0 + 23.0 * 3_600.0,
            }),
            short_summary(Facts::StartupIdle {
                idle_seconds: 400.0 * 86_400.0 + 3.0 * 3_600.0,
            }),
            short_summary(Facts::PeriodicDips {
                low_pct: 100.0,
                period_seconds: 86_399.0,
            }),
            short_summary(Facts::PeriodicDips {
                low_pct: 100.0,
                period_seconds: 23.0 * 3_600.0 + 5.0 * 60.0,
            }),
            short_summary(Facts::GpuSpread {
                wide_tick_fraction: 1.0,
            }),
            short_summary(Facts::VramGrowth {
                slope_mib_per_min: 9_999_999.0,
            }),
            short_summary(Facts::VramGrowth {
                slope_mib_per_min: 1_023.0,
            }),
            short_summary(Facts::TelemetryGaps {
                count: 99_999,
                total_seconds: 400.0 * 86_400.0 + 23.0 * 3_600.0,
            }),
            short_summary(Facts::TelemetryGaps {
                count: 99_999,
                total_seconds: 400.0 * 86_400.0 + 3.0 * 3_600.0,
            }),
        ];
        assert_eq!(longest[1], "GPUs idle for the first 400d 03h");
        assert_eq!(longest[3], "dips to 100% about every 23h 05m");
        assert_eq!(longest[5], "GPU memory +9765.6 GiB/min");
        assert_eq!(longest[6], "GPU memory +1023 MiB/min");
        assert_eq!(longest[8], "99999 gaps, 400d 03h unobserved");
        for phrase in longest {
            assert!(
                phrase.chars().count() <= SHORT_SUMMARY_MAX_CHARS,
                "{phrase}"
            );
            assert!(!phrase.contains('…'), "{phrase}");
            assert!(!phrase.ends_with('.'), "{phrase}");
        }
    }

    #[test]
    fn short_summary_shortens_the_node_and_never_the_gpu_index_or_the_numbers() {
        const LONG_NODE: &str = "gpu-node-0123.cluster.example.org";
        let lagging = |node: &str, name: &str, lag_pp: f64| {
            short_summary(ShortSummaryFacts::LaggingGpu { node, name, lag_pp })
        };

        // What fits is not touched.
        assert_eq!(
            lagging("haicn0302", "GPU 2", 31.0),
            "haicn0302 GPU 2 runs 31 pp below median"
        );

        // A long node name loses its middle; `GPU <index>` and the lag stay.
        let long_node = lagging(LONG_NODE, "GPU 2", 30.0);
        assert_eq!(long_node, "gpu-n….org GPU 2 runs 30 pp below median");
        assert_eq!(long_node.chars().count(), SHORT_SUMMARY_MAX_CHARS);
        let widest = lagging(LONG_NODE, "GPU 10", 100.0);
        assert_eq!(widest, "gpu-…org GPU 10 runs 100 pp below median");
        assert_eq!(widest.chars().count(), SHORT_SUMMARY_MAX_CHARS);

        // A device without a recorded index is named by its UUID, which is
        // too long to stay whole: the node keeps its name while the UUID
        // keeps a readable share.
        let long_device = lagging("haicn0302", "GPU-1356caa1-12", 30.0);
        assert_eq!(long_device, "haicn0302 GPU…12 runs 30 pp below median");
        assert_eq!(long_device.chars().count(), SHORT_SUMMARY_MAX_CHARS);

        // A long node and a full UUID are both shortened; the lag is intact.
        let both = lagging(LONG_NODE, "GPU-5d6f7a2e-1b3c-4d5e-8f90-123456789abc", 100.0);
        assert_eq!(both, "gpu-….org GP…bc runs 100 pp below median");
        assert_eq!(both.chars().count(), SHORT_SUMMARY_MAX_CHARS);

        // Without a recorded node only the device is named.
        assert_eq!(lagging("", "GPU 3", 15.0), "GPU 3 runs 15 pp below median");
        assert_eq!(device_on_node("", "GPU 3"), "GPU 3");
        assert_eq!(device_on_node("node-02", "GPU 2"), "node-02 GPU 2");

        assert_eq!(middle_ellipsis("abcdefghij", 10), "abcdefghij");
        assert_eq!(middle_ellipsis("abcdefghij", 6), "abc…ij");
        assert_eq!(middle_ellipsis("abcdefghij", 1), "…");
        assert_eq!(middle_ellipsis("abcdefghij", 0), "");
        assert_eq!(middle_ellipsis("knoten-äöü-07", 8), "knot…-07");
    }

    #[test]
    fn every_detector_fills_its_short_summary_from_its_own_numbers() {
        // 12 idle ticks (60 s) before the GPUs start.
        let mut utils = steady(12, 1.0);
        utils.extend(steady(48, 90.0));
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        let startup = find(&findings, "startup_idle");
        assert_eq!(startup.short_summary, "GPUs idle for the first 1m");
        assert!(startup.needs_run_start());

        // A 30 s sawtooth between 30 % and 95 %.
        let utils: Vec<f64> = (0..72)
            .map(|i| if i % 6 < 4 { 95.0 } else { 30.0 })
            .collect();
        let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
        let dips = find(&findings, "periodic_dips");
        assert_eq!(dips.short_summary, "dips to 30% about every 30s");
        assert!(!dips.needs_run_start());

        // One device 36 pp below the median device.
        let devices = device_points(
            &[
                ("node01", "0", 92.0),
                ("node01", "1", 90.0),
                ("node02", "0", 91.0),
                ("node02", "1", 55.0),
            ],
            20,
        );
        let findings =
            analyze_telemetry_patterns(&series(&steady(20, 85.0)), &devices, DT, IDLE, &[]);
        let imbalance = find(&findings, "gpu_imbalance");
        assert_eq!(
            imbalance.short_summary,
            "node02 GPU 1 runs 36 pp below median"
        );
        assert!(!imbalance.needs_run_start());

        // Two GPUs trading places: no lagging mean, a wide spread every tick.
        let trading: Vec<DevicePoint> = (0..20)
            .flat_map(|i| {
                let (a, b) = if i % 2 == 0 {
                    (90.0, 50.0)
                } else {
                    (50.0, 90.0)
                };
                [("0", a), ("1", b)]
                    .map(|(index, util_pct)| point((i * DT) as f64, "n", index, util_pct))
            })
            .collect();
        let findings =
            analyze_telemetry_patterns(&series(&steady(20, 70.0)), &trading, DT, IDLE, &[]);
        assert_eq!(
            find(&findings, "gpu_imbalance").short_summary,
            "GPUs over 20 pp apart in 100% of ticks"
        );

        // +50 MiB per 5 s tick.
        let ticks = with_vram(&steady(60, 90.0), |i| 20_000.0 + 50.0 * i as f64);
        let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
        let growth = find(&findings, "vram_growth");
        assert_eq!(growth.short_summary, "GPU memory +600 MiB/min");
        assert!(growth.needs_run_start());

        // Two gaps of 20 s and 45 s.
        let mut ticks = series(&steady(60, 90.0));
        for tick in &mut ticks[10..14] {
            tick.is_gap = true;
        }
        ticks.retain(|tick| !(200.0..=240.0).contains(&tick.rel_s));
        let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
        let gaps = find(&findings, "telemetry_gaps");
        assert_eq!(gaps.short_summary, "2 gaps, 1m 05s unobserved");
        assert!(!gaps.needs_run_start());

        for finding in &findings {
            assert!(
                finding.short_summary.chars().count() <= SHORT_SUMMARY_MAX_CHARS,
                "{}",
                finding.short_summary
            );
        }
    }

    #[test]
    fn findings_are_ordered_by_severity_and_empty_input_is_quiet() {
        assert!(analyze_telemetry_patterns(&[], &[], DT, IDLE, &[]).is_empty());
        // 44 idle ticks with 2 gap ticks leave 210 s observed idle of 415 s (> 50% -> Critical).
        let mut utils = steady(44, 0.0);
        utils.extend((0..40).map(|i| if i % 6 < 4 { 95.0 } else { 30.0 }));
        let mut ticks = series(&utils);
        ticks[2].is_gap = true;
        ticks[3].is_gap = true;
        let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
        assert_eq!(findings[0].id, "startup_idle");
        assert_eq!(findings[0].severity, PatternSeverity::Critical);
        let severities: Vec<PatternSeverity> = findings.iter().map(|f| f.severity).collect();
        let mut sorted = severities.clone();
        sorted.sort_by(|a, b| b.cmp(a));
        assert_eq!(severities, sorted);
    }

    #[test]
    fn startup_idle_does_not_credit_unobserved_gaps_or_sampler_stalls() {
        // Two idle ticks (0 s, 5 s), then a 500 s sampler blackout, then busy
        // from 505 s through 600 s: only 10 s of idle was actually observed.
        let mut stalled = vec![tick(0, 1.0), tick(1, 1.0)];
        for step in (505..=600).step_by(DT as usize) {
            stalled.push(PatternTick {
                rel_s: step as f64,
                ..tick(0, 90.0)
            });
        }
        let findings = analyze_telemetry_patterns(&stalled, &[], DT, IDLE, &[]);
        assert!(
            !ids(&findings).contains(&"startup_idle"),
            "stall must not count as startup idle: {findings:?}"
        );

        // Explicit `is_gap` ticks before activation are also excluded.
        let mut gapped = series(&steady(60, 1.0));
        for item in &mut gapped[2..40] {
            item.is_gap = true;
        }
        for item in &mut gapped[40..] {
            item.gpu_util_pct = Some(90.0);
        }
        let findings = analyze_telemetry_patterns(&gapped, &[], DT, IDLE, &[]);
        assert!(
            !ids(&findings).contains(&"startup_idle"),
            "explicit gap ticks must not count as startup idle: {findings:?}"
        );
    }

    #[test]
    fn periodic_dips_do_not_compress_gaps_and_stay_bounded_on_long_runs() {
        // Repeating 2-high / 2-low bursts separated by 60 s gaps: compressing
        // out the gaps would synthesize a fake 20 s sawtooth.
        let mut gapped = Vec::new();
        for burst in 0..8_u64 {
            let base = burst * 80;
            for (offset, util) in [(0, 95.0), (5, 95.0), (10, 25.0), (15, 25.0)] {
                gapped.push(PatternTick {
                    rel_s: (base + offset) as f64,
                    ..tick(0, util)
                });
            }
        }
        let findings = analyze_telemetry_patterns(&gapped, &[], DT, IDLE, &[]);
        assert!(
            !ids(&findings).contains(&"periodic_dips"),
            "gaps must not be compressed into fake periodicity: {findings:?}"
        );

        // A long run above `PERIODIC_MAX_POINTS` still resolves short periods
        // (30 s at 5 s interval) without aliasing or quadratic blow-up.
        let long_short_period: Vec<PatternTick> = (0..4_500_usize)
            .map(|i| tick(i, if i % 6 < 4 { 95.0 } else { 30.0 }))
            .collect();
        let findings = analyze_telemetry_patterns(&long_short_period, &[], DT, IDLE, &[]);
        let dips = find(&findings, "periodic_dips");
        assert_eq!(evidence(dips, "period"), "~30s");

        // A long run above `PERIODIC_MAX_POINTS` also resolves long periods
        // (900 s at 1 s interval) through the downsampled pass.
        let long_slow_period: Vec<PatternTick> = (0..4_500_usize)
            .map(|i| PatternTick {
                rel_s: i as f64,
                ..tick(0, if i % 900 < 600 { 95.0 } else { 30.0 })
            })
            .collect();
        let findings = analyze_telemetry_patterns(&long_slow_period, &[], 1, IDLE, &[]);
        let dips = find(&findings, "periodic_dips");
        assert_eq!(evidence(dips, "period"), "~15m");
    }

    #[test]
    fn telemetry_gaps_detects_blackout_immediately_preceding_a_gap_tick() {
        // Observed at 0, 5, 10; missing 15..105; single `is_gap` tick at 110;
        // observed again at 115..150. The blackout [15, 115] must not be hidden.
        let mut ticks = vec![tick(0, 90.0), tick(1, 90.0), tick(2, 90.0)];
        ticks.push(PatternTick {
            rel_s: 110.0,
            is_gap: true,
            ..tick(0, 0.0)
        });
        for step in (115..=150).step_by(DT as usize) {
            ticks.push(PatternTick {
                rel_s: step as f64,
                ..tick(0, 90.0)
            });
        }
        let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
        let gaps = find(&findings, "telemetry_gaps");
        assert_eq!(evidence(gaps, "gaps"), "1");
        assert_eq!(evidence(gaps, "total"), "1m 40s");
        assert_eq!(gaps.window_rel_s, Some((15.0, 115.0)));

        // Same when the blackout precedes a trailing `is_gap` tick at the end.
        let trailing = vec![
            tick(0, 90.0),
            tick(1, 90.0),
            PatternTick {
                rel_s: 105.0,
                is_gap: true,
                ..tick(0, 0.0)
            },
        ];
        let findings = analyze_telemetry_patterns(&trailing, &[], DT, IDLE, &[]);
        let gaps = find(&findings, "telemetry_gaps");
        assert_eq!(gaps.window_rel_s, Some((10.0, 110.0)));
    }
}
