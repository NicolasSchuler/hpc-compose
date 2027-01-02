//! Time-series telemetry signal detectors: periodic GPU utilization dips
//! (autocorrelation), monotonic or large VRAM growth (Theil-Sen slope), and
//! sampler telemetry gaps.

use crate::job::measurements::{SAMPLER_STALL_INTERVAL_MULTIPLIER, credited_stretch_f64};
use crate::memory::format_memory_mib;

use super::summary::{
    ShortSummaryFacts, format_run_offset, human_duration, memory_range, short_summary,
};
use super::{Context, PatternFinding, PatternSeverity, PatternTick, percentile};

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
/// VRAM growth of at least this share of total VRAM is reportable.
const VRAM_GROWTH_MIN_TOTAL_FRACTION: f64 = 0.05;
/// Minimum robust (Theil–Sen) VRAM slope, in MiB per minute.
const VRAM_GROWTH_MIN_SLOPE_MIB_PER_MIN: f64 = 10.0;
/// Theil–Sen is quadratic; longer series are evenly thinned to this size.
const THEIL_SEN_MAX_POINTS: usize = 240;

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

pub(super) fn detect_periodic_dips(
    context: &Context<'_>,
    activation: Option<f64>,
) -> Option<PatternFinding> {
    let activation = activation?;
    // Split steady-state ticks into contiguous regular observed runs so missing
    // time across telemetry gaps or declared-idle phases is never compressed.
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
            if credited_stretch_f64(dt, context.interval) < dt {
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
    let nyquist = human_duration(SAMPLER_STALL_INTERVAL_MULTIPLIER * context.interval);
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

/// Reports GPU memory that keeps growing while the GPUs work.
///
/// The series ends at the last tick above the idle threshold, so memory freed
/// at shutdown does not cancel growth that lasted the whole run. Ticks with
/// partial coverage are skipped: a fleet-wide sum over fewer nodes is not
/// comparable with the sum over all of them.
pub(super) fn detect_vram_growth(context: &Context<'_>) -> Option<PatternFinding> {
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

pub(super) fn detect_telemetry_gaps(context: &Context<'_>) -> Option<PatternFinding> {
    let min_gap = SAMPLER_STALL_INTERVAL_MULTIPLIER * context.interval;
    let mut gaps: Vec<(f64, f64)> = Vec::new();
    let mut open: Option<f64> = None;
    let mut previous: Option<&PatternTick> = None;
    for tick in context.ticks {
        // Check for missing ticks before branching on `tick.is_gap` so a
        // blackout immediately preceding a gap marker opens at
        // `prev.rel_s + interval` and is never hidden by the marker.
        if let Some(prev) = previous
            && !prev.is_gap
        {
            let dt = tick.rel_s - prev.rel_s;
            if dt > 0.0 && credited_stretch_f64(dt, context.interval) < dt {
                open.get_or_insert(prev.rel_s + context.interval);
            }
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
