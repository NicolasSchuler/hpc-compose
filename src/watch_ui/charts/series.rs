//! Metric series resampling, waveform cell painting, and chart window selection.

use super::{RulerAnchor, sampler_interval_seconds, whole};
use crate::term::StyleContext;
use crate::watch_ui::model::WatchFrameModel;
use crate::watch_ui::telemetry::{
    TelemetryTickSample, WatchTelemetry, history_offsets_from, live_chart_origin,
    telemetry_history_interval,
};
use crate::watch_ui::widgets::{Glyphs, RenderStyle, Tint};
use std::borrow::Cow;

/// One metric row of the telemetry panel.
pub(super) struct MetricSeries {
    pub(super) label: String,
    pub(super) values: Vec<Option<f64>>,
    /// Observed values the statistics read: the raw ticks of the window,
    /// never the chart's merged buckets when raw ticks are kept.
    pub(super) raw: Vec<f64>,
    /// Run statistics of the shared derivation (mean, p95, peak), which a
    /// finished run's whole-run row states as the HTML report does.
    pub(super) summary: Option<(Option<f64>, Option<f64>, Option<f64>)>,
    /// Newest raw reading of a live job (`None` when the newest tick has
    /// none: a gap, or a fleet sum broken by a partial tick).
    pub(super) now: Option<f64>,
    /// Highest single-tick reading of the window, exact across merged
    /// buckets (`None` where peaks are not kept, as for per-node CPU).
    pub(super) peak: Option<f64>,
    /// Full scale of the meter and waveform.
    pub(super) scale: f64,
    pub(super) unit: &'static str,
    /// The metric is a fleet sum, dropped where only part of the fleet
    /// reported: such stretches draw as partial, not as a gap or a dip.
    pub(super) fleet_sum: bool,
    /// Color of the series' meter and waveform.
    pub(super) tint: Tint,
}

/// Resamples bucket values onto `slots` evenly spaced points spanning
/// `0..span` seconds (`offsets` are seconds after the chart start). A slot
/// averages the buckets inside it, else holds the latest bucket within 2.0
/// intervals (matching the unified `> 2 * interval` stall threshold); anything
/// farther is a gap (`None`). Leading slots before `offsets[0]` also tolerate
/// normal startup alignment (`offsets[0] <= 2 * interval`).
pub(super) fn resample_span(
    offsets: &[f64],
    values: &[Option<f64>],
    interval: u64,
    span: f64,
    slots: usize,
) -> Vec<Option<f64>> {
    if slots == 0 || offsets.is_empty() {
        return vec![None; slots];
    }
    let width = (span / slots as f64).max(f64::EPSILON);
    let hold = interval as f64 * 2.0;
    let mut out = Vec::with_capacity(slots);
    let mut cursor = 0usize;
    for slot in 0..slots {
        let lo = slot as f64 * width;
        let hi = lo + width;
        let mut sum = 0.0;
        let mut count = 0usize;
        let mut saw_any_bucket = false;
        let mut index = cursor;
        while index < offsets.len() && offsets[index] < hi {
            if offsets[index] >= lo {
                saw_any_bucket = true;
                if let Some(value) = values[index] {
                    sum += value;
                    count += 1;
                }
            }
            index += 1;
        }
        if count > 0 {
            out.push(Some(sum / count as f64));
        } else if saw_any_bucket {
            // Explicit `None` gap bucket(s) landed in this slot: preserve the gap
            // instead of holding the preceding reading across it.
            out.push(None);
        } else {
            // Latest bucket at or before this slot.
            let latest = offsets[..index].partition_point(|offset| *offset <= lo);
            let held = match latest.checked_sub(1) {
                Some(prev) => (lo - offsets[prev] <= hold)
                    .then_some(values[prev])
                    .flatten(),
                None => (offsets[0] <= hold).then_some(values[0]).flatten(),
            };
            out.push(held);
        }
        cursor = index;
    }
    out
}

/// What one plot cell shows, which decides its color.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CellKind {
    /// A reading, in the color of its series.
    Reading,
    /// Fully observed coverage: a quiet line that recedes behind the gaps.
    Observed,
    /// Only part of the fleet reported.
    Partial,
    /// Not observed, beside a chart's readings.
    ChartGap,
    /// Not observed, in the coverage track, where gaps are the message.
    CoverageGap,
}

/// Paints plot cells, one escape pair per run of equal kind, and pads the row
/// to `total_cells`: columns after the newest sample stay blank so a short
/// history is never stretched into false "not observed" gaps.
pub(super) fn paint_cells(
    cells: &[(CellKind, &'static str)],
    total_cells: usize,
    tint: Tint,
    style: &StyleContext,
) -> String {
    let mut out = String::new();
    for run in cells.chunk_by(|left, right| left.0 == right.0) {
        let text = run.iter().map(|(_, glyph)| *glyph).collect::<String>();
        out.push_str(&match run[0].0 {
            CellKind::Reading => tint(style, &text),
            CellKind::Observed | CellKind::ChartGap => style.muted(&text),
            CellKind::Partial | CellKind::CoverageGap => style.warning(&text),
        });
    }
    out.push_str(&" ".repeat(total_cells.saturating_sub(cells.len())));
    out
}

/// A waveform of `rows` rows (top row first), each `total_cells` wide, one
/// column per entry of `slots`. The bars stack [`Glyphs::ramp`]'s eight levels
/// per row; a reading of 0 still draws the lowest level, so only gaps lack a
/// baseline.
pub(super) fn render_waveform(
    slots: &[Option<f64>],
    partial: &[bool],
    metric: &MetricSeries,
    rows: usize,
    total_cells: usize,
    rs: RenderStyle<'_>,
) -> Vec<String> {
    let g = rs.glyphs;
    let steps = g.ramp.len();
    let top_level = (rows * steps).saturating_sub(1) as f64;
    let scale = metric.scale.max(f64::EPSILON);
    (0..rows)
        .rev()
        .map(|row| {
            let cells = slots
                .iter()
                .enumerate()
                .map(|(index, value)| match value {
                    Some(value) => {
                        let share = (value / scale).clamp(0.0, 1.0);
                        let level = 1 + (share * top_level).round() as usize;
                        let filled = level.saturating_sub(row * steps).min(steps);
                        let glyph = filled.checked_sub(1).map_or(" ", |step| g.ramp[step]);
                        (CellKind::Reading, glyph)
                    }
                    None if partial.get(index).copied().unwrap_or(false) => {
                        (CellKind::Partial, g.shade)
                    }
                    None => (CellKind::ChartGap, g.hatch),
                })
                .collect::<Vec<_>>();
            paint_cells(&cells, total_cells, metric.tint, rs.style)
        })
        .collect()
}

/// A statistic such as `91%` or `2547W`; `—` when not stated, never `0`.
pub(super) fn format_metric_value(value: Option<f64>, unit: &str, g: &Glyphs) -> String {
    value.map_or_else(|| g.none.to_string(), |v| format!("{}{unit}", whole(v)))
}

/// The samples and time range one telemetry chart shows.
pub(super) struct ChartView<'a> {
    pub(super) samples: Cow<'a, [TelemetryTickSample]>,
    /// Seconds after the chart start of every sample.
    pub(super) offsets: Vec<f64>,
    /// Unix timestamp of the left edge of the chart (`0.0` offset), when known.
    pub(super) start_unix: Option<u64>,
    /// Seconds one sample stands for.
    pub(super) interval: u64,
    /// Seconds the chart spans.
    pub(super) span: f64,
    pub(super) anchor: RulerAnchor,
}

/// What the telemetry charts show for the selected window (`t`).
pub(super) fn chart_view<'a>(m: &'a WatchFrameModel<'_>) -> ChartView<'a> {
    let history: Cow<'a, [TelemetryTickSample]> = if m.telemetry.history.is_empty() {
        Cow::Owned(
            m.telemetry
                .current
                .map(WatchTelemetry::to_tick_sample)
                .into_iter()
                .collect(),
        )
    } else {
        Cow::Borrowed(m.telemetry.history)
    };
    let sampler = sampler_interval_seconds(m);
    let origin = match m.telemetry.finished {
        Some(run) => Some(run.t0_unix),
        None => live_chart_origin(m.snapshot, &history),
    };
    let newest = history
        .iter()
        .rev()
        .find_map(TelemetryTickSample::newest_at);
    let tick = sampler.unwrap_or_else(|| telemetry_history_interval(&history, None));
    let settled = m.telemetry.finished.is_some() || m.archive_mode || m.snapshot.scheduler.terminal;
    let end_unix = match m.telemetry.finished {
        Some(run) => Some(run.t_end_unix.max(newest.unwrap_or(0))),
        None => newest.map(|newest| {
            let end = newest + tick;
            // A stalled sampler reads as not observed up to now.
            if !settled && m.now > end + 2 * tick {
                m.now
            } else {
                end
            }
        }),
    };
    match m.telemetry.window.span_seconds() {
        None => {
            let interval = telemetry_history_interval(&history, sampler);
            let offsets = history_offsets_from(&history, interval, origin);
            let data_end = offsets.last().copied().unwrap_or(0.0) + interval as f64;
            let span = match (origin, end_unix) {
                (Some(origin), Some(end)) if end > origin => ((end - origin) as f64).max(data_end),
                _ => data_end,
            };
            ChartView {
                samples: history,
                offsets,
                start_unix: origin,
                interval,
                span,
                anchor: RulerAnchor::Start,
            }
        }
        Some(window) => {
            let end = end_unix.unwrap_or(m.now);
            let start = end.saturating_sub(window).max(origin.unwrap_or(0));
            let source: &[TelemetryTickSample] = if m.telemetry.recent.is_empty() {
                &history
            } else {
                m.telemetry.recent
            };
            let samples = source
                .iter()
                .filter(|sample| sample.at.is_some_and(|at| at >= start && at <= end))
                .cloned()
                .collect::<Vec<_>>();
            let interval = telemetry_history_interval(&samples, sampler);
            let offsets = samples
                .iter()
                .map(|sample| sample.at.unwrap_or(start).saturating_sub(start) as f64)
                .collect();
            ChartView {
                samples: Cow::Owned(samples),
                offsets,
                start_unix: Some(start),
                interval,
                span: end.saturating_sub(start).max(1) as f64,
                anchor: RulerAnchor::End(if settled { "end" } else { "now" }),
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LiveNowCollector {
    Gpu,
    Cpu,
}

/// Picks the newest observation for `collector` from `live_pool` within
/// `<= 2 * nominal` of `reference_ts`, skipping healthy staggered ticks from
/// the other collector while stopping on full gaps or stale readings.
pub(super) fn pick_live_now_sample(
    live_pool: &[TelemetryTickSample],
    collector: LiveNowCollector,
    reference_ts: Option<u64>,
    max_age: u64,
) -> Option<&TelemetryTickSample> {
    let last = live_pool.last()?;
    let Some(ref_ts) = reference_ts else {
        // Untimed synthetic ticks: keep the newest sample verbatim.
        return (!last.is_gap()).then_some(last);
    };
    for sample in live_pool.iter().rev() {
        if sample
            .newest_at()
            .is_some_and(|at| ref_ts.saturating_sub(at) > max_age)
        {
            return None;
        }
        if sample.is_gap() {
            return None;
        }
        match collector {
            LiveNowCollector::Gpu => {
                if sample.has_gpu_reading() || sample.degraded_or_missing {
                    return Some(sample);
                }
                // Healthy standalone CPU-only tick: keep scanning within max_age.
            }
            LiveNowCollector::Cpu => {
                if sample.cpu_util_pct.is_some() {
                    return Some(sample);
                }
                // Standalone GPU-only tick: keep scanning within max_age.
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::resample_span;

    #[test]
    fn resample_span_preserves_explicit_none_gap_buckets_while_holding_empty_slots() {
        // 5s intervals over 30s span, 6 slots (5s per slot):
        // bucket at 10.0s is an explicit `None` gap -> slot 2 MUST be `None`
        // rather than holding the 5.0s reading across it.
        let offsets = [0.0, 5.0, 10.0, 15.0, 20.0, 25.0];
        let values = [
            Some(80.0),
            Some(85.0),
            None,
            Some(90.0),
            Some(95.0),
            Some(100.0),
        ];
        let resampled = resample_span(&offsets, &values, 5, 30.0, 6);
        assert_eq!(
            resampled,
            vec![
                Some(80.0),
                Some(85.0),
                None,
                Some(90.0),
                Some(95.0),
                Some(100.0),
            ]
        );

        // When slots are finer than the sample spacing (zero buckets in slot 1),
        // empty inter-sample slots still hold the preceding reading within 2*interval.
        let wide = resample_span(&[0.0, 10.0], &[Some(60.0), Some(80.0)], 5, 15.0, 6);
        assert_eq!(wide[0], Some(60.0));
        assert_eq!(wide[1], Some(60.0));
    }
}
