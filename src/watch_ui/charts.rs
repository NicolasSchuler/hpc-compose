//! Render live and archived telemetry series at the requested time scale.

use super::input::TelemetryWindow;
use super::model::WatchFrameModel;
use super::sampler::DEFAULT_SAMPLER_INTERVAL_SECONDS;
use super::telemetry::{
    FinishedRun, LiveSeries, LiveUptime, TelemetryTickSample, TickPeaks, WatchTelemetry,
    gpu_is_primary, history_offsets_from, live_chart_origin, live_uptime_for, merge_weighted,
    telemetry_history_interval,
};
use super::text::{pad_line, sanitize_plain_text, visible_width};
use super::widgets::{
    Glyphs, compose_left_right, ellipsize, ellipsize_start, framed_panel, gauge_bar,
};
use crate::insight::run_telemetry::{best_observed_fraction, percentile_linear, window_is_partial};
use crate::job::measurements::{UtilizationSummary, format_uptime_pct_floor};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;
use std::borrow::Cow;

/// One metric row of the telemetry panel.
struct MetricSeries {
    label: String,
    values: Vec<Option<f64>>,
    /// Observed values the statistics read: the raw ticks of the window,
    /// never the chart's merged buckets when raw ticks are kept.
    raw: Vec<f64>,
    /// Run statistics of the shared derivation (mean, p95, peak), which a
    /// finished run's whole-run row states as the HTML report does.
    summary: Option<(Option<f64>, Option<f64>, Option<f64>)>,
    /// Newest raw reading of a live job (`None` when the newest tick has
    /// none: a gap, or a fleet sum broken by a partial tick).
    now: Option<f64>,
    /// Highest single-tick reading of the window, exact across merged
    /// buckets (`None` where peaks are not kept, as for per-node CPU).
    peak: Option<f64>,
    /// Full scale of the meter and waveform.
    scale: f64,
    unit: &'static str,
    /// The metric is a fleet sum, dropped where only part of the fleet
    /// reported: such stretches draw as partial, not as a gap or a dip.
    fleet_sum: bool,
}

/// Resamples bucket values onto `slots` evenly spaced points spanning
/// `0..span` seconds (`offsets` are seconds after the chart start). A slot
/// averages the buckets inside it, else holds the latest bucket within 1.5
/// intervals; anything farther is a gap (`None`).
fn resample_span(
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
    let hold = interval as f64 * 1.5;
    let mut out = Vec::with_capacity(slots);
    let mut cursor = 0usize;
    for slot in 0..slots {
        let lo = slot as f64 * width;
        let hi = lo + width;
        let mut sum = 0.0;
        let mut count = 0usize;
        let mut index = cursor;
        while index < offsets.len() && offsets[index] < hi {
            if offsets[index] >= lo
                && let Some(value) = values[index]
            {
                sum += value;
                count += 1;
            }
            index += 1;
        }
        if count > 0 {
            out.push(Some(sum / count as f64));
        } else {
            // Latest bucket at or before this slot.
            let latest = offsets[..index].partition_point(|offset| *offset <= lo);
            out.push(latest.checked_sub(1).and_then(|prev| {
                (lo - offsets[prev] <= hold)
                    .then_some(values[prev])
                    .flatten()
            }));
        }
        cursor = index;
    }
    out
}

/// Braille cell drawing two samples as bars of 1–4 dots (a reading of 0
/// still shows a baseline dot, so only gaps are blank).
fn braille_cell(left: Option<f64>, right: Option<f64>) -> char {
    const LEFT: [u32; 4] = [0x40, 0x04, 0x02, 0x01];
    const RIGHT: [u32; 4] = [0x80, 0x20, 0x10, 0x08];
    let dots = |value: Option<f64>, column: &[u32; 4]| {
        value.map_or(0, |v| {
            let height = 1 + (v.clamp(0.0, 1.0) * 3.0).round() as usize;
            column[..height].iter().sum::<u32>()
        })
    };
    char::from_u32(0x2800 + dots(left, &LEFT) + dots(right, &RIGHT)).unwrap_or(' ')
}

/// A waveform of exactly `cells` cells: Braille (two samples per cell) on
/// UTF-8 terminals, the ASCII ramp otherwise. A cell without readings draws
/// the shade where only part of the fleet reported (`partial`), else the
/// hatch (not observed).
fn render_waveform(
    slots: &[Option<f64>],
    partial: &[bool],
    scale: f64,
    cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> String {
    let scale = scale.max(f64::EPSILON);
    let norm = |value: Option<f64>| value.map(|v| v / scale);
    let mut out = String::new();
    for cell in 0..cells {
        let left = slots.get(cell * 2).copied().flatten();
        let right = slots.get(cell * 2 + 1).copied().flatten();
        if left.is_none() && right.is_none() {
            let partial_cell = partial.get(cell * 2).copied().unwrap_or(false)
                || partial.get(cell * 2 + 1).copied().unwrap_or(false);
            out.push_str(&if partial_cell {
                style.warning(g.shade)
            } else {
                style.muted(g.hatch)
            });
        } else if g.braille {
            out.push_str(&style.info(&braille_cell(norm(left), norm(right)).to_string()));
        } else {
            let value = merge_weighted(norm(left), 1.0, norm(right), 1.0).unwrap_or(0.0);
            let index = (value.clamp(0.0, 1.0) * 7.0).round() as usize;
            out.push_str(&style.info(g.ramp[index.min(7)]));
        }
    }
    out
}

/// A statistic such as `91%` or `2547W`; `—` when not stated, never `0`.
fn format_metric_value(value: Option<f64>, unit: &str, g: &Glyphs) -> String {
    value.map_or_else(|| g.none.to_string(), |v| format!("{}{unit}", whole(v)))
}

/// A whole number, rounded half away from zero like the header gauges'
/// `round()`. Every number a frame shows twice goes through here: `{:.0}`
/// alone rounds halves to even, so 32.5 % read 32 % in the panel and 33 % in
/// the header of the same frame, and 900.5 W read 900 W and 901 W.
pub(super) fn whole(value: f64) -> String {
    // `+ 0.0` turns a rounded `-0.0` into `0`.
    format!("{:.0}", value.round() + 0.0)
}

/// `M:SS` (or `H:MM:SS`) for the time ruler, without a sign.
fn ruler_clock(seconds: f64) -> String {
    let total = seconds.max(0.0).round() as u64;
    if total >= 3_600 {
        format!(
            "{}:{:02}:{:02}",
            total / 3_600,
            (total % 3_600) / 60,
            total % 60
        )
    } else {
        format!("{}:{:02}", total / 60, total % 60)
    }
}

/// `+M:SS` (or `+H:MM:SS`) offsets for the time ruler and finding windows.
pub(super) fn ruler_label(seconds: f64) -> String {
    format!("+{}", ruler_clock(seconds))
}

/// What the time ruler counts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RulerAnchor {
    /// Offsets after the chart start (`+0:00 … +1:32:40`).
    Start,
    /// Time before the chart end, which reads `now` for a live job and
    /// `end` for a finished one (`-15:00 … now`).
    End(&'static str),
}

/// Time ruler of exactly `cells` cells counting from the chart start.
pub(super) fn render_time_ruler(span_seconds: f64, cells: usize) -> String {
    render_anchored_ruler(span_seconds, cells, RulerAnchor::Start)
}

/// Time ruler of exactly `cells` cells: both ends, and quarter marks
/// wherever they fit without colliding.
fn render_anchored_ruler(span_seconds: f64, cells: usize, anchor: RulerAnchor) -> String {
    /// Writes `label` at `position` unless it would touch another label.
    fn place(row: &mut [char], position: usize, label: &str) {
        let chars = label.chars().collect::<Vec<_>>();
        let cells = row.len();
        let start = position.min(cells.saturating_sub(chars.len()));
        let end = start + chars.len();
        let free = (start.saturating_sub(2)..(end + 2).min(cells)).all(|index| row[index] == ' ');
        if end <= cells && free {
            row[start..end].copy_from_slice(&chars);
        }
    }
    let label_at = |fraction: f64| match anchor {
        RulerAnchor::Start => ruler_label(span_seconds * fraction),
        RulerAnchor::End(end) if fraction >= 1.0 => end.to_string(),
        RulerAnchor::End(_) => format!("-{}", ruler_clock(span_seconds * (1.0 - fraction))),
    };
    let mut row = vec![' '; cells];
    let start_label = label_at(0.0);
    place(&mut row, 0, &start_label);
    let end_label = label_at(1.0);
    place(
        &mut row,
        cells.saturating_sub(end_label.chars().count()),
        &end_label,
    );
    let mut previous = start_label;
    for quarter in 1..4 {
        let label = label_at(quarter as f64 / 4.0);
        // Short spans round several ticks to the same second; label it once.
        if label == previous || label == end_label {
            continue;
        }
        let center = cells * quarter / 4;
        place(
            &mut row,
            center.saturating_sub(label.chars().count() / 2),
            &label,
        );
        previous = label;
    }
    row.into_iter().collect()
}

/// The samples and time range one telemetry chart shows.
struct ChartView<'a> {
    samples: Cow<'a, [TelemetryTickSample]>,
    /// Seconds after the chart start of every sample.
    offsets: Vec<f64>,
    /// Unix timestamp of the left edge of the chart (`0.0` offset), when known.
    start_unix: Option<u64>,
    /// Seconds one sample stands for.
    interval: u64,
    /// Seconds the chart spans.
    span: f64,
    anchor: RulerAnchor,
}

/// Sampler interval in seconds: the finished run's, else the live
/// sampler's.
pub(super) fn sampler_interval_seconds(m: &WatchFrameModel<'_>) -> Option<u64> {
    m.finished
        .map(|run| run.headline.interval_seconds)
        .or_else(|| m.telemetry.and_then(|t| t.interval_seconds))
        .filter(|interval| *interval > 0)
}

/// What the telemetry charts show for the selected window (`t`).
fn chart_view<'a>(m: &'a WatchFrameModel<'_>) -> ChartView<'a> {
    let history: Cow<'a, [TelemetryTickSample]> = if m.telemetry_history.is_empty() {
        Cow::Owned(
            m.telemetry
                .map(WatchTelemetry::to_tick_sample)
                .into_iter()
                .collect(),
        )
    } else {
        Cow::Borrowed(m.telemetry_history)
    };
    let sampler = sampler_interval_seconds(m);
    let origin = match m.finished {
        Some(run) => Some(run.t0_unix),
        None => live_chart_origin(m.snapshot, &history),
    };
    let newest = history
        .iter()
        .rev()
        .find_map(TelemetryTickSample::newest_at);
    let tick = sampler.unwrap_or_else(|| telemetry_history_interval(&history, None));
    let settled = m.finished.is_some() || m.archive_mode || m.snapshot.scheduler.terminal;
    let end_unix = match m.finished {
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
    match m.telemetry_window.span_seconds() {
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
            let source: &[TelemetryTickSample] = if m.telemetry_recent.is_empty() {
                &history
            } else {
                m.telemetry_recent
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

/// Whether the job has no GPU to chart: no GPU reading exists anywhere and
/// the spec does not ask for GPUs (or cannot be read).
pub(super) fn job_is_cpu_only(m: &WatchFrameModel<'_>) -> bool {
    if m.gpu_requested == Some(true) {
        return false;
    }
    let gpu_reading = |sample: &TelemetryTickSample| {
        sample.gpu_util_pct.is_some() || sample.vram_pct.is_some() || sample.power_w.is_some()
    };
    !(m.telemetry_history.iter().any(gpu_reading)
        || m.telemetry_recent.iter().any(gpu_reading)
        || m.telemetry.is_some_and(|t| !t.gpu_nodes.is_empty())
        || m.finished.is_some_and(|run| run.gpu_util.is_some()))
}

/// Telemetry uptime in whole percent, never rounded up (as the report
/// floors it), so `99.96` reads `99%`.
pub(super) fn floor_percent(percent: f64) -> u64 {
    if percent >= 100.0 {
        100
    } else {
        percent.max(0.0).floor() as u64
    }
}

/// Telemetry uptime in whole percent routed through [`format_uptime_pct_floor`]
/// so any non-zero unobserved time never displays as `100%`.
pub(super) fn floor_uptime_percent(percent: f64, unobserved_seconds: f64) -> u64 {
    floor_percent(format_uptime_pct_floor(percent, unobserved_seconds))
}

/// Computes live telemetry uptime for `m`, incorporating job start origin,
/// live wall-clock time for active stalls, and the per-node max gap tracked
/// by [`SamplerTail`].
pub(super) fn live_uptime_for_model(m: &WatchFrameModel<'_>) -> Option<LiveUptime> {
    let history = m.telemetry_history;
    let interval = telemetry_history_interval(history, sampler_interval_seconds(m));
    let origin = m.snapshot.job_started_at_unix.filter(|&start| start > 0);
    let now_if_live = (!m.snapshot.scheduler.terminal && !m.archive_mode).then_some(m.now);
    live_uptime_for(
        history,
        interval,
        origin,
        now_if_live,
        m.telemetry_max_node_gap_s,
    )
}

fn live_telemetry_node_counts(m: &WatchFrameModel<'_>) -> (usize, usize) {
    let history = m.telemetry_history;
    m.telemetry
        .and_then(|telemetry| telemetry.uptime_node_coverage(gpu_is_primary(history)))
        .or_else(|| {
            history
                .last()
                .filter(|sample| sample.nodes_expected > 0)
                .map(|sample| (sample.nodes_reporting, sample.nodes_expected))
        })
        .unwrap_or((0, 0))
}

/// `2/2 · telemetry uptime 97%`: the nodes that reported and the telemetry
/// uptime, from the shared derivation for a finished run and from the
/// history so far for a live one.
pub(super) fn telemetry_nodes_text(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    if let Some(run) = m.finished {
        let unobserved = run.headline.unobserved_seconds.unwrap_or(0.0);
        let uptime = run.headline.telemetry_uptime_pct.map_or_else(
            || format!("telemetry uptime {}", g.none),
            |pct| {
                format!(
                    "telemetry uptime {}%",
                    floor_uptime_percent(pct, unobserved)
                )
            },
        );
        return format!(
            "{}/{} {} {uptime}",
            run.headline.observed_nodes, run.headline.expected_nodes, g.dot
        );
    }
    let (reporting, expected) = live_telemetry_node_counts(m);
    let uptime = live_uptime_for_model(m).map_or_else(
        || "no samples yet".to_string(),
        |uptime| {
            format!(
                "telemetry uptime {}%",
                floor_uptime_percent(uptime.percent, uptime.missing_seconds as f64)
            )
        },
    );
    if expected > 0 {
        format!("{reporting}/{expected} {} {uptime}", g.dot)
    } else {
        uptime
    }
}

/// One row standing in for the telemetry panel where it does not fit by
/// default (`P` shows it): the run's GPU and CPU p95 and the node coverage,
/// which is where a problem in the hidden charts shows first. Incomplete
/// coverage is marked as a warning.
pub(super) fn render_telemetry_digest(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    let live = m.live_run_stats.filter(|_| m.finished.is_none());
    let p95_label = if live.is_some_and(|stats| stats.approximate()) {
        format!("p95{}", g.approx)
    } else {
        "p95".to_string()
    };
    let history = m.telemetry_history;
    let p95 = |finished: Option<&UtilizationSummary>,
               series: LiveSeries,
               pick: fn(&TelemetryTickSample) -> Option<f64>| {
        match m.finished {
            Some(_) => finished.and_then(|summary| summary.p95),
            None => live.and_then(|stats| stats.summary(series).1).or_else(|| {
                percentile_linear(&history.iter().filter_map(pick).collect::<Vec<_>>(), 95.0)
            }),
        }
    };
    let mut parts = Vec::new();
    if !job_is_cpu_only(m) {
        let value = p95(
            m.finished.and_then(|run| run.gpu_util.as_ref()),
            LiveSeries::GpuUtil,
            |sample| sample.gpu_util_pct,
        );
        parts.push(format!(
            "GPU {p95_label} {}",
            format_metric_value(value, "%", g)
        ));
    }
    let value = p95(
        m.finished.and_then(|run| run.cpu_util.as_ref()),
        LiveSeries::CpuUtil,
        |sample| sample.cpu_util_pct,
    );
    parts.push(format!(
        "CPU {p95_label} {}",
        format_metric_value(value, "%", g)
    ));
    let complete = match m.finished {
        Some(run) => {
            let unobserved = run.headline.unobserved_seconds.unwrap_or(0.0);
            run.headline.observed_nodes >= run.headline.expected_nodes
                && unobserved <= 0.0
                && run
                    .headline
                    .telemetry_uptime_pct
                    .is_some_and(|pct| pct >= 100.0)
        }
        None => {
            let (reporting, expected) = live_telemetry_node_counts(m);
            live_uptime_for_model(m).is_some_and(|uptime| {
                uptime.percent >= 100.0 && uptime.missing_seconds == 0 && reporting >= expected
            })
        }
    };
    let nodes = telemetry_nodes_text(m, g);
    parts.push(if complete {
        nodes
    } else {
        style.warning(&nodes)
    });
    let left = format!(
        "{}  {}",
        style.heading("TELEMETRY"),
        parts.join(&format!(" {} ", style.muted(g.vbar)))
    );
    compose_left_right(&left, &style.muted("P graphs"), width)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LiveNowCollector {
    Gpu,
    Cpu,
}

/// Picks the newest observation for `collector` from `live_pool` within
/// `<= 2 * nominal` of `reference_ts`, skipping healthy staggered ticks from
/// the other collector while stopping on full gaps or stale readings.
fn pick_live_now_sample(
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

/// Renders the finished-run NODES track directly from `run.coverage_windows`,
/// matching the HTML report's coverage timeline.
fn render_finished_nodes_track(
    run: &FinishedRun,
    start_unix: u64,
    span: f64,
    wave_cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> (String, bool) {
    let best = best_observed_fraction(&run.coverage_windows);
    let slots = wave_cells * 2;
    let slot_width = (span / slots as f64).max(f64::EPSILON);
    let chart_end = start_unix as f64 + span;
    let nominal = run.headline.interval_seconds.max(1) as f64;
    let last_idx = run.coverage_windows.len().saturating_sub(1);
    let mut coverage_slots = Vec::with_capacity(slots);
    for slot in 0..slots {
        let slot_lo = start_unix as f64 + slot as f64 * slot_width;
        let slot_hi = slot_lo + slot_width;
        let mut covered = 0.0f64;
        let mut has_partial = false;
        for (idx, window) in run.coverage_windows.iter().enumerate() {
            if window.observed_fraction <= 0.0 {
                continue;
            }
            let w_start = window.start_unix as f64;
            let mut w_end = window.end_unix as f64;
            // Extend the final window over <= 1 nominal interval of chart-end
            // rounding slack when it reaches `t_end_unix`, so a 100%-covered
            // run does not get a spurious trailing hatch cell.
            if idx == last_idx
                && window.end_unix >= run.t_end_unix
                && chart_end <= (window.end_unix as f64 + nominal)
            {
                w_end = w_end.max(chart_end);
            }
            if w_end <= slot_lo || w_start >= slot_hi {
                continue;
            }
            let overlap = (w_end.min(slot_hi) - w_start.max(slot_lo)).max(0.0);
            if overlap > 0.0 {
                covered += overlap;
                if window_is_partial(window, best) {
                    has_partial = true;
                }
            }
        }
        let uncovered = (slot_width - covered).max(0.0);
        let level = if covered <= 1e-6 || (uncovered > 1e-6 && uncovered >= slot_width * 0.5) {
            None
        } else if has_partial || uncovered >= nominal {
            Some(1.0)
        } else {
            Some(2.0)
        };
        coverage_slots.push(level);
    }
    let mut track = String::new();
    let mut any_partial = false;
    for cell in 0..wave_cells {
        let worst = [cell * 2, cell * 2 + 1]
            .iter()
            .map(|slot| coverage_slots.get(*slot).copied().flatten())
            .try_fold(f64::INFINITY, |worst, level| level.map(|l| worst.min(l)));
        track.push_str(&match worst {
            Some(level) if level >= 2.0 => style.success(g.full),
            Some(level) if level >= 1.0 => {
                any_partial = true;
                style.warning(g.shade)
            }
            _ => style.muted(g.hatch),
        });
    }
    (track, any_partial)
}

/// Renders the live NODES track from history samples, ignoring standalone
/// staggered CPU-only ticks on GPU-primary runs when a GPU tick exists strictly
/// closer than `nominal_interval`.
fn render_live_nodes_track(
    samples: &[TelemetryTickSample],
    view: &ChartView<'_>,
    gpu_primary: bool,
    nominal_interval: u64,
    wave_cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> (String, bool) {
    let nominal = nominal_interval.max(1) as f64;
    let gpu_offsets: Vec<f64> = if gpu_primary {
        samples
            .iter()
            .zip(&view.offsets)
            .filter_map(|(sample, &offset)| sample.has_gpu_reading().then_some(offset))
            .collect()
    } else {
        Vec::new()
    };
    let mut filtered_offsets = Vec::with_capacity(samples.len());
    let mut coverage = Vec::with_capacity(samples.len());
    for (sample, &offset) in samples.iter().zip(&view.offsets) {
        if gpu_primary && !sample.has_gpu_reading() && sample.cpu_util_pct.is_some() {
            // Skip staggered standalone CPU-only ticks when a GPU tick exists
            // strictly within `< nominal_interval`; real GPU outages at
            // `>= nominal_interval` remain visible as gaps.
            let pos = gpu_offsets.partition_point(|&gpu_off| gpu_off < offset);
            let near_left = pos
                .checked_sub(1)
                .is_some_and(|idx| (offset - gpu_offsets[idx]).abs() < nominal);
            let near_right = gpu_offsets
                .get(pos)
                .is_some_and(|&gpu_off| (gpu_off - offset).abs() < nominal);
            if near_left || near_right {
                continue;
            }
        }
        filtered_offsets.push(offset);
        coverage.push(Some(if sample.primary_missing(gpu_primary) {
            0.0
        } else if sample.is_partial() {
            1.0
        } else {
            2.0
        }));
    }
    let slots = wave_cells * 2;
    let resample_interval = if filtered_offsets.len() < samples.len() {
        view.interval.max(nominal_interval.max(1))
    } else {
        view.interval
    };
    let coverage_slots = resample_span(
        &filtered_offsets,
        &coverage,
        resample_interval,
        view.span,
        slots,
    );
    let mut track = String::new();
    let mut any_partial = false;
    for cell in 0..wave_cells {
        // A cell is only as observed as its worse half: a half without
        // readings makes the whole cell read not observed.
        let worst = [cell * 2, cell * 2 + 1]
            .iter()
            .map(|slot| coverage_slots.get(*slot).copied().flatten())
            .try_fold(f64::INFINITY, |worst, level| level.map(|l| worst.min(l)));
        track.push_str(&match worst {
            Some(level) if level >= 2.0 => style.success(g.full),
            Some(level) if level >= 1.0 => {
                any_partial = true;
                style.warning(g.shade)
            }
            _ => style.muted(g.hatch),
        });
    }
    (track, any_partial)
}

/// `╭─ Telemetry · last 15 min · 5s per column ─╮` with one row per metric
/// (label, meter, statistics, waveform), the node track, and a time ruler.
/// GPU jobs chart GPU %, VRAM, POWER, and CPU %; a CPU-only job charts CPU %
/// and, on several nodes, each node's CPU.
/// The framed telemetry panel and the time each chart column spans.
pub(super) struct TelemetryPanel {
    pub(super) rows: Vec<String>,
    pub(super) seconds_per_column: u64,
}

pub(super) fn render_telemetry_panel(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    used_live_tick: bool,
) -> TelemetryPanel {
    let style = &m.style;
    let view = chart_view(m);
    let samples = view.samples.as_ref();
    let settled = m.finished.is_some();
    let inner = width.saturating_sub(4);
    const METER: usize = 10;
    const LABEL_MIN: usize = 6;
    const LABEL_MAX: usize = 10;

    let cpu_only = job_is_cpu_only(m);
    // A finished run's whole-run statistics read its raw ticks and the
    // shared run summary, not the chart's merged buckets.
    let whole_finished = m
        .finished
        .filter(|_| m.telemetry_window == TelemetryWindow::WholeRun);
    let raw_samples: &[TelemetryTickSample] = whole_finished.map_or(samples, |run| &run.ticks);
    let raw = |pick: fn(&TelemetryTickSample) -> Option<f64>| {
        raw_samples.iter().filter_map(pick).collect::<Vec<_>>()
    };
    let peak = |pick: fn(&TickPeaks) -> Option<f64>| {
        raw_samples
            .iter()
            .filter_map(|sample| pick(&sample.peaks()))
            .reduce(f64::max)
    };
    // Live `now` selection:
    // - Non-whole-run windows (`last 5 min`, `last 15 min`) ONLY inspect
    //   `samples` inside that window so an empty window never shows stale data.
    // - `WholeRun` uses the raw recent buffer (falling back to `samples`) and,
    //   when the frame kept a timestamped refresh (`!used_live_tick`), aligns
    //   panel `now` with that same chosen refresh measurement.
    let nominal = sampler_interval_seconds(m)
        .or_else(|| (samples.len() >= 2).then_some(view.interval))
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    let max_age = nominal.saturating_mul(2);
    let live_pool: &[TelemetryTickSample] = if settled {
        &[]
    } else if m.telemetry_window != TelemetryWindow::WholeRun {
        samples
    } else if !m.telemetry_recent.is_empty() {
        m.telemetry_recent
    } else {
        samples
    };
    let pool_newest_ts = live_pool
        .iter()
        .rev()
        .find_map(TelemetryTickSample::newest_at);
    let refresh_sample = if !settled
        && !used_live_tick
        && m.telemetry_window == TelemetryWindow::WholeRun
        && let Some(telemetry) = m.telemetry
        && let Some(sampled_at) = telemetry.sampled_at
    {
        let ref_ts = pool_newest_ts
            .map_or(sampled_at, |p| p.max(sampled_at))
            .max(m.now);
        let newer_gap = live_pool
            .last()
            .is_some_and(|s| s.is_gap() && s.newest_at().is_some_and(|at| at > sampled_at));
        let fresh = ref_ts.saturating_sub(sampled_at) <= max_age;
        let preferred =
            pool_newest_ts.is_none_or(|p| sampled_at >= p) || !m.telemetry_recent.is_empty();
        (fresh && !newer_gap && preferred).then(|| telemetry.to_tick_sample())
    } else {
        None
    };
    let reference_ts = pool_newest_ts.map(|newest| newest.max(m.now));
    let gpu_now_sample = if settled {
        None
    } else {
        refresh_sample.as_ref().or_else(|| {
            pick_live_now_sample(live_pool, LiveNowCollector::Gpu, reference_ts, max_age)
        })
    };
    let cpu_now_sample = if settled {
        None
    } else {
        refresh_sample.as_ref().or_else(|| {
            pick_live_now_sample(live_pool, LiveNowCollector::Cpu, reference_ts, max_age)
        })
    };
    let summary =
        |stats: Option<&UtilizationSummary>| stats.map(|stats| (stats.mean, stats.p95, stats.max));
    // A live whole-run view states the exact statistics of every tick so
    // far, never those of the chart's merged buckets.
    let live_whole = m
        .live_run_stats
        .filter(|_| m.finished.is_none() && m.telemetry_window == TelemetryWindow::WholeRun);
    let live_summary = |series: LiveSeries| live_whole.map(|stats| stats.summary(series));
    let mut series = Vec::new();
    if !cpu_only {
        let power_scale = samples
            .iter()
            .rev()
            .find_map(|sample| sample.power_limit_w)
            .filter(|limit| *limit > 0.0)
            .unwrap_or_else(|| {
                samples
                    .iter()
                    .filter_map(|sample| sample.power_w)
                    .fold(100.0, f64::max)
            });
        series.push(MetricSeries {
            label: "GPU %".to_string(),
            values: samples.iter().map(|s| s.gpu_util_pct).collect(),
            raw: raw(|s| s.gpu_util_pct),
            now: gpu_now_sample.and_then(|s| s.gpu_util_pct),
            peak: peak(|p| p.gpu_util_pct),
            summary: summary(whole_finished.and_then(|run| run.gpu_util.as_ref()))
                .or_else(|| live_summary(LiveSeries::GpuUtil)),
            scale: 100.0,
            unit: "%",
            fleet_sum: false,
        });
        series.push(MetricSeries {
            label: "VRAM".to_string(),
            values: samples.iter().map(|s| s.vram_pct).collect(),
            raw: raw(|s| s.vram_pct),
            now: gpu_now_sample.and_then(|s| s.vram_pct),
            peak: peak(|p| p.vram_pct),
            summary: live_summary(LiveSeries::Vram),
            scale: 100.0,
            unit: "%",
            fleet_sum: true,
        });
        series.push(MetricSeries {
            label: "POWER".to_string(),
            values: samples.iter().map(|s| s.power_w).collect(),
            raw: raw(|s| s.power_w),
            now: gpu_now_sample.and_then(|s| s.power_w),
            peak: peak(|p| p.power_w),
            summary: live_summary(LiveSeries::Power),
            scale: power_scale,
            unit: "W",
            fleet_sum: true,
        });
    }
    series.push(MetricSeries {
        label: "CPU %".to_string(),
        values: samples.iter().map(|s| s.cpu_util_pct).collect(),
        raw: raw(|s| s.cpu_util_pct),
        now: cpu_now_sample.and_then(|s| s.cpu_util_pct),
        peak: peak(|p| p.cpu_util_pct),
        summary: summary(whole_finished.and_then(|run| run.cpu_util.as_ref()))
            .or_else(|| live_summary(LiveSeries::CpuUtil)),
        scale: 100.0,
        unit: "%",
        fleet_sum: false,
    });
    if cpu_only {
        // One row per node (up to three) when the job spans several.
        let mut nodes: Vec<&str> = Vec::new();
        for sample in samples {
            for (node, _) in &sample.cpu_nodes {
                if !nodes.contains(&node.as_str()) {
                    nodes.push(node);
                }
            }
        }
        nodes.sort_unstable();
        if nodes.len() >= 2 {
            let node_value = |sample: &TelemetryTickSample, node: &str| {
                sample
                    .cpu_nodes
                    .iter()
                    .find(|(name, _)| name == node)
                    .map(|(_, value)| *value)
            };
            for node in nodes.into_iter().take(3) {
                series.push(MetricSeries {
                    label: sanitize_plain_text(node).into_owned(),
                    values: samples
                        .iter()
                        .map(|sample| node_value(sample, node))
                        .collect(),
                    raw: raw_samples
                        .iter()
                        .filter_map(|sample| node_value(sample, node))
                        .collect(),
                    now: cpu_now_sample.and_then(|sample| node_value(sample, node)),
                    peak: None,
                    summary: live_whole.and_then(|stats| stats.node_summary(node)),
                    scale: 100.0,
                    unit: "%",
                    fleet_sum: false,
                });
            }
        }
    }

    // Statistics first: their column is as wide as its widest entry.
    // A percentile over a very long live run reads every other reading.
    let p95_label = if live_whole.is_some_and(|stats| stats.approximate()) {
        format!("p95{}", g.approx)
    } else {
        "p95".to_string()
    };
    let stats_header = if settled {
        format!("mean {} {p95_label} {} peak", g.dot, g.dot)
    } else {
        format!("now {} {p95_label} {} peak", g.dot, g.dot)
    };
    let stats = series
        .iter()
        .map(|metric| {
            let observed = &metric.raw;
            let (summary_mean, summary_p95, summary_peak) = metric.summary.unwrap_or_default();
            let mean = summary_mean.or_else(|| {
                (!observed.is_empty()).then(|| observed.iter().sum::<f64>() / observed.len() as f64)
            });
            // A live row leads with the newest reading; where the newest
            // tick has none (a gap, or a fleet sum broken by a partial tick)
            // it is not stated rather than an older value.
            let lead = if settled { mean } else { metric.now };
            let p95 = summary_p95.or_else(|| percentile_linear(observed, 95.0));
            // The newest reading is part of the window, so the peak is never
            // below it, even where only bucket means are kept.
            let peak = summary_peak
                .or(metric.peak)
                .or_else(|| observed.iter().copied().reduce(f64::max))
                .map(|peak| metric.now.map_or(peak, |now| peak.max(now)));
            let text = format!(
                "{} {} {} {} {}",
                format_metric_value(lead, metric.unit, g),
                g.dot,
                format_metric_value(p95, metric.unit, g),
                g.dot,
                format_metric_value(peak, metric.unit, g),
            );
            (lead, text)
        })
        .collect::<Vec<_>>();
    let stats_width = stats
        .iter()
        .map(|(_, text)| visible_width(text))
        .chain(std::iter::once(visible_width(&stats_header)))
        .max()
        .unwrap_or(0);
    let label_width = series
        .iter()
        .map(|metric| visible_width(&metric.label))
        .chain(std::iter::once(visible_width("NODES")))
        .max()
        .unwrap_or(LABEL_MIN)
        .clamp(LABEL_MIN, LABEL_MAX);
    let nodes_text = telemetry_nodes_text(m, g);
    let text_width = METER + 1 + stats_width;
    let wave_cells = inner
        .saturating_sub(label_width + 1 + text_width + 1)
        .max(1);
    let slots = wave_cells * 2;
    let partial_flags = samples
        .iter()
        .map(|sample| Some(f64::from(u8::from(!sample.is_gap() && sample.is_partial()))))
        .collect::<Vec<_>>();
    let partial_slots = resample_span(
        &view.offsets,
        &partial_flags,
        view.interval,
        view.span,
        slots,
    )
    .into_iter()
    .map(|flag| flag.is_some_and(|flag| flag > 0.0))
    .collect::<Vec<_>>();
    let no_partial = vec![false; slots];

    let mut content = Vec::with_capacity(series.len() + 2);
    for (metric, (lead, text)) in series.iter().zip(&stats) {
        let meter_percent = lead.map_or(0, |v| {
            ((v / metric.scale.max(f64::EPSILON)) * 100.0).round() as u64
        });
        let meter = if lead.is_some() {
            style.info(&gauge_bar(meter_percent, METER, g))
        } else {
            style.muted(&g.hatch.repeat(METER))
        };
        let wave = render_waveform(
            &resample_span(
                &view.offsets,
                &metric.values,
                view.interval,
                view.span,
                slots,
            ),
            if metric.fleet_sum {
                &partial_slots
            } else {
                &no_partial
            },
            metric.scale,
            wave_cells,
            g,
            style,
        );
        content.push(format!(
            "{} {meter} {} {wave}",
            style.muted(&pad_line(
                &ellipsize_start(&metric.label, label_width, g),
                label_width
            )),
            pad_line(text, stats_width),
        ));
    }

    // Node track: for finished runs derive directly from `coverage_windows`
    // (matching the HTML report); for live runs judge on the primary collector,
    // ignoring staggered standalone CPU-only ticks when a GPU tick is nearby.
    let gpu_primary = gpu_is_primary(m.finished.map_or(m.telemetry_history, |run| &run.ticks));
    let (track, any_partial) = if let Some(run) =
        m.finished.filter(|run| !run.coverage_windows.is_empty())
        && let Some(start_unix) = view.start_unix
    {
        render_finished_nodes_track(run, start_unix, view.span, wave_cells, g, style)
    } else {
        render_live_nodes_track(samples, &view, gpu_primary, nominal, wave_cells, g, style)
    };
    content.push(format!(
        "{} {} {track}",
        style.muted(&pad_line("NODES", label_width)),
        pad_line(&ellipsize(&nodes_text, text_width, g), text_width),
    ));
    content.push(format!(
        "{} {} {}",
        pad_line("", label_width + 1 + METER),
        style.muted(&pad_line(&stats_header, stats_width)),
        style.muted(&render_anchored_ruler(view.span, wave_cells, view.anchor)),
    ));
    let per_column = ((view.span / wave_cells as f64).round() as u64).max(1);
    let title = format!(
        "{} {} {} {} {} per column",
        style.heading("Telemetry"),
        g.dot,
        m.telemetry_window.label(),
        g.dot,
        format_duration_human(per_column),
    );
    let mut legend = format!("{} not observed", g.hatch);
    if any_partial {
        legend.push_str(&format!(" {} {} partial", g.dot, g.shade));
    }
    let rows = content.len() + 2;
    TelemetryPanel {
        rows: framed_panel(
            &title,
            &style.muted(&legend),
            content,
            width,
            rows,
            false,
            g,
            style,
        ),
        seconds_per_column: per_column,
    }
}
