//! Framed telemetry panel layout, series assembly, statistics, and ruler rendering.

use super::series::{
    ChartView, LiveNowCollector, MetricSeries, chart_view, format_metric_value,
    pick_live_now_sample, render_waveform, resample_span,
};
use super::tracks::{
    LiveTrackConfig, TrackGeometry, render_finished_nodes_track, render_live_nodes_track,
};
use super::{
    RulerAnchor, job_is_cpu_only, render_anchored_ruler, ruler_label, sampler_interval_seconds,
    telemetry_nodes_text, toned_coverage,
};
use crate::insight::run_telemetry::percentile_linear;
use crate::job::measurements::UtilizationSummary;
use crate::term::StyleContext;
use crate::time_util::format_duration_human;
use crate::watch_ui::input::TelemetryWindow;
use crate::watch_ui::model::WatchFrameModel;
use crate::watch_ui::sampler::DEFAULT_SAMPLER_INTERVAL_SECONDS;
use crate::watch_ui::telemetry::{
    FinishedRun, LiveRunStats, LiveSeries, TelemetryTickSample, TickPeaks, gpu_is_primary,
};
use crate::watch_ui::text::{pad_line, sanitize_plain_text, visible_width};
use crate::watch_ui::widgets::{
    Glyphs, PANEL_FRAME_INSET_X, PaneSize, PanelChrome, RenderStyle, ellipsize, ellipsize_start,
    framed_panel, gauge_bar,
};

const METER_WIDTH: usize = 10;
const LABEL_MIN_WIDTH: usize = 6;
const LABEL_MAX_WIDTH: usize = 10;

/// The framed telemetry panel and the time each chart column spans.
pub(in crate::watch_ui) struct TelemetryPanel {
    pub(in crate::watch_ui) rows: Vec<String>,
    pub(in crate::watch_ui) seconds_per_column: u64,
}

/// Newest live GPU/CPU reading paired with the resolved nominal cadence.
struct LiveNowSamples<'a> {
    nominal: u64,
    refresh_sample: Option<TelemetryTickSample>,
    gpu_from_pool: Option<&'a TelemetryTickSample>,
    cpu_from_pool: Option<&'a TelemetryTickSample>,
}

impl<'a> LiveNowSamples<'a> {
    fn gpu(&self) -> Option<&TelemetryTickSample> {
        self.refresh_sample.as_ref().or(self.gpu_from_pool)
    }

    fn cpu(&self) -> Option<&TelemetryTickSample> {
        self.refresh_sample.as_ref().or(self.cpu_from_pool)
    }
}

/// Resolved column widths and plot dimensions shared across the panel rows.
#[derive(Debug, Clone, Copy)]
struct PanelLayout {
    label_width: usize,
    stats_width: usize,
    text_width: usize,
    wave_cells: usize,
    plot_interval: u64,
    plot_cells: usize,
    widen: usize,
    drawn_cells: usize,
}

/// Resolves the live `now` reading for GPU and CPU collectors in the current
/// window, honoring timestamped refreshes on whole-run views and respecting
/// window boundaries on rolling windows.
fn resolve_live_now_samples<'a>(
    m: &'a WatchFrameModel<'a>,
    samples: &'a [TelemetryTickSample],
    view: &ChartView<'_>,
    used_live_tick: bool,
) -> LiveNowSamples<'a> {
    let settled = m.telemetry.finished.is_some();
    let nominal = sampler_interval_seconds(m)
        .or_else(|| (samples.len() >= 2).then_some(view.interval))
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    if settled {
        return LiveNowSamples {
            nominal,
            refresh_sample: None,
            gpu_from_pool: None,
            cpu_from_pool: None,
        };
    }
    let max_age = nominal.saturating_mul(2);
    let live_pool: &[TelemetryTickSample] = if m.telemetry.window != TelemetryWindow::WholeRun {
        samples
    } else if !m.telemetry.recent.is_empty() {
        m.telemetry.recent
    } else {
        samples
    };
    let pool_newest_ts = live_pool
        .iter()
        .rev()
        .find_map(TelemetryTickSample::newest_at);
    let refresh_sample = if !used_live_tick
        && m.telemetry.window == TelemetryWindow::WholeRun
        && let Some(telemetry) = m.telemetry.current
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
            pool_newest_ts.is_none_or(|p| sampled_at >= p) || !m.telemetry.recent.is_empty();
        (fresh && !newer_gap && preferred).then(|| telemetry.to_tick_sample())
    } else {
        None
    };
    let reference_ts = pool_newest_ts.map(|newest| newest.max(m.now));
    let gpu_from_pool = if refresh_sample.is_some() {
        None
    } else {
        pick_live_now_sample(live_pool, LiveNowCollector::Gpu, reference_ts, max_age)
    };
    let cpu_from_pool = if refresh_sample.is_some() {
        None
    } else {
        pick_live_now_sample(live_pool, LiveNowCollector::Cpu, reference_ts, max_age)
    };
    LiveNowSamples {
        nominal,
        refresh_sample,
        gpu_from_pool,
        cpu_from_pool,
    }
}

/// Assembles the ordered list of metric series for the panel: GPU %, VRAM,
/// POWER, and CPU % for GPU jobs; CPU % plus up to three per-node rows for
/// multi-node CPU-only jobs.
fn build_metric_series(
    samples: &[TelemetryTickSample],
    raw_samples: &[TelemetryTickSample],
    whole_finished: Option<&FinishedRun>,
    live_whole: Option<&LiveRunStats>,
    live_now: &LiveNowSamples<'_>,
    cpu_only: bool,
) -> Vec<MetricSeries> {
    let raw = |pick: fn(&TelemetryTickSample) -> Option<f64>| {
        raw_samples.iter().filter_map(pick).collect::<Vec<_>>()
    };
    let peak = |pick: fn(&TickPeaks) -> Option<f64>| {
        raw_samples
            .iter()
            .filter_map(|sample| pick(&sample.peaks()))
            .reduce(f64::max)
    };
    let summary =
        |stats: Option<&UtilizationSummary>| stats.map(|stats| (stats.mean, stats.p95, stats.max));
    let live_summary = |series: LiveSeries| live_whole.map(|stats| stats.summary(series));
    let gpu_now = live_now.gpu();
    let cpu_now = live_now.cpu();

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
            now: gpu_now.and_then(|s| s.gpu_util_pct),
            peak: peak(|p| p.gpu_util_pct),
            summary: summary(whole_finished.and_then(|run| run.gpu_util.as_ref()))
                .or_else(|| live_summary(LiveSeries::GpuUtil)),
            scale: 100.0,
            unit: "%",
            fleet_sum: false,
            tint: StyleContext::metric_gpu,
        });
        series.push(MetricSeries {
            label: "VRAM".to_string(),
            values: samples.iter().map(|s| s.vram_pct).collect(),
            raw: raw(|s| s.vram_pct),
            now: gpu_now.and_then(|s| s.vram_pct),
            peak: peak(|p| p.vram_pct),
            summary: live_summary(LiveSeries::Vram),
            scale: 100.0,
            unit: "%",
            fleet_sum: true,
            tint: StyleContext::metric_vram,
        });
        series.push(MetricSeries {
            label: "POWER".to_string(),
            values: samples.iter().map(|s| s.power_w).collect(),
            raw: raw(|s| s.power_w),
            now: gpu_now.and_then(|s| s.power_w),
            peak: peak(|p| p.power_w),
            summary: live_summary(LiveSeries::Power),
            scale: power_scale,
            unit: "W",
            fleet_sum: true,
            tint: StyleContext::metric_power,
        });
    }
    series.push(MetricSeries {
        label: "CPU %".to_string(),
        values: samples.iter().map(|s| s.cpu_util_pct).collect(),
        raw: raw(|s| s.cpu_util_pct),
        now: cpu_now.and_then(|s| s.cpu_util_pct),
        peak: peak(|p| p.cpu_util_pct),
        summary: summary(whole_finished.and_then(|run| run.cpu_util.as_ref()))
            .or_else(|| live_summary(LiveSeries::CpuUtil)),
        scale: 100.0,
        unit: "%",
        fleet_sum: false,
        tint: StyleContext::metric_cpu,
    });
    if cpu_only {
        append_cpu_node_series(&mut series, samples, raw_samples, live_whole, cpu_now);
    }
    series
}

/// Appends up to three per-node CPU series when a CPU-only job spans several nodes.
fn append_cpu_node_series(
    series: &mut Vec<MetricSeries>,
    samples: &[TelemetryTickSample],
    raw_samples: &[TelemetryTickSample],
    live_whole: Option<&LiveRunStats>,
    cpu_now: Option<&TelemetryTickSample>,
) {
    let mut nodes: Vec<&str> = Vec::new();
    for sample in samples {
        for (node, _) in &sample.cpu_nodes {
            if !nodes.contains(&node.as_str()) {
                nodes.push(node);
            }
        }
    }
    nodes.sort_unstable();
    if nodes.len() < 2 {
        return;
    }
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
            now: cpu_now.and_then(|sample| node_value(sample, node)),
            peak: None,
            summary: live_whole.and_then(|stats| stats.node_summary(node)),
            scale: 100.0,
            unit: "%",
            fleet_sum: false,
            tint: StyleContext::metric_cpu,
        });
    }
}

/// Formats each series' `(lead, "lead · p95 · peak")` statistics text.
fn compute_series_stats(
    series: &[MetricSeries],
    settled: bool,
    g: &Glyphs,
) -> Vec<(Option<f64>, String)> {
    series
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
        .collect()
}

/// Computes label, stats, and plot geometry for the panel rows.
fn compute_panel_layout(
    m: &WatchFrameModel<'_>,
    series: &[MetricSeries],
    stats: &[(Option<f64>, String)],
    stats_header: &str,
    samples: &[TelemetryTickSample],
    view: &ChartView<'_>,
    inner: usize,
) -> PanelLayout {
    let settled = m.telemetry.finished.is_some();
    let stats_width = stats
        .iter()
        .map(|(_, text)| visible_width(text))
        .chain(std::iter::once(visible_width(stats_header)))
        .max()
        .unwrap_or(0);
    let label_width = series
        .iter()
        .map(|metric| visible_width(&metric.label))
        .chain(std::iter::once(visible_width("NODES")))
        .max()
        .unwrap_or(LABEL_MIN_WIDTH)
        .clamp(LABEL_MIN_WIDTH, LABEL_MAX_WIDTH);
    let text_width = METER_WIDTH + 1 + stats_width;
    let wave_cells = inner
        .saturating_sub(label_width + 1 + text_width + 1)
        .max(1);
    // When history is shorter than `wave_cells * sample_interval`, plot one
    // column per sample interval left-aligned and leave the remaining axis
    // blank instead of stretching fewer samples across wider columns.
    let bucket_ticks = u64::from(samples.first().map_or(1, TelemetryTickSample::tick_count));
    let plot_interval = sampler_interval_seconds(m)
        .map(|s| s.saturating_mul(bucket_ticks))
        .unwrap_or(view.interval)
        .max(1);
    let plot_cells = ((view.span / plot_interval as f64).ceil() as usize).clamp(1, wave_cells);
    // A finished run fills the plot by widening every column by the same
    // whole number of cells, so no reading looks longer than another. A
    // running one keeps the room for what is still to come.
    let widen = if settled {
        (wave_cells / plot_cells).max(1)
    } else {
        1
    };
    PanelLayout {
        label_width,
        stats_width,
        text_width,
        wave_cells,
        plot_interval,
        plot_cells,
        widen,
        drawn_cells: plot_cells * widen,
    }
}

fn widen_slots(slots: Vec<Option<f64>>, widen: usize) -> Vec<Option<f64>> {
    slots
        .into_iter()
        .flat_map(|slot| std::iter::repeat_n(slot, widen))
        .collect()
}

/// Renders the stacked waveform rows and meter/stats baseline for each series.
fn render_series_rows(
    series: &[MetricSeries],
    stats: &[(Option<f64>, String)],
    samples: &[TelemetryTickSample],
    view: &ChartView<'_>,
    layout: PanelLayout,
    chart_rows: usize,
    rs: RenderStyle<'_>,
) -> Vec<String> {
    let g = rs.glyphs;
    let style = rs.style;
    let partial_flags = samples
        .iter()
        .map(|sample| Some(f64::from(u8::from(!sample.is_gap() && sample.is_partial()))))
        .collect::<Vec<_>>();
    let partial_slots = widen_slots(
        resample_span(
            &view.offsets,
            &partial_flags,
            layout.plot_interval,
            view.span,
            layout.plot_cells,
        ),
        layout.widen,
    )
    .into_iter()
    .map(|flag| flag.is_some_and(|flag| flag > 0.0))
    .collect::<Vec<_>>();

    let mut content = Vec::with_capacity(series.len() * chart_rows + 2);
    for (metric, (lead, text)) in series.iter().zip(stats) {
        let meter_percent = lead.map_or(0, |v| {
            ((v / metric.scale.max(f64::EPSILON)) * 100.0).round() as u64
        });
        let meter = if lead.is_some() {
            gauge_bar(meter_percent, METER_WIDTH, g, style, metric.tint)
        } else {
            style.muted(&g.hatch.repeat(METER_WIDTH))
        };
        let mut wave = render_waveform(
            &widen_slots(
                resample_span(
                    &view.offsets,
                    &metric.values,
                    layout.plot_interval,
                    view.span,
                    layout.plot_cells,
                ),
                layout.widen,
            ),
            if metric.fleet_sum {
                &partial_slots
            } else {
                &[]
            },
            metric,
            chart_rows,
            layout.wave_cells,
            rs,
        );
        // The label, meter, and statistics sit on the chart's baseline row.
        let baseline = wave.pop().unwrap_or_default();
        let margin = pad_line("", layout.label_width + 1 + layout.text_width);
        content.extend(wave.into_iter().map(|row| format!("{margin} {row}")));
        content.push(format!(
            "{} {meter} {} {baseline}",
            style.muted(&pad_line(
                &ellipsize_start(&metric.label, layout.label_width, g),
                layout.label_width
            )),
            pad_line(text, layout.stats_width),
        ));
    }
    content
}

/// Renders the NODES coverage row and bottom time-ruler row, returning whether
/// any partial-coverage cell appeared.
fn append_nodes_and_ruler_rows(
    content: &mut Vec<String>,
    m: &WatchFrameModel<'_>,
    view: &ChartView<'_>,
    layout: PanelLayout,
    nominal: u64,
    stats_header: &str,
    rs: RenderStyle<'_>,
) -> bool {
    let g = rs.glyphs;
    let style = rs.style;
    let samples = view.samples.as_ref();
    let track_geom = TrackGeometry {
        plot_cells: layout.plot_cells,
        widen: layout.widen,
        total_cells: layout.wave_cells,
    };
    let gpu_primary = gpu_is_primary(
        m.telemetry
            .finished
            .map_or(m.telemetry.history, |run| &run.ticks),
    );
    let (track, any_partial) = if let Some(run) = m
        .telemetry
        .finished
        .filter(|run| !run.coverage_windows.is_empty())
        && let Some(start_unix) = view.start_unix
    {
        render_finished_nodes_track(run, start_unix, view.span, track_geom, rs)
    } else {
        render_live_nodes_track(
            samples,
            view,
            LiveTrackConfig {
                gpu_primary,
                nominal_interval: nominal,
                resample_interval: layout.plot_interval,
            },
            track_geom,
            rs,
        )
    };
    let nodes_text = telemetry_nodes_text(m, g);
    content.push(format!(
        "{} {} {track}",
        style.muted(&pad_line("NODES", layout.label_width)),
        toned_coverage(
            m,
            &pad_line(
                &ellipsize(&nodes_text, layout.text_width, g),
                layout.text_width
            )
        ),
    ));
    let ruler_text = if layout.drawn_cells >= 5 || layout.drawn_cells == layout.wave_cells {
        pad_line(
            &render_anchored_ruler(view.span, layout.drawn_cells, view.anchor),
            layout.wave_cells,
        )
    } else {
        let start_label = match view.anchor {
            RulerAnchor::Start => ruler_label(0.0),
            RulerAnchor::End(end) => end.to_string(),
        };
        pad_line(
            &ellipsize(&start_label, layout.wave_cells, g),
            layout.wave_cells,
        )
    };
    content.push(format!(
        "{} {} {}",
        pad_line("", layout.label_width + 1 + METER_WIDTH),
        style.muted(&pad_line(stats_header, layout.stats_width)),
        style.muted(&ruler_text),
    ));
    any_partial
}

/// `╭─ Telemetry · last 15 min · 5s per column ─╮` with one chart per metric
/// (label, meter, statistics, and a waveform `chart_rows` rows high), the node
/// track, and a time ruler. GPU jobs chart GPU %, VRAM, POWER, and CPU %; a
/// CPU-only job charts CPU % and, on several nodes, each node's CPU.
pub(in crate::watch_ui) fn render_telemetry_panel(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    used_live_tick: bool,
    chart_rows: usize,
) -> TelemetryPanel {
    let style = &m.style;
    let view = chart_view(m);
    let samples = view.samples.as_ref();
    let settled = m.telemetry.finished.is_some();
    let inner = width.saturating_sub(PANEL_FRAME_INSET_X);

    let whole_finished = m
        .telemetry
        .finished
        .filter(|_| m.telemetry.window == TelemetryWindow::WholeRun);
    let raw_samples: &[TelemetryTickSample] = whole_finished.map_or(samples, |run| &run.ticks);
    let live_whole = m.telemetry.live_run_stats.filter(|_| {
        m.telemetry.finished.is_none() && m.telemetry.window == TelemetryWindow::WholeRun
    });
    let live_now = resolve_live_now_samples(m, samples, &view, used_live_tick);
    let series = build_metric_series(
        samples,
        raw_samples,
        whole_finished,
        live_whole,
        &live_now,
        job_is_cpu_only(m),
    );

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
    let stats = compute_series_stats(&series, settled, g);
    let layout = compute_panel_layout(m, &series, &stats, &stats_header, samples, &view, inner);
    let rs = RenderStyle::new(g, style);
    let mut content = render_series_rows(&series, &stats, samples, &view, layout, chart_rows, rs);
    let any_partial = append_nodes_and_ruler_rows(
        &mut content,
        m,
        &view,
        layout,
        live_now.nominal,
        &stats_header,
        rs,
    );

    let per_column = ((view.span / layout.plot_cells as f64).round() as u64).max(1);
    let unit = if layout.widen > 1 {
        "reading"
    } else {
        "column"
    };
    let title = format!(
        "{} {} {} {} {} per {unit}",
        style.heading("Telemetry"),
        g.dot,
        m.telemetry.window.label(),
        g.dot,
        format_duration_human(per_column),
    );
    let mut legend = format!("{} not observed", g.hatch);
    if any_partial {
        legend.push_str(&format!(" {} {} partial", g.dot, g.shade));
    }
    let rows = content.len() + 2;
    let right = style.muted(&legend);
    TelemetryPanel {
        rows: framed_panel(
            PanelChrome {
                title: &title,
                right: &right,
                focused: false,
            },
            content,
            PaneSize::new(width, rows),
            rs,
        ),
        seconds_per_column: per_column,
    }
}
