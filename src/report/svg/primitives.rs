//! Shared SVG geometry, axes, grids, hatching, gapped paths, and label
//! formatting primitives for single-run and comparison figures.

use std::fmt::Write as _;

use crate::design_tokens::{DesignTokens, ThemePalette, design_tokens};
use crate::insight::run_telemetry::{AlignedTick, CoverageWindow};

use super::super::series::{SingleRunReportModel, format_energy_wh, merge_outage_windows};
use super::super::xml::{XmlWriter, escape_xml_text as xml_escape};

pub(super) const SVG_WIDTH: f64 = 720.0;
pub(super) const PAD_LEFT: f64 = 62.0;
pub(super) const PAD_RIGHT: f64 = 24.0;
pub(super) const PLOT_W: f64 = SVG_WIDTH - PAD_LEFT - PAD_RIGHT;

/// Computes clean round-number axis ticks using `{1, 2, 2.5, 5} * 10^n` steps.
pub(crate) fn nice_ticks(max_val: f64, target_steps: usize) -> (f64, Vec<f64>) {
    let steps = target_steps.max(2) as f64;
    let raw_max = if max_val.is_finite() && max_val > 0.0 {
        max_val
    } else {
        1.0
    };
    let rough = raw_max / steps;
    let exp = rough.log10().floor();
    let mag = 10.0_f64.powf(exp);
    let norm = rough / mag;
    let step = if norm <= 1.0 {
        1.0 * mag
    } else if norm <= 2.0 {
        2.0 * mag
    } else if norm <= 2.5 {
        2.5 * mag
    } else if norm <= 5.0 {
        5.0 * mag
    } else {
        10.0 * mag
    };
    let ceil = (raw_max / step).ceil().max(1.0) * step;
    let mut ticks = Vec::new();
    let mut v = 0.0;
    while v <= ceil + step * 1e-6 && ticks.len() < 12 {
        ticks.push(if v.abs() < 1e-9 { 0.0 } else { v });
        v += step;
    }
    (ceil, ticks)
}

/// Horizontal mapping of a single-run figure's time axis: where the plot
/// starts (after the label column), how wide it is, and the seconds it spans.
#[derive(Debug, Clone, Copy)]
pub(super) struct TimeScale {
    pub(super) left: f64,
    pub(super) width: f64,
    pub(super) span_s: f64,
}

impl TimeScale {
    /// A plot from `left` to the right padding of the figure.
    pub(super) fn from_left(left: f64, span_s: f64) -> Self {
        Self {
            left,
            width: SVG_WIDTH - PAD_RIGHT - left,
            span_s,
        }
    }

    pub(super) fn x(self, rel_s: f64) -> f64 {
        self.left + self.width * (rel_s / self.span_s).clamp(0.0, 1.0)
    }

    pub(super) fn right(self) -> f64 {
        self.left + self.width
    }
}

/// Advance of one character of the 11 px monospace label font.
pub(super) const MONO_CHAR_W: f64 = 6.6;
/// Widest service name the label column grows to; a longer name keeps its
/// start and its end around an ellipsis.
pub(super) const SERVICE_LABEL_MAX_W: f64 = 110.0;
/// Space between a label and the plot, plus the left margin of the figure.
pub(super) const LABEL_GUTTER: f64 = 14.0;
/// Vertical distance between two panels (holds the title of the lower one).
pub(super) const PANEL_GAP: f64 = 30.0;

/// Longest service label, in characters, that fits [`SERVICE_LABEL_MAX_W`].
pub(super) fn service_label_max_chars() -> usize {
    (SERVICE_LABEL_MAX_W / MONO_CHAR_W).floor() as usize
}

/// Left edge of the plot: the label column holds the longest service name up
/// to [`SERVICE_LABEL_MAX_W`], and never less than the y-axis labels need.
pub(super) fn plot_left(model: &SingleRunReportModel, show_lanes: bool) -> f64 {
    if !show_lanes {
        return PAD_LEFT;
    }
    let longest = model
        .service_lanes
        .iter()
        .map(|lane| lane.service.chars().count())
        .max()
        .unwrap_or(0);
    let label_w = (longest as f64 * MONO_CHAR_W).min(SERVICE_LABEL_MAX_W);
    (label_w + LABEL_GUTTER).max(PAD_LEFT)
}

/// Longest subtitle line, in characters, that fits the 720 pt figure.
pub(super) const SUBTITLE_MAX_CHARS: usize = 104;
/// Vertical pitch of one service swimlane.
pub(super) const LANE_PITCH: f64 = 12.0;
/// Estimated advance of one character of the 14 px title.
pub(super) const TITLE_CHAR_W: f64 = 8.4;
/// Vertical pitch of two legend rows.
pub(super) const LEGEND_ROW_PITCH: f64 = 15.0;

/// line is truncated with an ellipsis when text remains.
pub(super) fn wrap_words(text: &str, max_chars: usize, max_lines: usize) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut words = text.split_whitespace().peekable();
    while let Some(word) = words.next() {
        let candidate_len =
            current.chars().count() + usize::from(!current.is_empty()) + word.chars().count();
        if !current.is_empty() && candidate_len > max_chars {
            if lines.len() + 1 == max_lines {
                let rest: Vec<&str> = std::iter::once(word).chain(words.by_ref()).collect();
                current = truncate_label(&format!("{current} {}", rest.join(" ")), max_chars);
                break;
            }
            lines.push(std::mem::take(&mut current));
        }
        if !current.is_empty() {
            current.push(' ');
        }
        current.push_str(word);
    }
    if !current.is_empty() {
        lines.push(truncate_label(&current, max_chars));
    }
    lines
}

/// Seconds between time-axis ticks: the first "clock-friendly" step giving at
/// most `target` intervals.
pub(super) fn nice_time_step(span_s: f64, target: usize) -> f64 {
    const STEPS: [f64; 20] = [
        1.0, 2.0, 5.0, 10.0, 15.0, 20.0, 30.0, 60.0, 120.0, 300.0, 600.0, 900.0, 1200.0, 1800.0,
        3600.0, 7200.0, 10800.0, 21600.0, 43200.0, 86400.0,
    ];
    let rough = span_s.max(1.0) / target.max(1) as f64;
    STEPS
        .iter()
        .copied()
        .find(|step| *step >= rough)
        .unwrap_or_else(|| (rough / 86400.0).ceil() * 86400.0)
}

/// `+MM:SS` (or `+H:MM:SS` for spans of an hour or more).
pub(super) fn format_rel_clock(seconds: f64, span_s: f64) -> String {
    let total = seconds.max(0.0).round() as u64;
    if span_s >= 3600.0 {
        format!(
            "+{}:{:02}:{:02}",
            total / 3600,
            (total % 3600) / 60,
            total % 60
        )
    } else {
        format!("+{:02}:{:02}", total / 60, total % 60)
    }
}

/// `HH:MM:SS` UTC wall-clock time of a Unix timestamp.
pub(super) fn format_utc_clock(unix: u64) -> String {
    let day = unix % 86_400;
    format!("{:02}:{:02}:{:02}", day / 3600, (day % 3600) / 60, day % 60)
}

/// Two-line time axis: elapsed time in the run's clock (`offset_s` after the
/// run's start at the plot's left edge, formatted for a run of `clock_span_s`)
/// above the UTC clock time.
pub(super) fn draw_dual_time_axis(
    svg: &mut String,
    scale: TimeScale,
    y: f64,
    t0_unix: u64,
    offset_s: f64,
    clock_span_s: f64,
) {
    let step = nice_time_step(scale.span_s, 6);
    let mut t = 0.0;
    while t <= scale.span_s + 1e-6 {
        let x = scale.x(t);
        let anchor = if x > scale.right() - 24.0 {
            "end"
        } else {
            "middle"
        };
        let _ = writeln!(
            svg,
            r#"  <text x="{x:.1}" y="{y:.1}" text-anchor="{anchor}" class="axis">{rel}</text>"#,
            rel = format_rel_clock(t + offset_s, clock_span_s.max(scale.span_s)),
        );
        let _ = writeln!(
            svg,
            r#"  <text x="{x:.1}" y="{y2:.1}" text-anchor="{anchor}" class="axis-sub">{clock}</text>"#,
            y2 = y + 12.0,
            clock = format_utc_clock(t0_unix + t as u64),
        );
        t += step;
    }
}

pub(super) fn min_max_f64(values: &[f64]) -> (f64, f64) {
    values
        .iter()
        .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), &v| {
            (lo.min(v), hi.max(v))
        })
}

/// A round step (1, 2, 2.5 or 5 times a power of ten) at least `rough`.
pub(super) fn nice_step(rough: f64) -> f64 {
    let rough = if rough.is_finite() && rough > 0.0 {
        rough
    } else {
        1.0
    };
    let mag = 10.0_f64.powf(rough.log10().floor());
    let norm = rough / mag;
    let factor = if norm <= 1.0 {
        1.0
    } else if norm <= 2.0 {
        2.0
    } else if norm <= 2.5 {
        2.5
    } else if norm <= 5.0 {
        5.0
    } else {
        10.0
    };
    factor * mag
}

pub(super) fn series_dash_attr(included: bool, dash: &[u16]) -> String {
    if !included {
        return r#" stroke-dasharray="2,3""#.to_string();
    }
    if dash.is_empty() {
        return String::new();
    }
    let joined = dash
        .iter()
        .map(u16::to_string)
        .collect::<Vec<_>>()
        .join(",");
    format!(r#" stroke-dasharray="{joined}""#)
}

/// Printed width of a full-width (720-unit) figure: the text width of a
/// two-column ACM page, at which its 11-unit text prints at 7.7 pt.
pub(crate) const FULL_FIGURE_WIDTH_MM: f64 = 178.0;

/// Type size, in points, at which `units` of figure text print when a figure
/// `width` units wide is placed `width_mm` wide.
#[cfg(test)]
pub(super) fn printed_points(units: f64, width: f64, width_mm: f64) -> f64 {
    units * width_mm / width / 25.4 * 72.0
}

/// Shared document geometry and provenance metadata for opening an SVG figure.
pub(super) struct SvgDocumentSpec<'a> {
    pub(super) width: f64,
    pub(super) width_mm: f64,
    pub(super) height: f64,
    pub(super) title: &'a str,
    pub(super) desc: &'a str,
    pub(super) job_ids: &'a [&'a str],
    pub(super) dataset_sha256: &'a str,
    pub(super) cli_command: &'a str,
}

impl<'a> SvgDocumentSpec<'a> {
    pub(super) fn full_width(
        height: f64,
        title: &'a str,
        desc: &'a str,
        job_ids: &'a [&'a str],
        dataset_sha256: &'a str,
        cli_command: &'a str,
    ) -> Self {
        Self {
            width: SVG_WIDTH,
            width_mm: FULL_FIGURE_WIDTH_MM,
            height,
            title,
            desc,
            job_ids,
            dataset_sha256,
            cli_command,
        }
    }
}

/// Rectangular panel bounds in SVG coordinates.
#[derive(Debug, Clone, Copy)]
pub(super) struct PanelBounds {
    pub(super) left: f64,
    pub(super) right: f64,
    pub(super) top: f64,
    pub(super) height: f64,
}

impl PanelBounds {
    pub(super) fn open(left: f64, top: f64, height: f64) -> Self {
        Self {
            left,
            right: SVG_WIDTH - PAD_RIGHT,
            top,
            height,
        }
    }

    pub(super) fn width(self) -> f64 {
        self.right - self.left
    }
}

/// Axis ticks and title for an open horizontal-grid telemetry panel.
pub(super) struct GridSpec<'a> {
    pub(super) title: &'a str,
    pub(super) ticks: &'a [f64],
    pub(super) y_max: f64,
    pub(super) unit: &'a str,
}

/// Time-and-value coordinate box shared by gapped series paths and endpoint markers.
#[derive(Debug, Clone, Copy)]
pub(super) struct PlotBox {
    pub(super) scale: TimeScale,
    pub(super) y: f64,
    pub(super) h: f64,
    pub(super) y_max: f64,
}

impl PlotBox {
    pub(super) fn map_y(self, value: f64) -> f64 {
        self.y + self.h * (1.0 - (value / self.y_max.max(1e-9)).clamp(0.0, 1.0))
    }
}

pub(super) fn write_svg_open(svg: &mut String, tokens: &DesignTokens, spec: &SvgDocumentSpec<'_>) {
    write_svg_frame(svg, tokens, spec);
}

/// Opens a figure `spec.width` units wide whose printed width is `spec.width_mm`
/// mm, so a document that places it at its own size prints the text at the size
/// the figure was laid out for.
pub(super) fn write_svg_frame(svg: &mut String, tokens: &DesignTokens, spec: &SvgDocumentSpec<'_>) {
    let width = spec.width;
    let width_mm = spec.width_mm;
    let height = spec.height;
    let height_mm = height * width_mm / width;
    let pal = &tokens.palettes.light;
    let meta_json = serde_json::json!({
        "tool": "hpc-compose",
        "tool_version": env!("CARGO_PKG_VERSION"),
        "cli_command": spec.cli_command,
        "job_ids": spec.job_ids,
        "dataset_sha256": spec.dataset_sha256,
        "design_tokens_schema_version": tokens.schema_version,
    })
    .to_string();
    let _ = writeln!(
        svg,
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="{width_mm:.0}mm" height="{height_mm:.1}mm" viewBox="0 0 {width:.0} {height:.0}" role="img">"#
    );
    {
        let mut xml = XmlWriter::new(svg);
        xml.text_element("  ", "title", &[], spec.title, false);
        xml.text_element("  ", "desc", &[], spec.desc, false);
        xml.text_element("  ", "metadata", &[], &meta_json, false);
    }
    let _ = writeln!(
        svg,
        r#"  <style>
    .bg {{ fill: {card}; }}
    .title {{ font-family: {sans}; font-size: 14px; font-weight: 600; fill: {tp}; letter-spacing: -0.01em; }}
    .panel-title {{ font-family: {sans}; font-size: 11px; font-weight: 600; fill: {tp}; }}
    .pill {{ font-family: {sans}; font-size: 11px; font-weight: 600; }}
    .phase-lbl {{ font-family: {mono}; font-size: 11px; font-variant-numeric: tabular-nums; }}
    .meta {{ font-family: {sans}; font-size: 11px; font-variant-numeric: tabular-nums; fill: {ts}; }}
    .axis {{ font-family: {mono}; font-size: 11px; font-variant-numeric: tabular-nums; fill: {ts}; }}
    .axis-sub {{ font-family: {mono}; font-size: 10px; font-variant-numeric: tabular-nums; fill: {tm}; }}
    .label {{ font-family: {sans}; font-size: 11px; font-variant-numeric: tabular-nums; fill: {tp}; }}
    .callout {{ font-family: {mono}; font-size: 11px; font-variant-numeric: tabular-nums; fill: {ts}; }}
  </style>"#,
        card = pal.neutrals.surface_card,
        sans = tokens.typography.sans,
        mono = tokens.typography.mono,
        tp = pal.neutrals.text_primary,
        ts = pal.neutrals.text_secondary,
        tm = pal.neutrals.text_muted,
    );
    let _ = writeln!(
        svg,
        r#"  <rect x="0" y="0" width="{width:.0}" height="{height:.0}" class="bg"/>"#
    );
}

pub(super) fn draw_open_panel_grid(
    svg: &mut String,
    pal: &ThemePalette,
    bounds: PanelBounds,
    grid: &GridSpec<'_>,
) {
    let left = bounds.left;
    let y = bounds.top;
    let h = bounds.height;
    let _ = writeln!(
        svg,
        r#"  <text x="{left:.1}" y="{ty:.1}" class="panel-title">{lbl}</text>"#,
        ty = y - 6.0,
        lbl = xml_escape(grid.title),
    );
    let lx = left - 8.0;
    let x2 = bounds.right;
    let step = tick_spacing(grid.ticks);
    for &t in grid.ticks {
        let py = y + h * (1.0 - (t / grid.y_max.max(1e-9)).clamp(0.0, 1.0));
        let is_zero = t.abs() < 1e-9;
        let stroke = if is_zero {
            pal.neutrals.border_control.as_str()
        } else {
            pal.neutrals.border_hairline.as_str()
        };
        let sw = if is_zero { "0.9" } else { "0.7" };
        let _ = writeln!(
            svg,
            r#"  <line x1="{left:.1}" y1="{py:.1}" x2="{x2:.1}" y2="{py:.1}" stroke="{stroke}" stroke-width="{sw}"/>"#,
        );
        let lbl = format_tick_num_with_step(t, grid.unit, step);
        let _ = writeln!(
            svg,
            r#"  <text x="{lx:.1}" y="{ty:.1}" text-anchor="end" class="axis">{lbl}</text>"#,
            ty = py + 3.5,
            lbl = xml_escape(&lbl),
        );
    }
}

pub(super) fn tick_spacing(ticks: &[f64]) -> Option<f64> {
    ticks
        .windows(2)
        .map(|w| (w[1] - w[0]).abs())
        .filter(|d| d.is_finite() && *d > 1e-9)
        .reduce(f64::min)
}

#[cfg(test)]
pub(super) fn format_tick_num(val: f64, unit: &str) -> String {
    format_tick_num_with_step(val, unit, None)
}

pub(super) fn format_tick_num_with_step(val: f64, unit: &str, step: Option<f64>) -> String {
    if (val - val.round()).abs() < 1e-6 {
        return format!("{:.0}{unit}", val.round());
    }
    let decimals = match step {
        Some(s) if (s * 10.0 - (s * 10.0).round()).abs() < 1e-6 => 1,
        Some(s) if (s * 100.0 - (s * 100.0).round()).abs() < 1e-6 => 2,
        Some(s) if s < 0.01 => 3,
        _ => 1,
    };
    format!("{val:.decimals$}{unit}")
}

/// Merged stretches in which no node was observed, reusing
/// [`merge_outage_windows`].
pub(super) fn outage_span_tuples(windows: &[CoverageWindow]) -> Vec<(f64, f64)> {
    merge_outage_windows(windows)
        .into_iter()
        .map(|span| (span.start_rel_s, span.end_rel_s))
        .collect()
}

/// Merged stretches in which at least one node was observed.
pub(super) fn merge_observed_spans(windows: &[CoverageWindow]) -> Vec<(f64, f64)> {
    let mut spans: Vec<(f64, f64)> = Vec::new();
    for w in windows {
        if w.observed_fraction > 0.0 && w.end_rel_s > w.start_rel_s {
            if let Some(last) = spans.last_mut()
                && (last.1 - w.start_rel_s).abs() <= 1e-6
            {
                last.1 = last.1.max(w.end_rel_s);
                continue;
            }
            spans.push((w.start_rel_s, w.end_rel_s));
        }
    }
    spans
}

/// Sparse hatch with dashed edges over every stretch only some nodes
/// reported: the series inside it are not the fleet's.
pub(super) fn draw_partial_hatches(
    svg: &mut String,
    pal: &ThemePalette,
    spans: &[(f64, f64)],
    scale: TimeScale,
    y: f64,
    h: f64,
) {
    for &(s0, s1) in spans {
        let x0 = scale.x(s0);
        let x1 = scale.x(s1);
        if x1 > x0 {
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{y:.1}" width="{rw:.1}" height="{h:.1}" fill="url(#hpc-hatch-partial)" opacity="0.6"/>"#,
                rw = x1 - x0,
            );
            for x in [x0, x1] {
                let _ = writeln!(
                    svg,
                    r#"  <line x1="{x:.1}" y1="{y:.1}" x2="{x:.1}" y2="{yb:.1}" stroke="{bd}" stroke-width="0.8" stroke-dasharray="2,2"/>"#,
                    yb = y + h,
                    bd = pal.neutrals.border_control,
                );
            }
        }
    }
}

/// Dense hatch with dashed edges over every unobserved stretch, with a
/// `no telemetry` pill where one fits.
pub(super) fn draw_outage_hatches(
    svg: &mut String,
    pal: &ThemePalette,
    spans: &[(f64, f64)],
    scale: TimeScale,
    y: f64,
    h: f64,
    with_label: bool,
) {
    for &(s0, s1) in spans {
        let x0 = scale.x(s0);
        let x1 = scale.x(s1);
        if x1 > x0 {
            let rw = x1 - x0;
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{y:.1}" width="{rw:.1}" height="{h:.1}" fill="url(#hpc-hatch-unobserved)" opacity="0.45"/>"#,
            );
            let _ = writeln!(
                svg,
                r#"  <line x1="{x0:.1}" y1="{y:.1}" x2="{x0:.1}" y2="{yb:.1}" stroke="{bd}" stroke-width="0.8" stroke-dasharray="2,2"/>"#,
                yb = y + h,
                bd = pal.neutrals.border_control,
            );
            let _ = writeln!(
                svg,
                r#"  <line x1="{x1:.1}" y1="{y:.1}" x2="{x1:.1}" y2="{yb:.1}" stroke="{bd}" stroke-width="0.8" stroke-dasharray="2,2"/>"#,
                yb = y + h,
                bd = pal.neutrals.border_control,
            );
            if with_label {
                let dur = (s1 - s0).max(0.0);
                let full_lbl = format!(
                    "no telemetry · {}",
                    crate::time_util::format_duration_human(dur.round() as u64)
                );
                let full_w = full_lbl.chars().count() as f64 * 6.4 + 12.0;
                let pill_spec = if rw >= full_w + 6.0 {
                    Some((full_lbl, full_w))
                } else if rw >= 94.0 {
                    Some(("no telemetry".to_string(), 88.0))
                } else {
                    None
                };
                if let Some((lbl, pw)) = pill_spec {
                    let cx = x0 + rw * 0.5;
                    let _ = writeln!(
                        svg,
                        r#"  <rect x="{px:.1}" y="{py:.1}" width="{pw:.1}" height="16" rx="4" fill="{bg}" stroke="{bd}" stroke-width="0.6"/>"#,
                        px = cx - pw * 0.5,
                        py = y + 6.0,
                        bg = pal.neutrals.surface_card,
                        bd = pal.neutrals.border_hairline,
                    );
                    let _ = writeln!(
                        svg,
                        r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="callout">{lbl}</text>"#,
                        ty = y + 17.5,
                        lbl = xml_escape(&lbl),
                    );
                }
            }
        }
    }
}

pub(super) fn build_gapped_path<F>(ticks: &[AlignedTick], extract: F, plot: PlotBox) -> String
where
    F: Fn(&AlignedTick) -> Option<f64>,
{
    let mut d = String::new();
    let mut pen_down = false;
    for t in ticks {
        if let Some(v) = extract(t) {
            let px = plot.scale.x(t.rel_s);
            let py = plot.map_y(v);
            let cmd = if pen_down { 'L' } else { 'M' };
            let _ = write!(d, "{cmd}{px:.1},{py:.1} ");
            pen_down = true;
        } else {
            pen_down = false;
        }
    }
    d
}

pub(super) fn build_gapped_area_path<F>(ticks: &[AlignedTick], extract: F, plot: PlotBox) -> String
where
    F: Fn(&AlignedTick) -> Option<f64>,
{
    let y_base = plot.y + plot.h;
    let mut d = String::new();
    let mut seg: Vec<(f64, f64)> = Vec::new();
    let flush = |out: &mut String, pts: &mut Vec<(f64, f64)>| {
        if pts.len() >= 2 {
            let first_x = pts[0].0;
            let last_x = pts[pts.len() - 1].0;
            let _ = write!(out, "M{first_x:.1},{y_base:.1} ");
            for &(px, py) in pts.iter() {
                let _ = write!(out, "L{px:.1},{py:.1} ");
            }
            let _ = write!(out, "L{last_x:.1},{y_base:.1} Z ");
        }
        pts.clear();
    };
    for t in ticks {
        if let Some(v) = extract(t) {
            let px = plot.scale.x(t.rel_s);
            let py = plot.map_y(v);
            seg.push((px, py));
        } else {
            flush(&mut d, &mut seg);
        }
    }
    flush(&mut d, &mut seg);
    d
}

pub(super) fn draw_gap_endpoint_dots<F>(
    svg: &mut String,
    ticks: &[AlignedTick],
    extract: F,
    plot: PlotBox,
    color: &str,
) where
    F: Fn(&AlignedTick) -> Option<f64>,
{
    for (idx, t) in ticks.iter().enumerate() {
        let Some(v) = extract(t) else {
            continue;
        };
        let has_left = idx > 0 && extract(&ticks[idx - 1]).is_some();
        let has_right = idx + 1 < ticks.len() && extract(&ticks[idx + 1]).is_some();
        let prev_missing = idx > 0 && extract(&ticks[idx - 1]).is_none();
        let next_missing = idx + 1 < ticks.len() && extract(&ticks[idx + 1]).is_none();
        let isolated = !has_left && !has_right;
        if isolated || (has_left && next_missing) || (has_right && prev_missing) {
            let px = plot.scale.x(t.rel_s);
            let py = plot.map_y(v);
            let _ = writeln!(
                svg,
                r#"  <circle cx="{px:.1}" cy="{py:.1}" r="2.3" fill="{color}"/>"#,
            );
        }
    }
}

/// One series of a panel: a line that breaks where a value is missing, with
/// a dot at every end that borders such a break.
pub(super) fn draw_series_line<F>(
    svg: &mut String,
    ticks: &[AlignedTick],
    extract: F,
    plot: PlotBox,
    color: &str,
    stroke_width: &str,
) where
    F: Fn(&AlignedTick) -> Option<f64>,
{
    let path = build_gapped_path(ticks, &extract, plot);
    if !path.is_empty() {
        let _ = writeln!(
            svg,
            r#"  <path d="{path}" fill="none" stroke="{color}" stroke-width="{stroke_width}" stroke-linejoin="round" stroke-linecap="round"/>"#,
        );
    }
    draw_gap_endpoint_dots(svg, ticks, &extract, plot, color);
}

/// Elapsed-time axis (`+MM:SS`) for overlays aligned on an anchor.
pub(super) fn draw_rel_time_axis(svg: &mut String, span_s: f64, y: f64) {
    let step = nice_time_step(span_s, 6);
    let mut t = 0.0;
    while t <= span_s + 1e-6 {
        let x = map_x(t, span_s);
        let anchor = if x > SVG_WIDTH - PAD_RIGHT - 24.0 {
            "end"
        } else {
            "middle"
        };
        let _ = writeln!(
            svg,
            r#"  <text x="{x:.1}" y="{y:.1}" text-anchor="{anchor}" class="axis">{rel}</text>"#,
            rel = format_rel_clock(t, span_s),
        );
        t += step;
    }
}

/// `phase:train` → `train start`; `job_start` → `job start`.
pub(super) fn anchor_phrase(anchor: &str) -> String {
    match anchor.strip_prefix("phase:") {
        Some(phase) => format!("{phase} start"),
        None => anchor.replace('_', " "),
    }
}

pub(super) fn map_x(rel_s: f64, span_s: f64) -> f64 {
    PAD_LEFT + PLOT_W * (rel_s / span_s).clamp(0.0, 1.0)
}

pub(super) fn format_energy_opt(wh: Option<f64>) -> String {
    wh.map_or_else(
        || design_tokens().typography.null_placeholder.clone(),
        format_energy_wh,
    )
}

pub(super) fn truncate_label(s: &str, max_chars: usize) -> String {
    if max_chars < 3 || s.chars().count() <= max_chars {
        return s.to_string();
    }
    let keep = max_chars.saturating_sub(1);
    let prefix: String = s.chars().take(keep).collect();
    format!("{prefix}…")
}

/// Target tick intervals for a full-width panel.
pub(super) const FULL_AXIS_TARGET_INTERVALS: usize = 4;

/// Names each level-mean line next to its last point, after it where there is
/// room and before it otherwise, moving labels apart that would overlap in 2D.
pub(super) fn draw_end_labels(
    svg: &mut String,
    pal: &ThemePalette,
    labels: Vec<(f64, f64, String)>,
    plot_y: f64,
    plot_h: f64,
) {
    struct PlacedEndLabel {
        tx: f64,
        anchor: &'static str,
        x_lo: f64,
        x_hi: f64,
        ty: f64,
        text: String,
    }

    let min_y = plot_y + 9.0;
    let max_y = (plot_y + plot_h - 2.0).max(min_y);
    let min_gap = 13.5;

    let mut placed: Vec<PlacedEndLabel> = labels
        .into_iter()
        .filter(|(ex, ey, _)| ex.is_finite() && ey.is_finite())
        .map(|(ex, ey, raw)| {
            let text = truncate_label(&raw, 20);
            let width = text.chars().count() as f64 * MONO_CHAR_W;
            let (tx, anchor, x_lo, x_hi) = if ex + 6.0 + width <= SVG_WIDTH - 2.0 {
                let tx = ex + 6.0;
                (tx, "start", tx - 2.0, tx + width + 2.0)
            } else {
                let tx = ex - 6.0;
                (tx, "end", tx - width - 2.0, tx + 2.0)
            };
            PlacedEndLabel {
                tx,
                anchor,
                x_lo,
                x_hi,
                ty: (ey + 3.5).clamp(min_y, max_y),
                text,
            }
        })
        .collect();

    placed.sort_by(|a, b| {
        a.ty.total_cmp(&b.ty)
            .then_with(|| a.x_lo.total_cmp(&b.x_lo))
    });

    // Forward pass: push overlapping neighbors downward.
    for i in 0..placed.len() {
        for j in 0..i {
            let x_overlap = placed[i].x_lo < placed[j].x_hi && placed[j].x_lo < placed[i].x_hi;
            if x_overlap && placed[i].ty - placed[j].ty < min_gap {
                placed[i].ty = placed[j].ty + min_gap;
            }
        }
    }
    // Clamp bottom and backward pass: pull overlapping neighbors upward so every
    // label stays cleanly inside [min_y, max_y] without colliding.
    for item in &mut placed {
        item.ty = item.ty.min(max_y);
    }
    for i in (0..placed.len()).rev() {
        for j in (i + 1)..placed.len() {
            let x_overlap = placed[i].x_lo < placed[j].x_hi && placed[j].x_lo < placed[i].x_hi;
            if x_overlap && placed[j].ty - placed[i].ty < min_gap {
                placed[i].ty = (placed[j].ty - min_gap).max(min_y);
            }
        }
    }

    for item in placed {
        let _ = writeln!(
            svg,
            r#"  <text x="{tx:.1}" y="{ty:.1}" text-anchor="{anchor}" class="axis" stroke="{bg}" stroke-width="3" stroke-linejoin="round" paint-order="stroke">{t}</text>"#,
            tx = item.tx,
            ty = item.ty,
            anchor = item.anchor,
            bg = pal.neutrals.surface_card,
            t = xml_escape(&item.text),
        );
    }
}
