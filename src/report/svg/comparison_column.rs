//! Single-column (85 mm) compact comparison SVG figure renderer for narrow
//! two-column paper layouts.

use std::fmt::Write as _;

use crate::design_tokens::{DesignTokens, design_tokens};
use crate::domain::middle_ellipsis;

use super::super::comparison::{
    AggregateSummaryKind, CROWDED_RUN_COUNT, ComparisonReportModel, RunInclusionStatus,
};
use super::super::xml::escape_xml_text as xml_escape;
use super::level_panels::{
    LEVEL_PANEL_METRICS, LevelGroup, LevelPanelAxis, LevelPanelMetric, beeswarm_offsets,
    level_aggregate, level_groups, level_interval, level_panel_axis_with_intervals,
    level_panel_caption_lines, level_panel_title, level_value_label,
};
use super::primitives::{
    MONO_CHAR_W, PanelBounds, SvgDocumentSpec, TITLE_CHAR_W, format_tick_num_with_step,
    tick_spacing, wrap_words, write_svg_frame,
};

/// Width of the one-column comparison figure, in SVG units.
pub(super) const COLUMN_SVG_WIDTH: f64 = 340.0;
/// Printed width of the one-column figure: one column of a two-column ACM
/// page, at which its 11-unit text prints at 7.8 pt.
pub(crate) const COLUMN_FIGURE_WIDTH_MM: f64 = 85.0;
/// Longest text line of the one-column figure, in characters.
const COLUMN_TEXT_MAX_CHARS: usize = 54;
/// Vertical pitch of one level row of the one-column figure.
const COLUMN_ROW_PITCH: f64 = 26.0;
/// Advance of one character of the 10-unit secondary text.
pub(super) const SUB_CHAR_W: f64 = 6.0;

/// Target interval count for the narrow horizontal value axes of the
/// one-column figure, keeping 2–3 intervals readable without crowding.
const COLUMN_AXIS_TARGET_INTERVALS: usize = 2;
/// Minimum empty space (in SVG units) between adjacent horizontal tick labels
/// in the one-column figure.
pub(super) const COLUMN_TICK_MIN_GUTTER: f64 = 6.0;

/// Renders the comparison as a figure for one column of a two-column page:
/// the verdict, then for each verdict metric one row per factor level with
/// its runs, the level mean and its interval, and the caption with the
/// number of runs per level and the interval rule. It leaves out the
/// telemetry over time, which needs the width of the full figure.
pub(crate) fn render_comparison_column_svg(
    model: &ComparisonReportModel,
    cli_command: &str,
) -> String {
    let tokens = design_tokens();
    let width = COLUMN_SVG_WIDTH;
    let left = 8.0;
    let right = width - 8.0;
    let included_n = model
        .run_inclusions
        .iter()
        .filter(|r| r.included_by_default)
        .count();
    let total_m = model.run_inclusions.len();
    let factor_short = model.factor_name.as_deref();
    let groups = level_groups(model);
    let caption = level_panel_caption_lines(
        model,
        &groups,
        COLUMN_TEXT_MAX_CHARS,
        (3, 6),
        COLUMN_AXIS_TARGET_INTERVALS,
    );

    let title = match factor_short {
        Some(factor) => format!("{} · by {factor}", model.workload_name),
        None => format!("{} · {total_m} runs", model.workload_name),
    };
    let headline = wrap_words(&model.verdict.headline, COLUMN_TEXT_MAX_CHARS, 7);
    let mut facts = vec![format!("{included_n} of {total_m} runs counted")];
    if !model.run_date_range.is_empty() {
        facts.push(model.run_date_range.clone());
    }
    let facts = wrap_words(&facts.join(" · "), COLUMN_TEXT_MAX_CHARS, 2);
    let labels: Vec<String> = groups
        .iter()
        .map(|g| match factor_short {
            Some(factor) => format!("{factor}={}", g.label),
            None => g.label.clone(),
        })
        .collect();
    let label_chars = labels
        .iter()
        .map(|l| l.chars().count())
        .max()
        .unwrap_or(4)
        .clamp(6, 16);
    // The column also holds the run count and the reference mark under the
    // level name.
    let sub_w = if model.factor_name.is_some() {
        "n = 99 · reference".chars().count() as f64 * SUB_CHAR_W
    } else {
        "n = 99".chars().count() as f64 * SUB_CHAR_W
    };
    let plot_left = left + (label_chars as f64 * MONO_CHAR_W).max(sub_w) + 10.0;
    // Reserve space for the widest right-aligned mean value plus a gap after
    // the plot edge, floored at 50 units so typical figures keep the standard
    // column geometry.
    let max_value_chars = LEVEL_PANEL_METRICS
        .iter()
        .flat_map(|metric| {
            groups.iter().filter_map(|group| {
                let agg = level_aggregate(model, group, metric)?;
                let (mean, _) = level_interval(agg);
                mean.map(|m| level_value_label(m, agg.lower_bound).chars().count())
            })
        })
        .max()
        .unwrap_or(0);
    let value_col_w = (max_value_chars as f64 * MONO_CHAR_W + 10.0)
        .max(50.0)
        .min((right - plot_left - 40.0).max(50.0));
    let plot = (plot_left, right - value_col_w);

    let header_h = 36.0 + 13.0 * (headline.len() + facts.len()) as f64;
    let panel_h = 30.0 + COLUMN_ROW_PITCH * groups.len() as f64;
    let caption_y = header_h + 16.0 + (panel_h + 14.0) * LEVEL_PANEL_METRICS.len() as f64;
    let height = caption_y + 13.0 * caption.len() as f64;

    let job_refs: Vec<&str> = model.job_ids.iter().map(String::as_str).collect();
    let doc_title = format!(
        "hpc-compose comparison of {total_m} runs: {}",
        model.workload_name
    );
    let doc_desc = format!(
        "{} {included_n} of {total_m} runs counted.",
        model.verdict.headline
    );
    let mut svg = String::with_capacity(12_288);
    write_svg_frame(
        &mut svg,
        tokens,
        &SvgDocumentSpec {
            width,
            width_mm: COLUMN_FIGURE_WIDTH_MM,
            height,
            title: &doc_title,
            desc: &doc_desc,
            job_ids: &job_refs,
            dataset_sha256: &model.dataset_sha256,
            cli_command,
        },
    );
    let _ = writeln!(
        svg,
        r#"  <text x="{left:.1}" y="18" class="title">{t}</text>"#,
        t = xml_escape(&middle_ellipsis(
            &title,
            ((right - left) / TITLE_CHAR_W) as usize
        )),
    );
    for (idx, line) in headline.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="label">{line}</text>"#,
            ty = 36.0 + 13.0 * idx as f64,
            line = xml_escape(line),
        );
    }
    for (idx, line) in facts.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="meta">{line}</text>"#,
            ty = 36.0 + 13.0 * (headline.len() + idx) as f64,
            line = xml_escape(line),
        );
    }
    for (idx, metric) in LEVEL_PANEL_METRICS.iter().enumerate() {
        let top = header_h + 16.0 + (panel_h + 14.0) * idx as f64;
        draw_level_rows(
            &mut svg,
            tokens,
            model,
            &groups,
            &labels,
            metric,
            ColumnRowBounds {
                panel: PanelBounds {
                    left,
                    right,
                    top,
                    height: panel_h,
                },
                plot_left: plot.0,
                plot_right: plot.1,
            },
        );
    }
    for (idx, line) in caption.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="meta">{line}</text>"#,
            ty = caption_y + 13.0 * idx as f64,
            line = xml_escape(line),
        );
    }
    svg.push_str("</svg>\n");
    svg
}

/// Horizontal and vertical placement of one column-figure row band.
#[derive(Debug, Clone, Copy)]
struct ColumnRowBounds {
    panel: PanelBounds,
    plot_left: f64,
    plot_right: f64,
}

/// Draws one metric of the one-column figure: its title, then a row per
/// level with the level name and run count, the runs as dots (hollow when
/// not counted), the mean as a diamond on a capped bar (95 % CI) or a dotted
/// bar (observed range), and the mean as a number; the value axis below.
fn draw_level_rows(
    svg: &mut String,
    tokens: &DesignTokens,
    model: &ComparisonReportModel,
    groups: &[LevelGroup<'_>],
    labels: &[String],
    metric: &LevelPanelMetric,
    bounds: ColumnRowBounds,
) {
    let pal = &tokens.palettes.light;
    let left = bounds.panel.left;
    let right = bounds.panel.right;
    let top = bounds.panel.top;
    let (plot_left, plot_right) = (bounds.plot_left, bounds.plot_right);
    let LevelPanelAxis { floor, ceil, ticks } =
        level_panel_axis_with_intervals(model, groups, metric, COLUMN_AXIS_TARGET_INTERVALS);
    let to_x = |value: f64| {
        plot_left
            + (plot_right - plot_left)
                * ((value - floor) / (ceil - floor).max(1e-9)).clamp(0.0, 1.0)
    };
    let rows_top = top + 8.0;
    let rows_bottom = rows_top + COLUMN_ROW_PITCH * groups.len() as f64;
    let _ = writeln!(
        svg,
        r#"  <text x="{left:.1}" y="{top:.1}" class="panel-title">{t}</text>"#,
        t = xml_escape(&level_panel_title(model, groups, metric)),
    );
    let tick_step = tick_spacing(&ticks);
    let tick_layout: Vec<(f64, String, f64)> = ticks
        .iter()
        .map(|&tick| {
            let px = to_x(tick);
            let lbl = format_tick_num_with_step(tick, "", tick_step);
            let half_w = lbl.chars().count() as f64 * SUB_CHAR_W * 0.5;
            (px, lbl, half_w)
        })
        .collect();
    let last_left = tick_layout
        .last()
        .map_or(f64::INFINITY, |&(px, _, half_w)| px - half_w);
    let mut prev_right: Option<f64> = None;
    for (idx, (&tick, (px, lbl, half_w))) in ticks.iter().zip(&tick_layout).enumerate() {
        let zero = tick.abs() < 1e-9;
        let _ = writeln!(
            svg,
            r#"  <line x1="{px:.1}" y1="{rows_top:.1}" x2="{px:.1}" y2="{rows_bottom:.1}" stroke="{stroke}" stroke-width="{sw}"/>"#,
            stroke = if zero {
                pal.neutrals.border_control.as_str()
            } else {
                pal.neutrals.border_hairline.as_str()
            },
            sw = if zero { "0.9" } else { "0.7" },
        );
        let left_edge = px - half_w;
        let right_edge = px + half_w;
        let is_interior = idx > 0 && idx + 1 < tick_layout.len();
        let fits_prev = prev_right.is_none_or(|pr| left_edge >= pr + COLUMN_TICK_MIN_GUTTER);
        let fits_last = !is_interior || right_edge + COLUMN_TICK_MIN_GUTTER <= last_left;
        if fits_prev && fits_last {
            let _ = writeln!(
                svg,
                r#"  <text x="{px:.1}" y="{ty:.1}" text-anchor="middle" class="axis-sub">{lbl}</text>"#,
                ty = rows_bottom + 11.0,
                lbl = xml_escape(lbl),
            );
            prev_right = Some(right_edge);
        }
    }
    let reference = groups.iter().position(|g| g.counted() > 0);
    for (row, group) in groups.iter().enumerate() {
        let cy = rows_top + COLUMN_ROW_PITCH * (row as f64 + 0.5);
        let series_tok =
            &tokens.comparison_series[group.series_index % tokens.comparison_series.len()];
        let color = series_tok.light.as_str();
        let label_chars = ((plot_left - left - 10.0) / MONO_CHAR_W) as usize;
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="axis">{lbl}</text>"#,
            ty = cy - 1.0,
            lbl = xml_escape(&middle_ellipsis(&labels[row], label_chars)),
        );
        let agg = level_aggregate(model, group, metric);
        let counted = agg.map_or_else(|| group.counted(), |a| a.included_count);
        let mut sub = format!("n = {counted}");
        if model.factor_name.is_some() && reference == Some(row) {
            sub.push_str(" · reference");
        }
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="axis-sub">{sub}</text>"#,
            ty = cy + 9.0,
        );
        let dots: Vec<(&RunInclusionStatus, f64)> = group
            .runs
            .iter()
            .filter_map(|run| Some((*run, to_x((metric.value)(run)?))))
            .collect();
        let offsets: Vec<f64> = if group.runs.len() >= CROWDED_RUN_COUNT {
            let places: Vec<f64> = dots.iter().map(|dot| dot.1).collect();
            beeswarm_offsets(&places, 5.2, 5.2)
        } else {
            (0..dots.len())
                .map(|i| (i % 3) as f64 * 1.6 - 1.6)
                .collect()
        };
        for (&(run, dx), offset) in dots.iter().zip(&offsets) {
            let dy = cy - 4.0 + offset;
            if run.included_by_default {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{dx:.1}" cy="{dy:.1}" r="2.6" fill="{color}" fill-opacity="0.85"/>"#,
                );
            } else {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{dx:.1}" cy="{dy:.1}" r="2.6" fill="{bg}" stroke="{c}" stroke-width="1.1"/>"#,
                    bg = pal.neutrals.surface_card,
                    c = pal.neutrals.text_muted,
                );
            }
        }
        let Some(agg) = agg else {
            continue;
        };
        let (mean, interval) = level_interval(agg);
        let by = cy + 5.0;
        if let Some((lo, hi)) = interval {
            let (x_lo, x_hi) = (to_x(lo.clamp(floor, ceil)), to_x(hi.clamp(floor, ceil)));
            if agg.summary_kind == AggregateSummaryKind::Ci95 {
                let mut d = format!("M{x_lo:.1},{by:.1} H{x_hi:.1}");
                if lo >= floor - 1e-9 {
                    let _ = write!(d, " M{x_lo:.1},{:.1} V{:.1}", by - 3.0, by + 3.0);
                }
                if hi <= ceil + 1e-9 {
                    let _ = write!(d, " M{x_hi:.1},{:.1} V{:.1}", by - 3.0, by + 3.0);
                }
                let _ = writeln!(
                    svg,
                    r#"  <path d="{d}" fill="none" stroke="{color}" stroke-width="1.4"/>"#,
                );
            } else {
                let _ = writeln!(
                    svg,
                    r#"  <line x1="{x_lo:.1}" y1="{by:.1}" x2="{x_hi:.1}" y2="{by:.1}" stroke="{color}" stroke-width="1.4" stroke-dasharray="2,2"/>"#,
                );
            }
        }
        if let Some(mean) = mean {
            let mx = to_x(mean);
            let _ = writeln!(
                svg,
                r#"  <polygon points="{mx:.1},{t:.1} {r:.1},{by:.1} {mx:.1},{b:.1} {l:.1},{by:.1}" fill="{c}" stroke="{bg}" stroke-width="0.8"/>"#,
                t = by - 3.8,
                r = mx + 3.8,
                b = by + 3.8,
                l = mx - 3.8,
                c = pal.neutrals.text_primary,
                bg = pal.neutrals.surface_card,
            );
            let _ = writeln!(
                svg,
                r#"  <text x="{right:.1}" y="{ty:.1}" text-anchor="end" class="label">{v}</text>"#,
                ty = cy + 3.5,
                v = xml_escape(&level_value_label(mean, agg.lower_bound)),
            );
        } else if !agg.comparable {
            let _ = writeln!(
                svg,
                r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="axis-sub">not comparable</text>"#,
                cx = (plot_left + plot_right) / 2.0,
                ty = cy + 3.5,
            );
        }
    }
}
