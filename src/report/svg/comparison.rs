//! Two-column full-width deterministic comparison SVG figure renderer
//! (`diff --svg`).

use std::fmt::Write as _;

use crate::design_tokens::design_tokens;
use crate::domain::middle_ellipsis;

use super::super::comparison::{CROWDED_RUN_COUNT, ComparisonReportModel, OverlayMetricKind};
use super::super::xml::escape_xml_text as xml_escape;
use super::level_panels::{
    LEVEL_PANEL_GAP, LEVEL_PANEL_H, LEVEL_PANEL_METRICS, NOT_COMPARABLE_W, draw_level_panel,
    level_aggregate, level_groups, level_panel_axis_layout, level_panel_caption, overlay_means,
    run_count_label,
};
use super::primitives::{
    GridSpec, LEGEND_ROW_PITCH, PAD_LEFT, PAD_RIGHT, PLOT_W, PanelBounds, SUBTITLE_MAX_CHARS,
    SVG_WIDTH, SvgDocumentSpec, anchor_phrase, draw_end_labels, draw_open_panel_grid,
    draw_rel_time_axis, map_x, series_dash_attr, truncate_label, wrap_words, write_svg_open,
};

/// Longest legend entry of the comparison figure: a group name with its run
/// count, or a factor level.
const LEGEND_LABEL_CHARS: usize = 40;

/// Renders a deterministic, standalone, publication-grade vector SVG figure
/// for a multi-run comparison (`diff --svg` and multi-run HTML report): the
/// verdict as subtitle, a phase-aligned GPU % overlay colored by factor level
/// (thin run traces, thick level means), and three small panels (wall time,
/// GPU energy, GPU utilization) that show every run, the level mean, and a
/// 95 % CI from three runs per level or the observed range below that. From
/// [`CROWDED_RUN_COUNT`] runs on only the means are colored, and runs without
/// a factor are told apart by the model's `run_grouping`.
#[must_use]
pub(crate) fn render_comparison_svg(model: &ComparisonReportModel, cli_command: &str) -> String {
    let tokens = design_tokens();
    let pal = &tokens.palettes.light;
    let included_n = model
        .run_inclusions
        .iter()
        .filter(|r| r.included_by_default)
        .count();
    let total_m = model.run_inclusions.len();
    let factor_short = model.factor_name.as_deref();
    let groups = level_groups(model);
    let caption = level_panel_caption(model, &groups);

    let means = overlay_means(model);
    let grouped = !means.is_empty();
    let crowded = total_m >= CROWDED_RUN_COUNT;
    let compact_factor_labels = factor_short.is_some_and(|f| {
        model
            .overlay
            .factor_levels
            .iter()
            .any(|level| f.chars().count() + 1 + level.chars().count() > 16)
    });
    let format_series_label = |level: &str| -> String {
        match factor_short {
            Some(factor) if !compact_factor_labels => format!("{factor}={level}"),
            _ => level.to_string(),
        }
    };
    let mut legend: Vec<(String, usize, bool)> = if model.run_grouping.is_some() {
        groups
            .iter()
            .map(|g| {
                let name = middle_ellipsis(&g.label, 28);
                let label = format!("{name} · {}", run_count_label(g.runs.len()));
                (label, g.series_index, true)
            })
            .collect()
    } else if grouped {
        model
            .overlay
            .factor_levels
            .iter()
            .enumerate()
            .map(|(idx, level)| (format_series_label(level), idx, true))
            .collect()
    } else {
        model
            .run_inclusions
            .iter()
            .enumerate()
            .map(|(idx, run)| (run.job_id.clone(), idx, run.included_by_default))
            .collect()
    };
    if grouped && model.run_inclusions.iter().any(|r| !r.included_by_default) {
        legend.push(("not counted".to_string(), 0, false));
    }
    let legend_max_x = if grouped {
        SVG_WIDTH - PAD_RIGHT - 196.0
    } else {
        SVG_WIDTH - PAD_RIGHT
    };
    let mut legend_positions: Vec<(f64, usize)> = Vec::with_capacity(legend.len());
    let mut lx = PAD_LEFT;
    let mut legend_row = 0usize;
    for (label, _, _) in &legend {
        let advance = (label.chars().count().min(LEGEND_LABEL_CHARS) as f64 * 6.6 + 34.0).max(80.0);
        if lx > PAD_LEFT && lx + advance > legend_max_x {
            legend_row += 1;
            lx = PAD_LEFT;
        }
        legend_positions.push((lx, legend_row));
        lx += advance;
    }
    let legend_rows = legend_row + 1;

    let panel_w = (PLOT_W - 2.0 * LEVEL_PANEL_GAP) / LEVEL_PANEL_METRICS.len() as f64;
    let (_, _, _, _, level_footer_h) = level_panel_axis_layout(&groups, panel_w);

    let headline_lines = wrap_words(&model.verdict.headline, SUBTITLE_MAX_CHARS, 3);
    let meta_y = 40.0 + 13.0 * headline_lines.len() as f64;
    let legend_y = meta_y + 20.0;
    let ov_y = legend_y + 22.0 + LEGEND_ROW_PITCH * (legend_rows - 1) as f64;
    let ov_h = 150.0;
    let ov_axis_y = ov_y + ov_h + 16.0;
    let level_y = ov_axis_y + 44.0;
    let level_axis_y = level_y + LEVEL_PANEL_H;
    let caption_y = level_axis_y + level_footer_h;
    // The overlay shows GPU %, so a note about another trace has no place.
    let mut notes: Vec<String> = model
        .overlay
        .overlap_notes
        .iter()
        .filter(|note| note.metric == OverlayMetricKind::GpuUtilPct)
        .take(2)
        .map(|note| note.text.clone())
        .collect();
    let abbreviated = panel_w / (groups.len().max(1) as f64) < NOT_COMPARABLE_W;
    let any_not_comparable = LEVEL_PANEL_METRICS.iter().any(|metric| {
        groups
            .iter()
            .any(|g| level_aggregate(model, g, metric).is_some_and(|a| !a.comparable))
    });
    if abbreviated && any_not_comparable {
        notes.push("n/c: the runs of this group are not comparable in this metric.".to_string());
    }
    if let Some(warn) = &model.non_comparable_warning {
        notes.push(format!("Note: {warn}."));
    }
    if let Some(warn) = &model.sampling_interval_warning {
        notes.push(format!("Note: {warn}."));
    }
    if let Some(driver) = &model.phase_driver_summary {
        notes.push(driver.clone());
    }
    if !model.overlay.missing_anchor_job_ids.is_empty() {
        let missing = &model.overlay.missing_anchor_job_ids;
        let which = if missing.len() < CROWDED_RUN_COUNT {
            missing.join(", ")
        } else {
            run_count_label(missing.len())
        };
        notes.push(format!(
            "Omitted from overlay (missing {}): {which}.",
            anchor_phrase(&model.overlay.anchor_label),
        ));
    }
    let notes: Vec<String> = notes
        .iter()
        .flat_map(|note| wrap_words(note, SUBTITLE_MAX_CHARS, 2))
        .collect();
    let svg_height = caption_y + 13.0 * (caption.len() + notes.len()) as f64 + 1.0;

    let job_refs: Vec<&str> = model.job_ids.iter().map(String::as_str).collect();
    let doc_title = format!(
        "hpc-compose comparison of {total_m} runs: {}",
        model.workload_name
    );
    let doc_desc = format!(
        "{} {included_n} of {total_m} runs counted; traces resampled every {} s.",
        model.verdict.headline, model.overlay.resample_interval_seconds
    );
    let mut svg = String::with_capacity(18_432);
    write_svg_open(
        &mut svg,
        tokens,
        &SvgDocumentSpec::full_width(
            svg_height,
            &doc_title,
            &doc_desc,
            &job_refs,
            &model.dataset_sha256,
            cli_command,
        ),
    );

    // Header: what was compared, the verdict sentence, then the run facts.
    let title = match factor_short {
        Some(factor) => format!("{} · comparison by {factor}", model.workload_name),
        None => format!("{} · comparison of {total_m} runs", model.workload_name),
    };
    let _ = writeln!(
        svg,
        r#"  <text x="{PAD_LEFT:.1}" y="22" class="title">{t}</text>"#,
        t = xml_escape(&middle_ellipsis(&title, 72)),
    );
    for (idx, line) in headline_lines.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{PAD_LEFT:.1}" y="{ty:.1}" class="label">{line}</text>"#,
            ty = 40.0 + 13.0 * idx as f64,
            line = xml_escape(line),
        );
    }
    let mut facts = vec![format!("{included_n} of {total_m} runs counted")];
    if !model.run_date_range.is_empty() {
        facts.push(model.run_date_range.clone());
    }
    facts.push(format!(
        "traces aligned at {}, resampled every {} s",
        anchor_phrase(&model.overlay.anchor_label),
        model.overlay.resample_interval_seconds
    ));
    let _ = writeln!(
        svg,
        r#"  <text x="{PAD_LEFT:.1}" y="{meta_y:.1}" class="meta">{sub}</text>"#,
        sub = xml_escape(&facts.join("  ·  ")),
    );

    // Legend: one entry per factor level (or per run without a factor), wrapped
    // cleanly across rows instead of clipping after the first row.
    for ((label, idx, included), &(item_x, row)) in legend.iter().zip(legend_positions.iter()) {
        let row_y = legend_y + LEGEND_ROW_PITCH * row as f64;
        let series_tok = &tokens.comparison_series[idx % tokens.comparison_series.len()];
        let color = if *included {
            series_tok.light.as_str()
        } else {
            pal.neutrals.text_muted.as_str()
        };
        let _ = writeln!(
            svg,
            r#"  <line x1="{item_x:.1}" y1="{ly:.1}" x2="{x2:.1}" y2="{ly:.1}" stroke="{color}" stroke-width="{sw:.1}"{dash}/>"#,
            ly = row_y - 3.5,
            x2 = item_x + 16.0,
            sw = if *included { 2.4 } else { 1.2 },
            dash = series_dash_attr(*included, &series_tok.dash),
        );
        let _ = writeln!(
            svg,
            r#"  <text x="{tx:.1}" y="{row_y:.1}" class="axis">{lbl}</text>"#,
            tx = item_x + 20.0,
            lbl = xml_escape(&truncate_label(label, LEGEND_LABEL_CHARS)),
        );
    }
    if grouped {
        let _ = writeln!(
            svg,
            r#"  <text x="{tx:.1}" y="{legend_y:.1}" text-anchor="end" class="axis-sub">{key}</text>"#,
            tx = SVG_WIDTH - PAD_RIGHT,
            key = match (crowded, model.run_grouping.is_some()) {
                (false, _) => "thick: level mean · thin: runs",
                (true, false) => "thick: level mean · grey: runs",
                (true, true) => "thick: group mean · grey: runs",
            },
        );
    }

    // Top panel: phase-aligned GPU % overlay.
    let span_s = model
        .overlay
        .grid_rel_s
        .last()
        .copied()
        .unwrap_or(1.0)
        .max(1.0);
    draw_open_panel_grid(
        &mut svg,
        pal,
        PanelBounds::open(PAD_LEFT, ov_y, ov_h),
        &GridSpec {
            title: "GPU %",
            ticks: &[0.0, 25.0, 50.0, 75.0, 100.0],
            y_max: 100.0,
            unit: "%",
        },
    );
    let level_of = |run_idx: usize, value: Option<&String>| -> usize {
        value
            .and_then(|v| model.overlay.factor_levels.iter().position(|l| l == v))
            .unwrap_or(run_idx)
    };
    for (idx, run) in model.overlay.runs.iter().enumerate() {
        let orig_idx = model
            .run_inclusions
            .iter()
            .position(|r| r.job_id == run.job_id)
            .unwrap_or(idx);
        let series_tok = &tokens.comparison_series
            [level_of(orig_idx, run.factor_value.as_ref()) % tokens.comparison_series.len()];
        let (color, stroke_w, stroke_op) = match (run.included_by_default, grouped) {
            (false, _) => (pal.neutrals.text_muted.as_str(), 1.1, 0.45),
            // Past a handful of runs colored traces mix to one brown mat.
            (true, true) if crowded => (pal.neutrals.text_muted.as_str(), 0.8, 0.35),
            (true, true) => (series_tok.light.as_str(), 1.0, 0.55),
            (true, false) => (series_tok.light.as_str(), 1.8, 1.0),
        };
        let dash_attr = if grouped && run.included_by_default {
            String::new()
        } else {
            series_dash_attr(run.included_by_default, &series_tok.dash)
        };
        let (d, last_pt) = overlay_path(
            &run.gpu_util_pct,
            &model.overlay.grid_rel_s,
            span_s,
            ov_y,
            ov_h,
        );
        if d.is_empty() {
            continue;
        }
        let _ = writeln!(
            svg,
            r#"  <path d="{d}" fill="none" stroke="{color}" stroke-width="{stroke_w:.1}" stroke-opacity="{stroke_op:.2}" stroke-linejoin="round" stroke-linecap="round"{dash_attr}/>"#,
        );
        if !grouped && let Some((ex, ey)) = last_pt {
            if run.included_by_default {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{ex:.1}" cy="{ey:.1}" r="2.6" fill="{color}"/>"#
                );
            } else {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{ex:.1}" cy="{ey:.1}" r="2.6" fill="{bg}" stroke="{color}" stroke-width="1.2"/>"#,
                    bg = pal.neutrals.surface_card,
                );
            }
        }
    }
    // Level means: a light halo under all of them keeps a dashed mean line
    // readable over the thin runs in grayscale (means that coincide still
    // show through each other's dash gaps), and each line is named at its end.
    let mean_paths: Vec<_> = means
        .iter()
        .map(|mean| {
            let (d, last_pt) = overlay_path(
                &mean.gpu_util_pct,
                &model.overlay.grid_rel_s,
                span_s,
                ov_y,
                ov_h,
            );
            (mean, d, last_pt)
        })
        .filter(|(_, d, _)| !d.is_empty())
        .collect();
    for (_, d, _) in &mean_paths {
        let _ = writeln!(
            svg,
            r#"  <path d="{d}" fill="none" stroke="{bg}" stroke-width="5.2" stroke-linejoin="round" stroke-linecap="round"/>"#,
            bg = pal.neutrals.surface_card,
        );
    }
    let mut end_labels: Vec<(f64, f64, String)> = Vec::new();
    for (mean, d, last_pt) in mean_paths {
        let series_tok =
            &tokens.comparison_series[mean.series_index % tokens.comparison_series.len()];
        let _ = writeln!(
            svg,
            r#"  <path d="{d}" fill="none" stroke="{c}" stroke-width="2.4" stroke-linejoin="round" stroke-linecap="round"{dash}/>"#,
            c = series_tok.light,
            dash = series_dash_attr(true, &series_tok.dash),
        );
        if let Some((ex, ey)) = last_pt {
            let _ = writeln!(
                svg,
                r#"  <circle cx="{ex:.1}" cy="{ey:.1}" r="3" fill="{c}"/>"#,
                c = series_tok.light,
            );
            end_labels.push((ex, ey, format_series_label(&mean.factor_level)));
        }
    }
    draw_end_labels(&mut svg, pal, end_labels, ov_y, ov_h);
    draw_rel_time_axis(&mut svg, span_s, ov_axis_y);
    let _ = writeln!(
        svg,
        r#"  <text x="{tx:.1}" y="{ty:.1}" text-anchor="end" class="axis-sub">{lbl}</text>"#,
        tx = SVG_WIDTH - PAD_RIGHT,
        ty = ov_axis_y + 13.0,
        lbl = xml_escape(&format!(
            "time since {}",
            anchor_phrase(&model.overlay.anchor_label)
        )),
    );

    // Three level panels on one row: the same levels, colors and zero-based
    // axes in each, so the three metrics read as one comparison.
    for (idx, metric) in LEVEL_PANEL_METRICS.iter().enumerate() {
        let panel_left = PAD_LEFT + idx as f64 * (panel_w + LEVEL_PANEL_GAP);
        draw_level_panel(
            &mut svg,
            tokens,
            model,
            &groups,
            metric,
            PanelBounds {
                left: panel_left,
                right: panel_left + panel_w,
                top: level_y,
                height: LEVEL_PANEL_H,
            },
        );
    }

    for (idx, line) in caption.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{PAD_LEFT:.1}" y="{ty:.1}" class="meta">{cap}</text>"#,
            ty = caption_y + 13.0 * idx as f64,
            cap = xml_escape(line),
        );
    }
    for (idx, note) in notes.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{PAD_LEFT:.1}" y="{ty:.1}" class="meta">{n}</text>"#,
            ty = caption_y + 13.0 * (caption.len() + idx) as f64,
            n = xml_escape(note),
        );
    }
    svg.push_str("</svg>\n");
    svg
}

/// Gapped overlay path on the shared grid plus its last drawn point.
pub(super) fn overlay_path(
    values: &[Option<f64>],
    grid_rel_s: &[f64],
    span_s: f64,
    y: f64,
    h: f64,
) -> (String, Option<(f64, f64)>) {
    let mut d = String::new();
    let mut pen_down = false;
    let mut last_pt = None;
    for (i, val) in values.iter().enumerate() {
        match (val, grid_rel_s.get(i)) {
            (Some(v), Some(&rel)) => {
                let x = map_x(rel, span_s);
                let py = y + h * (1.0 - (*v / 100.0).clamp(0.0, 1.0));
                let cmd = if pen_down { 'L' } else { 'M' };
                let _ = write!(d, "{cmd}{x:.1},{py:.1} ");
                pen_down = true;
                last_pt = Some((x, py));
            }
            _ => pen_down = false,
        }
    }
    (d, last_pt)
}
