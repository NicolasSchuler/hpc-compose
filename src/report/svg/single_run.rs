//! Single-run deterministic publication SVG figure renderer (`stats --svg`).

use std::fmt::Write as _;

use crate::design_tokens::design_tokens;
use crate::insight::run_telemetry::{AlignedTick, RunHealthTone};
use crate::job::{AllocationEvidence, format_uptime_pct_floor};

use super::super::series::{SingleRunReportModel, run_health_for_model};
use super::super::xml::escape_xml_text as xml_escape;
use super::primitives::{
    GridSpec, LANE_PITCH, LEGEND_ROW_PITCH, MONO_CHAR_W, PANEL_GAP, PLOT_W, PanelBounds, PlotBox,
    SUBTITLE_MAX_CHARS, SvgDocumentSpec, TITLE_CHAR_W, TimeScale, build_gapped_area_path,
    draw_dual_time_axis, draw_open_panel_grid, draw_outage_hatches, draw_partial_hatches,
    draw_series_line, format_energy_opt, merge_observed_spans, nice_ticks, outage_span_tuples,
    plot_left, truncate_label, wrap_words, write_svg_open,
};
use super::single_run_panels::{
    UtilizationShown, build_band_path, collect_above_idle_spans, collect_declared_idle_spans,
    collect_undeclared_idle_spans, draw_service_lanes, draw_single_run_legend, evidence_phrase,
    figure_caption, figure_title, fitted_figure_title, legend_row_count, phase_display_name,
    phase_energy_scope, scoped_phase_label, single_run_legend,
};

/// for a single run: phases and service lanes above GPU %, VRAM, power and
/// CPU panels on one time axis, with a GPU-state track that marks where
/// telemetry was missing or partial.
#[must_use]
pub(crate) fn render_single_run_svg(model: &SingleRunReportModel, cli_command: &str) -> String {
    let tokens = design_tokens();
    let pal = &tokens.palettes.light;
    let span_s = (model.t_end_unix.saturating_sub(model.t0_unix) as f64).max(1.0);
    let show_lanes = model.service_lanes.len() >= 2;
    let scale = TimeScale::from_left(plot_left(model, show_lanes), span_s);
    let left = scale.left;
    let text_max_chars = (scale.width / PLOT_W * SUBTITLE_MAX_CHARS as f64).floor() as usize;

    let summary = model.stats_output.inner.summary.as_ref();
    let unobserved_s = summary.map_or(0.0, |s| s.uncovered_seconds);
    let null = tokens.typography.null_placeholder.as_str();
    let cov_pct = summary
        .and_then(|s| s.coverage_ratio)
        .map(|r| format!("{:.1}%", format_uptime_pct_floor(r * 100.0, unobserved_s)))
        .unwrap_or_else(|| null.to_string());
    let evidence = model.totals_evidence;
    let health = run_health_for_model(model);
    let energy_text = match (summary.and_then(|s| s.gpu_energy_wh), evidence.gpu_energy) {
        (None, _) => null.to_string(),
        (Some(_), AllocationEvidence::PartialNodeScope) => {
            evidence_phrase(AllocationEvidence::PartialNodeScope).to_string()
        }
        (Some(wh), AllocationEvidence::LowerBound) => format!(
            "{}{}",
            tokens.telemetry_glyphs.lower_bound_prefix.unicode,
            format_energy_opt(Some(wh))
        ),
        (Some(wh), AllocationEvidence::Complete) => format_energy_opt(Some(wh)),
    };
    let state_raw = model.stats_output.inner.scheduler.state.as_str();
    let state_known = !state_raw.is_empty() && !state_raw.eq_ignore_ascii_case("unknown");

    let has_secondary_track = model.phase_bands.iter().any(|b| b.track != "main");
    let startup_incomplete = model
        .service_lanes
        .iter()
        .any(|lane| lane.readiness_probe == Some(true) && lane.ready_rel_s.is_none());
    let subtitle_lines = wrap_words(&model.verdict_sentence, text_max_chars, 2);
    let header_h = 13.0 * subtitle_lines.len().saturating_sub(1) as f64;
    let phase_y = 54.0 + header_h;
    let phase_h = if model.phase_bands.is_empty() {
        0.0
    } else if has_secondary_track {
        32.0
    } else {
        22.0
    };
    let lanes_y = phase_y + if phase_h > 0.0 { phase_h + 12.0 } else { 4.0 };
    let lanes_h = LANE_PITCH * model.service_lanes.len() as f64;
    let gpu_y = if show_lanes {
        lanes_y + lanes_h + 22.0
    } else if phase_h > 0.0 {
        phase_y + phase_h + 16.0
    } else {
        64.0 + header_h
    };
    let gpu_h = 100.0;
    let has_vram = model.ticks.iter().any(|t| t.vram_used_mib.is_some());
    let vram_y = gpu_y + gpu_h + PANEL_GAP;
    let vram_h = 58.0;
    let pwr_y = if has_vram {
        vram_y + vram_h + PANEL_GAP
    } else {
        vram_y
    };
    let pwr_h = 76.0;
    let cpu_y = pwr_y + pwr_h + PANEL_GAP;
    let cpu_h = 58.0;
    let track_y = cpu_y + cpu_h + 16.0;
    let track_h = 8.0;
    let axis_y = track_y + track_h + 16.0;
    let legend_y = axis_y + 34.0;
    let has_gpu_samples = model.ticks.iter().any(|t| {
        t.gpu_util_mean_pct.is_some() || t.gpu_power_total_w.is_some() || t.vram_used_mib.is_some()
    });
    let has_gpu_coverage = model
        .coverage_windows
        .iter()
        .any(|w| w.collector == "gpu" && w.observed_fraction > 0.0);
    let cpu_only = !has_gpu_samples && !has_gpu_coverage;
    // Min..max spread across GPUs behind the mean line; a single GPU (or GPUs
    // in lockstep) has no spread, so it keeps the gradient area instead.
    let has_spread = model.ticks.iter().any(|t| {
        matches!((t.gpu_util_min_pct, t.gpu_util_max_pct), (Some(lo), Some(hi)) if hi - lo > 0.5)
    });
    let legend = single_run_legend(
        pal,
        has_spread,
        !model.partial_telemetry.is_empty() || !model.cpu_telemetry_gaps.partial.is_empty(),
        cpu_only,
        UtilizationShown::of(model),
    );
    let legend_rows = legend_row_count(&legend, scale.width);
    let caption_y = legend_y + 22.0 + LEGEND_ROW_PITCH * (legend_rows - 1) as f64;
    let caption_lines = figure_caption(model, text_max_chars);
    let svg_height = caption_y + 13.0 * caption_lines.len() as f64;

    let title = format!("hpc-compose run {} telemetry & phase figure", model.job_id);
    let desc = format!(
        "{}: telemetry uptime {cov_pct}, GPU energy {energy_text}",
        figure_title(model)
    );
    let job_ids = [model.job_id.as_str()];
    let mut svg = String::with_capacity(24_576);
    write_svg_open(
        &mut svg,
        tokens,
        &SvgDocumentSpec::full_width(
            svg_height,
            &title,
            &desc,
            &job_ids,
            &model.dataset_sha256,
            cli_command,
        ),
    );
    // Hatch patterns and area gradients belong to the single-run figure alone;
    // leaving them out of the comparison figures avoids duplicate `<defs>` IDs
    // when a comparison page embeds both figures.
    let vram_color = tokens
        .comparison_series
        .first()
        .map_or(pal.neutrals.text_primary.as_str(), |s| s.light.as_str());
    let pitch = tokens.hatch.pitch_pt;
    let partial_pitch = pitch * 1.75;
    let _ = writeln!(
        svg,
        r#"  <defs>
    <pattern id="hpc-hatch-unobserved" width="{pitch:.1}" height="{pitch:.1}" patternTransform="rotate({ang})" patternUnits="userSpaceOnUse">
      <rect width="{pitch:.1}" height="{pitch:.1}" fill="{hbg}"/>
      <line x1="{half:.1}" y1="0" x2="{half:.1}" y2="{pitch:.1}" stroke="{hfg}" stroke-width="{hsw:.1}"/>
    </pattern>
    <linearGradient id="hpc-grad-gpu" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="{gpu}" stop-opacity="0.20"/>
      <stop offset="100%" stop-color="{gpu}" stop-opacity="0.01"/>
    </linearGradient>
    <linearGradient id="hpc-grad-pwr" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="{pwr}" stop-opacity="0.18"/>
      <stop offset="100%" stop-color="{pwr}" stop-opacity="0.01"/>
    </linearGradient>
    <pattern id="hpc-hatch-partial" width="{partial_pitch:.1}" height="{partial_pitch:.1}" patternTransform="rotate({ang})" patternUnits="userSpaceOnUse">
      <rect width="{partial_pitch:.1}" height="{partial_pitch:.1}" fill="{card}"/>
      <line x1="{partial_half:.1}" y1="0" x2="{partial_half:.1}" y2="{partial_pitch:.1}" stroke="{hfg}" stroke-width="{partial_hsw:.1}"/>
    </pattern>
    <linearGradient id="hpc-grad-vram" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="{vram_color}" stop-opacity="0.16"/>
      <stop offset="100%" stop-color="{vram_color}" stop-opacity="0.01"/>
    </linearGradient>
  </defs>"#,
        half = pitch * 0.5,
        partial_half = partial_pitch * 0.5,
        ang = tokens.hatch.angle_deg,
        hbg = pal.telemetry.not_observed_bg,
        hfg = pal.telemetry.not_observed_hatch,
        hsw = tokens.hatch.stroke_width_pt,
        partial_hsw = tokens.hatch.stroke_width_pt * 2.0,
        gpu = pal.telemetry.useful_compute,
        pwr = pal.telemetry.power_energy,
        card = pal.neutrals.surface_card,
    );

    // Line 1: bold title and the unified RunHealth pill.
    let (p_bg, p_fg) = match health.tone {
        RunHealthTone::Failed => (
            pal.attention.action_required.banner_tint.as_str(),
            pal.attention.action_required.label.as_str(),
        ),
        RunHealthTone::Healthy => (
            pal.attention.healthy.banner_tint.as_str(),
            pal.attention.healthy.label.as_str(),
        ),
        RunHealthTone::Warning => (
            pal.attention.degraded.banner_tint.as_str(),
            pal.attention.degraded.label.as_str(),
        ),
        RunHealthTone::Progressing => (
            pal.freshness.auth_required.banner_tint.as_str(),
            pal.freshness.auth_required.banner_label.as_str(),
        ),
    };
    const PILL_CHAR_W: f64 = 6.6;
    const PILL_PAD_W: f64 = 16.0;
    const PILL_MAX_W: f64 = 260.0;
    let pill_max_chars = ((PILL_MAX_W - PILL_PAD_W) / PILL_CHAR_W).round() as usize;
    let pill_label = truncate_label(
        &format!("{} {}", health.glyph, health.short_reason),
        pill_max_chars,
    );
    let pill_w = if state_known {
        (pill_label.chars().count() as f64 * PILL_CHAR_W + PILL_PAD_W).clamp(52.0, PILL_MAX_W)
    } else {
        0.0
    };
    let title_max_chars = ((scale.width - pill_w - 10.0) / TITLE_CHAR_W).floor() as usize;
    let title_str = fitted_figure_title(model, title_max_chars);
    let _ = writeln!(
        svg,
        r#"  <text x="{left:.1}" y="22" class="title">{title}</text>"#,
        title = xml_escape(&title_str),
    );
    if state_known {
        let pill_x = left + (title_str.chars().count() as f64) * TITLE_CHAR_W + 10.0;
        let _ = writeln!(
            svg,
            r#"  <rect x="{pill_x:.1}" y="9" width="{pill_w:.1}" height="17" rx="8.5" fill="{p_bg}"/>"#,
        );
        let _ = writeln!(
            svg,
            r#"  <text x="{tx:.1}" y="21" text-anchor="middle" class="pill" fill="{p_fg}">{st}</text>"#,
            tx = pill_x + pill_w * 0.5,
            st = xml_escape(&pill_label),
        );
    }

    // Line 2 (and 3): the one-sentence verdict, wrapped at word boundaries.
    for (idx, line) in subtitle_lines.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="meta">{line}</text>"#,
            ty = 40.0 + 13.0 * idx as f64,
            line = xml_escape(line),
        );
    }

    // Continuous neutral phase zebra bands & subtle vertical boundaries across all panels.
    let zebra_top = if phase_h > 0.0 { phase_y } else { gpu_y };
    let zebra_h = (track_y - 4.0) - zebra_top;
    let main_bands: Vec<_> = model
        .phase_bands
        .iter()
        .filter(|b| b.track == "main")
        .collect();
    for (idx, band) in main_bands.iter().enumerate() {
        let x0 = scale.x(band.start_rel_s);
        let x1 = scale.x(band.end_rel_s).max(x0 + 1.0);
        if idx % 2 == 1 {
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{zebra_top:.1}" width="{w:.1}" height="{zebra_h:.1}" fill="{ink}" fill-opacity="0.028"/>"#,
                w = x1 - x0,
                ink = pal.neutrals.text_primary,
            );
        }
        if idx > 0 {
            let _ = writeln!(
                svg,
                r#"  <line x1="{x0:.1}" y1="{zebra_top:.1}" x2="{x0:.1}" y2="{yb:.1}" stroke="{ink}" stroke-opacity="0.12" stroke-width="0.8" stroke-dasharray="2,2"/>"#,
                yb = zebra_top + zebra_h,
                ink = pal.neutrals.text_primary,
            );
        }
    }

    // Panel 1: Neutral Phase Lane (position means phase; colour reserved for status/overrun).
    if phase_h > 0.0 {
        let _ = writeln!(
            svg,
            r#"  <text x="{lx:.1}" y="{ly:.1}" text-anchor="end" class="axis">Phases</text>"#,
            lx = left - 8.0,
            ly = phase_y + 13.0,
        );
        for band in &model.phase_bands {
            let x0 = scale.x(band.start_rel_s);
            let x1 = scale.x(band.end_rel_s).max(x0 + 1.5);
            let w = (x1 - x0).max(1.5);
            if band.track == "main" {
                if band.overrun {
                    let _ = writeln!(
                        svg,
                        r#"  <rect x="{x0:.1}" y="{uy:.1}" width="{w:.1}" height="2.2" rx="1" fill="{c}"/>"#,
                        uy = phase_y + 17.5,
                        c = pal.attention.degraded.fill,
                    );
                }
                if w >= 34.0 {
                    let max_chars = ((w - 8.0) / MONO_CHAR_W).max(1.0) as usize;
                    let lbl_color = if band.overrun {
                        pal.attention.degraded.label.as_str()
                    } else {
                        pal.neutrals.text_primary.as_str()
                    };
                    let _ = writeln!(
                        svg,
                        r#"  <text x="{tx:.1}" y="{ty:.1}" class="phase-lbl" fill="{lbl_color}">{lbl}</text>"#,
                        tx = x0 + 4.0,
                        ty = phase_y + 13.0,
                        lbl = xml_escape(&scoped_phase_label(
                            band,
                            phase_display_name(&band.name, startup_incomplete),
                            phase_energy_scope(model, band),
                            max_chars
                        )),
                    );
                }
            } else {
                let sy = phase_y + 22.0;
                let _ = writeln!(
                    svg,
                    r#"  <rect x="{x0:.1}" y="{sy:.1}" width="{w:.1}" height="6" rx="2" fill="{c}" fill-opacity="0.28" stroke="{c}" stroke-width="0.6"/>"#,
                    c = pal.freshness.auth_required.glyph_fill,
                );
            }
        }
    }

    if show_lanes {
        draw_service_lanes(&mut svg, pal, model, scale, lanes_y);
    }

    let outage_spans = outage_span_tuples(&model.coverage_windows);
    let partial_spans: Vec<(f64, f64)> = model
        .partial_telemetry
        .iter()
        .map(|span| (span.start_rel_s, span.end_rel_s))
        .collect();

    // Panel 2: GPU Compute Utilization (%) — open horizontal grid, gapped gradient fill.
    let gpu_plot = PlotBox {
        scale,
        y: gpu_y,
        h: gpu_h,
        y_max: 100.0,
    };
    draw_open_panel_grid(
        &mut svg,
        pal,
        PanelBounds::open(left, gpu_y, gpu_h),
        &GridSpec {
            title: "GPU %",
            ticks: &[0.0, 50.0, 100.0],
            y_max: 100.0,
            unit: "%",
        },
    );
    // Subtle undeclared idle wash + crisp top callout bar (no heavy 4-sided box).
    let idle_spans = collect_undeclared_idle_spans(model);
    for &(s0, s1) in &idle_spans {
        let x0 = scale.x(s0);
        let x1 = scale.x(s1);
        if x1 > x0 {
            let rw = x1 - x0;
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{gpu_y:.1}" width="{rw:.1}" height="{gpu_h:.1}" fill="{fill}" fill-opacity="0.13"/>"#,
                fill = pal.telemetry.undeclared_idle,
            );
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{gpu_y:.1}" width="{rw:.1}" height="2.2" fill="{fill}"/>"#,
                fill = pal.telemetry.undeclared_idle,
            );
        }
    }
    draw_outage_hatches(&mut svg, pal, &outage_spans, scale, gpu_y, gpu_h, true);
    draw_partial_hatches(&mut svg, pal, &partial_spans, scale, gpu_y, gpu_h);
    if has_spread {
        let band = build_band_path(&model.ticks, scale, gpu_y, gpu_h, 100.0);
        if !band.is_empty() {
            let _ = writeln!(
                svg,
                r#"  <path d="{band}" fill="{c}" fill-opacity="0.16" stroke="none"/>"#,
                c = pal.telemetry.useful_compute,
            );
        }
    } else {
        let gpu_area = build_gapped_area_path(&model.ticks, |t| t.gpu_util_mean_pct, gpu_plot);
        if !gpu_area.is_empty() {
            let _ = writeln!(
                svg,
                r#"  <path d="{gpu_area}" fill="url(#hpc-grad-gpu)" stroke="none"/>"#,
            );
        }
    }
    draw_series_line(
        &mut svg,
        &model.ticks,
        |t| t.gpu_util_mean_pct,
        gpu_plot,
        &pal.telemetry.useful_compute,
        "1.8",
    );

    // Panel 3: GPU memory in use across the fleet (GiB) against its capacity.
    if has_vram {
        let vram_gib = |t: &AlignedTick| t.vram_used_mib.map(|mib| mib / 1024.0);
        let capacity_gib = model.percentiles.vram_total_gib.filter(|gib| *gib > 0.0);
        let max_used = model
            .ticks
            .iter()
            .filter_map(vram_gib)
            .fold(1.0_f64, f64::max);
        let (vram_ceil, vram_ticks) = nice_ticks(max_used.max(capacity_gib.unwrap_or(0.0)), 3);
        let vram_plot = PlotBox {
            scale,
            y: vram_y,
            h: vram_h,
            y_max: vram_ceil,
        };
        draw_open_panel_grid(
            &mut svg,
            pal,
            PanelBounds::open(left, vram_y, vram_h),
            &GridSpec {
                title: "VRAM GiB",
                ticks: &vram_ticks,
                y_max: vram_ceil,
                unit: "G",
            },
        );
        draw_outage_hatches(&mut svg, pal, &outage_spans, scale, vram_y, vram_h, false);
        draw_partial_hatches(&mut svg, pal, &partial_spans, scale, vram_y, vram_h);
        let vram_area = build_gapped_area_path(&model.ticks, vram_gib, vram_plot);
        if !vram_area.is_empty() {
            let _ = writeln!(
                svg,
                r#"  <path d="{vram_area}" fill="url(#hpc-grad-vram)" stroke="none"/>"#,
            );
        }
        if let Some(capacity) = capacity_gib {
            let cy = vram_plot.map_y(capacity);
            let _ = writeln!(
                svg,
                r#"  <line x1="{left:.1}" y1="{cy:.1}" x2="{x2:.1}" y2="{cy:.1}" stroke="{c}" stroke-width="0.8" stroke-dasharray="4,3"/>"#,
                x2 = scale.right(),
                c = pal.neutrals.text_secondary,
            );
            // Named on the title row: inside the panel the label would sit
            // on the top grid line or on the series.
            let _ = writeln!(
                svg,
                r#"  <text x="{tx:.1}" y="{ty:.1}" text-anchor="end" class="axis-sub">dashed: capacity {capacity:.0} GiB</text>"#,
                tx = scale.right(),
                ty = vram_y - 6.0,
            );
        }
        draw_series_line(
            &mut svg,
            &model.ticks,
            vram_gib,
            vram_plot,
            vram_color,
            "1.8",
        );
    }

    // Panel 4: Separate GPU Power (W) panel (NEVER dual y-axis; preserves "Power W" title).
    let max_power = model
        .ticks
        .iter()
        .filter_map(|t| t.gpu_power_total_w)
        .fold(10.0_f64, f64::max);
    let (pwr_ceil, pwr_ticks) = nice_ticks(max_power * 1.12, 3);
    let pwr_plot = PlotBox {
        scale,
        y: pwr_y,
        h: pwr_h,
        y_max: pwr_ceil,
    };
    draw_open_panel_grid(
        &mut svg,
        pal,
        PanelBounds::open(left, pwr_y, pwr_h),
        &GridSpec {
            title: "Power W",
            ticks: &pwr_ticks,
            y_max: pwr_ceil,
            unit: "W",
        },
    );
    draw_outage_hatches(&mut svg, pal, &outage_spans, scale, pwr_y, pwr_h, false);
    draw_partial_hatches(&mut svg, pal, &partial_spans, scale, pwr_y, pwr_h);
    let pwr_area = build_gapped_area_path(&model.ticks, |t| t.gpu_power_total_w, pwr_plot);
    if !pwr_area.is_empty() {
        let _ = writeln!(
            svg,
            r#"  <path d="{pwr_area}" fill="url(#hpc-grad-pwr)" stroke="none"/>"#,
        );
    }
    draw_series_line(
        &mut svg,
        &model.ticks,
        |t| t.gpu_power_total_w,
        pwr_plot,
        &pal.telemetry.power_energy,
        "1.8",
    );

    // Panel 5: CPU Utilization (%) — solid neutral stroke (dashes reserved for boundaries).
    let cpu_plot = PlotBox {
        scale,
        y: cpu_y,
        h: cpu_h,
        y_max: 100.0,
    };
    draw_open_panel_grid(
        &mut svg,
        pal,
        PanelBounds::open(left, cpu_y, cpu_h),
        &GridSpec {
            title: "CPU %",
            ticks: &[0.0, 50.0, 100.0],
            y_max: 100.0,
            unit: "%",
        },
    );
    // The CPU panel is hatched by the CPU collector's own gaps, never by a
    // gap of the GPU collector alone. A CPU gap the GPU panel already labels
    // (one column of hatches through the figure) carries no second label.
    let overlaps = |span: &(f64, f64), others: &[(f64, f64)]| {
        others
            .iter()
            .any(|other| other.0 < span.1 && other.1 > span.0)
    };
    let cpu_outage_spans: Vec<(f64, f64)> = model
        .cpu_telemetry_gaps
        .outages
        .iter()
        .map(|span| (span.start_rel_s, span.end_rel_s))
        .collect();
    let cpu_shared_outages: Vec<(f64, f64)> = cpu_outage_spans
        .iter()
        .copied()
        .filter(|span| overlaps(span, &outage_spans))
        .collect();
    let cpu_own_outages: Vec<(f64, f64)> = cpu_outage_spans
        .iter()
        .copied()
        .filter(|span| !overlaps(span, &outage_spans))
        .collect();
    let cpu_partial_spans: Vec<(f64, f64)> = model
        .cpu_telemetry_gaps
        .partial
        .iter()
        .map(|span| (span.start_rel_s, span.end_rel_s))
        .collect();
    draw_outage_hatches(
        &mut svg,
        pal,
        &cpu_shared_outages,
        scale,
        cpu_y,
        cpu_h,
        false,
    );
    draw_outage_hatches(&mut svg, pal, &cpu_own_outages, scale, cpu_y, cpu_h, true);
    draw_partial_hatches(&mut svg, pal, &cpu_partial_spans, scale, cpu_y, cpu_h);
    draw_series_line(
        &mut svg,
        &model.ticks,
        |t| t.cpu_util_mean_pct,
        cpu_plot,
        &pal.neutrals.text_secondary,
        "1.35",
    );

    // Panel 6: 8px GPU-state track. Observed stretches are useful compute
    // unless a declared-idle phase or an undeclared idle span covers them;
    // partially observed and unobserved stretches are stamped last, so
    // neither ever reads as idle or as useful.
    let _ = writeln!(
        svg,
        r#"  <text x="{lx:.1}" y="{ly:.1}" text-anchor="end" class="axis">State</text>"#,
        lx = left - 8.0,
        ly = track_y + 7.5,
    );
    // Never paint an empty coverage track green: start with the unobserved
    // hatch and fill only explicitly observed stretches.
    let track_base = "url(#hpc-hatch-unobserved)";
    let track_seg = |svg: &mut String, s0: f64, s1: f64, fill: &str| {
        let x0 = scale.x(s0);
        let x1 = scale.x(s1);
        if x1 > x0 {
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{track_y:.1}" width="{rw:.1}" height="{track_h:.1}" fill="{fill}"/>"#,
                rw = x1 - x0,
            );
        }
    };
    let _ = writeln!(
        svg,
        r#"  <rect x="{left:.1}" y="{track_y:.1}" width="{w:.1}" height="{track_h:.1}" rx="3" fill="{track_base}"/>"#,
        w = scale.width,
    );
    // Observed stretches start neutral; only measured utilization above the
    // idle threshold turns them to the "above idle" colour.
    let observed_fill = if cpu_only {
        pal.neutrals.text_secondary.as_str()
    } else {
        pal.neutrals.border_control.as_str()
    };
    for (s0, s1) in merge_observed_spans(&model.coverage_windows) {
        track_seg(&mut svg, s0, s1, observed_fill);
    }
    if !cpu_only {
        for (s0, s1) in collect_above_idle_spans(model) {
            track_seg(&mut svg, s0, s1, &pal.telemetry.useful_compute);
        }
        // Intersect expected-idle phases with actually measured idle GPU spans
        // so active GPU compute inside a declared-idle phase is not masked.
        for (s0, s1) in collect_declared_idle_spans(model) {
            track_seg(&mut svg, s0, s1, &pal.telemetry.declared_idle);
        }
        for &(s0, s1) in &idle_spans {
            track_seg(&mut svg, s0, s1, &pal.telemetry.undeclared_idle);
        }
    }
    for &(s0, s1) in &partial_spans {
        track_seg(&mut svg, s0, s1, "url(#hpc-hatch-partial)");
    }
    for &(s0, s1) in &outage_spans {
        track_seg(&mut svg, s0, s1, "url(#hpc-hatch-unobserved)");
    }

    // Under an analysis window the axis keeps the run's own clock.
    let (clock_offset_s, clock_span_s) = match model.run_span_unix {
        Some((run_start, run_end)) => (
            model.t0_unix.saturating_sub(run_start) as f64,
            run_end.saturating_sub(run_start) as f64,
        ),
        None => (0.0, scale.span_s),
    };
    draw_dual_time_axis(
        &mut svg,
        scale,
        axis_y,
        model.t0_unix,
        clock_offset_s,
        clock_span_s,
    );
    draw_single_run_legend(&mut svg, pal, &legend, scale, legend_y);
    for (idx, line) in caption_lines.iter().enumerate() {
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
