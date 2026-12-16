//! Compact thermal-printer "GPU Run Receipt" rendered in plain terminal text
//! (`stats --receipt`) and as a deterministic Swiss-grid offline SVG card
//! (`stats --receipt-svg <FILE>`).
//!
//! All measurements come from [`SingleRunReportModel`] and respect
//! [`TotalsEvidence`]: integrated energy and idle GPU time carry a `≥` lower-bound
//! prefix whenever coverage has gaps, and carbon estimates (`--co2-g-per-kwh`)
//! are strictly opt-in with the caller's grid intensity printed alongside.

use std::fmt::Write as _;

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::design_tokens::design_tokens;
use crate::insight::patterns::PatternSeverity;
use crate::job::{AllocationEvidence, format_uptime_pct_floor};

use super::series::{SingleRunReportModel, format_duration_short, format_energy_wh};

const TEXT_INNER_WIDTH: usize = 50;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum ReceiptVerdict {
    Completed,
    Failed,
    Running,
    Partial,
}

#[derive(Debug, Clone)]
struct ReceiptRow {
    label: String,
    value: String,
}

#[derive(Debug, Clone)]
struct ReceiptServiceLine {
    glyph: &'static str,
    name: String,
    detail: String,
    failed: bool,
}

#[derive(Debug, Clone)]
struct ReceiptAppMetricLine {
    name: String,
    value: String,
}

#[derive(Debug, Clone)]
struct ReceiptView {
    title: String,
    job_id: String,
    run_time_label: String,
    hardware_line: String,
    verdict: ReceiptVerdict,
    status_label: String,
    rows: Vec<ReceiptRow>,
    gpu_util_mean_pct: Option<f64>,
    gpu_util_p95_pct: Option<f64>,
    services: Vec<ReceiptServiceLine>,
    app_metrics: Vec<ReceiptAppMetricLine>,
    findings_headline: String,
    findings_has_warn: bool,
    dataset_short: String,
    bundle_short: Option<String>,
    tool_version: String,
}

fn build_receipt_view(model: &SingleRunReportModel, co2_g_per_kwh: Option<f64>) -> ReceiptView {
    let snapshot = &model.stats_output.inner;
    let summary = snapshot.summary.as_ref();
    let state_raw = snapshot.scheduler.state.trim();
    let status_upper = if state_raw.is_empty() {
        "UNKNOWN".to_string()
    } else {
        state_raw.to_ascii_uppercase()
    };
    let has_critical_or_warn = model.diagnostics.iter().any(|d| {
        matches!(
            d.severity,
            PatternSeverity::Warn | PatternSeverity::Critical
        )
    });
    let verdict = if snapshot.scheduler.failed {
        ReceiptVerdict::Failed
    } else if !snapshot.scheduler.terminal {
        ReceiptVerdict::Running
    } else if !model.supports_allocation_conclusions
        || model
            .sampling
            .telemetry_uptime_pct
            .is_some_and(|pct| pct < 95.0)
    {
        ReceiptVerdict::Partial
    } else {
        ReceiptVerdict::Completed
    };

    // Hardware line: nodes + GPU count & model from host_facts.
    let node_count = snapshot
        .host_facts
        .as_ref()
        .and_then(|h| h.node_count)
        .filter(|&n| n > 0)
        .map(|n| n as usize)
        .unwrap_or_else(|| model.expected_nodes.max(1));
    let gpu_facts = snapshot
        .host_facts
        .as_ref()
        .map(|h| h.gpus.as_slice())
        .unwrap_or(&[]);
    let hardware_line = if !gpu_facts.is_empty() {
        let model_name = gpu_facts
            .first()
            .and_then(|g| g.name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("GPU");
        let per_node = gpu_facts.len();
        let total_gpus = per_node.saturating_mul(node_count);
        format!(
            "{node_count} {} · {total_gpus}x {model_name}",
            if node_count == 1 { "node" } else { "nodes" }
        )
    } else if !model.device_heatmap.is_empty() {
        let gpus = model.device_heatmap.len();
        format!(
            "{node_count} {} · {gpus} GPU{}",
            if node_count == 1 { "node" } else { "nodes" },
            if gpus == 1 { "" } else { "s" }
        )
    } else {
        format!(
            "{node_count} {} · CPU",
            if node_count == 1 { "node" } else { "nodes" }
        )
    };

    let mut rows = Vec::new();
    let wall_str = model
        .wall_seconds
        .map(format_duration_short)
        .unwrap_or_else(|| "—".to_string());
    rows.push(ReceiptRow {
        label: "WALL TIME".to_string(),
        value: wall_str,
    });

    let cov_str = match model.sampling.telemetry_uptime_pct {
        Some(pct) => {
            let unobs = summary.map_or(0.0, |s| s.uncovered_seconds);
            let floored = format_uptime_pct_floor(pct, unobs);
            format!("{floored:.1}% ({}s)", model.sampling.nominal_dt_s)
        }
        None => "—".to_string(),
    };
    rows.push(ReceiptRow {
        label: "COVERAGE".to_string(),
        value: cov_str,
    });

    let gpu_mean = summary
        .and_then(|s| s.gpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite());
    let gpu_p95 = model
        .percentiles
        .gpu_p95
        .or_else(|| {
            summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.p95)
        })
        .filter(|v| v.is_finite());
    if gpu_mean.is_some() || gpu_p95.is_some() {
        let mean_s = gpu_mean.map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        let p95_s = gpu_p95.map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        rows.push(ReceiptRow {
            label: "GPU UTIL".to_string(),
            value: format!("{mean_s} mean · {p95_s} p95"),
        });
    } else if let Some(cpu_mean) = summary
        .and_then(|s| s.cpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite())
    {
        let p95_s = model
            .percentiles
            .cpu_p95
            .filter(|v| v.is_finite())
            .map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        rows.push(ReceiptRow {
            label: "CPU UTIL".to_string(),
            value: format!("{cpu_mean:.1}% mean · {p95_s} p95"),
        });
    }

    if let Some(used_gib) = model
        .percentiles
        .vram_used_peak_gib
        .filter(|v| v.is_finite())
    {
        let vram_str = match model.percentiles.vram_total_gib.filter(|v| v.is_finite()) {
            Some(total_gib) if total_gib > 0.0 => {
                format!("{used_gib:.1} / {total_gib:.1} GiB")
            }
            _ => format!("{used_gib:.1} GiB"),
        };
        rows.push(ReceiptRow {
            label: "PEAK VRAM".to_string(),
            value: vram_str,
        });
    }

    if let Some(power_peak) = model.percentiles.power_peak.filter(|v| v.is_finite()) {
        let power_str = match model.percentiles.power_limit_w.filter(|v| v.is_finite()) {
            Some(limit) if limit > 0.0 => format!("{power_peak:.0} / {limit:.0} W"),
            _ => format!("{power_peak:.0} W"),
        };
        rows.push(ReceiptRow {
            label: "PEAK POWER".to_string(),
            value: power_str,
        });
    }

    let energy_wh = summary
        .and_then(|s| s.gpu_energy_wh)
        .filter(|v| v.is_finite());
    if let Some(wh) = energy_wh {
        let energy_str = match model.totals_evidence.gpu_energy {
            AllocationEvidence::Complete => format_energy_wh(wh),
            AllocationEvidence::LowerBound => format!("≥ {}", format_energy_wh(wh)),
            AllocationEvidence::PartialNodeScope => "— (partial scope)".to_string(),
        };
        rows.push(ReceiptRow {
            label: "GPU ENERGY".to_string(),
            value: energy_str,
        });
    }

    if let Some(idle_s) = summary
        .and_then(|s| s.idle_gpu_seconds)
        .filter(|v| v.is_finite())
    {
        let idle_str = match model.totals_evidence.idle_gpu {
            AllocationEvidence::Complete => format_duration_short(idle_s),
            AllocationEvidence::LowerBound => format!("≥ {}", format_duration_short(idle_s)),
            AllocationEvidence::PartialNodeScope => "— (partial scope)".to_string(),
        };
        rows.push(ReceiptRow {
            label: "IDLE GPU".to_string(),
            value: idle_str,
        });
    }

    if let Some(intensity) = co2_g_per_kwh.filter(|v| v.is_finite() && *v >= 0.0) {
        let co2_str = match (energy_wh, model.totals_evidence.gpu_energy) {
            (Some(wh), AllocationEvidence::Complete) => {
                let grams = (wh / 1000.0) * intensity;
                format!("{} (@ {intensity:.0} g/kWh)", format_co2_grams(grams))
            }
            (Some(wh), AllocationEvidence::LowerBound) => {
                let grams = (wh / 1000.0) * intensity;
                format!("≥ {} (@ {intensity:.0} g/kWh)", format_co2_grams(grams))
            }
            _ => "— (energy unavailable)".to_string(),
        };
        rows.push(ReceiptRow {
            label: "EST. CO2".to_string(),
            value: co2_str,
        });
    }

    let services = model
        .service_lanes
        .iter()
        .take(8)
        .map(|lane| {
            let failed = lane.status.eq_ignore_ascii_case("failed")
                || lane.exit_code.is_some_and(|code| code != 0);
            let glyph = if failed {
                "✗"
            } else if lane.status.eq_ignore_ascii_case("completed")
                || lane.status.eq_ignore_ascii_case("exited")
                || lane.exit_code == Some(0)
            {
                "✓"
            } else {
                "●"
            };
            let dur = (lane.end_rel_s - lane.start_rel_s).max(0.0);
            let detail = if let Some(code) = lane.exit_code.filter(|&c| c != 0) {
                format!("exit {code} · {}", format_duration_short(dur))
            } else if lane.restart_count > 0 {
                format!("{} · {}r", format_duration_short(dur), lane.restart_count)
            } else {
                format_duration_short(dur)
            };
            ReceiptServiceLine {
                glyph,
                name: lane.service.clone(),
                detail,
                failed,
            }
        })
        .collect();

    let app_metrics = model
        .app_metrics
        .iter()
        .take(5)
        .map(|series| {
            let unit_suffix = series
                .unit
                .as_deref()
                .map(str::trim)
                .filter(|u| !u.is_empty())
                .map(|u| format!(" {u}"))
                .unwrap_or_default();
            let val_s = if series.count <= 1 {
                format!("{}{unit_suffix}", format_compact_float(series.last))
            } else {
                format!(
                    "{}{unit_suffix} [{}–{}]",
                    format_compact_float(series.last),
                    format_compact_float(series.min),
                    format_compact_float(series.max),
                )
            };
            ReceiptAppMetricLine {
                name: series.name.clone(),
                value: val_s,
            }
        })
        .collect();

    let findings_headline = if model.diagnostics.is_empty() {
        "✓ No telemetry anomalies detected".to_string()
    } else {
        let top = &model.diagnostics[0];
        let glyph = match top.severity {
            PatternSeverity::Critical => "✗",
            PatternSeverity::Warn => "▲",
            PatternSeverity::Info => "·",
        };
        if model.diagnostics.len() == 1 {
            format!("{glyph} {}", top.title)
        } else {
            format!(
                "{glyph} {} (+{} more)",
                top.title,
                model.diagnostics.len() - 1
            )
        }
    };

    let dataset_short = short_hex(&model.dataset_sha256, 16);
    let bundle_short = model
        .bundle_sha256sums_digest
        .as_deref()
        .map(|d| short_hex(d, 16));

    ReceiptView {
        title: model.display_name.clone(),
        job_id: model.job_id.clone(),
        run_time_label: model.run_time_label.clone(),
        hardware_line,
        verdict,
        status_label: status_upper,
        rows,
        gpu_util_mean_pct: gpu_mean,
        gpu_util_p95_pct: gpu_p95,
        services,
        app_metrics,
        findings_headline,
        findings_has_warn: has_critical_or_warn,
        dataset_short,
        bundle_short,
        tool_version: model.tool_version.clone(),
    }
}

fn short_hex(hex: &str, max_chars: usize) -> String {
    hex.chars().take(max_chars).collect()
}

fn format_co2_grams(grams: f64) -> String {
    if grams >= 1000.0 {
        format!("{:.2} kg CO2", grams / 1000.0)
    } else if grams >= 10.0 {
        format!("{grams:.0} g CO2")
    } else {
        format!("{grams:.1} g CO2")
    }
}

fn format_compact_float(value: f64) -> String {
    let abs = value.abs();
    if abs >= 100.0 {
        format!("{value:.1}")
    } else if abs >= 10.0 || abs == 0.0 {
        format!("{value:.2}")
    } else {
        format!("{value:.3}")
    }
}

fn sanitize_inline(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\t' | '\n' | '\r' => out.push(' '),
            c if c.is_control() => {}
            _ => out.push(ch),
        }
    }
    out
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let clean = sanitize_inline(text);
    let count = clean.chars().count();
    if count <= max_chars {
        return clean;
    }
    if max_chars <= 1 {
        return "…".to_string();
    }
    let mut out: String = clean.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

fn truncate_display_width(text: &str, max_width: usize) -> String {
    let clean = sanitize_inline(text);
    if UnicodeWidthStr::width(clean.as_str()) <= max_width {
        return clean;
    }
    if max_width == 0 {
        return String::new();
    }
    if max_width == 1 {
        return "…".to_string();
    }
    let budget = max_width - 1;
    let mut out = String::new();
    let mut used = 0usize;
    for ch in clean.chars() {
        let w = UnicodeWidthChar::width(ch).unwrap_or(0);
        if used + w > budget {
            break;
        }
        out.push(ch);
        used += w;
    }
    out.push('…');
    out
}

fn box_line(inner: &str) -> String {
    let trimmed = truncate_display_width(inner, TEXT_INNER_WIDTH);
    let width = UnicodeWidthStr::width(trimmed.as_str());
    let pad = TEXT_INNER_WIDTH.saturating_sub(width);
    format!("│ {trimmed}{} │\n", " ".repeat(pad))
}

fn box_kv_line(left: &str, right: &str) -> String {
    let clean_left = sanitize_inline(left);
    let clean_right = sanitize_inline(right);
    let l_w = UnicodeWidthStr::width(clean_left.as_str());
    let r_w = UnicodeWidthStr::width(clean_right.as_str());
    if l_w + r_w + 2 <= TEXT_INNER_WIDTH {
        let gap = TEXT_INNER_WIDTH - l_w - r_w;
        return format!("│ {clean_left}{}{clean_right} │\n", " ".repeat(gap));
    }
    // Preserve right-hand identifiers and values (e.g. `job #<id>`, badges,
    // numeric measurements) by truncating `left` first; only truncate `right`
    // if it alone leaves fewer than 4 display columns for `left` + 2-space gap.
    let max_right = TEXT_INNER_WIDTH.saturating_sub(6);
    let r_fit = if r_w > max_right {
        truncate_display_width(&clean_right, max_right)
    } else {
        clean_right
    };
    let r_fit_w = UnicodeWidthStr::width(r_fit.as_str());
    let avail_l = TEXT_INNER_WIDTH.saturating_sub(r_fit_w + 2);
    let l_fit = truncate_display_width(&clean_left, avail_l);
    let l_fit_w = UnicodeWidthStr::width(l_fit.as_str());
    let gap = TEXT_INNER_WIDTH.saturating_sub(l_fit_w + r_fit_w);
    format!("│ {l_fit}{}{r_fit} │\n", " ".repeat(gap))
}

/// Renders a compact, shareable terminal GPU Run Receipt (`stats --receipt`).
#[must_use]
pub(crate) fn render_receipt_text(
    model: &SingleRunReportModel,
    co2_g_per_kwh: Option<f64>,
) -> String {
    let view = build_receipt_view(model, co2_g_per_kwh);
    let border = "─".repeat(TEXT_INNER_WIDTH + 2);
    let dashed = "╌".repeat(TEXT_INNER_WIDTH + 2);
    let mut out = String::with_capacity(1024);

    let _ = writeln!(out, "┌{border}┐");
    let badge = match view.verdict {
        ReceiptVerdict::Completed => format!("✓ {}", view.status_label),
        ReceiptVerdict::Failed => format!("✗ {}", view.status_label),
        ReceiptVerdict::Running => format!("◐ {}", view.status_label),
        ReceiptVerdict::Partial => format!("▲ {}", view.status_label),
    };
    out.push_str(&box_kv_line("HPC-COMPOSE · RUN RECEIPT", &badge));
    let _ = writeln!(out, "├{dashed}┤");
    out.push_str(&box_kv_line(&view.title, &format!("job #{}", view.job_id)));
    out.push_str(&box_line(&view.run_time_label));
    out.push_str(&box_line(&view.hardware_line));
    let _ = writeln!(out, "├{dashed}┤");

    for row in &view.rows {
        out.push_str(&box_kv_line(&row.label, &row.value));
    }

    if !view.services.is_empty() {
        let _ = writeln!(out, "├{dashed}┤");
        out.push_str(&box_line("SERVICES"));
        for svc in &view.services {
            let left = format!("{} {}", svc.glyph, svc.name);
            out.push_str(&box_kv_line(&left, &svc.detail));
        }
    }

    if !view.app_metrics.is_empty() {
        let _ = writeln!(out, "├{dashed}┤");
        out.push_str(&box_line("APP METRICS (app-reported)"));
        for metric in &view.app_metrics {
            out.push_str(&box_kv_line(&metric.name, &metric.value));
        }
    }

    let _ = writeln!(out, "├{dashed}┤");
    out.push_str(&box_line(&view.findings_headline));
    let _ = writeln!(out, "├{dashed}┤");
    out.push_str(&box_kv_line("DATASET SHA-256", &view.dataset_short));
    if let Some(bundle) = &view.bundle_short {
        out.push_str(&box_kv_line("BUNDLE SHA-256", bundle));
    }
    out.push_str(&box_kv_line(
        "REPRODUCIBLE OFFLINE",
        &format!("v{}", view.tool_version),
    ));
    let _ = writeln!(out, "└{border}┘");
    out
}

fn escape_xml(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            '\t' | '\n' | '\r' => out.push(' '),
            c if c.is_control() || matches!(c, '\u{FFFE}' | '\u{FFFF}') => {}
            _ => out.push(ch),
        }
    }
    out
}

/// Generates a crisp serrated thermal-paper receipt outline path.
fn receipt_paper_path(x: f64, y: f64, w: f64, h: f64) -> String {
    let tooth_w = 10.0;
    let tooth_h = 5.0;
    let teeth = (w / tooth_w).round().max(4.0) as usize;
    let step = w / teeth as f64;
    let mut d = String::with_capacity(teeth * 28);
    let _ = write!(d, "M {x:.1} {:.1}", y + tooth_h);
    for i in 0..teeth {
        let mid_x = x + (i as f64 + 0.5) * step;
        let end_x = x + (i as f64 + 1.0) * step;
        let _ = write!(d, " L {mid_x:.1} {y:.1} L {end_x:.1} {:.1}", y + tooth_h);
    }
    let bottom_inner = y + h - tooth_h;
    let _ = write!(d, " L {:.1} {bottom_inner:.1}", x + w);
    for i in (0..teeth).rev() {
        let mid_x = x + (i as f64 + 0.5) * step;
        let start_x = x + (i as f64) * step;
        let _ = write!(
            d,
            " L {mid_x:.1} {:.1} L {start_x:.1} {bottom_inner:.1}",
            y + h
        );
    }
    d.push_str(" Z");
    d
}

/// Deterministic 1D visual barcode bars from hex digest bytes.
fn render_barcode_rects(hex: &str, x: f64, y: f64, width: f64, height: f64, fill: &str) -> String {
    let mut weights: Vec<f64> = Vec::with_capacity(hex.len() * 3 + 4);
    weights.extend([2.0, 1.0, 2.0]);
    for ch in hex.chars() {
        let nib = ch.to_digit(16).unwrap_or(5);
        weights.push(1.0 + (nib & 0x3) as f64 * 0.75);
        weights.push(1.0 + ((nib >> 2) & 0x3) as f64 * 0.75);
    }
    weights.extend([2.0, 1.0, 2.0]);
    let total_units: f64 = weights.iter().sum();
    let scale = width / total_units.max(1.0);
    let mut cursor = x;
    let mut out = String::new();
    for (idx, w_unit) in weights.iter().enumerate() {
        let bar_w = w_unit * scale;
        if idx % 2 == 0 {
            let _ = writeln!(
                out,
                "  <rect x=\"{cursor:.2}\" y=\"{y:.1}\" width=\"{:.2}\" height=\"{height:.1}\" fill=\"{fill}\" rx=\"0.4\"/>",
                bar_w.max(0.8)
            );
        }
        cursor += bar_w;
    }
    out
}

/// Renders a deterministic, zero-CDN Swiss thermal-printer SVG run receipt
/// (`stats --receipt-svg <FILE>`).
#[must_use]
pub(crate) fn render_receipt_svg(
    model: &SingleRunReportModel,
    co2_g_per_kwh: Option<f64>,
) -> String {
    let view = build_receipt_view(model, co2_g_per_kwh);
    let tokens = design_tokens();
    let pal = &tokens.palettes.light;
    let sans = &tokens.typography.sans;
    let mono = &tokens.typography.mono;

    let (pill_bg, pill_fg, pill_glyph) = match view.verdict {
        ReceiptVerdict::Completed => (
            pal.attention.healthy.banner_tint.as_str(),
            pal.attention.healthy.label.as_str(),
            tokens.glyphs.completed.unicode.as_str(),
        ),
        ReceiptVerdict::Failed => (
            pal.attention.action_required.banner_tint.as_str(),
            pal.attention.action_required.label.as_str(),
            tokens.glyphs.action_required.unicode.as_str(),
        ),
        ReceiptVerdict::Running => (
            pal.freshness.auth_required.banner_tint.as_str(),
            pal.freshness.auth_required.banner_label.as_str(),
            tokens.glyphs.progressing.unicode.as_str(),
        ),
        ReceiptVerdict::Partial => (
            pal.attention.degraded.banner_tint.as_str(),
            pal.attention.degraded.label.as_str(),
            tokens.glyphs.degraded.unicode.as_str(),
        ),
    };

    let outer_w = 460.0;
    let card_x = 20.0;
    let card_y = 16.0;
    let card_w = 420.0;
    let pad_x = 24.0;
    let left_x = card_x + pad_x;
    let right_x = card_x + card_w - pad_x;
    let inner_w = card_w - 2.0 * pad_x;

    // Pre-compute dynamic card height cleanly so bottom padding is balanced.
    let mut y = card_y + 34.0;
    // Header block (brand + pill + title + subtitle + hw)
    let title_y = y + 34.0;
    let time_y = title_y + 20.0;
    let hw_y = time_y + 16.0;
    let div1_y = hw_y + 16.0;

    y = div1_y + 22.0;
    let rows_start_y = y;
    let row_h = 22.0;
    y += view.rows.len() as f64 * row_h;

    let gpu_bar_y = if view.gpu_util_mean_pct.is_some() {
        let bar_y = y + 4.0;
        y += 28.0;
        Some(bar_y)
    } else {
        None
    };

    let services_div_y = if !view.services.is_empty() {
        let dy = y + 10.0;
        y = dy + 38.0 + view.services.len() as f64 * 20.0 + 4.0;
        Some(dy)
    } else {
        None
    };

    let app_div_y = if !view.app_metrics.is_empty() {
        let dy = y + 8.0;
        y = dy + 38.0 + view.app_metrics.len() as f64 * 20.0 + 4.0;
        Some(dy)
    } else {
        None
    };

    let findings_div_y = y + 6.0;
    let findings_y = findings_div_y + 24.0;
    let footer_div_y = findings_y + 18.0;
    let barcode_y = footer_div_y + 16.0;
    let hash_y = barcode_y + 36.0;
    let foot_meta_y = hash_y + 18.0;
    let card_h = (foot_meta_y + 24.0) - card_y;
    let outer_h = card_y + card_h + 18.0;

    let paper_path = receipt_paper_path(card_x, card_y, card_w, card_h);
    let mut svg = String::with_capacity(8192);
    let _ = writeln!(
        svg,
        "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{outer_w:.0}\" height=\"{outer_h:.0}\" viewBox=\"0 0 {outer_w:.0} {outer_h:.0}\" role=\"img\" aria-label=\"hpc-compose GPU run receipt for job {}\">",
        escape_xml(&view.job_id)
    );
    let _ = writeln!(
        svg,
        "  <title>hpc-compose Run Receipt — {} (job #{})</title>",
        escape_xml(&view.title),
        escape_xml(&view.job_id)
    );
    let _ = writeln!(svg, "  <defs>");
    let _ = writeln!(
        svg,
        "    <filter id=\"receipt-shadow\" x=\"-6%\" y=\"-4%\" width=\"112%\" height=\"110%\">"
    );
    let _ = writeln!(
        svg,
        "      <feDropShadow dx=\"0\" dy=\"2\" stdDeviation=\"4\" flood-color=\"#1D1D1F\" flood-opacity=\"0.08\"/>"
    );
    let _ = writeln!(svg, "    </filter>");
    let _ = writeln!(svg, "  </defs>");
    let _ = writeln!(
        svg,
        "  <style>text {{ font-variant-numeric: tabular-nums; }}</style>"
    );
    let _ = writeln!(
        svg,
        "  <rect width=\"{outer_w:.0}\" height=\"{outer_h:.0}\" fill=\"{}\" rx=\"10\"/>",
        pal.neutrals.surface_base
    );
    let _ = writeln!(
        svg,
        "  <path d=\"{paper_path}\" fill=\"#FCFBF8\" stroke=\"{}\" stroke-width=\"1\" filter=\"url(#receipt-shadow)\"/>",
        pal.neutrals.border_hairline
    );

    // Top eyebrow + status pill
    let top_y = card_y + 34.0;
    let _ = writeln!(
        svg,
        "  <text x=\"{left_x:.1}\" y=\"{top_y:.1}\" font-family=\"{mono}\" font-size=\"10\" font-weight=\"700\" letter-spacing=\"1.2\" fill=\"{}\">HPC-COMPOSE · RUN RECEIPT</text>",
        pal.neutrals.text_secondary
    );
    let pill_status = truncate_chars(&view.status_label, 18);
    let pill_text = format!("{pill_glyph} {pill_status}");
    let pill_w = (pill_text.chars().count() as f64 * 6.8 + 18.0).clamp(74.0, 168.0);
    let pill_x = right_x - pill_w;
    let _ = writeln!(
        svg,
        "  <rect x=\"{pill_x:.1}\" y=\"{:.1}\" width=\"{pill_w:.1}\" height=\"20\" rx=\"10\" fill=\"{pill_bg}\"/>",
        top_y - 14.0
    );
    let _ = writeln!(
        svg,
        "  <text x=\"{:.1}\" y=\"{top_y:.1}\" text-anchor=\"middle\" font-family=\"{sans}\" font-size=\"10.5\" font-weight=\"700\" fill=\"{pill_fg}\">{}</text>",
        pill_x + pill_w / 2.0,
        escape_xml(&pill_text)
    );

    // Title & job id — budget title width against rendered job_id width so they never collide.
    let job_tag = format!("job #{}", view.job_id);
    let job_tag_px = (job_tag.chars().count() as f64) * 7.6;
    let title_budget = ((372.0 - job_tag_px - 16.0) / 9.8).floor().clamp(8.0, 26.0) as usize;
    let _ = writeln!(
        svg,
        "  <text x=\"{left_x:.1}\" y=\"{title_y:.1}\" font-family=\"{sans}\" font-size=\"17\" font-weight=\"700\" fill=\"{}\">{}</text>",
        pal.neutrals.text_primary,
        escape_xml(&truncate_chars(&view.title, title_budget))
    );
    let _ = writeln!(
        svg,
        "  <text x=\"{right_x:.1}\" y=\"{title_y:.1}\" text-anchor=\"end\" font-family=\"{mono}\" font-size=\"12.5\" font-weight=\"600\" fill=\"{}\">{}</text>",
        pal.neutrals.text_secondary,
        escape_xml(&job_tag)
    );
    let _ = writeln!(
        svg,
        "  <text x=\"{left_x:.1}\" y=\"{time_y:.1}\" font-family=\"{mono}\" font-size=\"10.5\" fill=\"{}\">{}</text>",
        pal.neutrals.text_secondary,
        escape_xml(&truncate_chars(&view.run_time_label, 48))
    );
    let _ = writeln!(
        svg,
        "  <text x=\"{left_x:.1}\" y=\"{hw_y:.1}\" font-family=\"{sans}\" font-size=\"11\" fill=\"{}\">{}</text>",
        pal.neutrals.text_muted,
        escape_xml(&truncate_chars(&view.hardware_line, 52))
    );

    // Divider 1
    let _ = writeln!(
        svg,
        "  <line x1=\"{left_x:.1}\" y1=\"{div1_y:.1}\" x2=\"{right_x:.1}\" y2=\"{div1_y:.1}\" stroke=\"{}\" stroke-width=\"1\" stroke-dasharray=\"3 3\"/>",
        pal.neutrals.border_control
    );

    // Ledger rows
    for (idx, row) in view.rows.iter().enumerate() {
        let ry = rows_start_y + idx as f64 * row_h;
        let _ = writeln!(
            svg,
            "  <text x=\"{left_x:.1}\" y=\"{ry:.1}\" font-family=\"{mono}\" font-size=\"10.5\" font-weight=\"600\" fill=\"{}\">{}</text>",
            pal.neutrals.text_secondary,
            escape_xml(&row.label)
        );
        let _ = writeln!(
            svg,
            "  <text x=\"{right_x:.1}\" y=\"{ry:.1}\" text-anchor=\"end\" font-family=\"{mono}\" font-size=\"11.5\" font-weight=\"600\" fill=\"{}\">{}</text>",
            pal.neutrals.text_primary,
            escape_xml(&row.value)
        );
    }

    // Mini GPU utilization visual bar
    if let (Some(bar_y), Some(mean_pct)) =
        (gpu_bar_y, view.gpu_util_mean_pct.filter(|v| v.is_finite()))
    {
        let track_h = 8.0;
        let clamped_mean = mean_pct.clamp(0.0, 100.0);
        let fill_w = (inner_w * clamped_mean / 100.0).max(2.0);
        let _ = writeln!(
            svg,
            "  <rect x=\"{left_x:.1}\" y=\"{bar_y:.1}\" width=\"{inner_w:.1}\" height=\"{track_h:.1}\" rx=\"4\" fill=\"{}\"/>",
            pal.neutrals.surface_inset
        );
        let _ = writeln!(
            svg,
            "  <rect x=\"{left_x:.1}\" y=\"{bar_y:.1}\" width=\"{fill_w:.1}\" height=\"{track_h:.1}\" rx=\"4\" fill=\"{}\"/>",
            pal.telemetry.useful_compute
        );
        if let Some(p95) = view.gpu_util_p95_pct.filter(|v| v.is_finite()) {
            let p95_x = left_x + inner_w * (p95.clamp(0.0, 100.0) / 100.0);
            let _ = writeln!(
                svg,
                "  <line x1=\"{p95_x:.1}\" y1=\"{:.1}\" x2=\"{p95_x:.1}\" y2=\"{:.1}\" stroke=\"{}\" stroke-width=\"1.5\"/>",
                bar_y - 2.0,
                bar_y + track_h + 2.0,
                pal.neutrals.text_primary
            );
        }
        let _ = writeln!(
            svg,
            "  <text x=\"{left_x:.1}\" y=\"{:.1}\" font-family=\"{sans}\" font-size=\"9.5\" fill=\"{}\">GPU utilization gauge (bar = mean, tick = p95)</text>",
            bar_y + 20.0,
            pal.neutrals.text_muted
        );
    }

    // Services block
    if let Some(div_y) = services_div_y {
        let _ = writeln!(
            svg,
            "  <line x1=\"{left_x:.1}\" y1=\"{div_y:.1}\" x2=\"{right_x:.1}\" y2=\"{div_y:.1}\" stroke=\"{}\" stroke-width=\"1\" stroke-dasharray=\"3 3\"/>",
            pal.neutrals.border_hairline
        );
        let heading_y = div_y + 18.0;
        let _ = writeln!(
            svg,
            "  <text x=\"{left_x:.1}\" y=\"{heading_y:.1}\" font-family=\"{mono}\" font-size=\"9.5\" font-weight=\"700\" letter-spacing=\"0.8\" fill=\"{}\">SERVICES</text>",
            pal.neutrals.text_muted
        );
        for (idx, svc) in view.services.iter().enumerate() {
            let sy = heading_y + 18.0 + idx as f64 * 20.0;
            let glyph_color = if svc.failed {
                pal.attention.action_required.label.as_str()
            } else {
                pal.attention.healthy.label.as_str()
            };
            let _ = writeln!(
                svg,
                "  <text x=\"{left_x:.1}\" y=\"{sy:.1}\" font-family=\"{mono}\" font-size=\"11\" font-weight=\"700\" fill=\"{glyph_color}\">{}</text>",
                svc.glyph
            );
            let _ = writeln!(
                svg,
                "  <text x=\"{:.1}\" y=\"{sy:.1}\" font-family=\"{mono}\" font-size=\"11\" fill=\"{}\">{}</text>",
                left_x + 14.0,
                pal.neutrals.text_primary,
                escape_xml(&truncate_chars(&svc.name, 24))
            );
            let _ = writeln!(
                svg,
                "  <text x=\"{right_x:.1}\" y=\"{sy:.1}\" text-anchor=\"end\" font-family=\"{mono}\" font-size=\"10.5\" fill=\"{}\">{}</text>",
                pal.neutrals.text_secondary,
                escape_xml(&svc.detail)
            );
        }
    }

    // App metrics block
    if let Some(div_y) = app_div_y {
        let _ = writeln!(
            svg,
            "  <line x1=\"{left_x:.1}\" y1=\"{div_y:.1}\" x2=\"{right_x:.1}\" y2=\"{div_y:.1}\" stroke=\"{}\" stroke-width=\"1\" stroke-dasharray=\"3 3\"/>",
            pal.neutrals.border_hairline
        );
        let heading_y = div_y + 18.0;
        let _ = writeln!(
            svg,
            "  <text x=\"{left_x:.1}\" y=\"{heading_y:.1}\" font-family=\"{mono}\" font-size=\"9.5\" font-weight=\"700\" letter-spacing=\"0.8\" fill=\"{}\">APP METRICS (APP-REPORTED)</text>",
            pal.neutrals.text_muted
        );
        for (idx, metric) in view.app_metrics.iter().enumerate() {
            let my = heading_y + 20.0 + idx as f64 * 20.0;
            let _ = writeln!(
                svg,
                "  <text x=\"{left_x:.1}\" y=\"{my:.1}\" font-family=\"{mono}\" font-size=\"10.5\" fill=\"{}\">{}</text>",
                pal.neutrals.text_primary,
                escape_xml(&truncate_chars(&metric.name, 24))
            );
            let _ = writeln!(
                svg,
                "  <text x=\"{right_x:.1}\" y=\"{my:.1}\" text-anchor=\"end\" font-family=\"{mono}\" font-size=\"10.5\" fill=\"{}\">{}</text>",
                pal.neutrals.text_secondary,
                escape_xml(&truncate_chars(&metric.value, 34))
            );
        }
    }

    // Diagnostics summary
    let _ = writeln!(
        svg,
        "  <line x1=\"{left_x:.1}\" y1=\"{findings_div_y:.1}\" x2=\"{right_x:.1}\" y2=\"{findings_div_y:.1}\" stroke=\"{}\" stroke-width=\"1\" stroke-dasharray=\"3 3\"/>",
        pal.neutrals.border_hairline
    );
    let finding_color = if view.findings_has_warn {
        pal.attention.degraded.label.as_str()
    } else {
        pal.attention.healthy.label.as_str()
    };
    let _ = writeln!(
        svg,
        "  <text x=\"{left_x:.1}\" y=\"{findings_y:.1}\" font-family=\"{sans}\" font-size=\"11\" font-weight=\"600\" fill=\"{finding_color}\">{}</text>",
        escape_xml(&truncate_chars(&view.findings_headline, 52))
    );

    // Footer barcode & cryptographic receipt stamp
    let _ = writeln!(
        svg,
        "  <line x1=\"{left_x:.1}\" y1=\"{footer_div_y:.1}\" x2=\"{right_x:.1}\" y2=\"{footer_div_y:.1}\" stroke=\"{}\" stroke-width=\"1\" stroke-dasharray=\"3 3\"/>",
        pal.neutrals.border_control
    );
    let barcode_w = 290.0;
    let barcode_x = card_x + (card_w - barcode_w) / 2.0;
    svg.push_str(&render_barcode_rects(
        &view.dataset_short,
        barcode_x,
        barcode_y,
        barcode_w,
        22.0,
        &pal.neutrals.text_primary,
    ));
    let center_x = card_x + card_w / 2.0;
    let spaced_hex = view
        .dataset_short
        .as_bytes()
        .chunks(4)
        .filter_map(|chunk| std::str::from_utf8(chunk).ok())
        .collect::<Vec<_>>()
        .join(" ");
    let _ = writeln!(
        svg,
        "  <text x=\"{center_x:.1}\" y=\"{hash_y:.1}\" text-anchor=\"middle\" font-family=\"{mono}\" font-size=\"9.5\" letter-spacing=\"1.1\" fill=\"{}\">SHA256 {}</text>",
        pal.neutrals.text_secondary,
        escape_xml(&spaced_hex)
    );
    let foot_meta = match &view.bundle_short {
        Some(bundle) => format!("bundle {bundle} · hpc-compose v{}", view.tool_version),
        None => format!("reproducible offline · hpc-compose v{}", view.tool_version),
    };
    let _ = writeln!(
        svg,
        "  <text x=\"{center_x:.1}\" y=\"{foot_meta_y:.1}\" text-anchor=\"middle\" font-family=\"{sans}\" font-size=\"9.5\" fill=\"{}\">{}</text>",
        pal.neutrals.text_muted,
        escape_xml(&foot_meta)
    );
    svg.push_str("</svg>\n");
    svg
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::series::load_single_run_model_from_archive_with_options;
    use crate::report::test_fixtures::{FixtureRun, write_tracked_job};

    #[test]
    fn receipt_respects_lower_bound_energy_and_explicit_co2_opt_in() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut run = FixtureRun::new("98101");
        run.gpus = 2;
        write_tracked_job(tmp.path(), &run);
        let mut model = load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("98101"),
            "bundle",
            false,
        )
        .expect("load model");
        if let Some(summary) = model.stats_output.inner.summary.as_mut() {
            summary.gpu_energy_wh = Some(180.0);
        }
        model.totals_evidence.gpu_energy = AllocationEvidence::LowerBound;

        let text_no_co2 = render_receipt_text(&model, None);
        assert!(text_no_co2.contains("HPC-COMPOSE · RUN RECEIPT"));
        assert!(text_no_co2.contains("≥ 180 Wh"), "{text_no_co2}");
        assert!(
            !text_no_co2.contains("EST. CO2"),
            "CO2 must be omitted unless explicitly opted in"
        );

        let text_co2 = render_receipt_text(&model, Some(400.0));
        assert!(text_co2.contains("EST. CO2"), "{text_co2}");
        assert!(text_co2.contains("≥ 72 g CO2 (@ 400 g/kWh)"), "{text_co2}");

        let svg = render_receipt_svg(&model, Some(400.0));
        assert!(svg.starts_with("<svg "));
        assert!(svg.contains("role=\"img\""));
        assert!(svg.contains("SHA256 "));
        assert!(svg.contains("≥ 72 g CO2 (@ 400 g/kWh)"));
        let stripped = svg.replace("http://www.w3.org/2000/svg", "");
        assert!(!stripped.contains("http://") && !stripped.contains("https://"));
    }

    #[test]
    fn receipt_preserves_job_id_on_long_titles_unicode_and_strips_xml_controls() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut run = FixtureRun::new("98102");
        run.gpus = 1;
        write_tracked_job(tmp.path(), &run);
        let mut model = load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("98102"),
            "bundle",
            false,
        )
        .expect("load model");
        model.display_name =
            "very-long-experiment-title-exceeding-fifty-display-columns-\u{0000}\u{001b}[31m日本語"
                .to_string();
        model.stats_output.inner.scheduler.state =
            "SUPER_LONG_CUSTOM_SCHEDULER_STATE_NAME_OVERFLOW".to_string();
        if let Some(hf) = model.stats_output.inner.host_facts.as_mut() {
            hf.node_count = Some(0);
        }
        if let Some(summary) = model.stats_output.inner.summary.as_mut()
            && let Some(gpu) = summary.gpu_util_pct.as_mut()
        {
            gpu.mean = Some(f64::NAN);
        }

        let text = render_receipt_text(&model, None);
        assert!(
            text.contains("job #98102"),
            "long display_name must never truncate job id:\n{text}"
        );
        assert!(
            text.contains("1 node"),
            "node_count=0 must fall back to expected_nodes.max(1):\n{text}"
        );
        assert!(
            !text.chars().any(|c| c != '\n' && c.is_control()),
            "text receipt must strip control chars:\n{text:?}"
        );
        let expected_w = TEXT_INNER_WIDTH + 4;
        for line in text.lines() {
            assert_eq!(
                UnicodeWidthStr::width(line),
                expected_w,
                "every box line must keep exact display width: {line:?}"
            );
        }

        let svg = render_receipt_svg(&model, None);
        assert!(
            !svg.chars().any(|c| c != '\n' && c.is_control()),
            "SVG receipt must strip XML-illegal control characters"
        );
        assert!(
            !svg.contains("NaN"),
            "non-finite GPU util must not emit NaN geometry:\n{svg}"
        );
    }
}
