//! Shields.io-style offline SVG badges for READMEs, paper artifacts, and
//! sealed `jobs export --badge` bundles.
//!
//! Uses only checked-in Okabe-Ito WCAG 2.1 AA tokens from
//! [`crate::design_tokens::design_tokens`], carries zero external font or
//! network references, and never truncates job identifiers.

use std::fmt::Write as _;
use std::path::Path;

use anyhow::Result;

use crate::design_tokens::design_tokens;
use crate::insight::run_telemetry::RunHealthTone;
use crate::job::format_uptime_pct_floor;

use super::comparison::{ComparisonReportModel, load_comparison_model_from_archive};
use super::series::{
    ReportSource, SingleRunReportModel, format_duration_short,
    load_single_run_model_from_archive_with_options, major_gpu_waste_reason, run_health_for_model,
};
use super::xml::XmlWriter;

const BADGE_HEIGHT: f64 = 22.0;
const BADGE_RADIUS: f64 = 3.5;
const LEFT_LABEL: &str = "hpc-compose";

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum BadgeTone {
    Healthy,
    Degraded,
    Failed,
    Progressing,
    Neutral,
}

/// Conservative proportional text width estimate for 11px sans UI font
/// (slightly generous so labels never clip across macOS/Linux/Chrome/Firefox).
fn estimate_sans_11px_width(text: &str) -> f64 {
    let mut w = 0.0;
    for ch in text.chars() {
        w += match ch {
            '\t' | '\n' | '\r' | ' ' => 3.5,
            c if c.is_control() || matches!(c, '\u{FFFE}' | '\u{FFFF}') => 0.0,
            'i' | 'l' | '!' | '.' | ',' | ':' | ';' | '|' | '\'' | '·' => 3.6,
            'f' | 'j' | 'r' | 't' | '(' | ')' | '[' | ']' | '-' | '/' => 4.4,
            'm' | 'w' | 'M' | 'W' | '%' | '@' | '✓' | '✗' | '▲' | '●' | '◐' => 9.0,
            'A'..='Z' => 7.4,
            '0'..='9' => 6.6,
            _ => 6.5,
        };
    }
    w
}

fn render_shields_badge(right_text: &str, tone: BadgeTone, title: &str) -> String {
    let tokens = design_tokens();
    let pal = &tokens.palettes.light;
    let sans = &tokens.typography.sans;

    // Left background is dark charcoal; right background uses WCAG AA >=4.5:1 label ink.
    let left_bg = "#1D1D1F";
    let right_bg = match tone {
        BadgeTone::Healthy => pal.attention.healthy.label.as_str(),
        BadgeTone::Degraded => pal.attention.degraded.label.as_str(),
        BadgeTone::Failed => pal.attention.action_required.label.as_str(),
        BadgeTone::Progressing => pal.freshness.auth_required.banner_label.as_str(),
        BadgeTone::Neutral => pal.attention.completed.label.as_str(),
    };

    let icon_pad = 15.0; // 10px mark + 5px gap
    let pad_x = 9.0;
    let left_text_w = estimate_sans_11px_width(LEFT_LABEL);
    let left_w = (pad_x + icon_pad + left_text_w + pad_x).ceil();
    let right_text_w = estimate_sans_11px_width(right_text);
    let right_w = (pad_x + right_text_w + pad_x).ceil();
    let total_w = left_w + right_w;

    let left_text_x = pad_x + icon_pad + left_text_w / 2.0;
    let right_text_x = left_w + right_w / 2.0;
    let text_y = 14.8;

    let mut svg = String::with_capacity(1400);
    let width_attr = format!("{total_w:.0}");
    let height_attr = format!("{BADGE_HEIGHT:.0}");
    let view_box = format!("0 0 {total_w:.0} {BADGE_HEIGHT:.0}");
    {
        let mut xml = XmlWriter::new(&mut svg);
        xml.open("", "svg")
            .attr("xmlns", "http://www.w3.org/2000/svg")
            .attr("width", &width_attr)
            .attr("height", &height_attr)
            .attr("viewBox", &view_box)
            .attr("role", "img")
            .attr("aria-label", title)
            .finish_open();
        xml.text_element("  ", "title", &[], title, true);
    }
    let _ = writeln!(svg, "  <defs>");
    let _ = writeln!(
        svg,
        "    <linearGradient id=\"b-sheen\" x2=\"0\" y2=\"100%\">"
    );
    let _ = writeln!(
        svg,
        "      <stop offset=\"0\" stop-color=\"#FFFFFF\" stop-opacity=\"0.08\"/>"
    );
    let _ = writeln!(
        svg,
        "      <stop offset=\"1\" stop-color=\"#000000\" stop-opacity=\"0.12\"/>"
    );
    let _ = writeln!(svg, "    </linearGradient>");
    let _ = writeln!(svg, "    <clipPath id=\"b-clip\">");
    let _ = writeln!(
        svg,
        "      <rect width=\"{total_w:.0}\" height=\"{BADGE_HEIGHT:.0}\" rx=\"{BADGE_RADIUS:.1}\" fill=\"#FFFFFF\"/>"
    );
    let _ = writeln!(svg, "    </clipPath>");
    let _ = writeln!(svg, "  </defs>");
    let _ = writeln!(svg, "  <g clip-path=\"url(#b-clip)\">");
    let _ = writeln!(
        svg,
        "    <rect width=\"{left_w:.0}\" height=\"{BADGE_HEIGHT:.0}\" fill=\"{left_bg}\"/>"
    );
    let _ = writeln!(
        svg,
        "    <rect x=\"{left_w:.0}\" width=\"{right_w:.0}\" height=\"{BADGE_HEIGHT:.0}\" fill=\"{right_bg}\"/>"
    );
    let _ = writeln!(
        svg,
        "    <rect width=\"{total_w:.0}\" height=\"{BADGE_HEIGHT:.0}\" fill=\"url(#b-sheen)\"/>"
    );
    let _ = writeln!(svg, "  </g>");
    // Crisp 2x2 stacked cluster tile mark on the left.
    let _ = writeln!(
        svg,
        "  <g transform=\"translate(8.5, 6)\" fill=\"#FFFFFF\" opacity=\"0.92\">"
    );
    let _ = writeln!(
        svg,
        "    <rect x=\"0\" y=\"0\" width=\"4.2\" height=\"4.2\" rx=\"0.8\"/>"
    );
    let _ = writeln!(
        svg,
        "    <rect x=\"5.6\" y=\"0\" width=\"4.2\" height=\"4.2\" rx=\"0.8\" opacity=\"0.65\"/>"
    );
    let _ = writeln!(
        svg,
        "    <rect x=\"0\" y=\"5.6\" width=\"4.2\" height=\"4.2\" rx=\"0.8\" opacity=\"0.65\"/>"
    );
    let _ = writeln!(
        svg,
        "    <rect x=\"5.6\" y=\"5.6\" width=\"4.2\" height=\"4.2\" rx=\"0.8\"/>"
    );
    let _ = writeln!(svg, "  </g>");
    let left_x_attr = format!("{left_text_x:.1}");
    let right_x_attr = format!("{right_text_x:.1}");
    let text_y_attr = format!("{text_y:.1}");
    {
        let mut xml = XmlWriter::new(&mut svg);
        xml.open("  ", "g")
            .attr("fill", "#FFFFFF")
            .attr("text-anchor", "middle")
            .attr("font-family", sans)
            .attr("font-size", "11")
            .attr("font-weight", "600")
            .finish_open();
        xml.text_element(
            "    ",
            "text",
            &[("x", &left_x_attr), ("y", &text_y_attr)],
            LEFT_LABEL,
            true,
        );
        xml.text_element(
            "    ",
            "text",
            &[("x", &right_x_attr), ("y", &text_y_attr)],
            right_text,
            true,
        );
    }
    let _ = writeln!(svg, "  </g>");
    svg.push_str("</svg>\n");
    svg
}

/// Renders an offline README / artifact SVG badge for a single run (`stats --badge`).
#[must_use]
pub(crate) fn render_run_badge_svg(model: &SingleRunReportModel) -> String {
    let snapshot = &model.stats_output.inner;
    let summary = snapshot.summary.as_ref();
    let health = run_health_for_model(model);
    let failed = health.tone == RunHealthTone::Failed;
    let progressing = health.tone == RunHealthTone::Progressing;
    let uptime_pct = if model.sampling.sample_count > 0 {
        model.sampling.telemetry_uptime_pct.map(|pct| {
            let unobs = summary.map_or(0.0, |s| s.uncovered_seconds);
            format_uptime_pct_floor(pct, unobs)
        })
    } else {
        None
    };

    let tone = match health.tone {
        RunHealthTone::Failed => BadgeTone::Failed,
        RunHealthTone::Progressing => BadgeTone::Progressing,
        RunHealthTone::Warning => BadgeTone::Degraded,
        RunHealthTone::Healthy => BadgeTone::Healthy,
    };
    let glyph = health.glyph;

    let mut parts = vec![format!("{glyph} job {}", model.job_id)];
    if failed || progressing {
        parts.push(health.short_reason.clone());
    } else if let Some(waste_reason) = major_gpu_waste_reason(&model.diagnostics) {
        parts.push(waste_reason);
    } else if let Some(gpu_mean) = summary
        .and_then(|s| s.gpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite())
    {
        parts.push(format!("{gpu_mean:.0}% GPU"));
    } else if let Some(cpu_mean) = summary
        .and_then(|s| s.cpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite())
    {
        parts.push(format!("{cpu_mean:.0}% CPU"));
    }

    if let Some(wall) = model.wall_seconds {
        parts.push(format_duration_short(wall));
    }
    if let Some(pct) = uptime_pct {
        if (pct - pct.round()).abs() < 0.05 {
            parts.push(format!("{pct:.0}% uptime"));
        } else {
            parts.push(format!("{pct:.1}% uptime"));
        }
    } else if health.tone == RunHealthTone::Warning
        && model.sampling.sample_count == 0
        && model.metrics_enabled
    {
        parts.push("not measured".to_string());
    }

    let right_text = parts.join(" · ");
    let title = format!("hpc-compose: {right_text}");
    render_shields_badge(&right_text, tone, &title)
}

/// Renders an offline README / artifact SVG badge for a multi-run comparison bundle.
#[must_use]
pub(crate) fn render_comparison_badge_svg(model: &ComparisonReportModel) -> String {
    let total = model.job_ids.len();
    let failed_count = model
        .runs
        .iter()
        .filter(|run| run.stats_output.inner.scheduler.failed)
        .count();
    let included_count = model
        .run_inclusions
        .iter()
        .filter(|run| run.included_by_default)
        .count();

    let (tone, glyph, summary_part) = if failed_count > 0 {
        (
            BadgeTone::Failed,
            "✗",
            format!("{total} runs · {failed_count} failed · SHA-256"),
        )
    } else if included_count < total {
        (
            BadgeTone::Degraded,
            "▲",
            format!("{included_count}/{total} runs counted · SHA-256"),
        )
    } else if total > 0 {
        (
            BadgeTone::Healthy,
            "✓",
            format!("{total} runs · SHA-256 verified · offline"),
        )
    } else {
        (
            BadgeTone::Neutral,
            "✓",
            "offline bundle · SHA-256".to_string(),
        )
    };
    let right_text = format!("{glyph} {summary_part}");
    let title = format!("hpc-compose: {right_text}");
    render_shields_badge(&right_text, tone, &title)
}

/// Pre-seal generator invoked by `jobs export --badge` to produce `badge.svg`
/// before `SHA256SUMS` sealing.
pub(crate) fn render_bundle_badge_svg(bundle_dir: &Path, job_ids: &[String]) -> Result<Vec<u8>> {
    if job_ids.len() >= 2 {
        let model = load_comparison_model_from_archive(
            bundle_dir,
            job_ids,
            None,
            ReportSource::Archive("."),
        )?;
        Ok(render_comparison_badge_svg(&model).into_bytes())
    } else {
        let jid = job_ids.first().map(String::as_str);
        let model = load_single_run_model_from_archive_with_options(bundle_dir, jid, ".", false)?;
        Ok(render_run_badge_svg(&model).into_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_fixtures::{FixtureRun, write_tracked_job};
    use super::*;

    #[test]
    fn run_badge_renders_offline_svg_with_semantic_token_and_never_truncates_job_id() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut run = FixtureRun::new("2026121599999");
        run.gpus = 2;
        write_tracked_job(tmp.path(), &run);
        let mut model = load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("2026121599999"),
            "bundle",
            false,
        )
        .expect("load model");
        let svg = render_run_badge_svg(&model);
        assert!(svg.starts_with("<svg "));
        assert!(svg.contains("role=\"img\""));
        assert!(svg.contains("job 2026121599999"), "{svg}");
        assert!(svg.contains("% GPU"), "{svg}");
        assert!(
            svg.contains("#007A59"),
            "healthy badge should use Okabe-Ito healthy token: {svg}"
        );
        let stripped = svg.replace("http://www.w3.org/2000/svg", "");
        assert!(!stripped.contains("http://") && !stripped.contains("https://"));

        model.stats_output.inner.scheduler.failed = true;
        model.stats_output.inner.scheduler.state = "FAILED".to_string();
        let failed_svg = render_run_badge_svg(&model);
        assert!(failed_svg.contains("FAILED"), "{failed_svg}");
        assert!(
            failed_svg.contains("#B34E00"),
            "failed badge should use action_required token: {failed_svg}"
        );
    }

    #[test]
    fn badge_strips_xml_control_chars_and_falls_back_when_live_state_is_empty() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let run = FixtureRun::new("98103");
        write_tracked_job(tmp.path(), &run);
        let mut model = load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("98103"),
            "bundle",
            false,
        )
        .expect("load model");
        model.job_id = "98103\u{0000}\u{001b}[31m\u{007f}\u{009b}\u{202e}".to_string();
        model.stats_output.inner.scheduler.terminal = false;
        model.stats_output.inner.scheduler.failed = false;
        model.stats_output.inner.scheduler.state.clear();
        model.stats_output.inner.summary = None;

        let svg = render_run_badge_svg(&model);
        assert!(
            !svg.chars().any(|c| c != '\n' && c.is_control()),
            "SVG badge must strip XML-illegal control characters"
        );
        assert!(
            !svg.contains('\u{202e}'),
            "SVG badge must strip Unicode bidi overrides"
        );
        assert!(
            svg.contains("font-family=\"SF Pro, -apple-system, BlinkMacSystemFont, Inter, &#39;Noto Sans&#39;, system-ui, sans-serif\""),
            "SVG badge must escape font-family attributes: {svg}"
        );
        assert!(
            svg.contains("RUNNING"),
            "non-terminal badge with empty state must fall back to RUNNING: {svg}"
        );
    }

    #[test]
    fn badge_follows_unified_run_health_for_wasted_gpu_unmeasured_and_short_tail() {
        let tmp = tempfile::tempdir().expect("tempdir");
        write_tracked_job(tmp.path(), &FixtureRun::new("98104"));
        let mut model = load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("98104"),
            "bundle",
            false,
        )
        .expect("load model");
        let pal = &design_tokens().palettes.light;

        // Complete run with 96.8% uptime and 4s tail stays healthy (green ✓).
        model.diagnostics.clear();
        model.totals_evidence.gpu_energy = crate::job::AllocationEvidence::Complete;
        model.totals_evidence.idle_gpu = crate::job::AllocationEvidence::Complete;
        model.sampling.telemetry_uptime_pct = Some(96.85);
        if let Some(summary) = model.stats_output.inner.summary.as_mut() {
            summary.uncovered_seconds = 4.0;
        }
        let tail_svg = render_run_badge_svg(&model);
        assert!(tail_svg.contains("✓ job 98104"), "{tail_svg}");
        assert!(tail_svg.contains(pal.attention.healthy.label.as_str()));

        // Wasted GPU finding downgrades badge to amber ▲ (never green ✓).
        model
            .diagnostics
            .push(crate::insight::patterns::PatternFinding {
                id: "gpu_never_used".to_string(),
                severity: crate::insight::patterns::PatternSeverity::Warn,
                title: "GPU never used".to_string(),
                short_summary: String::new(),
                summary: String::new(),
                window_rel_s: None,
                evidence: Vec::new(),
            });
        let wasted_svg = render_run_badge_svg(&model);
        assert!(wasted_svg.contains("▲ job 98104"), "{wasted_svg}");
        assert!(wasted_svg.contains("GPU never used"), "{wasted_svg}");
        assert!(wasted_svg.contains(pal.attention.degraded.label.as_str()));

        // Unmeasured run (0% telemetry) gets amber ▲ and "not measured".
        model.diagnostics.clear();
        model.sampling.sample_count = 0;
        model.sampling.telemetry_uptime_pct = Some(0.0);
        let unmeasured_svg = render_run_badge_svg(&model);
        assert!(unmeasured_svg.contains("▲ job 98104"), "{unmeasured_svg}");
        assert!(unmeasured_svg.contains("not measured"), "{unmeasured_svg}");
        assert!(unmeasured_svg.contains(pal.attention.degraded.label.as_str()));
    }
}
