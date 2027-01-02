//! GitHub-Flavored Markdown receipt renderer for `stats --format markdown`.

use std::fmt::Write as _;

use crate::insight::files::strip_ansi_sequences;

use super::super::series::SingleRunReportModel;
use super::model::{
    FindingsTone, ReceiptLayout, ReceiptOptions, ReceiptRow, format_replay_target, sanitize_inline,
};
use super::view::build_receipt_view;

fn sanitize_md_inline(text: &str) -> String {
    sanitize_inline(&strip_ansi_sequences(text))
}

pub(super) fn escape_md_cell(text: &str) -> String {
    let clean = sanitize_md_inline(text);
    let mut out = String::with_capacity(clean.len());
    for ch in clean.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '|' => out.push_str("\\|"),
            '<' => out.push_str("&lt;"),
            _ => out.push(ch),
        }
    }
    out
}

fn push_md_table(out: &mut String, heading: &str, rows: &[(String, String)]) {
    if rows.is_empty() {
        return;
    }
    let _ = writeln!(out, "\n#### {heading}\n");
    out.push_str("| Metric | Value |\n");
    out.push_str("| --- | --- |\n");
    for (metric, value) in rows {
        let _ = writeln!(
            out,
            "| {} | {} |",
            escape_md_cell(metric),
            escape_md_cell(value)
        );
    }
}

/// Renders the run receipt as deterministic GitHub-flavored Markdown suitable
/// for pasting into PRs, issues, or lab chats.
#[must_use]
pub(crate) fn render_receipt_markdown(
    model: &SingleRunReportModel,
    options: ReceiptOptions,
) -> String {
    let view = build_receipt_view(model, options.co2_g_per_kwh);
    let full = options.layout == ReceiptLayout::Full;
    let mut out = String::with_capacity(1536);

    let _ = writeln!(
        out,
        "### Run receipt — {} (Job {}, {})",
        sanitize_md_inline(&view.title),
        sanitize_md_inline(&view.job_id),
        sanitize_md_inline(&view.status_label)
    );

    let mut subtitle_parts = vec![sanitize_md_inline(&view.run_time_label)];
    if let Some(window) = &view.window_line {
        subtitle_parts.push(sanitize_md_inline(window));
    }
    subtitle_parts.push(sanitize_md_inline(&view.hardware_line));
    subtitle_parts.push(format!(
        "evidence `{}`",
        sanitize_md_inline(&view.dataset_short)
    ));
    if let Some(bundle) = &view.bundle_short {
        subtitle_parts.push(format!("bundle `{}`", sanitize_md_inline(bundle)));
    }
    if let Some(script) = &view.script_short {
        subtitle_parts.push(format!("script `{}`", sanitize_md_inline(script)));
    }
    let _ = writeln!(out, "\n{}", subtitle_parts.join(" · "));

    if let Some(detail) = &view.health_detail {
        let _ = writeln!(out, "\n> {}", sanitize_md_inline(detail));
    }

    if !view.services.is_empty() {
        let mut ran_rows: Vec<(String, String)> = view
            .services
            .iter()
            .map(|svc| (format!("{} {}", svc.glyph, svc.name), svc.detail.clone()))
            .collect();
        if let Some(overflow) = &view.services_overflow {
            ran_rows.push(("…".to_string(), overflow.text.clone()));
        }
        push_md_table(&mut out, "What ran", &ran_rows);
    }

    let format_receipt_rows = |rows: &[ReceiptRow]| -> Vec<(String, String)> {
        rows.iter()
            .map(|row| {
                let value = match &row.note {
                    Some(note) => format!("{} — {note}", row.value),
                    None => row.value.clone(),
                };
                (row.label.markdown_label().to_string(), value)
            })
            .collect()
    };

    let cost_rows = format_receipt_rows(&view.cost_rows);
    push_md_table(&mut out, "What it cost", &cost_rows);

    let mut measured_rows: Vec<(String, String)> = view
        .measured_rows
        .iter()
        .enumerate()
        .map(|(idx, row)| {
            let value = if idx == 0 {
                match &view.measured_note {
                    Some(note) => format!("{} ({})", row.value, note.text),
                    None => row.value.clone(),
                }
            } else {
                row.value.clone()
            };
            (row.label.markdown_label().to_string(), value)
        })
        .collect();
    if let Some(note) = &view.sampling_note {
        measured_rows.push(("Sampling note".to_string(), note.text.clone()));
    }
    push_md_table(&mut out, "How much was measured", &measured_rows);

    if full {
        let req_rows = format_receipt_rows(&view.requested_vs_used_rows);
        push_md_table(&mut out, "Requested vs used", &req_rows);

        let detail_rows = format_receipt_rows(&view.detail_rows);
        push_md_table(&mut out, "Details", &detail_rows);

        if !view.app_metrics.is_empty() {
            let app_rows: Vec<(String, String)> = view
                .app_metrics
                .iter()
                .map(|m| (m.name.clone(), m.value.clone()))
                .collect();
            push_md_table(&mut out, "Application metrics (app-reported)", &app_rows);
        }
    }

    if full || view.findings_tone == FindingsTone::Warn {
        out.push('\n');
        for line in &view.findings_lines {
            let _ = writeln!(out, "- {}", sanitize_md_inline(line));
        }
    }

    let replay_target = format_replay_target(model);
    let _ = writeln!(
        out,
        "\n*Replay: `hpc-compose stats --archive-root {}` · hpc-compose v{}*",
        sanitize_md_inline(&replay_target),
        sanitize_md_inline(&view.tool_version)
    );
    out
}
