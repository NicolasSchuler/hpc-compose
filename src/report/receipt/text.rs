//! Fixed-width terminal box renderer for `stats --receipt` (Unicode and ASCII).

use std::fmt::Write as _;

use unicode_width::UnicodeWidthStr;

use super::super::series::SingleRunReportModel;
use super::model::{
    FindingsTone, GROUP_DETAILS, GROUP_HOW_MUCH_WAS_MEASURED, GROUP_REQUESTED_VS_USED,
    GROUP_WHAT_IT_COST, GROUP_WHAT_RAN, ReceiptCharset, ReceiptLayout, ReceiptOptions,
    ReceiptVerdict, TEXT_INNER_WIDTH, format_replay_target, sanitize_inline,
    truncate_display_width, wrap_note_lines,
};
use super::view::build_receipt_view;

/// The fixed-width box of the text receipt in one character set.
pub(super) struct TextBox {
    pub(super) charset: ReceiptCharset,
}

impl TextBox {
    /// Removes control characters and, in ASCII, replaces the receipt's own
    /// glyphs. Replacements can be wider (`≥` becomes `>=`), so this runs
    /// before any width is measured.
    pub(super) fn clean(&self, text: &str) -> String {
        let clean = sanitize_inline(text);
        if self.charset == ReceiptCharset::Unicode {
            return clean;
        }
        let mut out = String::with_capacity(clean.len());
        for ch in clean.replace(" · ", ", ").chars() {
            match ch {
                '✓' => out.push('+'),
                '✗' => out.push('x'),
                '▲' => out.push('!'),
                '◐' => out.push('~'),
                '●' => out.push('*'),
                '■' => out.push('#'),
                '○' => out.push('o'),
                '×' => out.push('x'),
                '≥' => out.push_str(">="),
                '·' | '–' | '—' => out.push('-'),
                _ => out.push(ch),
            }
        }
        out
    }

    /// Cuts `text` to `max_width` display columns.
    pub(super) fn fit(&self, text: &str, max_width: usize) -> String {
        let cut = truncate_display_width(text, max_width);
        match self.charset {
            ReceiptCharset::Unicode => cut,
            ReceiptCharset::Ascii => cut.replace('…', "~"),
        }
    }

    fn side(&self) -> char {
        match self.charset {
            ReceiptCharset::Unicode => '│',
            ReceiptCharset::Ascii => '|',
        }
    }

    fn rule(&self, out: &mut String, left: char, fill: char, right: char) {
        let (left, fill, right) = match self.charset {
            ReceiptCharset::Unicode => (left, fill, right),
            ReceiptCharset::Ascii => ('+', '-', '+'),
        };
        out.push(left);
        out.extend(std::iter::repeat_n(fill, TEXT_INNER_WIDTH + 2));
        out.push(right);
        out.push('\n');
    }

    fn top(&self, out: &mut String) {
        self.rule(out, '┌', '─', '┐');
    }

    fn divider(&self, out: &mut String) {
        self.rule(out, '├', '╌', '┤');
    }

    fn bottom(&self, out: &mut String) {
        self.rule(out, '└', '─', '┘');
    }

    fn line(&self, out: &mut String, inner: &str) {
        let trimmed = self.fit(&self.clean(inner), TEXT_INNER_WIDTH);
        let width = UnicodeWidthStr::width(trimmed.as_str());
        let pad = TEXT_INNER_WIDTH.saturating_sub(width);
        let side = self.side();
        let _ = writeln!(out, "{side} {trimmed}{} {side}", " ".repeat(pad));
    }

    pub(super) fn kv_line(&self, out: &mut String, left: &str, right: &str) {
        let clean_left = self.clean(left);
        let clean_right = self.clean(right);
        let side = self.side();
        let l_w = UnicodeWidthStr::width(clean_left.as_str());
        let r_w = UnicodeWidthStr::width(clean_right.as_str());
        if l_w + r_w + 2 <= TEXT_INNER_WIDTH {
            let gap = TEXT_INNER_WIDTH - l_w - r_w;
            let _ = writeln!(
                out,
                "{side} {clean_left}{}{clean_right} {side}",
                " ".repeat(gap)
            );
            return;
        }
        // Preserve right-hand identifiers and values (e.g. `job #<id>`, badges,
        // numeric measurements) by truncating `left` first; only truncate `right`
        // if it alone leaves fewer than 4 display columns for `left` + 2-space gap.
        let max_right = TEXT_INNER_WIDTH.saturating_sub(6);
        let r_fit = if r_w > max_right {
            self.fit(&clean_right, max_right)
        } else {
            clean_right
        };
        let r_fit_w = UnicodeWidthStr::width(r_fit.as_str());
        let avail_l = TEXT_INNER_WIDTH.saturating_sub(r_fit_w + 2);
        let l_fit = self.fit(&clean_left, avail_l);
        let l_fit_w = UnicodeWidthStr::width(l_fit.as_str());
        let gap = TEXT_INNER_WIDTH.saturating_sub(l_fit_w + r_fit_w);
        let _ = writeln!(out, "{side} {l_fit}{}{r_fit} {side}", " ".repeat(gap));
    }

    /// A sentence under a row, indented while it fits the box.
    fn note_line(&self, out: &mut String, text: &str) {
        let indented = format!("  {}", self.clean(text));
        if UnicodeWidthStr::width(indented.as_str()) <= TEXT_INNER_WIDTH {
            self.line(out, &indented);
        } else {
            self.line(out, text);
        }
    }
}

#[cfg(test)]
#[must_use]
pub(super) fn render_receipt_text(
    model: &SingleRunReportModel,
    options: &ReceiptOptions,
) -> String {
    render_receipt_text_in(model, options, ReceiptCharset::Unicode)
}

/// Renders the run receipt as a fixed-width terminal box in `charset`
/// (`stats --receipt` and the end of an attached `up` / `watch`).
#[must_use]
pub(crate) fn render_receipt_text_in(
    model: &SingleRunReportModel,
    options: &ReceiptOptions,
    charset: ReceiptCharset,
) -> String {
    let view = build_receipt_view(model, options.co2_g_per_kwh);
    let full = options.layout == ReceiptLayout::Full;
    let text_box = TextBox { charset };
    let mut out = String::with_capacity(1536);

    text_box.top(&mut out);
    let badge = match view.verdict {
        ReceiptVerdict::Completed => format!("✓ {}", view.status_label),
        ReceiptVerdict::Failed => format!("✗ {}", view.status_label),
        ReceiptVerdict::Running => format!("◐ {}", view.status_label),
        ReceiptVerdict::Partial => format!("▲ {}", view.status_label),
    };
    text_box.kv_line(&mut out, "HPC-COMPOSE · RUN RECEIPT", &badge);
    if let Some(detail) = &view.health_detail {
        text_box.line(&mut out, detail);
    }
    text_box.divider(&mut out);
    text_box.kv_line(&mut out, &view.title, &format!("job #{}", view.job_id));
    text_box.line(&mut out, &view.run_time_label);
    if let Some(window) = &view.window_line {
        text_box.line(&mut out, window);
    }
    text_box.line(&mut out, &view.hardware_line);

    if !view.services.is_empty() {
        text_box.divider(&mut out);
        text_box.line(&mut out, GROUP_WHAT_RAN);
        for svc in &view.services {
            let left = format!("{} {}", svc.glyph, svc.name);
            text_box.kv_line(&mut out, &left, &svc.detail);
        }
        if let Some(overflow) = &view.services_overflow {
            text_box.note_line(&mut out, &overflow.text);
        }
    }

    text_box.divider(&mut out);
    text_box.line(&mut out, GROUP_WHAT_IT_COST);
    for row in &view.cost_rows {
        text_box.kv_line(&mut out, row.label.receipt_label(), &row.value);
        if let Some(note) = &row.note {
            text_box.note_line(&mut out, note);
        }
    }

    text_box.divider(&mut out);
    text_box.line(&mut out, GROUP_HOW_MUCH_WAS_MEASURED);
    for row in &view.measured_rows {
        text_box.kv_line(&mut out, row.label.receipt_label(), &row.value);
    }
    if let Some(note) = &view.measured_note {
        text_box.note_line(&mut out, &note.text);
    }
    if let Some(note) = &view.sampling_note {
        for wrapped in wrap_note_lines(&note.text, TEXT_INNER_WIDTH.saturating_sub(2)) {
            text_box.note_line(&mut out, &wrapped);
        }
    }

    if full {
        if !view.requested_vs_used_rows.is_empty() {
            text_box.divider(&mut out);
            text_box.line(&mut out, GROUP_REQUESTED_VS_USED);
            for row in &view.requested_vs_used_rows {
                text_box.kv_line(&mut out, row.label.receipt_label(), &row.value);
                if let Some(note) = &row.note {
                    text_box.note_line(&mut out, note);
                }
            }
        }
        if !view.detail_rows.is_empty() {
            text_box.divider(&mut out);
            text_box.line(&mut out, GROUP_DETAILS);
            for row in &view.detail_rows {
                text_box.kv_line(&mut out, row.label.receipt_label(), &row.value);
                if let Some(note) = &row.note {
                    text_box.note_line(&mut out, note);
                }
            }
        }
        if !view.app_metrics.is_empty() {
            text_box.divider(&mut out);
            text_box.line(&mut out, "APP METRICS (app-reported)");
            for metric in &view.app_metrics {
                text_box.kv_line(&mut out, &metric.name, &metric.value);
            }
        }
    }

    if full || view.findings_tone == FindingsTone::Warn {
        text_box.divider(&mut out);
        for line in &view.findings_lines {
            text_box.line(&mut out, line);
        }
    }

    text_box.divider(&mut out);
    text_box.kv_line(&mut out, "EVIDENCE HASH", &view.dataset_short);
    if let Some(bundle) = &view.bundle_short {
        text_box.kv_line(&mut out, "BUNDLE SHA-256", bundle);
    }
    let replay_target = format_replay_target(model);
    text_box.line(
        &mut out,
        &format!("replay: hpc-compose stats --archive-root {replay_target}"),
    );
    text_box.kv_line(&mut out, "HPC-COMPOSE", &format!("v{}", view.tool_version));
    text_box.bottom(&mut out);
    out
}
