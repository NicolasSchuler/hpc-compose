//! Deterministic offline SVG paper-card renderer for `stats --receipt-svg`.

use std::fmt::Write as _;

use unicode_width::UnicodeWidthStr;

use crate::design_tokens::{ThemePalette, design_tokens};

use super::super::series::SingleRunReportModel;
use super::super::xml::XmlWriter;
use super::model::{
    FindingsTone, GROUP_DETAILS, GROUP_HOW_MUCH_WAS_MEASURED, GROUP_REQUESTED_VS_USED,
    GROUP_WHAT_IT_COST, GROUP_WHAT_RAN, ReceiptBackdrop, ReceiptLayout, ReceiptNote,
    ReceiptOptions, ReceiptRow, ReceiptServiceLine, ReceiptVerdict, ServiceTone, sanitize_inline,
    truncate_chars, truncate_display_width, wrap_note_lines,
};
use super::view::build_receipt_view;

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

/// Width of the whole SVG canvas, in user units.
const SVG_OUTER_W: f64 = 460.0;
/// Left edge of the paper card.
const SVG_CARD_X: f64 = 20.0;
/// Top edge of the paper card.
const SVG_CARD_Y: f64 = 16.0;
/// Width of the paper card.
const SVG_CARD_W: f64 = 420.0;
/// Left edge of the text column.
const SVG_LEFT_X: f64 = SVG_CARD_X + 24.0;
/// Right edge of the text column.
const SVG_RIGHT_X: f64 = SVG_CARD_X + SVG_CARD_W - 24.0;
/// Width of the text column.
pub(super) const SVG_INNER_W: f64 = SVG_RIGHT_X - SVG_LEFT_X;
/// Advance of one display column in the monospace stack, in em.
pub(super) const MONO_ADVANCE_EM: f64 = 0.6;
/// Conservative advance of one display column of bold sans text, in em.
const SANS_BOLD_ADVANCE_EM: f64 = 0.6;
/// Conservative advance of one display column of regular sans text, in em.
const SANS_ADVANCE_EM: f64 = 0.55;
/// A row never shrinks its type below this fraction; past it, text is cut.
pub(super) const MIN_ROW_SHRINK: f64 = 0.75;

/// Type sizes and vertical rhythm of one SVG receipt layout.
pub(super) struct SvgScale {
    /// Card top to the baseline of the eyebrow line.
    pub(super) top_lead: f64,
    pub(super) eyebrow: f64,
    pub(super) pill_font: f64,
    pub(super) pill_h: f64,
    pub(super) pill_max_w: f64,
    /// Longest scheduler state the pill shows before truncating.
    pub(super) pill_status_chars: usize,
    pub(super) title: f64,
    /// Long titles shrink to this size before they are truncated.
    pub(super) title_min: f64,
    pub(super) title_lead: f64,
    pub(super) job_tag: f64,
    pub(super) meta: f64,
    pub(super) meta_min: f64,
    pub(super) meta_lead: f64,
    pub(super) hardware: f64,
    pub(super) hardware_lead: f64,
    /// Last header baseline to the first divider.
    pub(super) header_tail: f64,
    pub(super) heading: f64,
    pub(super) heading_spacing: f64,
    /// Divider to the baseline of the group heading under it.
    pub(super) heading_lead: f64,
    pub(super) row_label: f64,
    pub(super) row_value: f64,
    pub(super) row_value_weight: u16,
    pub(super) row_pitch: f64,
    /// Last baseline of a group to the divider that closes it.
    pub(super) group_tail: f64,
    /// Distance between the service glyph and the service name.
    pub(super) glyph_column: f64,
    pub(super) note: f64,
    pub(super) note_lead: f64,
    pub(super) finding: f64,
    pub(super) finding_lead: f64,
    pub(super) leader_stroke: f64,
    pub(super) leader_gap: f64,
    pub(super) barcode_h: f64,
    pub(super) hash: f64,
    pub(super) hash_lead: f64,
    pub(super) foot: f64,
    pub(super) foot_lead: f64,
    /// Last footer baseline to the bottom edge of the card.
    pub(super) bottom_pad: f64,
}

const SVG_SCALE_FULL: SvgScale = SvgScale {
    top_lead: 34.0,
    eyebrow: 10.0,
    pill_font: 10.5,
    pill_h: 20.0,
    pill_max_w: 168.0,
    pill_status_chars: 18,
    title: 17.0,
    title_min: 15.0,
    title_lead: 34.0,
    job_tag: 12.5,
    meta: 10.5,
    meta_min: 9.0,
    meta_lead: 20.0,
    hardware: 11.0,
    hardware_lead: 16.0,
    header_tail: 15.0,
    heading: 9.5,
    heading_spacing: 0.8,
    heading_lead: 18.0,
    row_label: 10.5,
    row_value: 11.5,
    row_value_weight: 600,
    row_pitch: 21.0,
    group_tail: 13.0,
    glyph_column: 14.0,
    note: 10.0,
    note_lead: 15.0,
    finding: 11.0,
    finding_lead: 22.0,
    leader_stroke: 1.1,
    leader_gap: 4.0,
    barcode_h: 22.0,
    hash: 9.5,
    hash_lead: 14.0,
    foot: 9.5,
    foot_lead: 18.0,
    bottom_pad: 24.0,
};

/// Larger type so the card stays legible when the 460-unit-wide image is
/// shown at roughly 300 px.
pub(super) const SVG_SCALE_SUMMARY: SvgScale = SvgScale {
    top_lead: 38.0,
    eyebrow: 12.5,
    pill_font: 12.0,
    pill_h: 24.0,
    pill_max_w: 140.0,
    pill_status_chars: 13,
    title: 26.0,
    title_min: 19.0,
    title_lead: 46.0,
    job_tag: 15.0,
    meta: 15.0,
    meta_min: 12.5,
    meta_lead: 27.0,
    hardware: 14.5,
    hardware_lead: 22.0,
    header_tail: 19.0,
    heading: 13.0,
    heading_spacing: 1.4,
    heading_lead: 26.0,
    row_label: 19.0,
    row_value: 19.0,
    row_value_weight: 700,
    row_pitch: 31.0,
    group_tail: 18.0,
    glyph_column: 23.0,
    note: 13.5,
    note_lead: 21.0,
    finding: 14.0,
    finding_lead: 27.0,
    leader_stroke: 1.7,
    leader_gap: 6.0,
    barcode_h: 26.0,
    hash: 12.0,
    hash_lead: 18.0,
    foot: 11.5,
    foot_lead: 20.0,
    bottom_pad: 28.0,
};

/// Formats a size attribute without trailing zeros (`19`, `10.5`, `17.48`).
fn px(value: f64) -> String {
    let fixed = format!("{value:.2}");
    fixed
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_string()
}

/// Display columns of `text` once control characters are removed.
fn display_columns(text: &str) -> f64 {
    UnicodeWidthStr::width(sanitize_inline(text).as_str()) as f64
}

/// Largest size in `min..=max` at which `columns` of text fit `avail`.
fn fit_size(columns: f64, advance_em: f64, avail: f64, min: f64, max: f64) -> f64 {
    if columns <= 0.0 {
        return max;
    }
    (avail / (columns * advance_em)).clamp(min, max)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextAnchor {
    Start,
    Middle,
    End,
}

/// Presentation attributes of one SVG text element.
struct TextStyle<'a> {
    family: &'a str,
    size: f64,
    weight: u16,
    fill: &'a str,
    anchor: TextAnchor,
    letter_spacing: f64,
}

impl<'a> TextStyle<'a> {
    fn new(family: &'a str, size: f64, fill: &'a str) -> Self {
        Self {
            family,
            size,
            weight: 400,
            fill,
            anchor: TextAnchor::Start,
            letter_spacing: 0.0,
        }
    }

    fn weight(mut self, weight: u16) -> Self {
        self.weight = weight;
        self
    }

    fn anchor(mut self, anchor: TextAnchor) -> Self {
        self.anchor = anchor;
        self
    }

    fn letter_spacing(mut self, letter_spacing: f64) -> Self {
        self.letter_spacing = letter_spacing;
        self
    }
}

/// Appends one text element; `content` and attributes are escaped here.
fn push_text(out: &mut String, x: f64, y: f64, style: &TextStyle<'_>, content: &str) {
    let x_attr = format!("{x:.1}");
    let y_attr = format!("{y:.1}");
    let size_attr = px(style.size);
    let weight_attr = (style.weight != 400).then(|| style.weight.to_string());
    let spacing_attr = (style.letter_spacing > 0.0).then(|| px(style.letter_spacing));
    let mut xml = XmlWriter::new(out);
    let mut el = xml.open("  ", "text");
    el.attr("x", &x_attr).attr("y", &y_attr);
    match style.anchor {
        TextAnchor::Start => {}
        TextAnchor::Middle => {
            el.attr("text-anchor", "middle");
        }
        TextAnchor::End => {
            el.attr("text-anchor", "end");
        }
    }
    el.attr("font-family", style.family)
        .attr("font-size", &size_attr);
    if let Some(weight) = &weight_attr {
        el.attr("font-weight", weight);
    }
    if let Some(spacing) = &spacing_attr {
        el.attr("letter-spacing", spacing);
    }
    el.attr("fill", style.fill).finish_text(content, true);
}

/// One label tied to its right-aligned value by a dotted leader.
struct LeaderRow<'a> {
    /// A glyph drawn in its own column before the label (service status).
    glyph: Option<(&'a str, &'a str)>,
    label: &'a str,
    label_fill: &'a str,
    label_weight: u16,
    value: &'a str,
}

/// The body of an SVG receipt, drawn top to bottom below the header.
struct SvgBody<'a> {
    out: String,
    /// Baseline of the last text line, or the last divider.
    y: f64,
    scale: &'a SvgScale,
    pal: &'a ThemePalette,
    mono: &'a str,
    sans: &'a str,
}

impl SvgBody<'_> {
    /// Closes the current group with a dashed rule.
    fn divider(&mut self, tail: f64, stroke: &str) {
        self.y += tail;
        let _ = writeln!(
            self.out,
            "  <line x1=\"{SVG_LEFT_X:.1}\" y1=\"{y:.1}\" x2=\"{SVG_RIGHT_X:.1}\" y2=\"{y:.1}\" stroke=\"{stroke}\" stroke-width=\"1\" stroke-dasharray=\"3 3\"/>",
            y = self.y
        );
    }

    /// Opens a group: a dashed rule and the group heading under it.
    fn group(&mut self, heading: &str) {
        let pal = self.pal;
        self.divider(self.scale.group_tail, &pal.neutrals.border_hairline);
        self.y += self.scale.heading_lead;
        let style = TextStyle::new(self.mono, self.scale.heading, &pal.neutrals.text_muted)
            .weight(700)
            .letter_spacing(self.scale.heading_spacing);
        push_text(&mut self.out, SVG_LEFT_X, self.y, &style, heading);
    }

    fn leader_row(&mut self, row: &LeaderRow<'_>) {
        let scale = self.scale;
        let pal = self.pal;
        self.y += scale.row_pitch;
        let indent = if row.glyph.is_some() {
            scale.glyph_column
        } else {
            0.0
        };
        let label_advance = scale.row_label * MONO_ADVANCE_EM;
        let value_advance = scale.row_value * MONO_ADVANCE_EM;
        let min_gap = scale.row_label * 1.2;
        let avail = SVG_INNER_W - indent - min_gap;

        // Cut only what cannot fit at the smallest type, the label first.
        let room = avail / MIN_ROW_SHRINK;
        let value_budget = ((room - 4.0 * label_advance) / value_advance)
            .floor()
            .max(1.0) as usize;
        let value = truncate_display_width(row.value, value_budget);
        let value_columns = UnicodeWidthStr::width(value.as_str()) as f64;
        let label_budget = ((room - value_columns * value_advance) / label_advance)
            .floor()
            .max(1.0) as usize;
        let label = truncate_display_width(row.label, label_budget);
        let label_columns = UnicodeWidthStr::width(label.as_str()) as f64;

        let natural = label_columns * label_advance + value_columns * value_advance;
        let shrink = if natural > avail {
            avail / natural
        } else {
            1.0
        };
        let label_size = scale.row_label * shrink;
        let value_size = scale.row_value * shrink;
        let label_x = SVG_LEFT_X + indent;

        if let Some((glyph, fill)) = row.glyph {
            let style = TextStyle::new(self.mono, label_size, fill).weight(700);
            push_text(&mut self.out, SVG_LEFT_X, self.y, &style, glyph);
        }
        let label_style =
            TextStyle::new(self.mono, label_size, row.label_fill).weight(row.label_weight);
        push_text(&mut self.out, label_x, self.y, &label_style, &label);

        let leader_pad = scale.row_label * 0.45;
        let leader_x1 = label_x + label_columns * label_advance * shrink + leader_pad;
        let leader_x2 = SVG_RIGHT_X - value_columns * value_advance * shrink - leader_pad;
        if leader_x2 - leader_x1 >= scale.leader_gap * 3.0 {
            let _ = writeln!(
                self.out,
                "  <line x1=\"{leader_x1:.1}\" y1=\"{ly:.1}\" x2=\"{leader_x2:.1}\" y2=\"{ly:.1}\" stroke=\"{}\" stroke-width=\"{}\" stroke-dasharray=\"0.1 {}\" stroke-linecap=\"round\"/>",
                pal.neutrals.border_control,
                px(scale.leader_stroke),
                px(scale.leader_gap),
                ly = self.y - label_size * 0.3
            );
        }

        let value_style = TextStyle::new(self.mono, value_size, &pal.neutrals.text_primary)
            .weight(scale.row_value_weight)
            .anchor(TextAnchor::End);
        push_text(&mut self.out, SVG_RIGHT_X, self.y, &value_style, &value);
    }

    fn rows(&mut self, rows: &[ReceiptRow]) {
        let pal = self.pal;
        for row in rows {
            self.leader_row(&LeaderRow {
                glyph: None,
                label: row.label.receipt_label(),
                label_fill: &pal.neutrals.text_secondary,
                label_weight: 600,
                value: &row.value,
            });
            if let Some(note) = &row.note {
                self.note(&ReceiptNote {
                    text: note.clone(),
                    caution: row.note_caution,
                });
            }
        }
    }

    fn services(&mut self, services: &[ReceiptServiceLine]) {
        let pal = self.pal;
        for svc in services {
            let glyph_fill = match svc.tone {
                ServiceTone::Failed => pal.attention.action_required.label.as_str(),
                ServiceTone::Succeeded | ServiceTone::Active => {
                    pal.attention.healthy.label.as_str()
                }
                ServiceTone::Neutral => pal.neutrals.text_secondary.as_str(),
            };
            self.leader_row(&LeaderRow {
                glyph: Some((svc.glyph, glyph_fill)),
                label: &svc.name,
                label_fill: &pal.neutrals.text_primary,
                label_weight: 400,
                value: &svc.detail,
            });
        }
    }

    /// A sentence under a row (the telemetry uptime, or the service list),
    /// shrunk to one line.
    fn note(&mut self, note: &ReceiptNote) {
        self.y += self.scale.note_lead;
        let pal = self.pal;
        let fill = if note.caution {
            pal.attention.degraded.label.as_str()
        } else {
            pal.neutrals.text_muted.as_str()
        };
        let size = fit_size(
            display_columns(&note.text),
            SANS_ADVANCE_EM,
            SVG_INNER_W,
            self.scale.note * 0.7,
            self.scale.note,
        );
        let style = TextStyle::new(self.sans, size, fill).weight(600);
        push_text(
            &mut self.out,
            SVG_LEFT_X,
            self.y,
            &style,
            &sanitize_inline(&note.text),
        );
    }

    /// GPU utilization gauge: the bar is the mean, the tick is the p95.
    fn gauge(&mut self, mean_pct: f64, p95_pct: Option<f64>) {
        let pal = self.pal;
        let track_h = 8.0;
        let bar_y = self.y + 10.0;
        let fill_w = (SVG_INNER_W * mean_pct.clamp(0.0, 100.0) / 100.0).max(2.0);
        let _ = writeln!(
            self.out,
            "  <rect x=\"{SVG_LEFT_X:.1}\" y=\"{bar_y:.1}\" width=\"{SVG_INNER_W:.1}\" height=\"{track_h:.1}\" rx=\"4\" fill=\"{}\"/>",
            pal.neutrals.surface_inset
        );
        let _ = writeln!(
            self.out,
            "  <rect x=\"{SVG_LEFT_X:.1}\" y=\"{bar_y:.1}\" width=\"{fill_w:.1}\" height=\"{track_h:.1}\" rx=\"4\" fill=\"{}\"/>",
            pal.telemetry.useful_compute
        );
        if let Some(p95) = p95_pct.filter(|v| v.is_finite()) {
            let p95_x = SVG_LEFT_X + SVG_INNER_W * (p95.clamp(0.0, 100.0) / 100.0);
            let _ = writeln!(
                self.out,
                "  <line x1=\"{p95_x:.1}\" y1=\"{:.1}\" x2=\"{p95_x:.1}\" y2=\"{:.1}\" stroke=\"{}\" stroke-width=\"1.5\"/>",
                bar_y - 2.0,
                bar_y + track_h + 2.0,
                pal.neutrals.text_primary
            );
        }
        self.y = bar_y + 20.0;
        let style = TextStyle::new(self.sans, 9.5, &pal.neutrals.text_muted);
        push_text(
            &mut self.out,
            SVG_LEFT_X,
            self.y,
            &style,
            "GPU utilization gauge (bar = mean, tick = p95)",
        );
    }
}

/// Renders the run receipt as a deterministic, self-contained SVG paper card
/// (`stats --receipt-svg <FILE>`).
#[must_use]
pub(crate) fn render_receipt_svg(model: &SingleRunReportModel, options: &ReceiptOptions) -> String {
    let view = build_receipt_view(model, options.co2_g_per_kwh);
    let full = options.layout == ReceiptLayout::Full;
    let scale = if full {
        &SVG_SCALE_FULL
    } else {
        &SVG_SCALE_SUMMARY
    };
    let tokens = design_tokens();
    let pal = &tokens.palettes.light;
    let sans = tokens.typography.sans.as_str();
    let mono = tokens.typography.mono.as_str();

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

    // Header: eyebrow and status pill, title and job id, time, hardware.
    let mut header = String::with_capacity(2048);
    let top_y = SVG_CARD_Y + scale.top_lead;
    let eyebrow_style = TextStyle::new(mono, scale.eyebrow, &pal.neutrals.text_secondary)
        .weight(700)
        .letter_spacing(1.2);
    push_text(
        &mut header,
        SVG_LEFT_X,
        top_y,
        &eyebrow_style,
        "HPC-COMPOSE · RUN RECEIPT",
    );
    let pill_status = truncate_chars(&view.status_label, scale.pill_status_chars);
    let pill_text = format!("{pill_glyph} {pill_status}");
    let pill_w = (pill_text.chars().count() as f64 * scale.pill_font * 0.65 + scale.pill_h * 0.9)
        .clamp(scale.pill_h * 3.7, scale.pill_max_w);
    let pill_x = SVG_RIGHT_X - pill_w;
    let _ = writeln!(
        header,
        "  <rect x=\"{pill_x:.1}\" y=\"{:.1}\" width=\"{pill_w:.1}\" height=\"{}\" rx=\"{}\" fill=\"{pill_bg}\"/>",
        top_y - scale.pill_h * 0.7,
        px(scale.pill_h),
        px(scale.pill_h / 2.0)
    );
    let pill_style = TextStyle::new(sans, scale.pill_font, pill_fg)
        .weight(700)
        .anchor(TextAnchor::Middle);
    push_text(
        &mut header,
        pill_x + pill_w / 2.0,
        top_y,
        &pill_style,
        &pill_text,
    );

    // The job id is never cut: the title shrinks, then truncates, to make room.
    let title_y = top_y + scale.title_lead;
    let job_tag = format!("job #{}", sanitize_inline(&view.job_id));
    let job_tag_w = display_columns(&job_tag) * scale.job_tag * MONO_ADVANCE_EM;
    let title_avail = (SVG_INNER_W - job_tag_w - 16.0).max(60.0);
    let title_size = fit_size(
        display_columns(&view.title),
        SANS_BOLD_ADVANCE_EM,
        title_avail,
        scale.title_min,
        scale.title,
    );
    let title_budget = (title_avail / (title_size * SANS_BOLD_ADVANCE_EM))
        .floor()
        .max(4.0) as usize;
    let title_style = TextStyle::new(sans, title_size, &pal.neutrals.text_primary).weight(700);
    push_text(
        &mut header,
        SVG_LEFT_X,
        title_y,
        &title_style,
        &truncate_display_width(&view.title, title_budget),
    );
    let job_style = TextStyle::new(mono, scale.job_tag, &pal.neutrals.text_secondary)
        .weight(600)
        .anchor(TextAnchor::End);
    push_text(&mut header, SVG_RIGHT_X, title_y, &job_style, &job_tag);

    let time_y = title_y + scale.meta_lead;
    let time_size = fit_size(
        display_columns(&view.run_time_label),
        MONO_ADVANCE_EM,
        SVG_INNER_W,
        scale.meta_min,
        scale.meta,
    );
    let time_budget = (SVG_INNER_W / (time_size * MONO_ADVANCE_EM)).floor() as usize;
    let time_style = TextStyle::new(mono, time_size, &pal.neutrals.text_secondary);
    push_text(
        &mut header,
        SVG_LEFT_X,
        time_y,
        &time_style,
        &truncate_display_width(&view.run_time_label, time_budget),
    );

    // The analysis window keeps its own line, shrunk before it is ever cut.
    let mut last_meta_y = time_y;
    if let Some(window) = &view.window_line {
        last_meta_y += scale.meta_lead * 0.8;
        let window_size = fit_size(
            display_columns(window),
            MONO_ADVANCE_EM,
            SVG_INNER_W,
            scale.meta_min * 0.8,
            scale.meta,
        );
        let window_budget = (SVG_INNER_W / (window_size * MONO_ADVANCE_EM)).floor() as usize;
        let window_style = TextStyle::new(mono, window_size, &pal.neutrals.text_secondary);
        push_text(
            &mut header,
            SVG_LEFT_X,
            last_meta_y,
            &window_style,
            &truncate_display_width(window, window_budget),
        );
    }

    let hw_y = last_meta_y + scale.hardware_lead;
    let hw_budget = (SVG_INNER_W / (scale.hardware * SANS_ADVANCE_EM)).floor() as usize;
    let hw_style = TextStyle::new(sans, scale.hardware, &pal.neutrals.text_muted);
    push_text(
        &mut header,
        SVG_LEFT_X,
        hw_y,
        &hw_style,
        &truncate_display_width(&view.hardware_line, hw_budget),
    );
    let mut last_header_y = hw_y;
    if let Some(detail) = &view.health_detail {
        last_header_y += scale.note_lead;
        let detail_size = fit_size(
            display_columns(detail),
            SANS_ADVANCE_EM,
            SVG_INNER_W,
            scale.note * 0.75,
            scale.note,
        );
        let detail_budget = (SVG_INNER_W / (detail_size * SANS_ADVANCE_EM)).floor() as usize;
        let detail_style = TextStyle::new(sans, detail_size, pill_fg).weight(700);
        push_text(
            &mut header,
            SVG_LEFT_X,
            last_header_y,
            &detail_style,
            &truncate_display_width(detail, detail_budget),
        );
    }

    // Body: the three headline groups, then the details in the full layout.
    let mut body = SvgBody {
        out: String::with_capacity(6144),
        y: last_header_y + scale.header_tail - scale.group_tail,
        scale,
        pal,
        mono,
        sans,
    };
    if !view.services.is_empty() {
        body.group(GROUP_WHAT_RAN);
        body.services(&view.services);
        if let Some(overflow) = &view.services_overflow {
            body.note(overflow);
        }
    }
    body.group(GROUP_WHAT_IT_COST);
    body.rows(&view.cost_rows);
    body.group(GROUP_HOW_MUCH_WAS_MEASURED);
    body.rows(&view.measured_rows);
    if let Some(note) = &view.measured_note {
        body.note(note);
    }
    if let Some(note) = &view.sampling_note {
        let wrap_cols = (SVG_INNER_W / (scale.note * SANS_ADVANCE_EM))
            .floor()
            .max(28.0) as usize;
        for line in wrap_note_lines(&note.text, wrap_cols) {
            body.note(&ReceiptNote {
                text: line,
                caution: note.caution,
            });
        }
    }
    if full {
        if !view.requested_vs_used_rows.is_empty() {
            body.group(GROUP_REQUESTED_VS_USED);
            body.rows(&view.requested_vs_used_rows);
        }
        let gauge_mean = view.gpu_util_mean_pct.filter(|v| v.is_finite());
        if !view.detail_rows.is_empty() || gauge_mean.is_some() {
            body.group(GROUP_DETAILS);
            body.rows(&view.detail_rows);
            if let Some(mean_pct) = gauge_mean {
                body.gauge(mean_pct, view.gpu_util_p95_pct);
            }
        }
        if !view.app_metrics.is_empty() {
            body.group("APP METRICS (APP-REPORTED)");
            for metric in &view.app_metrics {
                body.leader_row(&LeaderRow {
                    glyph: None,
                    label: &metric.name,
                    label_fill: &pal.neutrals.text_secondary,
                    label_weight: 400,
                    value: &metric.value,
                });
            }
        }
    }
    if full || view.findings_tone == FindingsTone::Warn {
        body.divider(scale.group_tail, &pal.neutrals.border_hairline);
        let finding_fill = match view.findings_tone {
            FindingsTone::Warn => pal.attention.degraded.label.as_str(),
            FindingsTone::Clear => pal.attention.healthy.label.as_str(),
            FindingsTone::Unchecked => pal.neutrals.text_muted.as_str(),
        };
        let finding_budget = (SVG_INNER_W / (scale.finding * SANS_ADVANCE_EM)).floor() as usize;
        let finding_style = TextStyle::new(sans, scale.finding, finding_fill).weight(600);
        for (idx, line) in view.findings_lines.iter().enumerate() {
            body.y += if idx == 0 {
                scale.finding_lead
            } else {
                scale.note_lead
            };
            push_text(
                &mut body.out,
                SVG_LEFT_X,
                body.y,
                &finding_style,
                &truncate_display_width(line, finding_budget),
            );
        }
    }

    // Footer: barcode and digests that identify the dataset behind the card.
    body.divider(scale.group_tail, &pal.neutrals.border_control);
    let barcode_y = body.y + 16.0;
    let barcode_w = 290.0;
    let center_x = SVG_CARD_X + SVG_CARD_W / 2.0;
    body.out.push_str(&render_barcode_rects(
        &view.dataset_short,
        center_x - barcode_w / 2.0,
        barcode_y,
        barcode_w,
        scale.barcode_h,
        &pal.neutrals.text_primary,
    ));
    let hash_y = barcode_y + scale.barcode_h + scale.hash_lead;
    let spaced_hex = view
        .dataset_short
        .as_bytes()
        .chunks(4)
        .filter_map(|chunk| std::str::from_utf8(chunk).ok())
        .collect::<Vec<_>>()
        .join(" ");
    let hash_style = TextStyle::new(mono, scale.hash, &pal.neutrals.text_secondary)
        .anchor(TextAnchor::Middle)
        .letter_spacing(1.1);
    push_text(
        &mut body.out,
        center_x,
        hash_y,
        &hash_style,
        &format!("SHA256 {spaced_hex}"),
    );
    let foot_y = hash_y + scale.foot_lead;
    let foot_meta = match &view.bundle_short {
        Some(bundle) => format!("bundle {bundle} · hpc-compose v{}", view.tool_version),
        None => format!("offline replay · hpc-compose v{}", view.tool_version),
    };
    let foot_style =
        TextStyle::new(sans, scale.foot, &pal.neutrals.text_muted).anchor(TextAnchor::Middle);
    push_text(&mut body.out, center_x, foot_y, &foot_style, &foot_meta);

    let card_h = foot_y + scale.bottom_pad - SVG_CARD_Y;
    let outer_h = SVG_CARD_Y + card_h + 18.0;
    let paper_path = receipt_paper_path(SVG_CARD_X, SVG_CARD_Y, SVG_CARD_W, card_h);

    let mut svg = String::with_capacity(header.len() + body.out.len() + 2048);
    let width_attr = format!("{SVG_OUTER_W:.0}");
    let height_attr = format!("{outer_h:.0}");
    let view_box = format!("0 0 {SVG_OUTER_W:.0} {outer_h:.0}");
    let aria_label = format!("hpc-compose run receipt for job {}", view.job_id);
    let title_text = format!(
        "hpc-compose Run Receipt — {} (job #{})",
        view.title, view.job_id
    );
    {
        let mut xml = XmlWriter::new(&mut svg);
        xml.open("", "svg")
            .attr("xmlns", "http://www.w3.org/2000/svg")
            .attr("width", &width_attr)
            .attr("height", &height_attr)
            .attr("viewBox", &view_box)
            .attr("role", "img")
            .attr("aria-label", &aria_label)
            .finish_open();
        xml.text_element("  ", "title", &[], &title_text, true);
    }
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
    if options.backdrop == ReceiptBackdrop::Tinted {
        let _ = writeln!(
            svg,
            "  <rect width=\"{SVG_OUTER_W:.0}\" height=\"{outer_h:.0}\" fill=\"{}\" rx=\"10\"/>",
            pal.neutrals.surface_base
        );
    }
    let _ = writeln!(
        svg,
        "  <path d=\"{paper_path}\" fill=\"#FCFBF8\" stroke=\"{}\" stroke-width=\"1\" filter=\"url(#receipt-shadow)\"/>",
        pal.neutrals.border_hairline
    );
    svg.push_str(&header);
    svg.push_str(&body.out);
    svg.push_str("</svg>\n");
    svg
}
