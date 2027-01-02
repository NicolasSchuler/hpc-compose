//! Width-aware layout, truncation, and shrinking helpers for live progress rows.

use unicode_segmentation::UnicodeSegmentation;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::memory::format_binary_bytes;
use crate::term::StyleContext;

/// Width of the service-name column of a live prepare row. Longer names are
/// middle-ellipsized to it (keeping their distinctive end, such as `-17`), so a
/// long name never pushes the bytes and elapsed columns off the row.
pub(super) const SERVICE_NAME_COLUMN: usize = 14;

/// Above this many images the live display shows a row only for the service
/// being worked on; the header's `{pos}/{len} images` counts the rest instead
/// of one `waiting` row each filling the terminal.
pub(super) const MAX_IDLE_ROWS: usize = 6;

/// Columns a service row spends outside its message: the 4-space indent, the
/// name column, two separating spaces, and the 6-wide elapsed column.
pub(super) const SERVICE_ROW_OVERHEAD: usize = 4 + SERVICE_NAME_COLUMN + 1 + 1 + 6;

/// Maximum display columns kept from a streamed prepare tool output line.
const MAX_STEP_OUTPUT_WIDTH: usize = 100;

/// The service-name column text for a live prepare row.
pub(super) fn service_name_column(style: &StyleContext, name: &str) -> String {
    middle_ellipsis(style, name, SERVICE_NAME_COLUMN)
}

/// The message budget of a service row on a terminal `width` columns wide.
pub(super) fn service_message_budget(width: usize) -> usize {
    width.saturating_sub(SERVICE_ROW_OVERHEAD)
}

/// Builds a per-service progress message: `{phase} · {bytes} · {line}`.
/// Elapsed time is not part of the message; it is rendered by the bar's own
/// right-aligned `elapsed_compact` column. When `budget` is set, the whole
/// message fits in it: the streamed tool line is dropped first, the phase
/// shortened next and then dropped, so the byte count is the last field to
/// lose space on a narrow terminal.
pub(super) fn service_bar_message(
    style: &StyleContext,
    phase: &str,
    line: &str,
    bytes: u64,
    budget: Option<usize>,
) -> String {
    let separator = format!(" {} ", style.glyph_separator());
    let phase = if phase.is_empty() { "waiting" } else { phase };
    let written = bytes;
    let bytes = (written > 0).then(|| format!("{} written", format_binary_bytes(written)));
    let join = |parts: &[&str]| parts.join(&separator);
    let mut parts = vec![phase];
    if let Some(bytes) = bytes.as_deref() {
        parts.push(bytes);
    }
    let without_line = join(&parts);
    if !line.is_empty() {
        parts.push(line);
    }
    let full = join(&parts);
    let Some(budget) = budget else {
        return full;
    };
    if full.width() <= budget {
        return full;
    }
    if without_line.width() <= budget {
        let room = budget.saturating_sub(without_line.width() + separator.width());
        return if room >= 8 {
            format!(
                "{without_line}{separator}{}",
                truncate_to_width(style, line, room)
            )
        } else {
            without_line
        };
    }
    let Some(bytes) = bytes else {
        return middle_ellipsis(style, phase, budget);
    };
    // `without_line` overflows, so the phase cannot fit whole beside the bytes.
    // Keep a shortened phase only while at least one of its columns survives
    // next to the ellipsis; otherwise show the byte count alone.
    let phase_budget = budget.saturating_sub(bytes.width() + separator.width());
    if phase_budget > style.glyph_ellipsis().width() {
        let phase = middle_ellipsis(style, phase, phase_budget);
        format!("{phase}{separator}{bytes}")
    } else if bytes.width() <= budget {
        bytes
    } else {
        // Too narrow for `1.5 GiB written`: the size alone still reads.
        truncate_to_width(style, &format_binary_bytes(written), budget)
    }
}

/// Truncates `text` to at most `width` display columns, marking the cut. The
/// result is never wider than `width`, even when `width` is narrower than the
/// ellipsis itself.
pub(super) fn truncate_to_width(style: &StyleContext, text: &str, width: usize) -> String {
    if text.width() <= width {
        return text.to_string();
    }
    let ellipsis = style.glyph_ellipsis();
    if width < ellipsis.width() {
        return take_columns(ellipsis, width);
    }
    let mut out = take_columns(text, width - ellipsis.width());
    out.push_str(ellipsis);
    out
}

/// Shortens `text` to at most `width` display columns by replacing its middle
/// with an ellipsis, keeping the start and the (slightly longer) end: paths
/// keep their last directories and generated names their distinguishing
/// suffix. Never wider than `width`.
pub(super) fn middle_ellipsis(style: &StyleContext, text: &str, width: usize) -> String {
    if text.width() <= width {
        return text.to_string();
    }
    let ellipsis = style.glyph_ellipsis();
    if width < ellipsis.width() {
        return take_columns(ellipsis, width);
    }
    let room = width - ellipsis.width();
    let start = take_columns(text, room / 2);
    let end = take_last_columns(text, room - start.width());
    format!("{start}{ellipsis}{end}")
}

/// The longest suffix of `text` at most `width` display columns wide, measured
/// in a single reverse pass over extended grapheme clusters without starting
/// on a standalone zero-width combining mark or variation selector.
pub(super) fn take_last_columns(text: &str, width: usize) -> String {
    let mut taken = 0usize;
    let mut start = text.len();
    for (offset, grapheme) in text.grapheme_indices(true).rev() {
        let grapheme_width = grapheme.width();
        if taken + grapheme_width > width {
            break;
        }
        taken += grapheme_width;
        if grapheme.chars().next().and_then(UnicodeWidthChar::width) != Some(0) {
            start = offset;
        }
    }
    text[start..].to_string()
}

/// One field of a live status line: a prefix that always stays whole, its
/// text and, when the text may be middle-ellipsized to make room, the
/// narrowest the text may become.
pub(super) struct LiveField {
    prefix: String,
    text: String,
    min_columns: Option<usize>,
}

impl LiveField {
    pub(super) fn whole(text: impl Into<String>) -> Self {
        Self {
            prefix: String::new(),
            text: text.into(),
            min_columns: None,
        }
    }

    pub(super) fn shrinkable(text: impl Into<String>, min_columns: usize) -> Self {
        Self {
            prefix: String::new(),
            text: text.into(),
            min_columns: Some(min_columns),
        }
    }

    /// A field whose `prefix` stays whole while `text` may shrink.
    pub(super) fn shrinkable_after(
        prefix: impl Into<String>,
        text: impl Into<String>,
        min_columns: usize,
    ) -> Self {
        Self {
            prefix: prefix.into(),
            text: text.into(),
            min_columns: Some(min_columns),
        }
    }

    fn width(&self) -> usize {
        self.prefix.width() + self.text.width()
    }
}

/// Picks the first of `layouts` (most to least informative) that fits
/// `budget` columns when its fields are joined by a separator
/// `separator_width` columns wide, shrinking its shrinkable fields left to
/// right down to their minimum. Returns no fields when none fits. Callers keep
/// the values that must always stay readable, such as time left, out of the
/// layouts and subtract their width from `budget`, so those are never cut.
pub(super) fn first_fitting_layout(
    style: &StyleContext,
    layouts: Vec<Vec<LiveField>>,
    separator_width: usize,
    budget: usize,
) -> Vec<String> {
    for mut fields in layouts {
        let total = fields.iter().map(LiveField::width).sum::<usize>()
            + separator_width * fields.len().saturating_sub(1);
        let mut excess = total.saturating_sub(budget);
        for field in &mut fields {
            let Some(min_columns) = field.min_columns else {
                continue;
            };
            let width = field.text.width();
            let give = excess.min(width.saturating_sub(min_columns));
            if give > 0 {
                field.text = middle_ellipsis(style, &field.text, width - give);
                excess -= give;
            }
        }
        if excess == 0 {
            return fields
                .into_iter()
                .map(|field| format!("{}{}", field.prefix, field.text))
                .collect();
        }
    }
    Vec::new()
}

/// Columns a one-line step spinner (`step_style`) spends outside its message:
/// the spinner and its space, the step prefix, and a space plus the widest
/// compact elapsed value (`59m59s`).
pub(super) fn step_message_budget(width: usize, prefix: &str) -> usize {
    width.saturating_sub(2 + prefix.width() + 1 + 6)
}

/// The longest prefix of `text` at most `width` display columns wide, measured
/// in a single pass over extended grapheme clusters without splitting
/// combining sequences or variation-selector emoji.
pub(super) fn take_columns(text: &str, width: usize) -> String {
    let mut taken = 0usize;
    let mut end = 0usize;
    for (offset, grapheme) in text.grapheme_indices(true) {
        let grapheme_width = grapheme.width();
        if taken + grapheme_width > width {
            break;
        }
        taken += grapheme_width;
        end = offset + grapheme.len();
    }
    text[..end].to_string()
}

/// Caps a streamed prepare output line to [`MAX_STEP_OUTPUT_WIDTH`] display
/// columns using the stream's ASCII or UTF-8 ellipsis glyph.
pub(super) fn truncate_line(style: &StyleContext, line: &str) -> String {
    truncate_to_width(style, line, MAX_STEP_OUTPUT_WIDTH)
}
