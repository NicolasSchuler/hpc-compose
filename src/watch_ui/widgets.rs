//! Shared visual elements, display strings and width-aware labels.

use super::text::{fit_line, pad_line, truncate_cell, visible_width};
use crate::design_tokens::design_tokens;
use crate::term::StyleContext;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

/// A [`StyleContext`] token, passed to widgets drawn in a caller's color.
pub(super) type Tint = fn(&StyleContext, &str) -> String;

/// Horizontal cells spent by a [`framed_panel`]'s borders and 1-cell padding
/// (`│ ` on the left and ` │` on the right).
pub(super) const PANEL_FRAME_INSET_X: usize = 4;
/// Horizontal cells spent by a centered modal box's borders, inner padding,
/// and outer margin.
pub(super) const OVERLAY_FRAME_INSET_X: usize = 6;
/// Percentage threshold at which high-is-bad gauges switch to warning tone.
pub(super) const GAUGE_WARN_PERCENT: u64 = 75;
/// Percentage threshold at which high-is-bad gauges switch to danger tone.
pub(super) const GAUGE_DANGER_PERCENT: u64 = 90;

/// Glyph set chosen once per frame: UTF-8 on capable terminals, ASCII
/// otherwise.
#[derive(Debug, Clone, Copy)]
pub(super) struct Glyphs {
    pub(super) vbar: &'static str,
    pub(super) hbar: &'static str,
    pub(super) select: &'static str,
    pub(super) ok: &'static str,
    pub(super) busy: &'static str,
    pub(super) fail: &'static str,
    pub(super) warn: &'static str,
    pub(super) starting: &'static str,
    pub(super) dot: &'static str,
    /// En-dash separating numeric or time range bounds (`lines 1–20`, `+0:00–+5:00`).
    pub(super) dash: &'static str,
    pub(super) full: &'static str,
    pub(super) empty: &'static str,
    /// Filled gauge cell: half height, so gauges on adjacent rows stay apart.
    gauge_fill: &'static str,
    pub(super) more: &'static str,
    /// Points back at items that did not fit before the shown ones.
    pub(super) earlier: &'static str,
    pub(super) times: &'static str,
    pub(super) cursor: &'static str,
    pub(super) ellipsis: &'static str,
    pub(super) caret: &'static str,
    pub(super) box_tl: &'static str,
    pub(super) box_tr: &'static str,
    pub(super) box_bl: &'static str,
    pub(super) box_br: &'static str,
    pub(super) active: &'static str,
    pub(super) hatch: &'static str,
    pub(super) ge: &'static str,
    /// Marks an approximate statistic.
    pub(super) approx: &'static str,
    /// A value that is not stated (unknown, never zero).
    pub(super) none: &'static str,
    pub(super) ramp: [&'static str; 8],
    round_tl: &'static str,
    round_tr: &'static str,
    round_bl: &'static str,
    round_br: &'static str,
    /// Partial coverage in the node track.
    pub(super) shade: &'static str,
    /// Data-state badges: live, delayed, final, archive replay.
    pub(super) live: &'static str,
    pub(super) delayed: &'static str,
    pub(super) final_state: &'static str,
    pub(super) replay: &'static str,
    /// Footer keycap labels for vertical navigation and replay stepping.
    pub(super) nav_vertical: &'static str,
    pub(super) replay_step: &'static str,
}

impl Glyphs {
    pub(super) fn for_style(style: &StyleContext) -> Self {
        let tokens = design_tokens();
        let ok = if style.unicode() {
            style.glyph_ok()
        } else {
            tokens
                .glyphs
                .completed
                .tui_2col
                .as_deref()
                .unwrap_or_else(|| style.glyph_ok())
        };
        let fail = style.glyph_fail();
        let warn = style.glyph_warn();
        let starting = style.glyph_cached();
        let active = style.glyph_active();
        let delayed = style.glyph_waiting();
        let full = style.glyph_useful_compute();
        let shade = style.glyph_declared_idle();
        let hatch = style.glyph_not_observed();
        let ge = style.glyph_lower_bound();
        // Null placeholder matches `typography.null_placeholder` in Unicode and
        // stays `"--"` in ASCII so metric triples (`-- - -- - --`) remain distinct
        // from the `"-"` inline separator.
        let none = if style.unicode() {
            style.glyph_dash()
        } else {
            "--"
        };

        if style.unicode() {
            Self {
                vbar: "\u{2502}",
                hbar: "\u{2500}",
                select: "\u{25b8}",
                ok,
                busy: "\u{2026}",
                fail,
                warn,
                starting,
                dot: "\u{00b7}",
                dash: "\u{2013}",
                full,
                empty: "\u{2591}",
                gauge_fill: "\u{2584}",
                more: "\u{203a}",
                earlier: "\u{2039}",
                times: "\u{00d7}",
                cursor: "\u{25b6}",
                ellipsis: "\u{2026}",
                caret: "\u{258f}",
                box_tl: "\u{250c}",
                box_tr: "\u{2510}",
                box_bl: "\u{2514}",
                box_br: "\u{2518}",
                active,
                hatch,
                ge,
                approx: "\u{2248}",
                none,
                ramp: [
                    "\u{2581}", "\u{2582}", "\u{2583}", "\u{2584}", "\u{2585}", "\u{2586}",
                    "\u{2587}", "\u{2588}",
                ],
                round_tl: "\u{256d}",
                round_tr: "\u{256e}",
                round_bl: "\u{2570}",
                round_br: "\u{256f}",
                shade,
                live: active,
                delayed,
                final_state: "\u{25a0}",
                replay: "\u{25b6}",
                nav_vertical: "\u{2191}\u{2193}",
                replay_step: "\u{2190}/\u{2192}",
            }
        } else {
            Self {
                vbar: "|",
                hbar: "-",
                select: ">",
                ok,
                busy: "..",
                fail,
                warn,
                starting,
                dot: "-",
                dash: "-",
                full,
                empty: "-",
                gauge_fill: "=",
                more: ">",
                earlier: "<",
                times: "x",
                cursor: ">",
                ellipsis: "...",
                caret: "_",
                box_tl: "+",
                box_tr: "+",
                box_bl: "+",
                box_br: "+",
                active,
                hatch,
                ge,
                approx: "~",
                none,
                ramp: ["_", ".", ":", "-", "=", "+", "*", "#"],
                round_tl: "+",
                round_tr: "+",
                round_bl: "+",
                round_br: "+",
                shade,
                live: active,
                delayed,
                final_state: "#",
                replay: ">",
                nav_vertical: "j/k",
                replay_step: "[/]",
            }
        }
    }
}

/// Width and height of a TUI pane or framed panel in terminal cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PaneSize {
    pub(super) width: usize,
    pub(super) height: usize,
}

impl PaneSize {
    pub(super) const fn new(width: usize, height: usize) -> Self {
        Self { width, height }
    }
}

/// Glyph set and terminal style context paired for rendering a frame.
#[derive(Debug, Clone, Copy)]
pub(super) struct RenderStyle<'a> {
    pub(super) glyphs: &'a Glyphs,
    pub(super) style: &'a StyleContext,
}

impl<'a> RenderStyle<'a> {
    pub(super) const fn new(glyphs: &'a Glyphs, style: &'a StyleContext) -> Self {
        Self { glyphs, style }
    }
}

/// Header metadata and focus state for a [`framed_panel`].
#[derive(Debug, Clone, Copy)]
pub(super) struct PanelChrome<'a> {
    pub(super) title: &'a str,
    pub(super) right: &'a str,
    pub(super) focused: bool,
}

/// Draws `content` inside a rounded frame of exactly `size.width` × `size.height`
/// cells, with `chrome.title` (and an optional right-aligned label) in the top
/// border. A focused panel gets a highlighted border.
pub(super) fn framed_panel(
    chrome: PanelChrome<'_>,
    content: Vec<String>,
    size: PaneSize,
    rs: RenderStyle<'_>,
) -> Vec<String> {
    let PaneSize { width, height } = size;
    let g = rs.glyphs;
    let style = rs.style;
    if height == 0 {
        return Vec::new();
    }
    if height < 3 || width < 8 {
        // No room for borders: a title row, then the content.
        let mut rows = vec![fit_line(chrome.title, width)];
        rows.extend(content.into_iter().map(|line| fit_line(&line, width)));
        rows.truncate(height);
        rows.resize_with(height, || pad_line("", width));
        return rows;
    }
    let paint = |text: &str| {
        if chrome.focused {
            style.info(text)
        } else {
            style.muted(text)
        }
    };
    let inner = width - PANEL_FRAME_INSET_X;
    // `╭─ ` + title + ` ` + fill + ` right ` + `─╮`
    let available = width - 5;
    let mut right_part = if chrome.right.is_empty() {
        String::new()
    } else {
        format!(" {} ", chrome.right)
    };
    let mut budget = available.saturating_sub(1 + visible_width(&right_part));
    if budget < 4 {
        right_part.clear();
        budget = available.saturating_sub(1);
    }
    let title = ellipsize(chrome.title, budget, g);
    let fill = available.saturating_sub(visible_width(&title) + 1 + visible_width(&right_part));
    let mut rows = Vec::with_capacity(height);
    rows.push(format!(
        "{}{title} {}{right_part}{}",
        paint(&format!("{}{} ", g.round_tl, g.hbar)),
        paint(&g.hbar.repeat(fill)),
        paint(&format!("{}{}", g.hbar, g.round_tr)),
    ));
    let side = paint(g.vbar);
    for line in content.into_iter().take(height - 2) {
        rows.push(format!("{side} {} {side}", fit_line(&line, inner)));
    }
    while rows.len() < height - 1 {
        rows.push(format!("{side} {} {side}", pad_line("", inner)));
    }
    rows.push(paint(&format!(
        "{}{}{}",
        g.round_bl,
        g.hbar.repeat(width - 2),
        g.round_br
    )));
    rows
}

pub(super) fn hairline(width: usize, g: &Glyphs, style: &StyleContext) -> String {
    style.muted(&g.hbar.repeat(width))
}

/// Places `right` flush right after `left`, truncating `left` first.
pub(super) fn compose_left_right(left: &str, right: &str, width: usize) -> String {
    let right_width = visible_width(right);
    if right_width == 0 {
        return fit_line(left, width);
    }
    if right_width + 12 > width {
        return fit_line(left, width);
    }
    let left_budget = width - right_width - 1;
    let left = fit_line(left, left_budget);
    format!("{left} {right}")
}

/// Truncates to `width` cells, marking the cut with an ellipsis.
pub(super) fn ellipsize(value: &str, width: usize, g: &Glyphs) -> String {
    if visible_width(value) <= width {
        return value.to_string();
    }
    let marker_width = UnicodeWidthStr::width(g.ellipsis);
    if width <= marker_width {
        return truncate_cell(value, width);
    }
    format!(
        "{}{}",
        truncate_cell(value, width - marker_width),
        g.ellipsis
    )
}

/// The last `cells` terminal cells of plain `value`, never splitting a
/// grapheme.
fn tail_cells(value: &str, cells: usize) -> &str {
    let mut taken = 0usize;
    let mut start = value.len();
    for (offset, grapheme) in value.grapheme_indices(true).rev() {
        let width = UnicodeWidthStr::width(grapheme);
        if taken + width > cells {
            break;
        }
        taken += width;
        start = offset;
    }
    &value[start..]
}

/// Truncates plain `value` to `width` cells keeping its end, which is what
/// tells node names apart (`…cn0312`).
pub(super) fn ellipsize_start(value: &str, width: usize, g: &Glyphs) -> String {
    if visible_width(value) <= width {
        return value.to_string();
    }
    let marker_width = UnicodeWidthStr::width(g.ellipsis);
    if width <= marker_width {
        return tail_cells(value, width).to_string();
    }
    format!("{}{}", g.ellipsis, tail_cells(value, width - marker_width))
}

/// Truncates plain `value` to `width` cells in the middle, keeping its
/// start and, with twice the room, its distinguishing end
/// (`hpc-compose logs -f …/finetune/compose.yaml --service api`).
pub(super) fn ellipsize_middle(value: &str, width: usize, g: &Glyphs) -> String {
    if visible_width(value) <= width {
        return value.to_string();
    }
    let marker_width = UnicodeWidthStr::width(g.ellipsis);
    if width <= marker_width + 2 {
        return ellipsize(value, width, g);
    }
    let room = width - marker_width;
    let head = room / 3;
    let tail = room - head;
    format!(
        "{}{}{}",
        truncate_cell(value, head),
        g.ellipsis,
        tail_cells(value, tail)
    )
}

/// Shortens a shell command to `width` cells by cutting its longest word
/// (usually a path) in the middle, so options and the end of the path stay
/// readable (`hpc-compose logs -f /private/va…/finetune/compose.yaml
/// --job-id 4242137`); falls back to [`ellipsize_middle`] on the whole
/// command when that word alone cannot absorb the cut.
pub(super) fn ellipsize_command(command: &str, width: usize, g: &Glyphs) -> String {
    let total = visible_width(command);
    if total <= width {
        return command.to_string();
    }
    let excess = total - width;
    let longest = command
        .split(' ')
        .enumerate()
        .max_by_key(|(_, word)| visible_width(word));
    if let Some((index, word)) = longest {
        let word_width = visible_width(word);
        let marker = UnicodeWidthStr::width(g.ellipsis);
        if word_width >= excess + marker + 8 {
            let short = ellipsize_middle(word, word_width - excess, g);
            return command
                .split(' ')
                .enumerate()
                .map(|(position, part)| {
                    if position == index {
                        short.as_str()
                    } else {
                        part
                    }
                })
                .collect::<Vec<_>>()
                .join(" ");
        }
    }
    ellipsize_middle(command, width, g)
}

/// `603/640 GiB` of GPU memory, led by a warning glyph once at least 90% is
/// in use: the glyph carries the state and its colour, the numbers stay
/// plain.
pub(super) fn memory_usage_text(
    style: &StyleContext,
    percent: u64,
    text: &str,
    g: &Glyphs,
) -> String {
    if percent >= GAUGE_DANGER_PERCENT {
        format!("{} {text}", style.danger(g.warn))
    } else {
        text.to_string()
    }
}

/// `▄▄▄▄▄▄░░░░`: the filled cells in `tint`, the rest dimmed.
pub(super) fn gauge_bar(
    percent: u64,
    cells: usize,
    g: &Glyphs,
    style: &StyleContext,
    tint: Tint,
) -> String {
    let filled = (((percent.min(100) as usize * cells) + 50) / 100).min(cells);
    format!(
        "{}{}",
        tint(style, &g.gauge_fill.repeat(filled)),
        style.muted(&g.empty.repeat(cells - filled))
    )
}

pub(super) fn mib_to_gib(mib: u64) -> u64 {
    (mib + 512) / 1024
}

/// Joins priority-ordered segments up to `width` cells without slicing a
/// segment mid-token; appends `g.ellipsis` when lower-priority segments are dropped.
pub(super) fn fit_segments(
    segments: &[String],
    sep: &str,
    width: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> String {
    if segments.is_empty() || width == 0 {
        return String::new();
    }
    let sep_w = visible_width(sep);
    let ellipsis = style.muted(g.ellipsis);
    let ellipsis_w = visible_width(&ellipsis);
    let mut out = String::new();
    let mut used = 0usize;
    let mut dropped = false;
    for (idx, seg) in segments.iter().enumerate() {
        let seg_w = visible_width(seg);
        if idx == 0 {
            if seg_w <= width {
                out.push_str(seg);
                used = seg_w;
            } else {
                return ellipsize(seg, width, g);
            }
            continue;
        }
        let remaining_after = segments.len().saturating_sub(idx + 1);
        let reserve = if remaining_after > 0 {
            sep_w + ellipsis_w
        } else {
            0
        };
        if used + sep_w + seg_w + reserve <= width {
            out.push_str(sep);
            out.push_str(seg);
            used += sep_w + seg_w;
        } else {
            dropped = true;
            break;
        }
    }
    if dropped && used + sep_w + ellipsis_w <= width {
        out.push_str(sep);
        out.push_str(&ellipsis);
    }
    out
}

/// Compact durations for narrow columns: `45s`, `12m05`, `3h04`, `2d03`.
pub(super) fn format_compact_duration(seconds: u64) -> String {
    match seconds {
        0..=59 => format!("{seconds}s"),
        60..=3_599 => format!("{}m{:02}", seconds / 60, seconds % 60),
        3_600..=86_399 => format!("{}h{:02}", seconds / 3_600, (seconds % 3_600) / 60),
        _ => format!("{}d{:02}", seconds / 86_400, (seconds % 86_400) / 3_600),
    }
}
