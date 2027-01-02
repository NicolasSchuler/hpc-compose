//! Help, confirmations, evidence, file inventory, copy menu, and job picker overlays.

mod confirm;
mod copy;
mod evidence;
mod files;
mod help;
mod picker;

pub(super) use self::confirm::overlay_confirm;
pub(super) use self::copy::overlay_copy_menu;
#[cfg(test)]
pub(super) use self::evidence::collector_status_lines;
pub(super) use self::evidence::overlay_evidence;
pub(super) use self::files::overlay_files_drawer;
#[cfg(test)]
pub(super) use self::help::help_entries;
pub(super) use self::help::overlay_help;
pub(super) use self::picker::overlay_job_picker;

use super::text::{fit_line, pad_line, skip_cells, strip_ansi, truncate_cell, visible_width};
use super::widgets::{Glyphs, OVERLAY_FRAME_INSET_X, ellipsize};
use crate::term::StyleContext;

/// Rows and columns of the panes stay visible around a box with at least
/// this many cells beside it; a narrower strip would be clutter.
const OVERLAY_MIN_MARGIN: usize = 6;

/// Packs `segments` into overlay lines of at most `width` cells, joined by
/// `sep` and broken only between segments, so no statement is cut in two:
/// the first line is indented by two cells, continuation lines by four. A
/// segment wider than a line is ellipsized.
pub(super) fn segment_lines(
    segments: &[String],
    sep: &str,
    width: usize,
    g: &Glyphs,
) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = String::new();
    for segment in segments {
        if line.is_empty() {
            line = format!("  {}", ellipsize(segment, width.saturating_sub(2), g));
        } else if visible_width(&line) + visible_width(sep) + visible_width(segment) <= width {
            line.push_str(sep);
            line.push_str(segment);
        } else {
            lines.push(std::mem::take(&mut line));
            line = format!("    {}", ellipsize(segment, width.saturating_sub(4), g));
        }
    }
    if !line.is_empty() {
        lines.push(line);
    }
    lines
}

/// The `rows` rows of an overlay's `content` from row `scroll` on, with a row
/// saying how much is above or below instead of cutting silently, and the
/// scroll position used (clamped so the last page is full).
pub(super) fn scrolled_rows(
    content: Vec<String>,
    rows: usize,
    scroll: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> (Vec<String>, usize) {
    let total = content.len();
    if total <= rows {
        return (content, 0);
    }
    if rows < 3 {
        let first = scroll.min(total - rows);
        return (content.into_iter().skip(first).take(rows).collect(), first);
    }
    let first = scroll.min(total - (rows - 1));
    let mut out = Vec::with_capacity(rows);
    let mut room = rows;
    if first > 0 {
        out.push(style.muted(&format!("{} {first} more above", g.ellipsis)));
        room -= 1;
    }
    if total - first > room {
        room -= 1;
    }
    out.extend(content.into_iter().skip(first).take(room));
    let below = total - first - room;
    if below > 0 {
        out.push(style.muted(&format!(
            "{} {below} more below {} j/k scroll",
            g.ellipsis, g.dot
        )));
    }
    (out, first)
}

/// Draws a framed box centered over the body.
pub(super) fn place_box(
    body: &mut [String],
    frame: Vec<String>,
    box_width: usize,
    width: usize,
    style: &StyleContext,
) {
    let top = body.len().saturating_sub(frame.len()) / 2;
    let left = width.saturating_sub(box_width) / 2;
    for (row, line) in body.iter_mut().skip(top).zip(frame) {
        let (before, after) = if left < OVERLAY_MIN_MARGIN {
            (" ".repeat(left), String::new())
        } else {
            let plain = strip_ansi(row);
            let before = pad_line(&truncate_cell(&plain, left), left);
            let after = skip_cells(&plain, left + box_width);
            (style.muted(&before), style.muted(after))
        };
        *row = fit_line(&format!("{before}{line}{after}"), width);
    }
}

/// Wraps `content_lines` inside a bordered centered modal box over `body`.
pub(super) fn overlay_centered_box(
    mut body: Vec<String>,
    title: &str,
    content_lines: Vec<String>,
    g: &Glyphs,
    style: &StyleContext,
    width: usize,
) -> Vec<String> {
    let height = body.len();
    if height < 4 || width < 28 {
        let mut lines = content_lines
            .into_iter()
            .take(height)
            .map(|line| fit_line(&line, width))
            .collect::<Vec<_>>();
        lines.resize_with(height, || pad_line("", width));
        return lines;
    }
    let max_inner = width.saturating_sub(OVERLAY_FRAME_INSET_X);
    let inner = content_lines
        .iter()
        .map(|l| visible_width(l))
        .max()
        .unwrap_or(20)
        .max(visible_width(title) + 2)
        .min(max_inner);
    let box_width = inner + 4;
    let max_content = height.saturating_sub(2);
    let mut content = content_lines
        .into_iter()
        .take(max_content)
        .map(|line| fit_line(&line, inner))
        .collect::<Vec<_>>();
    if content.is_empty() {
        content.push(pad_line("", inner));
    }
    let title = ellipsize(title, box_width.saturating_sub(3), g);
    let top_fill = box_width.saturating_sub(2 + visible_width(&title) + 1);
    let mut frame = vec![format!(
        "{}{}{}{}{}",
        style.muted(g.box_tl),
        style.muted(g.hbar),
        style.heading(&title),
        style.muted(&g.hbar.repeat(top_fill)),
        style.muted(g.box_tr)
    )];
    for line in content {
        frame.push(format!(
            "{} {} {}",
            style.muted(g.vbar),
            line,
            style.muted(g.vbar)
        ));
    }
    frame.push(format!(
        "{}{}{}",
        style.muted(g.box_bl),
        style.muted(&g.hbar.repeat(box_width.saturating_sub(2))),
        style.muted(g.box_br)
    ));
    place_box(&mut body, frame, box_width, width, style);
    body
}
