//! Render log rows, match indicators and scroll position.

use super::graph::service_lifecycle_lines;
use super::input::{LogViewMode, PaneFocus};
use super::logs::{count_log_matches, line_matches_query, log_line_at};
use super::model::{LogViewport, WatchFrameModel, job_is_queued};
use super::preferences::QuitAction;
use super::services::pane_title;
use super::text::{
    ANSI_RESET_ALL, fit_line, highlight_matches, pad_line, sanitize_plain_text, skip_cells,
    strip_ansi, truncate_cell, visible_width, wrap_cells, wrap_words,
};
use super::widgets::{
    Glyphs, PANEL_FRAME_INSET_X, PaneSize, PanelChrome, RenderStyle, framed_panel,
};
use crate::insight::files::{LogSeverity, log_severity};
use crate::job::observations::PsServiceRow;
use std::borrow::Cow;
use unicode_width::UnicodeWidthStr;

/// One display row of the log pane.
struct DisplayRow<'a> {
    line: usize,
    text: Cow<'a, str>,
    first: bool,
    wrapped: bool,
}

/// Layout and chrome options for rendering the log pane.
#[derive(Debug, Clone, Copy)]
pub(super) struct LogPaneOpts {
    pub(super) size: PaneSize,
    pub(super) rail: bool,
    pub(super) framed: bool,
}

#[derive(Debug, Clone, Copy)]
struct LogRowLayout {
    rail: bool,
    text_width: usize,
    content_width: usize,
}

#[derive(Debug, Clone, Copy)]
struct LogTitleContext<'a> {
    view: &'a LogViewport,
    total_lines: usize,
    clipped: bool,
    width: usize,
}

/// Renders the log pane. `opts.framed` puts the title in a rounded border;
/// otherwise the title takes the first row.
pub(super) fn render_logs_pane(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    opts: LogPaneOpts,
) -> (Vec<String>, LogViewport) {
    let PaneSize { width, height } = opts.size;
    let style = &m.style;
    if height == 0 {
        return (Vec::new(), LogViewport::default());
    }
    let framed = opts.framed && height >= 3 && width >= 8;
    let (content_width, rows_available) = if framed {
        (width - PANEL_FRAME_INSET_X, height - 2)
    } else {
        (width, height - 1)
    };
    let total_lines = m.logs.lines.len() + m.logs.partials.len();
    let gutter = if opts.rail { 2 } else { 0 };
    let text_width = content_width.saturating_sub(gutter).max(1);
    let row_layout = LogRowLayout {
        rail: opts.rail,
        text_width,
        content_width,
    };

    let mut body = Vec::with_capacity(rows_available);
    // Some line is cut at the pane edge: the title offers `w wrap`.
    let mut clipped = false;
    let mut view = LogViewport {
        visible_rows: rows_available,
        text_width,
        ..LogViewport::default()
    };
    if total_lines == 0 {
        if job_is_queued(&m.snapshot.scheduler) {
            body = queued_panel_lines(m, g, content_width, rows_available)
                .into_iter()
                .map(|line| fit_line(&line, content_width))
                .collect();
        } else {
            body.push(fit_line(
                &style.muted(&empty_log_message(
                    m.logs.view_mode,
                    selected,
                    m.archive_mode,
                )),
                content_width,
            ));
            // A recording without logs still knows when each service ran.
            if m.archive_mode && content_width >= LIFECYCLE_MIN_WIDTH {
                body.push(pad_line("", content_width));
                body.extend(
                    service_lifecycle_lines(m, content_width, g)
                        .iter()
                        .map(|line| fit_line(line, content_width)),
                );
            }
        }
    } else {
        let rows = log_display_rows(m, text_width);
        clipped = !m.logs.wrap
            && rows
                .iter()
                .any(|row| visible_width(&strip_ansi(&row.text)) > text_width);
        view.total_rows = rows.len();
        let visible = rows_available.min(rows.len());
        let start = paused_start_row(m, &rows, visible, view.max_scroll());
        view.scroll = rows.len() - visible - start;
        if visible > 0 {
            view.first_line = rows[start].line;
            view.first_row = rows[..start]
                .iter()
                .rev()
                .take_while(|row| row.line == view.first_line)
                .count();
            view.end_line = rows[start + visible - 1].line + 1;
        }
        let matching = |index: usize| {
            m.logs.query.is_some_and(|query| {
                line_matches_query(log_line_at(m.logs.lines, m.logs.partials, index), query)
            })
        };
        for row in &rows[start..start + visible] {
            body.push(render_log_row(m, row, matching(row.line), row_layout, g));
        }
    }
    body.truncate(rows_available);
    body.resize_with(rows_available, || pad_line("", content_width));

    let title = log_pane_title(
        m,
        selected,
        g,
        LogTitleContext {
            view: &view,
            total_lines,
            clipped,
            width,
        },
    );
    if framed {
        return (
            framed_panel(
                PanelChrome {
                    title: &title,
                    right: "",
                    focused: m.overlays.focus == PaneFocus::Logs,
                },
                body,
                opts.size,
                RenderStyle::new(g, style),
            ),
            view,
        );
    }
    let mut rows = vec![fit_line(&title, width)];
    rows.extend(body);
    (rows, view)
}

/// First display row of the pane. Following shows the end. Paused, the
/// anchored record stays on top whatever the pane size or wrapping (an
/// explicit scroll clears the anchor and counts rows from the end), and the
/// cursor line, if any, is kept on screen.
fn paused_start_row(
    m: &WatchFrameModel<'_>,
    rows: &[DisplayRow<'_>],
    visible: usize,
    max_scroll: usize,
) -> usize {
    let last_start = rows.len() - visible;
    if m.logs.follow {
        return last_start;
    }
    let Some(anchor) = m.logs.anchor else {
        return last_start - m.logs.scroll.min(max_scroll);
    };
    let first_row_of = |line: usize| {
        rows.iter()
            .position(|row| row.line >= line)
            .unwrap_or(rows.len())
    };
    let line_start = first_row_of(anchor.line);
    let line_rows = rows[line_start..]
        .iter()
        .take_while(|row| row.line == anchor.line)
        .count();
    let mut start = line_start + anchor.row.min(line_rows.saturating_sub(1));
    if let Some(cursor) = m.logs.cursor {
        let cursor_row = first_row_of(cursor);
        if cursor_row >= start + visible.max(1) {
            start = cursor_row + 1 - visible.max(1);
        } else if cursor_row < start {
            start = cursor_row;
        }
    }
    start.min(last_start)
}

fn log_display_rows<'a>(m: &'a WatchFrameModel<'_>, text_width: usize) -> Vec<DisplayRow<'a>> {
    let mut rows = Vec::with_capacity(m.logs.lines.len() + m.logs.partials.len());
    for (index, line) in m.logs.lines.iter().chain(m.logs.partials).enumerate() {
        if m.logs.wrap {
            let plain = strip_ansi(line);
            for (segment_index, segment) in wrap_cells(&plain, text_width).into_iter().enumerate() {
                rows.push(DisplayRow {
                    line: index,
                    text: Cow::Owned(segment),
                    first: segment_index == 0,
                    wrapped: true,
                });
            }
        } else {
            rows.push(DisplayRow {
                line: index,
                text: Cow::Borrowed(line.as_str()),
                first: true,
                wrapped: false,
            });
        }
    }
    rows
}

fn render_log_row(
    m: &WatchFrameModel<'_>,
    row: &DisplayRow<'_>,
    is_match: bool,
    layout: LogRowLayout,
    g: &Glyphs,
) -> String {
    let style = &m.style;
    let plain = strip_ansi(&row.text);
    let severity = if row.first {
        let full_line = log_line_at(m.logs.lines, m.logs.partials, row.line);
        log_severity(skip_cells(&strip_ansi(full_line), m.logs.prefix_cells))
    } else {
        None
    };
    let is_cursor = row.first && m.logs.cursor == Some(row.line);
    let query = m.logs.query.filter(|query| !query.is_empty());

    let content: String = if let Some(highlighted) =
        query.and_then(|query| highlight_matches(&plain, query, style))
    {
        highlighted
    } else if row.text.contains('\x1b') && style.color() {
        format!("{}{ANSI_RESET_ALL}", row.text)
    } else if !layout.rail {
        match severity {
            Some(LogSeverity::Error) => style.danger(&plain),
            Some(LogSeverity::Warn) => style.warning(&plain),
            None => plain.to_string(),
        }
    } else {
        plain.to_string()
    };
    let content = if !row.wrapped && visible_width(&plain) > layout.text_width {
        let marker_width = UnicodeWidthStr::width(g.more);
        format!(
            "{}{}",
            truncate_cell(&content, layout.text_width.saturating_sub(marker_width)),
            style.muted(g.more)
        )
    } else {
        content
    };
    if !layout.rail {
        return fit_line(&content, layout.content_width);
    }
    let marker = if is_cursor {
        style.info(g.cursor)
    } else if is_match && row.first {
        style.info("/")
    } else {
        match severity {
            Some(LogSeverity::Error) => style.danger("E"),
            Some(LogSeverity::Warn) => style.warning("W"),
            None => " ".to_string(),
        }
    };
    fit_line(&format!("{marker} {content}"), layout.content_width)
}

fn log_pane_title(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    ctx: LogTitleContext<'_>,
) -> String {
    let style = &m.style;
    let name = match m.logs.view_mode {
        LogViewMode::All => "all services".to_string(),
        LogViewMode::Selected => selected
            .map(|service| sanitize_plain_text(&service.service_name).into_owned())
            .unwrap_or_else(|| "-".to_string()),
    };
    let title = pane_title(
        style,
        &format!("Logs {} {name}", g.dot),
        m.overlays.focus == PaneFocus::Logs,
    );
    let mut parts = vec![title];
    // A replay's log never grows: its bottom is the end of the recording,
    // not a live tail being followed.
    parts.push(match (m.archive_mode, m.logs.follow) {
        (true, true) => style.muted("END OF RECORDED LOG"),
        (true, false) => style.warning("SCROLLED"),
        (false, true) => style.success("FOLLOW"),
        (false, false) => style.warning("PAUSED"),
    });
    // Each poll appends what every log gained since the last one, service
    // by service: adjacent merged lines need not be in time order.
    let order_note = parts.len();
    if m.logs.view_mode == LogViewMode::All {
        parts.push(style.muted(MERGED_ORDER_NOTE));
    }
    if !m.logs.follow && m.logs.unseen_while_paused > 0 {
        parts.push(style.warning(&format!("+{} new", m.logs.unseen_while_paused)));
    }
    if m.logs.wrap {
        parts.push("WRAP".to_string());
    } else if ctx.clipped {
        parts.push(style.muted("w wrap"));
    }
    if ctx.total_lines > 0 && ctx.view.end_line > ctx.view.first_line {
        parts.push(style.muted(&format!(
            "lines {}{}{} of {}",
            ctx.view.first_line + 1,
            g.dash,
            ctx.view.end_line,
            ctx.total_lines
        )));
    }
    if let Some(query) = m.logs.query.filter(|query| !query.is_empty()) {
        let count =
            count_log_matches(m.logs.lines, query) + count_log_matches(m.logs.partials, query);
        parts.push(style.info(&format!(
            "/{} {count} match{}",
            sanitize_plain_text(query),
            if count == 1 { "" } else { "es" }
        )));
    }
    if m.mouse_enabled {
        parts.push(style.muted("MOUSE"));
    }
    // A pane too narrow for the whole note keeps its short form, or none
    // rather than a cut `not …`; the parts after it are cut first.
    let frame_cells = 6;
    let fits = |parts: &[String]| {
        visible_width(&parts[..=order_note].join("  ")) + frame_cells <= ctx.width
    };
    if m.logs.view_mode == LogViewMode::All && !fits(&parts) {
        parts[order_note] = style.muted(MERGED_ORDER_NOTE_SHORT);
        if !fits(&parts) {
            parts.remove(order_note);
        }
    }
    parts.join("  ")
}

/// Below this width the lifecycle tracks are too short to read.
const LIFECYCLE_MIN_WIDTH: usize = 50;
const MERGED_ORDER_NOTE: &str = "arrival order, not time-sorted";
const MERGED_ORDER_NOTE_SHORT: &str = "not time-sorted";

/// Batch, the project's lynx, naps while the job waits.
const NAPPING_LYNX: [&str; 4] = [
    r"  /'\____/'\   z Z",
    r"  ( -    - ) z",
    r"  =\  ''  /=",
    r"    `----'",
];

/// Minimum content width required to draw `NAPPING_LYNX` without clipping.
const NAPPING_LYNX_MIN_WIDTH: usize = 18;

/// What the log pane shows while the job is queued: what it asked for and
/// what happens next. The header says why it waits, since when, and when
/// Slurm expects to start it. The lynx shows when there is room for it.
fn queued_panel_lines(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    rows: usize,
) -> Vec<String> {
    let prose_width = width.saturating_sub(2).max(1);
    let mut text = vec![String::new()];
    text.extend(request_lines(m.telemetry.requested_resources, g, width));
    for line in wrap_words("Logs appear here when the job starts.", prose_width) {
        text.push(format!("  {line}"));
    }
    if m.quit_action == QuitAction::Detach && !m.archive_mode {
        for line in wrap_words(
            "You can quit: the job keeps its place in the queue.",
            prose_width,
        ) {
            text.push(m.style.muted(&format!("  {line}")));
        }
    }
    if width >= NAPPING_LYNX_MIN_WIDTH && text.len() + NAPPING_LYNX.len() < rows {
        let lynx = NAPPING_LYNX.iter().map(|art| m.style.muted(art));
        text.splice(0..0, std::iter::once(String::new()).chain(lynx));
    }
    text
}

/// `Requested 2 GPUs · 8 CPUs`, continued below when the pane is narrow.
fn request_lines(request: &[String], g: &Glyphs, width: usize) -> Vec<String> {
    const LABEL: &str = "  Requested ";
    let mut lines: Vec<String> = Vec::new();
    for part in request {
        match lines.last_mut() {
            Some(line) if visible_width(line) + visible_width(part) + 3 <= width => {
                line.push_str(&format!(" {} {part}", g.dot));
            }
            Some(_) => {
                let indent = if width >= LABEL.len() + 6 {
                    " ".repeat(LABEL.len())
                } else {
                    "  ".to_string()
                };
                let avail = width.saturating_sub(indent.len()).max(1);
                for wrapped in wrap_words(part, avail) {
                    lines.push(format!("{indent}{wrapped}"));
                }
            }
            None => {
                let lead = format!("{LABEL}{part}");
                if visible_width(&lead) <= width {
                    lines.push(lead);
                } else {
                    let avail = width.saturating_sub(2).max(1);
                    for wrapped in wrap_words(&format!("Requested {part}"), avail) {
                        lines.push(format!("  {wrapped}"));
                    }
                }
            }
        }
    }
    lines
}

/// What an empty log pane says. A replay never promises output to come:
/// a log missing from the bundle was not recorded or was left out of it.
fn empty_log_message(mode: LogViewMode, selected: Option<&PsServiceRow>, archive: bool) -> String {
    match (mode, archive) {
        (LogViewMode::All, false) => "no service log lines yet".to_string(),
        (LogViewMode::All, true) => "no service log lines in this bundle".to_string(),
        (LogViewMode::Selected, _) => match selected {
            // Not recorded, or left out when the bundle was packed.
            Some(service) if !service.present && archive => format!(
                "no log for {} in this bundle",
                sanitize_plain_text(&service.service_name)
            ),
            Some(service) if !service.present => {
                format!(
                    "waiting for {} to write its log",
                    sanitize_plain_text(&service.service_name)
                )
            }
            Some(_) if archive => "the recorded log is empty".to_string(),
            Some(_) => "no log lines yet".to_string(),
            None => "no service selected".to_string(),
        },
    }
}
