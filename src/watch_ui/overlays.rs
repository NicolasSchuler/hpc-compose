//! Help, confirmations, evidence, file inventory and job selection.

use super::actions::{
    StopMode, command_hint_for_key_with_context, copy_key_is_live_only, copy_menu_command,
    stop_mode,
};
use super::charts::{
    floor_uptime_percent, job_is_cpu_only, live_uptime_for_model, ruler_label,
    sampler_interval_seconds,
};
use super::header::{
    evidence_note, evidence_value, fallback_terminal_summary_evidence, format_energy_compact,
    headline_segments,
};
use super::input::{ConfirmAction, CopyKey, WatchKey};
use super::jobs::{ListedJob, ListedJobState, same_job};
use super::logs::log_line_at;
use super::model::{WatchFrameModel, shown_findings};
use super::preferences::QuitAction;
use super::services::{FINDING_WRAP_MIN_WIDTH, service_viewport_start};
use super::telemetry::{WatchTelemetry, format_bytes_compact, telemetry_history_interval};
use super::text::{
    ANSI_RESET_ALL, fit_line, pad_line, sanitize_plain_text, skip_cells, strip_ansi, truncate_cell,
    visible_width, wrap_cells,
};
use super::widgets::{Glyphs, ellipsize, ellipsize_command, ellipsize_middle, framed_panel};
use crate::insight::files::{JobFileEntry, JobFilesInventory};
use crate::insight::patterns::{PatternFinding, PatternSeverity};
use crate::job::measurements::{
    AllocationEvidence, CollectorCoverageScope, CollectorCoverageSummary,
};
use crate::job::observations::PsServiceRow;
use crate::output::layout::format_age_seconds;
use crate::term::StyleContext;
use crate::time_util::{format_duration_human, format_gpu_time};
use unicode_width::UnicodeWidthStr;

/// One titled section of the keybinding help.
struct HelpGroup {
    title: &'static str,
    /// Which side of the two-column layout shows the group.
    right_column: bool,
    entries: Vec<(&'static str, &'static str)>,
}

/// Keybindings the help overlay lists, grouped by what they act on; restart
/// and stop only where the job supports them, and `q` in the words of its
/// action. Keys that differ only in case are named by what each one does in
/// its own group: `f` finds in LOGS while `F` lists files in ACTIONS.
fn help_groups(m: &WatchFrameModel<'_>) -> Vec<HelpGroup> {
    let mut nav = vec![
        ("Tab", "focus Services / Logs"),
        ("j k Up Down", "select / scroll"),
        ("1..9", "jump to service 1..9"),
        ("g G", "first / last"),
        ("Enter", "service details"),
        ("/", "filter services"),
        ("o", "sort: graph / triage"),
    ];
    if m.jobs.len() >= 2 {
        nav.push(("< > J", "prev / next / job list"));
    }
    let quit = if m.archive_mode || m.hold_state.is_some() {
        "exit"
    } else {
        match m.quit_action {
            QuitAction::Detach => "detach (job runs on)",
            QuitAction::StopJob => "stop job & quit",
        }
    };
    nav.extend([
        // Not a key: the table's abbreviated columns, spelled out.
        ("RST EXT", "restarts, last exit code"),
        ("Esc", "close / clear / unzoom"),
        ("q", quit),
    ]);
    let logs = vec![
        ("f", "find in logs (live)"),
        ("n N", "older / newer match"),
        ("e E", "older / newer error"),
        ("Space / p", "pause / follow logs"),
        ("PgUp PgDn", "page the log"),
        // A replay's log ends where the recording does.
        (
            "Home End",
            if m.archive_mode {
                "oldest / last recorded"
            } else {
                "oldest / live"
            },
        ),
        ("a", "this / all services"),
        ("w", "wrap long lines"),
        ("L", "open log in $PAGER"),
    ];
    let telemetry = vec![
        ("P", "cycle telemetry panel"),
        ("t", "telemetry window"),
        ("v", "quality: gaps, patterns"),
    ];
    let mut actions = vec![("D F", "service DAG / files")];
    if !m.readonly && !m.archive_mode && !m.snapshot.scheduler.terminal && m.hold_state.is_none() {
        match stop_mode(&m.snapshot.record, &m.snapshot.scheduler) {
            StopMode::Graceful => {
                actions.push(("r", "restart service (asks)"));
                actions.push(("c", "graceful stop (asks)"));
            }
            StopMode::Withdraw => actions.push(("c", "withdraw from queue (asks)")),
            StopMode::NotYet(_) => {}
        }
    }
    if !m.archive_mode {
        actions.push(("R", "refresh scheduler now"));
    }
    actions.extend([
        ("m", "mouse wheel / drag copy"),
        ("Ctrl-L", "redraw screen"),
    ]);
    // Copy keys only where they copy something: a replay has no cluster to
    // pull from or open a shell on (the copy menu and footer agree).
    let copy = if m.archive_mode {
        vec![
            ("y", "copy: l s d y"),
            ("d l s", "copy debug, logs, stats"),
            ("x", "copy export"),
            ("z", "zoom pane (clean copy)"),
        ]
    } else {
        vec![
            ("y", "copy: l a p s d h y"),
            ("d l s", "copy debug, logs, stats"),
            ("x X", "copy export / shell"),
            ("z", "zoom pane (clean copy)"),
        ]
    };
    [
        ("NAV", false, nav),
        ("LOGS", true, logs),
        ("TELEMETRY", true, telemetry),
        ("ACTIONS", false, actions),
        ("COPY", true, copy),
    ]
    .into_iter()
    .map(|(title, right_column, entries)| HelpGroup {
        title,
        right_column,
        entries,
    })
    .collect()
}

/// Every keybinding of [`help_groups`], in reading order.
#[cfg(test)]
pub(super) fn help_entries(m: &WatchFrameModel<'_>) -> Vec<(&'static str, &'static str)> {
    help_groups(m)
        .into_iter()
        .flat_map(|group| group.entries)
        .collect()
}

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

/// Splits plain `text` into lines of at most `width` cells at spaces; a
/// word longer than a line is split by cells.
fn wrap_words(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = String::new();
    for word in text.split_whitespace() {
        let word_width = UnicodeWidthStr::width(word);
        let line_width = UnicodeWidthStr::width(line.as_str());
        if !line.is_empty() && line_width + 1 + word_width <= width {
            line.push(' ');
            line.push_str(word);
            continue;
        }
        if !line.is_empty() {
            lines.push(std::mem::take(&mut line));
        }
        if word_width <= width {
            line.push_str(word);
        } else {
            let mut parts = wrap_cells(word, width.max(1));
            line = parts.pop().unwrap_or_default();
            lines.extend(parts);
        }
    }
    if !line.is_empty() || lines.is_empty() {
        lines.push(line);
    }
    lines
}

/// How the keybinding help is laid out.
#[derive(Debug, Clone, Copy)]
struct HelpShape {
    two_columns: bool,
    /// A blank row between groups.
    spaced: bool,
}

/// Lays the keybinding groups out within `max_inner` cells, each under a
/// titled rule, wrapping long actions under their own text. Returns the
/// content rows and the inner width, or `None` when an action would get
/// fewer than 12 cells.
fn help_layout(
    groups: &[HelpGroup],
    shape: HelpShape,
    max_inner: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> Option<(Vec<String>, usize)> {
    const GUTTER: usize = 2;
    let entries = || groups.iter().flat_map(|group| &group.entries);
    let key_width = entries()
        .map(|(key, _)| UnicodeWidthStr::width(*key))
        .max()
        .unwrap_or(1);
    let longest_action = entries()
        .map(|(_, action)| UnicodeWidthStr::width(*action))
        .max()
        .unwrap_or(1);
    let room = if shape.two_columns {
        max_inner.saturating_sub(GUTTER) / 2
    } else {
        max_inner
    };
    let column = (key_width + 1 + longest_action).min(room);
    let action_width = column.checked_sub(key_width + 1)?;
    if action_width < 12 {
        return None;
    }
    let mut columns = vec![Vec::new(); if shape.two_columns { 2 } else { 1 }];
    for group in groups {
        let lines = &mut columns[usize::from(shape.two_columns && group.right_column)];
        if shape.spaced && !lines.is_empty() {
            lines.push(pad_line("", column));
        }
        let rule = g.hbar.repeat(column - visible_width(group.title) - 1);
        lines.push(format!(
            "{} {}",
            style.info(group.title),
            style.muted(&rule)
        ));
        for (key, action) in &group.entries {
            for (index, part) in wrap_words(action, action_width).iter().enumerate() {
                let key = if index == 0 {
                    style.heading(&pad_line(key, key_width))
                } else {
                    " ".repeat(key_width)
                };
                lines.push(pad_line(&format!("{key} {part}"), column));
            }
        }
    }
    let rows = columns.iter().map(Vec::len).max().unwrap_or(0);
    let lines = (0..rows)
        .map(|row| {
            columns
                .iter()
                .map(|lines| {
                    lines
                        .get(row)
                        .cloned()
                        .unwrap_or_else(|| pad_line("", column))
                })
                .collect::<Vec<_>>()
                .join(&" ".repeat(GUTTER))
        })
        .collect();
    Some((lines, column * columns.len() + GUTTER * (columns.len() - 1)))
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

/// Below this width the help prefers one column of groups, when it fits.
const HELP_TWO_COLUMN_MIN_WIDTH: usize = 90;

/// Draws the grouped keybinding help as a framed box centered over the body:
/// two columns of groups on wide terminals or where one column is too tall,
/// else one. Long actions wrap instead of being cut, and a list taller than
/// the body scrolls.
pub(super) fn overlay_help(
    mut body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> (Vec<String>, usize) {
    let style = &m.style;
    let height = body.len();
    let groups = help_groups(m);
    let plain_lines = || {
        groups
            .iter()
            .flat_map(|group| {
                let entries = group
                    .entries
                    .iter()
                    .map(|(key, action)| format!("{} {action}", style.heading(key)));
                std::iter::once(style.info(group.title)).chain(entries)
            })
            .collect::<Vec<_>>()
    };
    if height < 5 || width < 30 {
        // No room for a frame: list the bindings from the scroll position.
        let (lines, scroll) = scrolled_rows(plain_lines(), height, m.overlay_scroll, g, style);
        let mut lines = lines
            .into_iter()
            .map(|line| fit_line(&line, width))
            .collect::<Vec<_>>();
        lines.resize_with(height, || pad_line("", width));
        return (lines, scroll);
    }
    let max_inner = width.saturating_sub(6);
    let max_rows = height - 2;
    let wide = width >= HELP_TWO_COLUMN_MIN_WIDTH;
    let layouts = [(wide, true), (wide, false), (!wide, true), (!wide, false)]
        .into_iter()
        .filter_map(|(two_columns, spaced)| {
            let shape = HelpShape {
                two_columns,
                spaced,
            };
            help_layout(&groups, shape, max_inner, g, style)
        })
        .collect::<Vec<_>>();
    let (mut content, inner) = layouts
        .iter()
        .find(|(lines, _)| lines.len() <= max_rows)
        .or_else(|| layouts.iter().min_by_key(|(lines, _)| lines.len()))
        .cloned()
        .unwrap_or_else(|| (plain_lines(), max_inner));
    let scroll;
    (content, scroll) = scrolled_rows(content, max_rows, m.overlay_scroll, g, style);
    let box_width = inner + 4;
    let title = ellipsize(" Keybindings ", box_width.saturating_sub(3), g);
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
            fit_line(&line, inner),
            style.muted(g.vbar)
        ));
    }
    frame.push(format!(
        "{}{}{}",
        style.muted(g.box_bl),
        style.muted(&g.hbar.repeat(box_width - 2)),
        style.muted(g.box_br)
    ));
    let top = (height - frame.len()) / 2;
    let left = width.saturating_sub(box_width) / 2;
    for (offset, line) in frame.into_iter().enumerate() {
        let row = &mut body[top + offset];
        *row = splice_row(row, left, &line, box_width, width);
    }
    (body, scroll)
}

/// Replaces `insert_width` cells of `row` starting at column `col`.
fn splice_row(row: &str, col: usize, insert: &str, insert_width: usize, width: usize) -> String {
    let left = pad_line(&truncate_cell(row, col), col);
    let suffix = skip_cells(&strip_ansi(row), col + insert_width).to_string();
    fit_line(&format!("{left}{ANSI_RESET_ALL}{insert}{suffix}"), width)
}

fn overlay_centered_box(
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
    let max_inner = width.saturating_sub(6);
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
    let top = height.saturating_sub(frame.len()) / 2;
    let left_pad = " ".repeat(width.saturating_sub(box_width) / 2);
    for (offset, row) in frame.into_iter().enumerate() {
        if let Some(slot) = body.get_mut(top + offset) {
            *slot = fit_line(&format!("{left_pad}{row}"), width);
        }
    }
    body
}

/// A confirmation's lines wrapped to one width: the action and its whole
/// target, the keys (both required), and the explanation that goes first
/// when rows are short.
struct ConfirmLines {
    target: Vec<String>,
    keys: Vec<String>,
    explanation: Vec<String>,
}

impl ConfirmLines {
    fn required_rows(&self) -> usize {
        self.target.len() + self.keys.len()
    }
}

/// The lines of a confirmation wrapped to `inner` cells: the action, the
/// whole target (service and job, and the cluster profile when the record
/// names one) and the keys. Nothing is cut: a long name wraps by cells.
fn confirm_lines(m: &WatchFrameModel<'_>, action: ConfirmAction, inner: usize) -> ConfirmLines {
    let style = &m.style;
    let inner = inner.max(1);
    let indent = if inner >= 12 { "  " } else { "" };
    let indented = |text: &str| {
        wrap_cells(text, inner.saturating_sub(indent.len()).max(1))
            .into_iter()
            .map(|part| format!("{indent}{part}"))
            .collect::<Vec<_>>()
    };
    let job_id = sanitize_plain_text(&m.snapshot.record.job_id);
    let mut target = Vec::new();
    let explanation = match action {
        ConfirmAction::RestartService => {
            let service = sanitize_plain_text(m.pending_confirm_service.unwrap_or(""));
            target.extend(wrap_words("Restart service", inner));
            target.extend(indented(&service));
            target.extend(wrap_words("in job", inner));
            target.extend(indented(&job_id));
            "Writes a restart request; the job keeps running."
        }
        ConfirmAction::GracefulCancel => {
            target.extend(wrap_words("Gracefully stop job", inner));
            target.extend(indented(&job_id));
            "SIGTERM, then artifacts and stage-out; does not call scancel."
        }
        ConfirmAction::WithdrawQueued => {
            target.extend(wrap_words("Withdraw queued job", inner));
            target.extend(indented(&job_id));
            "Leaves the queue before anything runs."
        }
    };
    if let Some(profile) = m.hint_context.profile.as_deref() {
        target.extend(wrap_words("on cluster profile", inner));
        target.extend(indented(&sanitize_plain_text(profile)));
    }
    let keys = match action {
        ConfirmAction::RestartService => "y restart   n/Esc keep",
        ConfirmAction::GracefulCancel => "y stop job   n/Esc keep",
        ConfirmAction::WithdrawQueued => "y withdraw   n/Esc keep",
    };
    let with_enter = format!("{keys}   (Enter ignored)");
    let keys = if visible_width(&with_enter) <= inner {
        vec![with_enter]
    } else {
        wrap_words(keys, inner)
    };
    ConfirmLines {
        target,
        keys: keys.iter().map(|line| style.warning(line)).collect(),
        explanation: wrap_words(explanation, inner)
            .iter()
            .map(|line| style.muted(line))
            .collect(),
    }
}

/// The shortest complete confirmation for a tiny screen: `Restart <service>`,
/// `in job <id>`, the profile when the record names one, and the keys, each
/// wrapped by cells so nothing is cut.
fn compact_confirm_lines(
    m: &WatchFrameModel<'_>,
    action: ConfirmAction,
    width: usize,
) -> Vec<String> {
    let style = &m.style;
    let width = width.max(1);
    let job_id = sanitize_plain_text(&m.snapshot.record.job_id);
    let mut lines = match action {
        ConfirmAction::RestartService => {
            let service = sanitize_plain_text(m.pending_confirm_service.unwrap_or(""));
            let mut lines = wrap_cells(&format!("Restart {service}"), width);
            lines.extend(wrap_cells(&format!("in job {job_id}"), width));
            lines
        }
        ConfirmAction::GracefulCancel => {
            wrap_words(&format!("Gracefully stop job {job_id}"), width)
        }
        ConfirmAction::WithdrawQueued => {
            wrap_words(&format!("Withdraw queued job {job_id}"), width)
        }
    };
    if let Some(profile) = m.hint_context.profile.as_deref() {
        lines.extend(wrap_cells(
            &format!("on {}", sanitize_plain_text(profile)),
            width,
        ));
    }
    let keys = match action {
        ConfirmAction::RestartService => "y restart n/Esc keep",
        ConfirmAction::GracefulCancel => "y stop n/Esc keep",
        ConfirmAction::WithdrawQueued => "y withdraw n/Esc keep",
    };
    lines.extend(
        wrap_words(keys, width)
            .iter()
            .map(|line| style.warning(line)),
    );
    lines
}

/// Draws the restart or graceful-stop confirmation over the body and says
/// whether it is fully readable: the action, the complete target and the
/// keys. The box is centered when it fits, else the lines take the whole
/// body without a frame. When even that cannot show the target, the body
/// says to enlarge the terminal and the result is `false`, so the session
/// dismisses the request instead of accepting a blind `y`.
pub(super) fn overlay_confirm(
    mut body: Vec<String>,
    m: &WatchFrameModel<'_>,
    action: ConfirmAction,
    g: &Glyphs,
    width: usize,
) -> (Vec<String>, bool) {
    let style = &m.style;
    let height = body.len();
    let title = match action {
        ConfirmAction::RestartService => " Confirm Restart ",
        ConfirmAction::GracefulCancel => " Confirm Graceful Stop ",
        ConfirmAction::WithdrawQueued => " Confirm Withdrawal ",
    };
    if action == ConfirmAction::RestartService && m.pending_confirm_service.is_none() {
        return (body, false);
    }
    // A framed box: borders and one cell of padding on each side.
    let framed_inner = width.saturating_sub(6).min(60);
    if width >= 28 && framed_inner >= 16 {
        let lines = confirm_lines(m, action, framed_inner);
        if lines.required_rows() + 2 <= height {
            let room = height - 2 - lines.required_rows();
            let mut content = lines.target;
            // The explanation and a spacer sit above the keys when they fit.
            if room > lines.explanation.len() {
                content.extend(lines.explanation);
                content.push(String::new());
            }
            content.extend(lines.keys);
            let inner = content
                .iter()
                .map(|line| visible_width(line))
                .max()
                .unwrap_or(0)
                .max(visible_width(title) + 2)
                .min(framed_inner);
            let content = content
                .into_iter()
                .map(|line| pad_line(&line, inner))
                .collect();
            return (
                overlay_centered_box(body, title, content, g, style, width),
                true,
            );
        }
    }
    // No frame: the whole width and height for the required lines, in the
    // labelled form or, when that is too tall, the compact one.
    let lines = confirm_lines(m, action, width);
    let content = if lines.required_rows() <= height {
        Some(
            lines
                .target
                .into_iter()
                .chain(lines.keys)
                .collect::<Vec<_>>(),
        )
    } else {
        Some(compact_confirm_lines(m, action, width)).filter(|lines| lines.len() <= height)
    };
    if let Some(content) = content {
        let top = (height - content.len()) / 2;
        for row in body.iter_mut() {
            *row = pad_line("", width);
        }
        for (offset, line) in content.into_iter().enumerate() {
            body[top + offset] = fit_line(&line, width);
        }
        return (body, true);
    }
    let message = wrap_words("Too small to show the target. Enlarge the terminal.", width);
    for (index, row) in body.iter_mut().enumerate() {
        let line = message.get(index).map_or("", String::as_str);
        *row = fit_line(&style.warning(line), width);
    }
    (body, false)
}

/// `gpu  ▲ gaps · nodes 2/2 · 27 degraded ticks · reason`: one collector's
/// status in plain words, the reason wrapped under it (at most two lines)
/// when the row is wider than `inner`. A running job says whether the
/// collector is incomplete right now, so a gap that has recovered does not
/// read as a current fault.
pub(super) fn collector_status_lines(
    summary: &CollectorCoverageSummary,
    running: bool,
    g: &Glyphs,
    style: &StyleContext,
    inner: usize,
) -> Vec<String> {
    let coverage = &summary.coverage;
    let incomplete_now = coverage.is_incomplete_now();
    let (mark, word) = if running {
        match (incomplete_now, coverage.degraded) {
            (true, _) => (style.warning(g.warn), "incomplete now"),
            (false, true) => (style.success(g.ok), "complete now, gaps earlier"),
            (false, false) => (style.success(g.ok), "complete"),
        }
    } else if coverage.degraded || incomplete_now {
        (style.warning(g.warn), "gaps")
    } else {
        (style.success(g.ok), "complete")
    };
    let mut parts = vec![format!("{mark} {word}")];
    parts.push(format!(
        "nodes {}/{}",
        coverage.observed_nodes, coverage.expected_nodes
    ));
    if coverage.scope == CollectorCoverageScope::BatchNode {
        parts.push("batch node only".to_string());
    }
    if let Some(ticks) = coverage.degraded_ticks.filter(|ticks| *ticks > 0) {
        parts.push(format!(
            "{ticks} degraded tick{}",
            if ticks == 1 { "" } else { "s" }
        ));
    }
    let collector = sanitize_plain_text(&summary.collector);
    let lead = format!("  {} ", pad_line(&collector, 5));
    let sep = format!(" {} ", g.dot);
    let line = format!("{lead}{}", parts.join(&sep));
    let Some(reason) = coverage.reason.as_deref().filter(|r| !r.trim().is_empty()) else {
        return vec![line];
    };
    let reason = sanitize_plain_text(reason);
    let one_line = format!("{line}{sep}{reason}");
    if visible_width(&one_line) <= inner {
        return vec![one_line];
    }
    // The reason wraps under the status rather than running off the box.
    let indent = visible_width(&lead);
    let mut lines = vec![line];
    let mut wrapped = wrap_words(&reason, inner.saturating_sub(indent).max(12));
    if wrapped.len() > 2 {
        wrapped.truncate(2);
        if let Some(last) = wrapped.last_mut() {
            last.push_str(g.ellipsis);
        }
    }
    lines.extend(
        wrapped
            .into_iter()
            .map(|part| format!("{}{}", " ".repeat(indent), style.muted(&part))),
    );
    lines
}

/// The quality overlay (`v`): telemetry uptime, sampling interval and chart
/// resolution, partial stretches, totals with their evidence class,
/// collector status, and the heuristic findings. A finished or archived run
/// states the shared derivation's numbers (the HTML report's); a live run
/// states its history so far in the same words.
pub(super) fn overlay_evidence(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    chart_seconds_per_column: Option<u64>,
) -> (Vec<String>, usize) {
    let style = &m.style;
    let inner = width.saturating_sub(6);
    let sep = format!(" {} ", g.dot);
    let running = !m.snapshot.scheduler.terminal && !m.archive_mode;
    let mut lines = Vec::new();
    lines.push(format!(
        "Job {}{sep}{}{}",
        sanitize_plain_text(&m.snapshot.record.job_id),
        sanitize_plain_text(&m.snapshot.scheduler.state),
        if m.archive_mode {
            format!("{sep}archive replay")
        } else {
            String::new()
        }
    ));
    lines.push(String::new());
    lines.push(style.heading("Telemetry"));
    let history = m.telemetry_history;
    let mut sampling = match m.finished {
        Some(run) => {
            lines.extend(segment_lines(
                &headline_segments(&run.headline, g),
                &sep,
                inner,
                g,
            ));
            Some(vec![format!(
                "sampled every {} ({} samples)",
                format_duration_human(run.headline.interval_seconds.max(1)),
                run.headline.sample_count
            )])
        }
        None => {
            let sampler = sampler_interval_seconds(m);
            match live_uptime_for_model(m) {
                Some(uptime) => {
                    let mut segments = vec![format!(
                        "telemetry uptime {}%",
                        floor_uptime_percent(uptime.percent, uptime.missing_seconds as f64)
                    )];
                    if uptime.largest_gap_seconds > 0 {
                        segments.push(format!(
                            "largest gap {}",
                            format_duration_human(uptime.largest_gap_seconds)
                        ));
                    }
                    // `no gaps` only when nothing is missing: ticks where
                    // part of the fleet reported are unobserved node-time.
                    if uptime.missing_seconds > 0 {
                        segments.push(format!(
                            "{} unobserved",
                            format_duration_human(uptime.missing_seconds)
                        ));
                    } else if uptime.percent < 100.0 {
                        segments.push("<1s unobserved".to_string());
                    } else if uptime.percent >= 100.0 && uptime.largest_gap_seconds == 0 {
                        segments.push("no gaps".to_string());
                    }
                    if let Some((reporting, expected)) =
                        m.telemetry.and_then(WatchTelemetry::node_coverage)
                    {
                        segments.push(format!("nodes {reporting}/{expected}"));
                    }
                    lines.extend(segment_lines(&segments, &sep, inner, g));
                }
                None => lines.push(style.muted("  no telemetry samples yet")),
            }
            sampler
                .map(|interval| vec![format!("sampled every {}", format_duration_human(interval))])
        }
    };
    if let Some(per_column) = chart_seconds_per_column {
        sampling.get_or_insert_with(Vec::new).push(format!(
            "charts: {} per column ({})",
            format_duration_human(per_column),
            m.telemetry_window.label()
        ));
    }
    if let Some(segments) = sampling {
        lines.extend(segment_lines(&segments, &sep, inner, g));
    }
    if let Some(run) = m.finished {
        const SHOWN_STRETCHES: usize = 3;
        for stretch in run.partial_stretches.iter().take(SHOWN_STRETCHES) {
            lines.push(format!(
                "  {} Partial telemetry ({} of {} nodes){sep}{}{}{}",
                style.warning(g.shade),
                stretch.observed_nodes,
                stretch.expected_nodes,
                ruler_label(stretch.start_rel_s),
                g.dash,
                ruler_label(stretch.end_rel_s),
            ));
        }
        if run.partial_stretches.len() > SHOWN_STRETCHES {
            lines.push(style.muted(&format!(
                "  +{} more partial stretches",
                run.partial_stretches.len() - SHOWN_STRETCHES
            )));
        }
        if !job_is_cpu_only(m) {
            let uptime = run.headline.telemetry_uptime_pct;
            let unobserved = run.headline.unobserved_seconds.unwrap_or(0.0);
            let total = |label: &str, value: Option<String>, evidence: AllocationEvidence| {
                let value =
                    evidence_value(value, evidence, g).unwrap_or_else(|| g.none.to_string());
                let mut segments = vec![format!("{label} {value}")];
                if evidence != AllocationEvidence::Complete {
                    segments.push(evidence_note(evidence, uptime, unobserved, g));
                }
                segment_lines(&segments, &sep, inner, g)
            };
            lines.extend(total(
                "GPU energy",
                run.energy_wh.map(format_energy_compact),
                run.energy_evidence,
            ));
            lines.extend(total(
                "Idle GPU time",
                run.idle_gpu_seconds.map(format_gpu_time),
                run.idle_evidence,
            ));
        }
    } else if !job_is_cpu_only(m)
        && let Some(telemetry) = m.telemetry
        && let Some(summary) = telemetry.terminal_summary.as_ref()
    {
        let (energy_ev, idle_ev) = fallback_terminal_summary_evidence(summary, telemetry);
        let unobserved = summary.gap_seconds.unwrap_or(0) as f64;
        let total = |label: &str, value: Option<String>, evidence: AllocationEvidence| {
            let value = evidence_value(value, evidence, g)?;
            let mut segments = vec![format!("{label} {value}")];
            if evidence != AllocationEvidence::Complete {
                segments.push(evidence_note(evidence, summary.uptime_pct, unobserved, g));
            }
            Some(segment_lines(&segments, &sep, inner, g))
        };
        if let Some(rows) = total(
            "GPU energy",
            summary.gpu_energy_wh.map(format_energy_compact),
            energy_ev,
        ) {
            lines.extend(rows);
        }
        if let Some(rows) = total(
            "Idle GPU time",
            summary
                .gpu_idle_seconds
                .map(|idle| format_gpu_time(idle as f64)),
            idle_ev,
        ) {
            lines.extend(rows);
        }
    }

    lines.push(String::new());
    lines.push(style.heading("Collectors"));
    match m.telemetry {
        Some(telemetry) if !telemetry.collector_coverages.is_empty() => {
            for summary in &telemetry.collector_coverages {
                lines.extend(collector_status_lines(summary, running, g, style, inner));
            }
            if let Some(watchdog) = telemetry.watchdog_summary.as_deref() {
                lines.push(format!(
                    "  {} watchdog: {}",
                    style.warning(g.warn),
                    sanitize_plain_text(watchdog)
                ));
            }
        }
        Some(_) => lines.push(style.muted("  no collector status recorded yet")),
        None => lines.push(style.muted("  no telemetry recorded for this run")),
    }

    lines.push(String::new());
    lines.push(style.heading(if m.finished.is_some() || !running {
        "Patterns (heuristic, whole run)"
    } else {
        "Patterns (heuristic, run so far)"
    }));
    let findings = shown_findings(m);
    let pattern_lines = |wrap: bool| {
        let mut out = Vec::new();
        if findings.is_empty() {
            out.push(style.muted(if m.finished.is_none() && history.len() < 3 {
                "  needs at least 3 telemetry samples"
            } else {
                "  none detected"
            }));
            return out;
        }
        // Without room to wrap, each finding takes its one-line form.
        let width = if wrap {
            inner
        } else {
            inner.min(FINDING_WRAP_MIN_WIDTH - 1)
        };
        out.extend(pattern_finding_lines(findings, g, style, width));
        let interval = m.finished.map_or_else(
            || telemetry_history_interval(history, sampler_interval_seconds(m)),
            |run| run.pattern_interval_seconds,
        );
        out.push(style.muted(&format!(
            "  read at {} resolution: dips shorter than {} do not show",
            format_duration_human(interval.max(1)),
            format_duration_human(interval.max(1) * 2)
        )));
        out
    };
    // Commands keep their distinguishing end when they have to be cut.
    let command_room = inner.saturating_sub(8);
    let commands = [
        String::new(),
        style.muted(&format!(
            "Stats:  {}",
            ellipsize_command(
                &sanitize_plain_text(&m.hint_context.format_command(
                    "stats",
                    Some(&m.snapshot.record.job_id),
                    &[]
                )),
                command_room,
                g
            )
        )),
        style.muted(&format!(
            "Export: {}",
            ellipsize_command(
                &sanitize_plain_text(&command_hint_for_key_with_context(
                    WatchKey::ExportHint,
                    &m.snapshot.record,
                    None,
                    m.hint_context,
                )),
                command_room,
                g
            )
        )),
    ];
    let close = style.muted("Press v or Esc to close.");
    // The box shrinks to its height: wrapped summaries give way to their
    // one-line forms, then the commands go, before anything is cut.
    let rows = body.len().saturating_sub(2);
    let assemble = |wrap: bool, with_commands: bool| {
        let mut assembled = lines.clone();
        assembled.extend(pattern_lines(wrap));
        if with_commands {
            assembled.extend(commands.iter().cloned());
        }
        assembled.push(close.clone());
        assembled
    };
    // The full form scrolls when no shorter form fits; nothing is cut.
    let assembled = [(true, true), (false, true), (false, false)]
        .into_iter()
        .map(|(wrap, with_commands)| assemble(wrap, with_commands))
        .find(|assembled| assembled.len() <= rows)
        .unwrap_or_else(|| assemble(true, true));
    let (assembled, scroll) = scrolled_rows(assembled, rows, m.overlay_scroll, g, style);
    (
        overlay_centered_box(
            body,
            " Data Quality & Patterns ",
            assembled,
            g,
            style,
            width,
        ),
        scroll,
    )
}

/// One group of the files drawer: logs, one artifact bundle, artifact files
/// no bundle names, telemetry, or the batch script.
struct FileGroup<'a> {
    title: String,
    entries: Vec<&'a JobFileEntry>,
    /// Files of the group the inventory counted but did not list.
    unlisted: usize,
}

/// Groups the inventory in its own order: logs, each artifact bundle with
/// its files, artifact files no bundle names, telemetry, the batch script.
fn file_groups<'a>(inventory: &'a JobFilesInventory, g: &Glyphs) -> Vec<FileGroup<'a>> {
    fn push<'a>(groups: &mut Vec<FileGroup<'a>>, title: String, entry: Option<&'a JobFileEntry>) {
        if groups.last().is_none_or(|group| group.title != title) {
            groups.push(FileGroup {
                title,
                entries: Vec::new(),
                unlisted: 0,
            });
        }
        if let (Some(entry), Some(group)) = (entry, groups.last_mut()) {
            group.entries.push(entry);
        }
    }
    let mut groups: Vec<FileGroup<'a>> = Vec::new();
    // The bundle whose files follow, while they do.
    let mut open_bundle: Option<String> = None;
    for entry in &inventory.entries {
        match entry.kind {
            "log" => push(&mut groups, "Logs".to_string(), Some(entry)),
            "bundle" => {
                let name = entry.bundle.as_deref().unwrap_or(entry.label.as_str());
                let safe_name = sanitize_plain_text(name);
                let mut title = format!("Artifacts {} {safe_name}", g.dot);
                if let Some(size) = entry.size_bytes {
                    title.push_str(&format!(" {} {}", g.dot, format_bytes_compact(size)));
                }
                open_bundle = Some(name.to_string());
                push(&mut groups, title, None);
            }
            "artifact" => match entry.bundle.as_deref() {
                Some(name) if open_bundle.as_deref() == Some(name) => {
                    if let Some(group) = groups.last_mut() {
                        group.entries.push(entry);
                    }
                }
                Some(name) => {
                    open_bundle = None;
                    push(
                        &mut groups,
                        format!("Artifacts {} {}", g.dot, sanitize_plain_text(name)),
                        Some(entry),
                    );
                }
                None => {
                    open_bundle = None;
                    push(
                        &mut groups,
                        format!("Artifacts {} not in a bundle", g.dot),
                        Some(entry),
                    );
                }
            },
            "telemetry" => push(&mut groups, "Telemetry".to_string(), Some(entry)),
            "script" => push(&mut groups, "Batch script".to_string(), Some(entry)),
            _ => push(&mut groups, "Other".to_string(), Some(entry)),
        }
        if !matches!(entry.kind, "bundle" | "artifact") {
            open_bundle = None;
        }
    }
    // Artifact files beyond the listing cap come after the listed ones.
    if inventory.omitted_artifact_files > 0 {
        let last_artifacts = groups
            .iter()
            .rposition(|group| group.title.starts_with("Artifacts"));
        match last_artifacts {
            Some(index) => groups[index].unlisted += inventory.omitted_artifact_files,
            None => groups.push(FileGroup {
                title: "Artifacts".to_string(),
                entries: Vec::new(),
                unlisted: inventory.omitted_artifact_files,
            }),
        }
    }
    groups
}

/// `✗ 2 · ▲ 14`: error and warning lines of a log; `none` when both were
/// counted and are zero (a dash would read as unknown), blank when nothing
/// was counted.
fn log_line_counts(entry: &JobFileEntry, g: &Glyphs, style: &StyleContext) -> String {
    let errors = entry.error_lines.unwrap_or(0);
    let warnings = entry.warning_lines.unwrap_or(0);
    if entry.error_lines.is_none() && entry.warning_lines.is_none() {
        return String::new();
    }
    if errors == 0 && warnings == 0 {
        return style.muted("none");
    }
    let mut parts = Vec::new();
    if errors > 0 {
        parts.push(format!("{} {errors}", style.danger(g.fail)));
    }
    if warnings > 0 {
        parts.push(format!("{} {warnings}", style.warning(g.warn)));
    }
    parts.join(&format!(" {} ", style.muted(g.dot)))
}

/// Bottom drawer listing the job's files grouped as logs, artifacts by
/// bundle, telemetry, and the batch script, with sizes, SHA-256 prefixes,
/// error and warning counts of logs, `+N more` per group, and
/// ready-to-copy commands (`F`).
pub(super) fn overlay_files_drawer(
    mut body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> (Vec<String>, usize) {
    const SIZE: usize = 9;
    const DIGEST: usize = 12;
    let style = &m.style;
    let height = body.len();
    if height < 4 {
        return (body, 0);
    }
    let inner = width.saturating_sub(4);
    let drawer_height = height.min((height * 3 / 5).max(8));
    let rows = drawer_height.saturating_sub(2);

    let mut commands = Vec::new();
    let mut content = Vec::new();
    let mut right = String::new();
    match m.files {
        None => content.push(style.muted("no file inventory loaded")),
        Some(inventory) => {
            let total = inventory.entries.len() + inventory.omitted_artifact_files;
            right = format!("{total} entr{}", if total == 1 { "y" } else { "ies" });
            let label_width = inventory
                .quick_commands
                .iter()
                .map(|(label, _)| visible_width(label))
                .max()
                .unwrap_or(0);
            // Commands keep their distinguishing end when they have to be cut.
            let command_width = inner.saturating_sub(label_width + 1);
            commands = inventory
                .quick_commands
                .iter()
                .map(|(label, command)| {
                    format!(
                        "{} {}",
                        style.muted(&pad_line(&sanitize_plain_text(label), label_width)),
                        ellipsize_command(&sanitize_plain_text(command), command_width, g)
                    )
                })
                .collect();
            if inventory.entries.is_empty() && inventory.omitted_artifact_files == 0 {
                content.push(style.muted("no files recorded for this job yet"));
            } else {
                let groups = file_groups(inventory, g);
                // Logs carry error and warning counts in a column of their
                // own, headed `✗ · ▲`.
                let counts_label = format!("{} {} {}", g.fail, g.dot, g.warn);
                let counts = groups
                    .iter()
                    .flat_map(|group| group.entries.iter())
                    .map(|entry| visible_width(&log_line_counts(entry, g, style)))
                    .max()
                    .unwrap_or(0);
                let counts = if counts > 0 {
                    counts.max(visible_width(&counts_label))
                } else {
                    0
                };
                // As wide as the longest path, so sizes sit next to names.
                let longest_path = groups
                    .iter()
                    .flat_map(|group| group.entries.iter())
                    .map(|entry| visible_width(&sanitize_plain_text(&entry.relative_path)))
                    .max()
                    .unwrap_or(4)
                    .max(4);
                let path_width = inner
                    .saturating_sub(
                        2 + 1 + SIZE + 1 + DIGEST + if counts > 0 { counts + 1 } else { 0 },
                    )
                    .min(longest_path)
                    .max(8);
                let counts_header = if counts > 0 {
                    format!(" {counts_label}")
                } else {
                    String::new()
                };
                content.push(style.muted(&format!(
                    "  {} {} {}{counts_header}",
                    pad_line("PATH", path_width),
                    pad_line("SIZE", SIZE),
                    pad_line("SHA-256", DIGEST),
                )));
                // Every listed file has a row; the list scrolls instead of
                // folding files into `+N more`.
                for group in &groups {
                    let files = group.entries.len() + group.unlisted;
                    content.push(format!(
                        "{} {}",
                        style.heading(&group.title),
                        style.muted(&format!("({files})"))
                    ));
                    for entry in &group.entries {
                        let size = entry
                            .size_bytes
                            .map_or_else(|| "-".to_string(), format_bytes_compact);
                        let digest = entry.sha256.as_deref().map_or_else(
                            || "-".to_string(),
                            |sha| truncate_cell(&sanitize_plain_text(sha), DIGEST),
                        );
                        let safe_path = sanitize_plain_text(&entry.relative_path);
                        let mut row = format!(
                            "  {} {} {}",
                            pad_line(&ellipsize_middle(&safe_path, path_width, g), path_width),
                            pad_line(&size, SIZE),
                            style.muted(&pad_line(&digest, DIGEST)),
                        );
                        let counts = log_line_counts(entry, g, style);
                        if !counts.is_empty() {
                            row.push(' ');
                            row.push_str(&counts);
                        }
                        content.push(row);
                    }
                    if group.unlisted > 0 {
                        // The inventory counted these without listing them.
                        content.push(style.muted(&format!(
                            "  +{} not listed by the inventory",
                            group.unlisted
                        )));
                    }
                }
            }
        }
    }
    if !commands.is_empty() {
        content.push(style.heading("Commands (y opens the copy menu)"));
        content.extend(commands);
    }
    let (content, scroll) = scrolled_rows(content, rows, m.overlay_scroll, g, style);
    let title = style.heading(&format!(
        "Files, Artifacts & Logs {} job {}",
        g.dot,
        sanitize_plain_text(&m.snapshot.record.job_id)
    ));
    let right = if right.is_empty() {
        "F close".to_string()
    } else {
        format!("{right} {} F close", g.dot)
    };
    let drawer = framed_panel(
        &title,
        &style.muted(&right),
        content,
        width,
        drawer_height,
        true,
        g,
        style,
    );
    let top = height - drawer_height;
    body.truncate(top);
    body.extend(drawer);
    (body, scroll)
}

pub(super) fn overlay_copy_menu(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    const LABEL: usize = 10;
    let style = &m.style;
    let service = selected.map(|service| service.service_name.as_str());
    let preview_width = width.saturating_sub(6 + 2 + LABEL + 1).clamp(16, 96);
    let mut lines = Vec::new();
    for (key, label, copy_key) in [
        ("l", "logs", CopyKey::Logs),
        ("a", "artifacts", CopyKey::Artifacts),
        ("p", "pull", CopyKey::Pull),
        ("s", "stats", CopyKey::Stats),
        ("d", "debug", CopyKey::Debug),
        ("h", "shell", CopyKey::Shell),
    ] {
        // An archive replay lists only the keys that copy something there,
        // as its footer and help do.
        if m.archive_mode && copy_key_is_live_only(copy_key) {
            continue;
        }
        let command =
            copy_menu_command(copy_key, &m.snapshot.record, service, m.hint_context, false);
        let row = match command {
            Ok((command, _)) => format!(
                "{} {} {}",
                style.heading(key),
                pad_line(label, LABEL),
                ellipsize_command(&sanitize_plain_text(&command), preview_width, g)
            ),
            Err(reason) => format!(
                "{} {} {}",
                style.muted(key),
                style.muted(&pad_line(label, LABEL)),
                style.muted(&ellipsize(reason, preview_width, g))
            ),
        };
        lines.push(row);
    }
    // The line `y` copies is named for what it is: the cursor line, the
    // newest line on screen while paused, or the latest line.
    let copy_target = m.log_copy.or_else(|| {
        let total = m.log_lines.len() + m.log_partials.len();
        (total > 0).then(|| match m.log_cursor {
            Some(cursor) => (cursor.min(total - 1), "cursor line"),
            None => (total - 1, "latest line"),
        })
    });
    let (log_label, log_preview) = match copy_target {
        None => ("log line", style.muted("no log lines yet")),
        Some((index, label)) => {
            let line = strip_ansi(log_line_at(m.log_lines, m.log_partials, index));
            (
                label,
                style.muted(&ellipsize(line.trim_end(), preview_width, g)),
            )
        }
    };
    lines.push(format!(
        "{} {} {log_preview}",
        style.heading("y"),
        pad_line(log_label, LABEL.max(visible_width(log_label)))
    ));
    lines.push(String::new());
    lines.push(style.muted(&format!("copies via OSC 52 {} Esc cancels", g.dot)));
    overlay_centered_box(body, " Copy to clipboard ", lines, g, style, width)
}

/// The `J` job picker: every tracked job with its state; the cursor row is
/// highlighted and the watched job is marked.
pub(super) fn overlay_job_picker(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    let style = &m.style;
    let current = &m.snapshot.record;
    // Jobs of different projects or cluster profiles say where they ran: a
    // numeric ID alone can repeat across clusters.
    let place = |job: &ListedJob| {
        let project = job
            .record
            .compose_file
            .parent()
            .and_then(|dir| dir.file_name())
            .map(|dir| dir.to_string_lossy().into_owned())
            .unwrap_or_default();
        match job.record.cluster_profile.as_deref() {
            Some(profile) => format!("{project}@{profile}"),
            None => project,
        }
    };
    let places = m.jobs.iter().map(place).collect::<Vec<_>>();
    let show_place = places.iter().any(|place| *place != places[0]);
    let place_width = if show_place {
        places
            .iter()
            .map(|place| visible_width(&sanitize_plain_text(place)))
            .max()
            .unwrap_or(0)
            .min(24)
    } else {
        0
    };
    let id_width = m
        .jobs
        .iter()
        .map(|job| visible_width(&sanitize_plain_text(&job.record.job_id)))
        .max()
        .unwrap_or(5);
    let name_width = m
        .jobs
        .iter()
        .map(|job| visible_width(&sanitize_plain_text(&job.name)))
        .max()
        .unwrap_or(4)
        .min(24);
    // Two frame rows plus the blank and hint rows below the list, and the
    // route to the full list when this one is cut.
    let below = 4 + usize::from(m.jobs_total > m.jobs.len());
    let visible = body.len().saturating_sub(below).max(1);
    let first = service_viewport_start(m.job_picker_index, m.jobs.len(), visible);
    // The watched job's state is live; the others were read from their
    // state files, so they say how old that reading is: `as of 3m ago`, or
    // `3m ago` where that does not fit, never a cut number.
    let row_cells = 4 + id_width + 1 + name_width + 1 + place_width + usize::from(show_place) + 9;
    let age = |job: &ListedJob| {
        job.state_at_unix
            .filter(|_| job.state != ListedJobState::Unknown)
            .map(|at| format_age_seconds(m.now.saturating_sub(at)))
    };
    let widest_age = m
        .jobs
        .iter()
        .filter(|job| !same_job(&job.record, current))
        .filter_map(age)
        .map(|age| visible_width(&age))
        .max()
        .unwrap_or(0);
    let room = width.saturating_sub(6).saturating_sub(row_cells);
    let age_prefix = if widest_age + 7 <= room {
        Some(" as of ")
    } else if widest_age < room {
        Some(" ")
    } else {
        None
    };
    let freshness = |job: &ListedJob| {
        if same_job(&job.record, current) {
            return " watching".to_string();
        }
        match (age_prefix, age(job)) {
            (Some(prefix), Some(age)) => format!("{prefix}{age}"),
            _ => String::new(),
        }
    };
    let mut lines = Vec::new();
    if m.jobs.is_empty() {
        lines.push(style.muted("no tracked jobs found"));
    }
    for (index, job) in m.jobs.iter().enumerate().skip(first).take(visible) {
        let cursor = if index == m.job_picker_index {
            g.select
        } else {
            " "
        };
        let safe_id = sanitize_plain_text(&job.record.job_id);
        let safe_name = sanitize_plain_text(&job.name);
        let place = if show_place {
            format!(
                "{} ",
                pad_line(
                    &ellipsize_middle(&sanitize_plain_text(&places[index]), place_width, g),
                    place_width
                )
            )
        } else {
            String::new()
        };
        let freshness = freshness(job);
        let row = |glyph: String| {
            format!(
                "{cursor} {glyph} {} {} {place}{}{freshness}",
                pad_line(&safe_id, id_width),
                pad_line(&ellipsize(&safe_name, name_width, g), name_width),
                pad_line(job.state.label(), 9),
            )
        };
        // The state glyph carries the colour; the row's text stays plain.
        lines.push(if index == m.job_picker_index && style.color() {
            style.highlight(&row(job.state.glyph(g).to_string()))
        } else {
            row(job.state.styled(style, job.state.glyph(g)))
        });
    }
    lines.push(String::new());
    if m.jobs_total > m.jobs.len() {
        // The route to the jobs this list leaves out.
        lines.push(style.muted("all tracked jobs: hpc-compose jobs list"));
    }
    lines.push(style.muted(&format!(
        "j/k move {} Enter switch {} Esc close",
        g.dot, g.dot
    )));
    // The list holds the most recent tracked jobs; say so when it is cut.
    let title = if m.jobs_total > m.jobs.len() {
        format!(
            " Recent jobs {} {} of {} ",
            g.dot,
            m.jobs.len(),
            m.jobs_total
        )
    } else {
        format!(" Recent jobs ({}) ", m.jobs.len())
    };
    overlay_centered_box(body, &title, lines, g, style, width)
}

/// Overlay rows of the findings: a finding whose full summary fits in
/// `width` cells takes one row; with room for a wrapped paragraph (at least
/// [`FINDING_WRAP_MIN_WIDTH`] cells) the full summary wraps under its title;
/// narrower, the row shows the one-line short summary
/// ([`PatternFinding::short_summary`]), then drops the window, and only then
/// cuts with an ellipsis.
fn pattern_finding_lines(
    findings: &[PatternFinding],
    g: &Glyphs,
    style: &StyleContext,
    width: usize,
) -> Vec<String> {
    let mut lines = Vec::new();
    for finding in findings {
        let mark = match finding.severity {
            PatternSeverity::Critical => style.danger(g.fail),
            PatternSeverity::Warn => style.warning(g.warn),
            PatternSeverity::Info => style.info(g.dot),
        };
        let window = finding
            .window_rel_s
            .map(|(start, end)| {
                format!(
                    " {} {}{}{}",
                    g.dot,
                    ruler_label(start),
                    g.dash,
                    ruler_label(end)
                )
            })
            .unwrap_or_default();
        let title = sanitize_plain_text(&finding.title);
        let summary = sanitize_plain_text(&finding.summary);
        let short_summary = sanitize_plain_text(&finding.short_summary);
        let head = format!("  {mark} {title}{}", style.muted(&window));
        let full = format!("{head} {} {summary}", g.dot);
        if visible_width(&full) <= width {
            lines.push(full);
        } else if width >= FINDING_WRAP_MIN_WIDTH {
            lines.push(head);
            let indent = "      ";
            lines.extend(
                wrap_words(&summary, width - indent.len())
                    .into_iter()
                    .map(|line| format!("{indent}{line}")),
            );
        } else {
            // The one-line form, without the window when that is what it
            // takes to keep the facts whole.
            let short = format!("{head} {} {short_summary}", g.dot);
            let bare = format!("  {mark} {title} {} {short_summary}", g.dot);
            lines.push(if visible_width(&short) <= width {
                short
            } else {
                ellipsize(&bare, width, g)
            });
        }
    }
    lines
}
