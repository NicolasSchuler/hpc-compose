//! Keybinding help overlay (`?`) with responsive one- or two-column grouping.

use super::{place_box, scrolled_rows};
use crate::term::StyleContext;
use crate::watch_ui::actions::{StopMode, stop_mode};
use crate::watch_ui::model::{WatchFrameModel, job_is_queued};
use crate::watch_ui::preferences::QuitAction;
use crate::watch_ui::text::{fit_line, pad_line, visible_width, wrap_words};
use crate::watch_ui::widgets::{Glyphs, OVERLAY_FRAME_INSET_X, ellipsize};
use unicode_width::UnicodeWidthStr;

/// Below this width the help prefers one column of groups, when it fits.
const HELP_TWO_COLUMN_MIN_WIDTH: usize = 90;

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
    if m.jobs.jobs.len() >= 2 {
        nav.push(("< > J", "prev / next / job list"));
    }
    let quit = if m.archive_mode || m.hold_state.is_some() {
        "exit"
    } else {
        match m.quit_action {
            QuitAction::Detach if job_is_queued(&m.snapshot.scheduler) => "detach (stays queued)",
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
        ("Space", "pause / follow logs"),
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
    actions.extend([
        ("m", "mouse wheel / drag copy"),
        (
            "Ctrl-L",
            if m.archive_mode {
                "redraw screen"
            } else {
                "refresh and redraw"
            },
        ),
    ]);
    let mut copy = vec![("y", "copy a command or line")];
    if m.snapshot.scheduler.failed {
        copy.push(("d", "copy debug command"));
    }
    copy.push(("z", "zoom pane (clean copy)"));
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
pub(in crate::watch_ui) fn help_entries(
    m: &WatchFrameModel<'_>,
) -> Vec<(&'static str, &'static str)> {
    help_groups(m)
        .into_iter()
        .flat_map(|group| group.entries)
        .collect()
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

/// Draws the grouped keybinding help as a framed box centered over the body:
/// two columns of groups on wide terminals or where one column is too tall,
/// else one. Long actions wrap instead of being cut, and a list taller than
/// the body scrolls.
pub(in crate::watch_ui) fn overlay_help(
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
        let (lines, scroll) = scrolled_rows(plain_lines(), height, m.overlays.scroll, g, style);
        let mut lines = lines
            .into_iter()
            .map(|line| fit_line(&line, width))
            .collect::<Vec<_>>();
        lines.resize_with(height, || pad_line("", width));
        return (lines, scroll);
    }
    let max_inner = width.saturating_sub(OVERLAY_FRAME_INSET_X);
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
    (content, scroll) = scrolled_rows(content, max_rows, m.overlays.scroll, g, style);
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
    place_box(&mut body, frame, box_width, width, style);
    (body, scroll)
}
