//! Queue information, status and keyboard shortcuts.

use super::actions::{StopMode, stop_mode};
use super::input::{ActiveOverlay, BodyView, InputMode, PaneFocus};
use super::logs::count_log_matches;
use super::model::{WatchFrameModel, job_is_queued};
use super::preferences::QuitAction;
use super::text::{fit_line, sanitize_plain_text, visible_width};
use super::widgets::{Glyphs, compose_left_right, fit_segments, format_compact_duration, hairline};
use crate::job::observations::{parse_scheduler_timestamp, translate_pending_reason};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;

/// Why the job waits and when Slurm expects to start it. The title chip has
/// the time waited so far.
pub(super) fn queued_banner(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let queue = m.snapshot.queue_diagnostics.as_ref();
    let reason = queue.and_then(|queue| queue.pending_reason.as_deref());
    let mut parts = vec![match reason {
        None => "Queued".to_string(),
        Some(reason) => match translate_pending_reason(reason) {
            Some(text) => {
                let mut chars = text.chars();
                chars.next().map_or_else(String::new, |first| {
                    format!("{}{}", first.to_uppercase(), chars.as_str())
                })
            }
            None => format!("Queued ({})", sanitize_plain_text(reason)),
        },
    }];
    if let Some(start) = queue.and_then(|queue| queue.start_time.as_deref()) {
        parts.push(format!(
            "est. start {}",
            estimated_start_label(&sanitize_plain_text(start), m.now)
        ));
    }
    parts.join(&format!(" {} ", g.dot))
}

pub(super) fn estimated_start_label(start: &str, now: u64) -> String {
    match parse_scheduler_timestamp(start) {
        Some(at) if at > now => format!("{start} (in {})", format_duration_human(at - now)),
        _ => start.to_string(),
    }
}

/// `showing state from 12s ago` while a runtime-state read fails, else
/// `showing last known state`.
pub(super) fn last_known_state(m: &WatchFrameModel<'_>) -> String {
    match m.status.state_age_seconds {
        Some(age) => format!("showing state from {} ago", format_compact_duration(age)),
        None => "showing last known state".to_string(),
    }
}

/// The footer rows. `error_shown_above` says the attention row already
/// states the error banner, so the status row does not repeat it.
pub(super) fn footer_rows(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    full: bool,
    error_shown_above: bool,
) -> Vec<String> {
    let status = footer_status(m, g).filter(|_| {
        !(error_shown_above
            && m.status.notice.is_none()
            && matches!(
                m.overlays.input_mode,
                InputMode::Normal | InputMode::CopyMenu | InputMode::JobPicker
            ))
    });
    let keys = footer_keys(m, g, width);
    if full {
        vec![
            status
                .map(|status| fit_line(&status, width))
                .unwrap_or_else(|| hairline(width, g, &m.style)),
            fit_line(&keys, width),
        ]
    } else {
        vec![fit_line(&status.unwrap_or(keys), width)]
    }
}

/// The footer status line: an open prompt, a transient notice, or an error.
pub(super) fn footer_status(m: &WatchFrameModel<'_>, g: &Glyphs) -> Option<String> {
    let style = &m.style;
    match m.overlays.input_mode {
        // The dialog says what happens and which keys answer it.
        InputMode::Confirm(_) => return None,
        InputMode::Search => {
            return Some(format!(
                "{} {}{}",
                style.heading("filter services:"),
                sanitize_plain_text(m.overlays.search_buffer),
                g.caret
            ));
        }
        InputMode::LogSearch => {
            let count = m
                .logs
                .query
                .map(|query| {
                    count_log_matches(m.logs.lines, query)
                        + count_log_matches(m.logs.partials, query)
                })
                .unwrap_or(0);
            return Some(format!(
                "{} {}{}  {}",
                style.heading("find in logs:"),
                sanitize_plain_text(m.overlays.search_buffer),
                g.caret,
                style.muted(&format!(
                    "{count} matching line{}",
                    if count == 1 { "" } else { "s" }
                ))
            ));
        }
        InputMode::Normal | InputMode::CopyMenu | InputMode::JobPicker => {}
    }
    // Only the glyph carries the tone; the text stays plain.
    if let Some(notice) = m.status.notice {
        return Some(sanitize_plain_text(notice).into_owned());
    }
    m.status.error_banner.as_deref().map(|error| {
        format!(
            "{} {} {} {} {} Ctrl-L retry",
            style.danger(g.warn),
            sanitize_plain_text(error),
            g.dot,
            last_known_state(m),
            g.dot
        )
    })
}

fn quit_hint(m: &WatchFrameModel<'_>) -> &'static str {
    if m.archive_mode || m.hold_state.is_some() {
        return "q exit";
    }
    match m.quit_action {
        // Nothing runs yet; the log pane says that the job stays queued.
        QuitAction::Detach if job_is_queued(&m.snapshot.scheduler) => "q detach",
        QuitAction::Detach => "q detach (job keeps running)",
        QuitAction::StopJob => "q stop & quit",
    }
}

/// Below this width the footer names few keys; `?` lists all of them.
const WIDE_FOOTER_MIN_WIDTH: usize = 100;
/// Keycaps of a narrow footer, besides help and quit.
const NARROW_FOOTER_CAPS: usize = 6;

/// A footer keycap: the key in bold, then what it does.
fn keycap(style: &StyleContext, key: &str, action: &str) -> String {
    if action.is_empty() {
        style.heading(key)
    } else {
        format!("{} {action}", style.heading(key))
    }
}

/// Bolds the key of a `"q detach (…)"`-style hint.
fn keycap_text(style: &StyleContext, text: &str) -> String {
    let (key, action) = text.split_once(' ').unwrap_or((text, ""));
    keycap(style, key, action)
}

fn footer_keys(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    let quit = quit_hint(m);
    let simple = |keys: &[&str]| {
        let owned = keys
            .iter()
            .map(|text| keycap_text(style, text))
            .collect::<Vec<_>>();
        fit_segments(&owned, "  ", width, g, style)
    };
    match m.overlays.input_mode {
        InputMode::Confirm(_) => return simple(&["Ctrl-C quit"]),
        InputMode::Search | InputMode::LogSearch => {
            return simple(&[
                "Enter keep",
                "Esc cancel",
                "Ctrl-U clear",
                "Backspace delete",
            ]);
        }
        // The menu itself lists its keys.
        InputMode::CopyMenu => return simple(&["Esc cancel"]),
        InputMode::JobPicker => return simple(&["j/k move", "Enter switch", "Esc close"]),
        InputMode::Normal => {}
    }
    if m.overlays.help_open {
        return simple(&["? close help", "Esc close", quit]);
    }
    match m.overlays.active_overlay {
        ActiveOverlay::Evidence => {
            return simple(&["v close quality", "Esc close", "y copy menu", quit]);
        }
        ActiveOverlay::Files => {
            return simple(&["F close files", "Esc close", "y copy menu", quit]);
        }
        ActiveOverlay::None => {}
    }
    match m.overlays.body_view {
        BodyView::Dag => return simple(&["D close DAG", "Esc close", "j/k service", quit]),
        BodyView::ServiceDetail => {
            return simple(&["Esc back", "j/k service", "y copy menu", "L pager", quit]);
        }
        BodyView::Panes => {}
    }

    // Categorized keycaps; help and quit stay pinned to the right edge.
    let arrows = g.nav_vertical;
    let failed = m.snapshot.scheduler.failed;
    let mut nav: Vec<(&str, &str)> = Vec::new();
    if m.jobs.jobs.len() >= 2 {
        nav.push(("< >", "job"));
    }
    if m.overlays.focus == PaneFocus::Logs {
        nav.extend([(arrows, "scroll"), ("f", "find"), ("e/E", "error")]);
    } else {
        nav.push((arrows, "svc"));
    }
    nav.push(("Tab", "pane"));
    let copy = format!("y{}", g.ellipsis);
    let mut view = vec![("D", "dag"), ("F", "files"), ("v", "quality")];
    if !failed {
        view.push(("L", "pager"));
    }
    let mut groups: Vec<(&str, Vec<(&str, &str)>)> = vec![
        ("NAV", nav),
        ("VIEW", view),
        ("COPY", vec![(copy.as_str(), "cmds")]),
    ];
    if failed {
        groups.insert(0, ("NEXT", vec![("d", "copy debug"), ("L", "log")]));
    }
    if m.replay_badge.is_some() {
        groups.insert(
            0,
            (
                "REPLAY",
                vec![
                    ("Space", "play/pause"),
                    (g.replay_step, "step"),
                    ("+/-", "speed"),
                ],
            ),
        );
    }
    if !m.readonly && !m.archive_mode && !m.snapshot.scheduler.terminal && m.hold_state.is_none() {
        match stop_mode(&m.snapshot.record, &m.snapshot.scheduler) {
            StopMode::Graceful => groups.push(("ACT", vec![("r", "restart"), ("c", "stop")])),
            StopMode::Withdraw => groups.push(("ACT", vec![("c", "withdraw")])),
            StopMode::NotYet(_) => {}
        }
    }
    let segments = |labels: bool| {
        groups
            .iter()
            .map(|(name, caps)| {
                let caps = caps
                    .iter()
                    .map(|(key, action)| keycap(style, key, action))
                    .collect::<Vec<_>>()
                    .join("  ");
                if labels {
                    format!("{} {caps}", style.muted(name))
                } else {
                    caps
                }
            })
            .collect::<Vec<_>>()
    };
    let separator = format!(" {} ", style.muted(g.vbar));
    let right_for = |quit: &str| {
        format!(
            "{}  {}",
            keycap(style, "?", "help"),
            keycap_text(style, quit)
        )
    };
    // Prefer every keycap with group labels and the full quit hint; give up
    // the labels, then the quit explanation, before dropping keycaps.
    let short_quit = quit.split(" (").next().unwrap_or(quit);
    let caps_total = groups.iter().map(|(_, caps)| caps.len()).sum::<usize>();
    let shown = if width < WIDE_FOOTER_MIN_WIDTH {
        NARROW_FOOTER_CAPS
    } else {
        caps_total
    };
    for (labels, quit) in [
        (true, quit),
        (false, quit),
        (true, short_quit),
        (false, short_quit),
    ] {
        if caps_total > shown {
            break;
        }
        let left = segments(labels).join(&separator);
        let right = right_for(quit);
        if visible_width(&left) + 2 + visible_width(&right) <= width {
            return compose_left_right(&left, &right, width);
        }
    }
    let right = right_for(short_quit);
    if visible_width(&right) + 20 > width {
        // Narrow: quit first so it is never cut off.
        let next = if failed { "d copy debug" } else { "Tab pane" };
        return simple(&[short_quit, next, "? help", "D dag", "F files", "y copy"]);
    }
    // Still too wide: drop labels and keep as many keycaps as fit, in
    // priority order.
    let caps = groups
        .iter()
        .flat_map(|(_, caps)| caps.iter())
        .take(shown)
        .map(|(key, action)| keycap(style, key, action))
        .collect::<Vec<_>>();
    let left = fit_segments(
        &caps,
        "  ",
        width.saturating_sub(visible_width(&right) + 2),
        g,
        style,
    );
    compose_left_right(&left, &right, width)
}
