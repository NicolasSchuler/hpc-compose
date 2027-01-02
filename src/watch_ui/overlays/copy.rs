//! Clipboard command and log-line copy menu overlay (`y`).

use super::overlay_centered_box;
use crate::job::observations::PsServiceRow;
use crate::watch_ui::actions::{copy_key_is_live_only, copy_menu_command};
use crate::watch_ui::input::CopyKey;
use crate::watch_ui::logs::log_line_at;
use crate::watch_ui::model::WatchFrameModel;
use crate::watch_ui::text::{pad_line, sanitize_plain_text, strip_ansi, visible_width};
use crate::watch_ui::widgets::{Glyphs, OVERLAY_FRAME_INSET_X, ellipsize, ellipsize_command};

pub(in crate::watch_ui) fn overlay_copy_menu(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    const LABEL: usize = 10;
    let style = &m.style;
    let service = selected.map(|service| service.service_name.as_str());
    let preview_width = width
        .saturating_sub(OVERLAY_FRAME_INSET_X + 2 + LABEL + 1)
        .clamp(16, 96);
    let export_label = if m.hint_context.archive_root.is_some() {
        "verify"
    } else {
        "export"
    };
    let mut entries: Vec<(&str, &str, String, bool)> = Vec::new();
    for (key, label, copy_key) in [
        ("l", "logs", CopyKey::Logs),
        ("a", "artifacts", CopyKey::Artifacts),
        ("p", "pull", CopyKey::Pull),
        ("s", "stats", CopyKey::Stats),
        ("d", "debug", CopyKey::Debug),
        ("h", "shell", CopyKey::Shell),
        ("x", export_label, CopyKey::Export),
    ] {
        // An archive replay lists only the keys that copy something there,
        // as its footer and help do.
        if m.archive_mode && copy_key_is_live_only(copy_key) {
            continue;
        }
        let command =
            copy_menu_command(copy_key, &m.snapshot.record, service, m.hint_context, false);
        match command {
            Ok((command, _)) => entries.push((
                key,
                label,
                ellipsize_command(&sanitize_plain_text(&command), preview_width, g),
                true,
            )),
            Err(reason) => entries.push((key, label, ellipsize(reason, preview_width, g), false)),
        }
    }
    // The line `y` copies is named for what it is: the cursor line, the
    // newest line on screen while paused, or the latest line.
    let copy_target = m.logs.copy.or_else(|| {
        let total = m.logs.lines.len() + m.logs.partials.len();
        (total > 0).then(|| match m.logs.cursor {
            Some(cursor) => (cursor.min(total - 1), "cursor line"),
            None => (total - 1, "latest line"),
        })
    });
    let (log_label, log_preview) = match copy_target {
        None => ("log line", style.muted("no log lines yet")),
        Some((index, label)) => {
            let line = strip_ansi(log_line_at(m.logs.lines, m.logs.partials, index));
            (
                label,
                style.muted(&ellipsize(line.trim_end(), preview_width, g)),
            )
        }
    };
    let mut lines: Vec<String> = entries
        .iter()
        .map(|(key, label, preview, enabled)| {
            if *enabled {
                format!(
                    "{} {} {preview}",
                    style.heading(key),
                    pad_line(label, LABEL)
                )
            } else {
                format!(
                    "{} {} {}",
                    style.muted(key),
                    style.muted(&pad_line(label, LABEL)),
                    style.muted(preview)
                )
            }
        })
        .collect();
    lines.push(format!(
        "{} {} {log_preview}",
        style.heading("y"),
        pad_line(log_label, LABEL.max(visible_width(log_label)))
    ));
    // On short terminals where the framed single-column menu would clip lower
    // rows (`x`, `y`), pack key+label pairs into two columns so every key stays visible.
    if body.len() < lines.len() + 2 && width >= 36 {
        let mut compact: Vec<String> = entries
            .iter()
            .map(|(key, label, _, enabled)| {
                if *enabled {
                    format!("{} {}", style.heading(key), label)
                } else {
                    style.muted(&format!("{key} {label}"))
                }
            })
            .collect();
        compact.push(format!("{} {log_label}", style.heading("y")));
        let half = compact.len().div_ceil(2);
        let col_width = compact
            .iter()
            .take(half)
            .map(|cell| visible_width(cell))
            .max()
            .unwrap_or(10);
        lines = (0..half)
            .map(|idx| match compact.get(idx + half) {
                Some(right) => format!("{}  {right}", pad_line(&compact[idx], col_width)),
                None => compact[idx].clone(),
            })
            .collect();
    }
    overlay_centered_box(body, " Copy to clipboard ", lines, g, style, width)
}
