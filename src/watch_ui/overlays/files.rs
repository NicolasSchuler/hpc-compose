//! Files, artifacts, logs, and quick-commands drawer overlay (`F`).

use super::scrolled_rows;
use crate::insight::files::{JobFileEntry, JobFilesInventory};
use crate::term::StyleContext;
use crate::watch_ui::model::WatchFrameModel;
use crate::watch_ui::telemetry::format_bytes_compact;
use crate::watch_ui::text::{pad_line, sanitize_plain_text, truncate_cell, visible_width};
use crate::watch_ui::widgets::{
    Glyphs, PANEL_FRAME_INSET_X, PaneSize, PanelChrome, RenderStyle, ellipsize_command,
    ellipsize_middle, framed_panel,
};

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
pub(in crate::watch_ui) fn overlay_files_drawer(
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
    let inner = width.saturating_sub(PANEL_FRAME_INSET_X);
    let drawer_height = height.min((height * 3 / 5).max(8));
    let rows = drawer_height.saturating_sub(2);

    let mut commands = Vec::new();
    let mut content = Vec::new();
    let mut right = String::new();
    match m.overlays.files {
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
    let (content, scroll) = scrolled_rows(content, rows, m.overlays.scroll, g, style);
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
    let right_label = style.muted(&right);
    let drawer = framed_panel(
        PanelChrome {
            title: &title,
            right: &right_label,
            focused: true,
        },
        content,
        PaneSize::new(width, drawer_height),
        RenderStyle::new(g, style),
    );
    let top = height - drawer_height;
    body.truncate(top);
    body.extend(drawer);
    (body, scroll)
}
