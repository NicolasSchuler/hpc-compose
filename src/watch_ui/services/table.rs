//! Service table column layout and row rendering for the watch left pane.

use super::detail::selected_detail_lines;
use super::gpu_nodes::{PreparedGpuNodes, prepare_gpu_node_lines};
use super::{
    ENDS_JOB_LABEL, READY_COLUMN_MAX_WIDTH, STATE_COLUMN_WIDTH, node_column_width, pane_title,
    restart_summary, service_display_label, service_is_live_ready, service_viewport_start,
    styled_state_label,
};
use crate::design_tokens::design_tokens;
use crate::job::observations::PsServiceRow;
use crate::term::StyleContext;
use crate::watch_ui::input::PaneFocus;
use crate::watch_ui::model::{WatchFrameModel, job_is_queued};
use crate::watch_ui::preferences::ServiceSort;
use crate::watch_ui::selection::{service_has_ended, service_matches_failure};
use crate::watch_ui::text::{fit_line, pad_line, sanitize_plain_text, strip_ansi, visible_width};
use crate::watch_ui::widgets::{
    Glyphs, PANEL_FRAME_INSET_X, PaneSize, PanelChrome, RenderStyle, ellipsize, ellipsize_middle,
    ellipsize_start, format_compact_duration, framed_panel,
};
use std::borrow::Cow;
use unicode_width::UnicodeWidthStr;

const LEFT_PANE_MIN_WIDTH: usize = 32;
const LEFT_PANE_MAX_WIDTH: usize = 80;
/// The log pane keeps at least this many cells, or half the width when
/// that is more: log lines are the widest content on screen.
const LOG_PANE_MIN_USEFUL_WIDTH: usize = 60;
/// Service names shrink to this many cells (their start and distinguishing
/// end) before the NODE and UP columns are dropped, as long as the names
/// stay distinct at that width.
const SERVICE_NAME_MIN_WIDTH: usize = 12;
/// Without that, optional columns go before a name of this many cells is cut.
const SERVICE_NAME_KEEP_WIDTH: usize = 16;

const UP_COLUMN_WIDTH: usize = 5;
const RESTART_COLUMN_WIDTH: usize = 5;
const EXIT_COLUMN_WIDTH: usize = 3;

/// Cells every service row uses besides the name and optional columns: the
/// marker/index gutter, state, and the restart and exit columns, with their
/// separating spaces.
const TABLE_FIXED_WIDTH: usize =
    3 + STATE_COLUMN_WIDTH + 1 + 1 + RESTART_COLUMN_WIDTH + 1 + EXIT_COLUMN_WIDTH;
const AFTER_COLUMN_MAX_WIDTH: usize = 20;

/// Column widths for the service table at a given pane width.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::watch_ui) struct TableColumns {
    name: usize,
    /// Dependency column (`═▶ db`); 0 when hidden.
    pub(in crate::watch_ui) after: usize,
    /// Readiness column (`http:8000 ✓`); 0 when hidden.
    pub(super) ready: usize,
    /// Node-name column; 0 when hidden.
    pub(in crate::watch_ui) node: usize,
    pub(in crate::watch_ui) up: bool,
    /// The `ends job` marker column.
    pub(in crate::watch_ui) ends: bool,
}

/// Layout and chrome options for rendering the services pane.
#[derive(Debug, Clone, Copy)]
pub(in crate::watch_ui) struct ServicePaneOpts {
    pub(in crate::watch_ui) size: PaneSize,
    pub(in crate::watch_ui) with_details: bool,
    pub(in crate::watch_ui) framed: bool,
}

#[derive(Debug, Clone, Copy)]
struct ServiceTableOpts {
    size: PaneSize,
    with_details: bool,
    show_header: bool,
}

/// `db ═▶ cache ─▶`: each upstream service and a connector toward this
/// one, styled by the `depends_on` condition.
fn service_after_label(m: &WatchFrameModel<'_>, service: &PsServiceRow) -> String {
    let Some(graph) = m.service_graph else {
        return String::new();
    };
    let tokens = &design_tokens().dependency_edges;
    graph
        .upstream_of(&service.service_name)
        .map(|edge| {
            let token = tokens.for_condition(edge.condition);
            let glyph = if m.style.unicode() {
                token.unicode.as_str()
            } else {
                token.ascii.as_str()
            };
            // Prerequisite first, arrow toward this service: the same
            // direction as the graph's UNLOCKS column.
            format!("{} {glyph}", sanitize_plain_text(&edge.from))
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Readiness probe and its state, such as `http:8000 ✓` or `tcp:5432 …`.
/// Returns `None` for services without a probe.
pub(in crate::watch_ui) fn service_ready_label(
    m: &WatchFrameModel<'_>,
    service: &PsServiceRow,
    g: &Glyphs,
) -> Option<(String, &'static str)> {
    let probe = m
        .service_graph
        .and_then(|graph| graph.node(&service.service_name))
        .and_then(|node| node.readiness_label.clone())
        .or_else(|| (service.readiness_configured == Some(true)).then(|| "probe".to_string()))?;
    if service.readiness_configured == Some(false) {
        return None;
    }
    let mark = if service_matches_failure(service) {
        g.fail
    } else if service.healthy == Some(true) {
        g.ok
    } else if service_has_ended(service) {
        // Not pending: an ended service is no longer probed.
        g.none
    } else {
        g.busy
    };
    Some((sanitize_plain_text(&probe).into_owned(), mark))
}

pub(in crate::watch_ui) fn styled_ready_label(
    style: &StyleContext,
    probe: &str,
    mark: &str,
    g: &Glyphs,
) -> String {
    let mark = if mark == g.ok {
        style.success(mark)
    } else if mark == g.fail {
        style.danger(mark)
    } else if mark == g.none {
        style.muted(mark)
    } else {
        style.warning(mark)
    };
    format!("{probe} {mark}")
}

fn service_completes_job(m: &WatchFrameModel<'_>, service: &PsServiceRow) -> bool {
    m.service_graph
        .and_then(|graph| graph.node(&service.service_name))
        .is_some_and(|node| node.completes_job)
}

/// Widths of the optional dependency and readiness columns, and whether any
/// service ends the job.
fn optional_column_widths(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    g: &Glyphs,
) -> (usize, usize, bool) {
    let after = effective
        .iter()
        .map(|service| visible_width(&service_after_label(m, service)))
        .max()
        .unwrap_or(0);
    let ready = effective
        .iter()
        .filter_map(|service| service_ready_label(m, service, g))
        .map(|(probe, mark)| visible_width(&probe) + 1 + visible_width(mark))
        .max()
        .unwrap_or(0);
    let ends = effective
        .iter()
        .any(|service| service_completes_job(m, service));
    (
        if after > 0 {
            after.clamp(5, AFTER_COLUMN_MAX_WIDTH)
        } else {
            0
        },
        if ready > 0 {
            ready.clamp(5, READY_COLUMN_MAX_WIDTH)
        } else {
            0
        },
        ends,
    )
}

/// Width of the services pane in the split layout: the table's natural
/// width (plus borders when framed), at most 55% of the terminal.
pub(in crate::watch_ui) fn left_pane_width(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    width: usize,
    framed: bool,
) -> usize {
    let g = Glyphs::for_style(&m.style);
    let longest = effective
        .iter()
        .map(|service| UnicodeWidthStr::width(service.service_name.as_str()))
        .max()
        .unwrap_or(7)
        .clamp(7, 32);
    let (after, ready, ends) = optional_column_widths(m, effective, &g);
    let optional = |cells: usize| if cells > 0 { cells + 1 } else { 0 };
    let table = TABLE_FIXED_WIDTH
        + longest
        + optional(after)
        + optional(ready)
        + optional(service_node_width(effective))
        + optional(UP_COLUMN_WIDTH)
        + if ends { ENDS_JOB_LABEL.len() + 1 } else { 0 };
    let natural = table + if framed { PANEL_FRAME_INSET_X } else { 0 };
    // The split follows the content: the table as wide as its columns
    // need, the rest to the log, which keeps a useful minimum.
    let log_min = LOG_PANE_MIN_USEFUL_WIDTH.max(width / 2);
    natural
        .min(LEFT_PANE_MAX_WIDTH)
        .min(width.saturating_sub(log_min + 1))
        .max(LEFT_PANE_MIN_WIDTH)
}

pub(in crate::watch_ui) fn table_columns(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    width: usize,
    g: &Glyphs,
) -> TableColumns {
    let longest = effective
        .iter()
        .map(|service| UnicodeWidthStr::width(service.service_name.as_str()))
        .max()
        .unwrap_or(7)
        .max(7);
    let (after, ready, ends) = optional_column_widths(m, effective, g);
    let fixed = TABLE_FIXED_WIDTH;
    let mut columns = TableColumns {
        name: 0,
        after,
        ready,
        node: service_node_width(effective),
        up: true,
        ends,
    };
    let used = |columns: &TableColumns| {
        let optional = |cells: usize| if cells > 0 { cells + 1 } else { 0 };
        fixed
            + optional(columns.after)
            + optional(columns.ready)
            + optional(columns.node)
            + if columns.up { UP_COLUMN_WIDTH + 1 } else { 0 }
            + if columns.ends {
                ENDS_JOB_LABEL.len() + 1
            } else {
                0
            }
    };
    // Service names are what rows are told apart by: they shrink first, but
    // only as far as they stay distinct, then optional columns go.
    let wanted = longest.min(distinct_name_width(effective, g));
    // Drop the least useful columns first until the name has room.
    let drops: [fn(&mut TableColumns); 5] = [
        |c| c.ends = false,
        |c| c.up = false,
        |c| c.node = 0,
        |c| c.ready = 0,
        |c| c.after = 0,
    ];
    for drop in drops {
        if width.saturating_sub(used(&columns)) >= wanted {
            break;
        }
        drop(&mut columns);
    }
    columns.name = longest
        .min(32)
        .min(width.saturating_sub(used(&columns)))
        .max(4);
    columns
}

/// The narrowest width from [`SERVICE_NAME_MIN_WIDTH`] up at which the
/// shortened service names are still told apart.
fn distinct_name_width(effective: &[&PsServiceRow], g: &Glyphs) -> usize {
    let names = effective
        .iter()
        .map(|service| sanitize_plain_text(&service.service_name))
        .collect::<Vec<_>>();
    (SERVICE_NAME_MIN_WIDTH..SERVICE_NAME_KEEP_WIDTH)
        .find(|&width| {
            let shown = names
                .iter()
                .map(|name| ellipsize_middle(name, width, g))
                .collect::<Vec<_>>();
            shown
                .iter()
                .enumerate()
                .all(|(index, label)| !shown[..index].contains(label))
        })
        .unwrap_or(SERVICE_NAME_KEEP_WIDTH)
}

fn table_header(columns: TableColumns) -> String {
    let mut header = format!(
        "   {} {}",
        pad_line("STATE", STATE_COLUMN_WIDTH),
        pad_line("SERVICE", columns.name)
    );
    if columns.after > 0 {
        header.push_str(&format!(" {}", pad_line("NEEDS", columns.after)));
    }
    if columns.ready > 0 {
        header.push_str(&format!(" {}", pad_line("READY", columns.ready)));
    }
    if columns.node > 0 {
        header.push_str(&format!(" {}", pad_line("NODE", columns.node)));
    }
    if columns.up {
        header.push_str(&format!(" {}", pad_line("UP", UP_COLUMN_WIDTH)));
    }
    header.push_str(&format!(
        " {} {}",
        pad_line("RST", RESTART_COLUMN_WIDTH),
        pad_line("EXT", EXIT_COLUMN_WIDTH)
    ));
    header
}

/// Node-name column width of the services table.
fn service_node_width(effective: &[&PsServiceRow]) -> usize {
    node_column_width(
        effective
            .iter()
            .map(|service| service.nodelist.as_deref().unwrap_or("-")),
    )
}

fn service_row(
    m: &WatchFrameModel<'_>,
    index: usize,
    service: &PsServiceRow,
    columns: TableColumns,
    g: &Glyphs,
    width: usize,
) -> String {
    let selected = index == m.selected_index;
    let style = &m.style;
    let queued = job_is_queued(&m.snapshot.scheduler);
    let label = service_display_label(m, service, queued);
    let gutter = match (selected, index < 9) {
        (true, true) => format!("{}{}", g.select, index + 1),
        (true, false) => format!("{} ", g.select),
        (false, true) => format!(" {}", index + 1),
        (false, false) => "  ".to_string(),
    };
    let safe_name = sanitize_plain_text(&service.service_name);
    let mut row = format!(
        "{gutter} {} {}",
        styled_state_label(style, label, &pad_line(label, STATE_COLUMN_WIDTH)),
        // Sibling names often differ only at the end: keep both ends.
        pad_line(&ellipsize_middle(&safe_name, columns.name, g), columns.name)
    );
    if columns.after > 0 {
        let after = ellipsize(&service_after_label(m, service), columns.after, g);
        // Style only the text: a styled blank cell would show as a solid
        // block inside the highlighted row.
        let styled = if after.is_empty() {
            after
        } else {
            style.info(&after)
        };
        row.push_str(&format!(" {}", pad_line(&styled, columns.after)));
    }
    if columns.ready > 0 {
        let ready = match service_ready_label(m, service, g) {
            Some((probe, mark)) => {
                let probe_cells = columns
                    .ready
                    .saturating_sub(1 + UnicodeWidthStr::width(mark));
                let probe = ellipsize(&probe, probe_cells, g);
                styled_ready_label(style, &probe, mark, g)
            }
            None => "-".to_string(),
        };
        row.push_str(&format!(" {}", pad_line(&ready, columns.ready)));
    }
    if columns.node > 0 {
        let node = service
            .nodelist
            .as_deref()
            .map(sanitize_plain_text)
            .unwrap_or(Cow::Borrowed("-"));
        row.push_str(&format!(
            " {}",
            pad_line(&ellipsize_start(&node, columns.node, g), columns.node)
        ));
    }
    if columns.up {
        let up = service
            .duration_seconds
            .filter(|_| !queued)
            .map(format_compact_duration)
            .unwrap_or_else(|| "-".to_string());
        row.push_str(&format!(" {}", pad_line(&up, UP_COLUMN_WIDTH)));
    }
    let exit = service
        .last_exit_code
        .map(|code| code.to_string())
        .unwrap_or_else(|| "-".to_string());
    row.push_str(&format!(
        " {} {}",
        pad_line(&restart_summary(service), RESTART_COLUMN_WIDTH),
        pad_line(&exit, EXIT_COLUMN_WIDTH)
    ));
    if columns.ends && service_completes_job(m, service) {
        row.push_str(&format!(" {}", style.muted(ENDS_JOB_LABEL)));
    }
    let row = fit_line(&row, width);
    if m.status.newly_ready.contains(&service.service_name)
        && style.color()
        && service_is_live_ready(service)
    {
        // Lit for a moment; the `ready` label says the same without colour.
        style.highlight(&style.success(&strip_ansi(&row)))
    } else if selected && style.color() {
        style.highlight(&row)
    } else {
        row
    }
}

fn services_title(m: &WatchFrameModel<'_>, g: &Glyphs, count: usize) -> String {
    let style = &m.style;
    let mut extra = format!(" ({count})");
    if m.sort_mode == ServiceSort::Triage {
        extra.push_str(&format!(" {} triage", g.dot));
    }
    if let Some(filter) = m.filter {
        extra.push_str(&format!(
            " {} {}",
            g.dot,
            style.warning(&format!("filter: {}", sanitize_plain_text(filter)))
        ));
    }
    let title = pane_title(style, "Services", m.overlays.focus == PaneFocus::Services);
    format!("{title}{extra}")
}

pub(in crate::watch_ui) fn render_services_column(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    opts: ServicePaneOpts,
) -> Vec<String> {
    let PaneSize { width, height } = opts.size;
    if height == 0 {
        return Vec::new();
    }
    let title = services_title(m, g, effective.len());
    if opts.framed && height >= 3 {
        let inner = width.saturating_sub(PANEL_FRAME_INSET_X);
        let rows = height - 2;
        let content = services_table_lines(
            m,
            effective,
            selected,
            g,
            ServiceTableOpts {
                size: PaneSize::new(inner, rows),
                with_details: opts.with_details,
                show_header: rows >= 2,
            },
        );
        return framed_panel(
            PanelChrome {
                title: &title,
                right: "",
                focused: m.overlays.focus == PaneFocus::Services,
            },
            content,
            opts.size,
            RenderStyle::new(g, &m.style),
        );
    }
    let show_header = height >= 4;
    let mut out = Vec::with_capacity(height);
    if show_header {
        out.push(fit_line(&title, width));
    }
    out.extend(services_table_lines(
        m,
        effective,
        selected,
        g,
        ServiceTableOpts {
            size: PaneSize::new(width, height - out.len()),
            with_details: opts.with_details,
            show_header,
        },
    ));
    out
}

/// Exactly `opts.size.height` rows: the column header (when `opts.show_header`),
/// the service rows, then the selected service's details and per-node GPU bars.
fn services_table_lines(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    opts: ServiceTableOpts,
) -> Vec<String> {
    let PaneSize { width, height } = opts.size;
    let style = &m.style;
    let mut out = Vec::with_capacity(height);
    if height == 0 {
        return out;
    }
    let columns = table_columns(m, effective, width, g);
    if opts.show_header {
        out.push(fit_line(&style.muted(&table_header(columns)), width));
    }

    let details = match selected.filter(|_| opts.with_details) {
        Some(service) => selected_detail_lines(m, service, columns, g, width),
        None => Vec::new(),
    };
    let gpu_nodes = if opts.with_details {
        prepare_gpu_node_lines(m, selected, g, width, !details.is_empty())
    } else {
        None
    };
    let extras = details.len() + gpu_nodes.as_ref().map_or(0, PreparedGpuNodes::natural_len);
    let remaining = height.saturating_sub(out.len());
    let table_needed = effective.len().max(1);
    let table_rows = if table_needed + extras < remaining || extras == 0 {
        table_needed.min(remaining)
    } else {
        table_needed.min((remaining * 2 / 3).max(3)).min(remaining)
    };

    if effective.is_empty() {
        let message = if m.filter.is_some() {
            "  no services match filter"
        } else {
            "  no services tracked"
        };
        out.push(fit_line(&style.muted(message), width));
    } else {
        let overflow = effective.len() > table_rows;
        let visible_rows = if overflow {
            table_rows.saturating_sub(1).max(1)
        } else {
            table_rows
        };
        let first = service_viewport_start(m.selected_index, effective.len(), visible_rows);
        for (index, service) in effective.iter().enumerate().skip(first).take(visible_rows) {
            out.push(service_row(m, index, service, columns, g, width));
        }
        if overflow && out.len() < height {
            let hidden = effective.len() - visible_rows;
            out.push(fit_line(
                &style.muted(&format!("  (+{hidden} more)")),
                width,
            ));
        }
    }

    if (!details.is_empty() || gpu_nodes.is_some()) && out.len() + 2 <= height {
        out.push(pad_line("", width));
        for line in details {
            if out.len() >= height {
                break;
            }
            out.push(fit_line(&line, width));
        }
        if let Some(gpu_nodes) = gpu_nodes {
            let gpu_budget = height.saturating_sub(out.len());
            for line in gpu_nodes.render(gpu_budget, style) {
                if out.len() >= height {
                    break;
                }
                out.push(fit_line(&line, width));
            }
        }
    }
    out.truncate(height);
    out.resize_with(height, || pad_line("", width));
    out
}
