//! Service table, selected service detail and per-node resource summaries.

use super::charts::{job_is_cpu_only, whole};
use super::input::PaneFocus;
use super::model::{WatchFrameModel, job_is_queued};
use super::preferences::ServiceSort;
use super::selection::{service_has_ended, service_matches_failure};
use super::telemetry::WatchTelemetry;
use super::text::{
    fit_line, pad_line, sanitize_plain_text, strip_ansi, visible_width, yes_no_short,
};
use super::widgets::{
    Glyphs, PANEL_FRAME_INSET_X, PaneSize, PanelChrome, RenderStyle, ellipsize, ellipsize_middle,
    ellipsize_start, format_compact_duration, framed_panel, gauge_bar, memory_usage_text,
    mib_to_gib,
};
use crate::design_tokens::design_tokens;
use crate::insight::service_graph::{service_was_launched, unmet_dependencies};
use crate::job::measurements::GpuNodeSummary;
use crate::job::observations::PsServiceRow;
use crate::term::StyleContext;
use crate::time_util::format_duration_human;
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

pub(super) const STATE_COLUMN_WIDTH: usize = 6;
/// Narrowest node-name column (the `NODE` header).
pub(super) const NODE_COLUMN_MIN_WIDTH: usize = 4;
const UP_COLUMN_WIDTH: usize = 5;
const RESTART_COLUMN_WIDTH: usize = 5;
const EXIT_COLUMN_WIDTH: usize = 3;

const MAX_GPU_NODE_LINES: usize = 8;

/// Widest node-name column of the services table; longer names keep their
/// distinguishing tail behind an ellipsis.
pub(super) const NODE_COLUMN_MAX_WIDTH: usize = 14;

/// Column widths for the service table at a given pane width.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TableColumns {
    name: usize,
    /// Dependency column (`═▶ db`); 0 when hidden.
    pub(super) after: usize,
    /// Readiness column (`http:8000 ✓`); 0 when hidden.
    ready: usize,
    /// Node-name column; 0 when hidden.
    pub(super) node: usize,
    pub(super) up: bool,
    /// The `ends job` marker column.
    pub(super) ends: bool,
}

pub(super) const ENDS_JOB_LABEL: &str = "ends job";
/// Cells every service row uses besides the name and optional columns: the
/// marker/index gutter, state, and the restart and exit columns, with their
/// separating spaces.
const TABLE_FIXED_WIDTH: usize =
    3 + STATE_COLUMN_WIDTH + 1 + 1 + RESTART_COLUMN_WIDTH + 1 + EXIT_COLUMN_WIDTH;
const AFTER_COLUMN_MAX_WIDTH: usize = 20;
/// Narrowest findings column that wraps a full summary under its title;
/// narrower ones state the one-line short summary.
pub(super) const FINDING_WRAP_MIN_WIDTH: usize = 100;
pub(super) const READY_COLUMN_MAX_WIDTH: usize = 14;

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
pub(super) fn service_ready_label(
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

pub(super) fn styled_ready_label(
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
pub(super) fn left_pane_width(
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

pub(super) fn table_columns(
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

/// Width of the node-name column: the longest of `names`, at least the
/// `NODE` header, at most [`NODE_COLUMN_MAX_WIDTH`].
pub(super) fn node_column_width<'a>(names: impl Iterator<Item = &'a str>) -> usize {
    names
        .map(UnicodeWidthStr::width)
        .max()
        .unwrap_or(0)
        .clamp(NODE_COLUMN_MIN_WIDTH, NODE_COLUMN_MAX_WIDTH)
}

/// Node-name column width of the services table.
fn service_node_width(effective: &[&PsServiceRow]) -> usize {
    node_column_width(
        effective
            .iter()
            .map(|service| service.nodelist.as_deref().unwrap_or("-")),
    )
}

/// Whether `service` is currently healthy and still live (not ended or failed).
pub(super) fn service_is_live_ready(service: &PsServiceRow) -> bool {
    service.healthy == Some(true)
        && !service_has_ended(service)
        && !service_matches_failure(service)
}

/// The services that were seen not ready in `before` and are ready in `after`.
pub(super) fn newly_ready(before: &[PsServiceRow], after: &[PsServiceRow]) -> Vec<String> {
    let was_waiting = |name: &str| {
        before
            .iter()
            .any(|service| service.service_name == name && service.healthy != Some(true))
    };
    after
        .iter()
        .filter(|service| service_is_live_ready(service))
        .filter(|service| was_waiting(&service.service_name))
        .map(|service| service.service_name.clone())
        .collect()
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
    if m.newly_ready.contains(&service.service_name)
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

/// A pane title; the focused pane's is bracketed on every terminal, with
/// colour only as reinforcement, so focus never depends on hue.
pub(super) fn pane_title(style: &StyleContext, label: &str, focused: bool) -> String {
    if focused {
        let bracketed = format!("[{label}]");
        if style.color() {
            style.info(&style.heading(&bracketed))
        } else {
            bracketed
        }
    } else {
        style.heading(label)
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
    let title = pane_title(style, "Services", m.focus == PaneFocus::Services);
    format!("{title}{extra}")
}

/// Layout and chrome options for rendering the services pane.
#[derive(Debug, Clone, Copy)]
pub(super) struct ServicePaneOpts {
    pub(super) size: PaneSize,
    pub(super) with_details: bool,
    pub(super) framed: bool,
}

#[derive(Debug, Clone, Copy)]
struct ServiceTableOpts {
    size: PaneSize,
    with_details: bool,
    show_header: bool,
}

pub(super) fn render_services_column(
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
                focused: m.focus == PaneFocus::Services,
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

pub(super) fn readiness_label(service: &PsServiceRow) -> &'static str {
    match (service.readiness_configured, service.healthy) {
        (Some(false), _) => "- (no probe)",
        (_, Some(true)) => "yes",
        // A service that ended is no longer probed; "not yet" would promise
        // a readiness that cannot come.
        (Some(true), Some(false)) if service_has_ended(service) => "- (ended)",
        (Some(true), Some(false)) => "not yet",
        _ => "-",
    }
}

/// The selected service under the table: only what the table has no room
/// for (`columns` says what it shows). `Enter` shows everything.
fn selected_detail_lines(
    m: &WatchFrameModel<'_>,
    service: &PsServiceRow,
    columns: TableColumns,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    let style = &m.style;
    let service_name = sanitize_plain_text(&service.service_name);
    let label_width = width.saturating_sub(UnicodeWidthStr::width(service_name.as_ref()) + 3);
    let mut lines = vec![style.muted(&format!(
        "{} {} {}",
        g.hbar,
        style.heading(&service_name),
        g.hbar.repeat(label_width)
    ))];
    let mut fact = |label: &str, value: String| {
        lines.push(format!("{} {value}", style.muted(&pad_line(label, 6))));
    };
    let waiting = waiting_for(m, service);
    if !waiting.is_empty() {
        let deps = waiting
            .iter()
            .map(|dep| sanitize_plain_text(dep))
            .collect::<Vec<_>>()
            .join(", ");
        fact("needs", format!("waiting for {deps}"));
    }
    if columns.ready == 0 {
        fact("ready", readiness_label(service).to_string());
    }
    let nodelist = service
        .nodelist
        .as_deref()
        .map_or(Cow::Borrowed("-"), sanitize_plain_text);
    let many = |count: Option<u32>, noun: &str| {
        count
            .filter(|count| *count > 1)
            .map(|count| format!(" {} {count} {noun}", g.dot))
            .unwrap_or_default()
    };
    let size = format!(
        "{}{}",
        many(service.nodes, "nodes"),
        many(service.ntasks, "tasks")
    );
    if !size.is_empty() || (service.nodelist.is_some() && visible_width(&nodelist) > columns.node) {
        fact("node", format!("{nodelist}{size}"));
    }
    if !columns.up
        && let Some(seconds) = service.duration_seconds
    {
        fact("up", format_duration_human(seconds));
    }
    if let Some(policy) = &service.failure_policy_mode {
        fact("policy", sanitize_plain_text(policy).into_owned());
    }
    if let Some(pid) = service.launcher_pid {
        fact("pid", pid.to_string());
    }
    if lines.len() <= 1 {
        return Vec::new();
    }
    lines
}

/// Precomputed per-node GPU rows ready to measure for layout budgeting and
/// truncate once to the remaining pane height without re-expanding hostlists.
struct PreparedGpuNodes {
    needs_separator: bool,
    title: String,
    entries: Vec<(String, usize)>,
}

impl PreparedGpuNodes {
    /// Row count when given the default uncapped budget (`MAX_GPU_NODE_LINES`
    /// plus title, optional separator, and overflow summary).
    fn natural_len(&self) -> usize {
        let overhead = usize::from(self.needs_separator) + 1;
        let body = if self.entries.len() <= MAX_GPU_NODE_LINES {
            self.entries.len()
        } else {
            MAX_GPU_NODE_LINES + 1
        };
        overhead + body
    }

    fn render(self, max_lines: usize, style: &StyleContext) -> Vec<String> {
        let overhead = usize::from(self.needs_separator) + 1;
        if self.entries.is_empty() || max_lines <= overhead {
            return Vec::new();
        }
        let available = max_lines - overhead;
        let max_visible = MAX_GPU_NODE_LINES.min(available);
        let mut lines = Vec::with_capacity(max_lines.min(overhead + self.entries.len() + 1));
        if self.needs_separator {
            lines.push(String::new());
        }
        lines.push(self.title);
        if self.entries.len() <= max_visible {
            lines.extend(self.entries.into_iter().map(|(line, _)| line));
        } else {
            let shown = if available > MAX_GPU_NODE_LINES {
                MAX_GPU_NODE_LINES
            } else {
                available.saturating_sub(1)
            };
            let hidden_nodes: usize = self.entries[shown..].iter().map(|(_, count)| *count).sum();
            let noun = if hidden_nodes == 1 { "node" } else { "nodes" };
            lines.extend(self.entries.into_iter().take(shown).map(|(line, _)| line));
            lines.push(style.muted(&format!("  (+{hidden_nodes} more {noun})")));
        }
        lines
    }
}

/// Renders per-node GPU bars scoped to `selected`'s expanded `nodelist` when
/// known (titled `"GPU per node"`), or falls back to allocation-wide GPUs
/// preceded by a blank separator and titled `"Allocation GPUs"`. Reads
/// `telemetry.node_coverage()` for expected nodes and unifies silent +
/// reporting truncation under one `MAX_GPU_NODE_LINES` / `max_lines` budget.
#[cfg(test)]
pub(super) fn gpu_node_lines(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    max_lines: usize,
    has_preceding_details: bool,
) -> Vec<String> {
    prepare_gpu_node_lines(m, selected, g, width, has_preceding_details)
        .map_or_else(Vec::new, |prepared| prepared.render(max_lines, &m.style))
}

fn prepare_gpu_node_lines(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    has_preceding_details: bool,
) -> Option<PreparedGpuNodes> {
    let telemetry = m.telemetry?;
    if (telemetry.gpu_nodes.is_empty() && !telemetry.has_partial_gpu_coverage_now())
        || job_is_cpu_only(m)
    {
        return None;
    }
    let style = &m.style;
    // These are the newest readings; a finished run's means are in the
    // header and the telemetry panel.
    let settled = m.finished.is_some()
        || (m.archive_mode && m.replay_badge.is_none())
        || m.snapshot.scheduler.terminal;
    let bar_cells = if width >= 44 { 10 } else { 6 };

    // Read expected allocation nodes from `node_coverage()` (which prefers
    // collector coverage over raw `telemetry.expected_nodes`).
    let expected_nodes = telemetry
        .node_coverage()
        .map_or(telemetry.expected_nodes, |(_, expected)| expected)
        .max(telemetry.gpu_nodes.len());
    let missing_count = expected_nodes.saturating_sub(telemetry.gpu_nodes.len());

    // Scope to the selected service's expanded nodelist when known and it
    // matches reporting or missing allocation nodes; otherwise show the full
    // allocation under an explicit `"Allocation GPUs"` heading with a blank
    // separator below the selected service's details.
    let service_hosts: Vec<String> = selected
        .and_then(|service| service.nodelist.as_deref())
        .map(crate::redaction::expand_slurm_hostlist)
        .unwrap_or_default();
    let scoped_reporting: Vec<(usize, &GpuNodeSummary)> = if !service_hosts.is_empty() {
        telemetry
            .gpu_nodes
            .iter()
            .enumerate()
            .filter(|(_, node)| {
                node.node
                    .as_deref()
                    .is_some_and(|name| service_hosts.iter().any(|host| host == name))
            })
            .collect()
    } else {
        Vec::new()
    };
    let scoped_silent: Vec<String> = if !service_hosts.is_empty() && missing_count > 0 {
        service_hosts
            .iter()
            .filter(|host| {
                !telemetry
                    .gpu_nodes
                    .iter()
                    .any(|node| node.node.as_deref() == Some(host.as_str()))
            })
            .take(missing_count)
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    let scoped_to_service =
        !service_hosts.is_empty() && (!scoped_reporting.is_empty() || !scoped_silent.is_empty());

    let needs_separator = !scoped_to_service && has_preceding_details;
    let base_title = if scoped_to_service {
        "GPU per node"
    } else {
        "Allocation GPUs"
    };
    let title = style.muted(&if settled {
        format!("{base_title} {} last sample", g.dot)
    } else {
        base_title.to_string()
    });

    // Collect silent entries as `(sanitized_label, node_count)` and reporting
    // entries for unified formatting and truncation.
    let (silent_entries, mut ordered_nodes) = if scoped_to_service {
        let silent: Vec<(String, usize)> = scoped_silent
            .into_iter()
            .map(|host| (sanitize_plain_text(&host).into_owned(), 1))
            .collect();
        (silent, scoped_reporting)
    } else {
        let missing_names: Vec<String> = silent_allocation_nodes(m, telemetry)
            .into_iter()
            .take(missing_count)
            .collect();
        let unnamed = missing_count.saturating_sub(missing_names.len());
        let mut silent: Vec<(String, usize)> = missing_names
            .into_iter()
            .map(|host| (sanitize_plain_text(&host).into_owned(), 1))
            .collect();
        if unnamed > 0 {
            silent.push((
                format!("+{unnamed} node{}", if unnamed == 1 { "" } else { "s" }),
                unnamed,
            ));
        }
        (silent, telemetry.gpu_nodes.iter().enumerate().collect())
    };
    ordered_nodes.sort_by_key(|(_, node)| node.avg_utilization_gpu.is_some());

    let reporting_names: Vec<String> = ordered_nodes
        .iter()
        .map(|(index, node)| {
            node.node
                .as_deref()
                .map(|raw| sanitize_plain_text(raw).into_owned())
                .unwrap_or_else(|| format!("node{index}"))
        })
        .collect();
    let name_width = node_column_width(
        reporting_names
            .iter()
            .map(String::as_str)
            .chain(silent_entries.iter().map(|(label, _)| label.as_str())),
    )
    .max(8);

    // Unobserved nodes first, then reporting nodes, in one unified list.
    let mut entries: Vec<(String, usize)> =
        Vec::with_capacity(silent_entries.len() + ordered_nodes.len());
    for (label, count) in silent_entries {
        let line = format!(
            "{} {} {}",
            pad_line(&ellipsize_start(&label, name_width, g), name_width),
            style.warning(g.hatch),
            style.muted("no samples")
        );
        entries.push((line, count));
    }
    for (index, node) in ordered_nodes {
        entries.push((
            gpu_node_line(node, index, name_width, bar_cells, g, style),
            1,
        ));
    }

    (!entries.is_empty()).then_some(PreparedGpuNodes {
        needs_separator,
        title,
        entries,
    })
}

/// Allocation nodes, from the services' Slurm node lists, that have no GPU
/// summary in `telemetry`, in node-list order.
fn silent_allocation_nodes(m: &WatchFrameModel<'_>, telemetry: &WatchTelemetry) -> Vec<String> {
    let mut silent: Vec<String> = Vec::new();
    for service in &m.snapshot.services {
        let Some(list) = service.nodelist.as_deref() else {
            continue;
        };
        for host in crate::redaction::expand_slurm_hostlist(list) {
            let reporting = telemetry
                .gpu_nodes
                .iter()
                .any(|node| node.node.as_deref() == Some(host.as_str()));
            if !reporting && !silent.contains(&host) {
                silent.push(host);
            }
        }
    }
    silent
}

fn gpu_node_line(
    node: &GpuNodeSummary,
    index: usize,
    name_width: usize,
    bar_cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> String {
    let name = node
        .node
        .as_deref()
        .map(|raw| sanitize_plain_text(raw).into_owned())
        .unwrap_or_else(|| format!("node{index}"));
    let mut line = format!(
        "{} {}{}",
        pad_line(&ellipsize_start(&name, name_width, g), name_width),
        node.gpu_count,
        g.times
    );
    match node.avg_utilization_gpu {
        Some(util) => {
            let util = util.round() as u64;
            line.push_str(&format!(
                " {} {}",
                gauge_bar(util, bar_cells, g, style, StyleContext::metric_gpu),
                pad_line(&format!("{util}%"), 4)
            ));
        }
        None => line.push_str(&format!(" {}", style.muted("util -"))),
    }
    if let (Some(used), Some(total)) = (node.memory_used_mib, node.memory_total_mib) {
        let percent = (used * 100).checked_div(total).unwrap_or(0);
        line.push_str(&format!(
            " {} {}",
            g.dot,
            memory_usage_text(
                style,
                percent,
                &format!("{}/{} GiB", mib_to_gib(used), mib_to_gib(total)),
                g
            )
        ));
    }
    if let Some(power) = node.power_draw_w {
        line.push_str(&format!(" {} {} W", g.dot, whole(power)));
    }
    line
}

pub(super) fn service_viewport_start(selected: usize, count: usize, rows: usize) -> usize {
    selected
        .saturating_sub(rows.saturating_sub(1))
        .min(count.saturating_sub(rows))
}

/// Dependencies `service` is still waiting for: the unmet `depends_on`
/// conditions ([`unmet_dependencies`]) of a service the supervisor has not
/// launched yet, in a running job. Empty otherwise.
pub(super) fn waiting_for<'a>(m: &'a WatchFrameModel<'_>, service: &PsServiceRow) -> Vec<&'a str> {
    let scheduler = &m.snapshot.scheduler;
    let Some(graph) = m.service_graph else {
        return Vec::new();
    };
    if scheduler.terminal
        || job_is_queued(scheduler)
        || service_was_launched(service)
        || service_matches_failure(service)
    {
        return Vec::new();
    }
    unmet_dependencies(graph, &service.service_name, &m.snapshot.services)
        .into_iter()
        .map(|edge| edge.from.as_str())
        .collect()
}

/// State label of a row as the services table shows it: `WAIT` for a
/// service still waiting on a dependency, else [`service_state_label`].
pub(super) fn service_display_label(
    m: &WatchFrameModel<'_>,
    service: &PsServiceRow,
    queued: bool,
) -> &'static str {
    if !waiting_for(m, service).is_empty() {
        return "WAIT";
    }
    // A finished job's service with no evidence it ever ran did not run:
    // say so instead of borrowing the outcome of a service that ran and
    // failed. A failure that is the service's own (nothing else failed
    // after running, as when its launch failed) stays a failure.
    if m.snapshot.scheduler.terminal
        && !service_was_launched(service)
        && service.last_exit_code.is_none()
    {
        let failed_elsewhere = m.snapshot.services.iter().any(|other| {
            other.service_name != service.service_name
                && service_was_launched(other)
                && service_matches_failure(other)
        });
        if !service_matches_failure(service) || failed_elsewhere {
            return NOT_STARTED_LABEL;
        }
    }
    service_state_label(service, queued)
}

/// State label of a service a finished job never started.
pub(super) const NOT_STARTED_LABEL: &str = "NOTRUN";

fn service_state_label(service: &PsServiceRow, queued: bool) -> &'static str {
    if service_matches_failure(service) {
        return "FAIL";
    }
    if queued {
        return "QUEUED";
    }
    match service.status.as_deref() {
        Some("ready") => "READY",
        Some("running") => "RUN",
        Some("starting") => "START",
        Some("restarting") => "RESTRT",
        Some("stopped") => "STOP",
        Some("exited") => {
            if service.completed_successfully == Some(true) || service.last_exit_code == Some(0) {
                "DONE"
            } else {
                "EXIT"
            }
        }
        Some("failed") => "FAIL",
        Some("unknown") | None => "UNK",
        Some(_) => "STATE",
    }
}

pub(super) fn styled_state_label(style: &StyleContext, label: &str, padded: &str) -> String {
    match label {
        "READY" | "RUN" | "DONE" => style.success(padded),
        "STOP" => style.info(padded),
        "START" | "QUEUED" | "RESTRT" | "WAIT" => style.warning(padded),
        "FAIL" | "EXIT" => style.danger(padded),
        "UNK" | NOT_STARTED_LABEL => style.muted(padded),
        _ => padded.to_string(),
    }
}

fn restart_summary(service: &PsServiceRow) -> String {
    match (service.restart_count, service.max_restarts) {
        (Some(count), Some(max)) => format!("{count}/{max}"),
        (Some(count), None) => count.to_string(),
        _ => "-".to_string(),
    }
}

/// Builds the full-body detail panel for one service: everything the compact
/// table cannot show, using the same resolved display label (`WAIT`, `NOTRUN`,
/// `QUEUED`, ...) as the services table, header, and DAG. Lines are fit to
/// `width`; at most `height` rows return.
pub(super) fn render_service_detail(
    m: &WatchFrameModel<'_>,
    service: &PsServiceRow,
    width: usize,
    height: usize,
) -> Vec<String> {
    let style = &m.style;
    let waiting = waiting_for(m, service);
    let queued = job_is_queued(&m.snapshot.scheduler);
    let state_label = service_display_label(m, service, queued);
    let yes_no = |value: Option<bool>| value.map(yes_no_short).unwrap_or("-").to_string();
    let text = |value: &Option<String>| {
        value
            .as_deref()
            .map(|raw| sanitize_plain_text(raw).into_owned())
            .unwrap_or_else(|| "-".to_string())
    };
    let num = |value: Option<i64>| {
        value
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".to_string())
    };

    let mut rows: Vec<String> = Vec::new();
    rows.push(style.heading(&format!(
        "[ {} ]  {state_label}",
        sanitize_plain_text(&service.service_name),
    )));
    rows.push(format!("step        {}", text(&service.step_name)));
    rows.push(format!(
        "pid         {}    ready {}",
        num(service.launcher_pid.map(i64::from)),
        readiness_label(service)
    ));
    if waiting.is_empty() {
        rows.push(format!("status      {}", text(&service.status)));
    } else {
        let waiting_list = waiting
            .iter()
            .map(|dep| sanitize_plain_text(dep))
            .collect::<Vec<_>>()
            .join(", ");
        rows.push(format!("status      waiting for {waiting_list}"));
    }
    rows.push(format!(
        "exit        {}    completed {}",
        num(service.last_exit_code.map(i64::from)),
        yes_no(service.completed_successfully)
    ));
    rows.push(format!(
        "placement   {}   nodes {}   ntasks {} ({}/node)",
        text(&service.placement_mode),
        num(service.nodes.map(i64::from)),
        num(service.ntasks.map(i64::from)),
        num(service.ntasks_per_node.map(i64::from))
    ));
    rows.push(format!("nodelist    {}", text(&service.nodelist)));
    rows.push(format!(
        "policy      {}   ready-cfg {}",
        text(&service.failure_policy_mode),
        yes_no(service.readiness_configured)
    ));
    rows.push(format!(
        "restarts    {}/{}   window {}s ({} max, {} failed)",
        num(service.restart_count.map(i64::from)),
        num(service.max_restarts.map(i64::from)),
        num(service.window_seconds.map(|v| v as i64)),
        num(service.max_restarts_in_window.map(i64::from)),
        num(service.restart_failures_in_window.map(i64::from))
    ));
    if let Some(duration) = service.duration_seconds {
        rows.push(format!("duration    {}", format_duration_human(duration)));
    }
    if let Some(assertions) = &service.assertions {
        let summary = if !assertions.failures.is_empty() {
            let joined = assertions
                .failures
                .iter()
                .map(|failure| sanitize_plain_text(failure))
                .collect::<Vec<_>>()
                .join("; ");
            format!("{} failed: {joined}", assertions.failures.len())
        } else {
            assertions
                .status
                .as_deref()
                .map(|status| sanitize_plain_text(status).into_owned())
                .unwrap_or_else(|| {
                    if assertions.configured {
                        "configured".to_string()
                    } else {
                        "-".to_string()
                    }
                })
        };
        rows.push(format!("assertions  {summary}"));
    }
    rows.push(format!(
        "log         {}",
        sanitize_plain_text(&service.path.display().to_string())
    ));
    rows.into_iter()
        .take(height)
        .map(|line| fit_line(&line, width))
        .collect()
}
