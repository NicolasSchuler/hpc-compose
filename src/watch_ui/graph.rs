//! Draw service dependencies and lifecycle tracks.

use super::charts::render_time_ruler;
use super::model::{WatchFrameModel, job_is_queued};
use super::overlays::scrolled_rows;
use super::selection::service_matches_failure;
use super::services::{
    ENDS_JOB_LABEL, READY_COLUMN_MAX_WIDTH, STATE_COLUMN_WIDTH, node_column_width,
    service_display_label, service_ready_label, styled_ready_label, styled_state_label,
};
use super::text::{fit_line, pad_line, sanitize_plain_text, visible_width};
use super::widgets::{
    Glyphs, PANEL_FRAME_INSET_X, PaneSize, PanelChrome, RenderStyle, ellipsize, ellipsize_middle,
    ellipsize_start, format_compact_duration, framed_panel,
};
use crate::design_tokens::design_tokens;
use crate::job::observations::PsServiceRow;
use crate::term::StyleContext;
use unicode_width::UnicodeWidthStr;

/// Service-name column of the DAG view: wide enough for the `LIFECYCLE`
/// label, ellipsized beyond the maximum.
const DAG_NAME_MIN_WIDTH: usize = 9;
const DAG_NAME_MAX_WIDTH: usize = 18;
/// Cells reserved for the note after each lifecycle track.
const LIFECYCLE_NOTE_WIDTH: usize = 18;

/// The connector for a `depends_on` condition: `─▶` started, `═▶` healthy,
/// `┄▶` completed successfully (ASCII `->`, `=>`, `..>`).
fn dependency_connector(style: &StyleContext, condition: &str) -> &'static str {
    let token = design_tokens().dependency_edges.for_condition(condition);
    if style.unicode() {
        token.unicode.as_str()
    } else {
        token.ascii.as_str()
    }
}

/// Full-screen service DAG plus lifecycle timeline, toggled with `D`.
/// Services are listed by dependency layer; each row names the services it
/// unblocks, and the timeline shows when each one started, became ready,
/// and exited.
pub(super) fn render_dag_view(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    height: usize,
) -> Vec<String> {
    if height == 0 {
        return Vec::new();
    }
    let style = &m.style;
    let inner = width.saturating_sub(PANEL_FRAME_INSET_X);
    let queued = job_is_queued(&m.snapshot.scheduler);
    let row_for = |name: &str| {
        m.snapshot
            .services
            .iter()
            .find(|service| service.service_name == name)
    };
    // (layer, name) in display order: graph layers first, snapshot order within.
    let order: Vec<(Option<usize>, &str)> = match m.service_graph {
        Some(graph) => {
            let mut nodes = graph.nodes.iter().collect::<Vec<_>>();
            nodes.sort_by_key(|node| node.layer);
            nodes
                .into_iter()
                .map(|node| (Some(node.layer), node.name.as_str()))
                .collect()
        }
        None => m
            .snapshot
            .services
            .iter()
            .map(|service| (None, service.service_name.as_str()))
            .collect(),
    };
    let name_width = order
        .iter()
        .map(|(_, name)| UnicodeWidthStr::width(*name))
        .max()
        .unwrap_or(DAG_NAME_MIN_WIDTH)
        .clamp(DAG_NAME_MIN_WIDTH, DAG_NAME_MAX_WIDTH);
    let node_for = |name: &str| {
        row_for(name)
            .and_then(|service| service.nodelist.as_deref())
            .or_else(|| {
                m.service_graph
                    .and_then(|graph| graph.node(name))
                    .and_then(|node| node.node_placement.as_deref())
            })
            .map(|raw| sanitize_plain_text(raw).into_owned())
            .unwrap_or_else(|| "-".to_string())
    };
    let nodes = order
        .iter()
        .map(|(_, name)| node_for(name))
        .collect::<Vec<_>>();
    let node_width = node_column_width(nodes.iter().map(String::as_str));

    let mut content = Vec::new();
    match m.service_graph {
        None => {
            content.push(style.muted(
                "dependency graph unavailable (compose file not readable); listing services",
            ))
        }
        Some(graph) if graph.cycle_broken => {
            content.push(style.warning("depends_on contains a cycle; layers are approximate"))
        }
        Some(graph) if graph.edges.is_empty() => {
            content.push(style.muted("no depends_on edges: every service starts at once"));
        }
        Some(_) => {}
    }
    content.push(style.muted(&format!(
        "  {} {} {} {} {} UNLOCKS",
        pad_line("LAYER", 5),
        pad_line("SERVICE", name_width),
        pad_line("STATE", STATE_COLUMN_WIDTH),
        pad_line("READY", READY_COLUMN_MAX_WIDTH),
        pad_line("NODE", node_width),
    )));
    let selected_name = selected.map(|service| service.service_name.as_str());
    // Content row of the selected service: a graph taller than the panel
    // scrolls to keep it in view.
    let mut selected_row = None;
    for ((layer, name), node) in order.iter().zip(&nodes) {
        let service = row_for(name);
        let state = service.map_or("-", |service| service_display_label(m, service, queued));
        let ready = match service.and_then(|service| service_ready_label(m, service, g)) {
            Some((probe, mark)) => {
                let probe_cells =
                    READY_COLUMN_MAX_WIDTH.saturating_sub(1 + UnicodeWidthStr::width(mark));
                styled_ready_label(style, &ellipsize(&probe, probe_cells, g), mark, g)
            }
            None => "-".to_string(),
        };
        let mut then = m
            .service_graph
            .map(|graph| {
                graph
                    .edges
                    .iter()
                    .filter(|edge| edge.from == *name)
                    .map(|edge| {
                        format!(
                            "{} {}",
                            style.info(dependency_connector(style, edge.condition)),
                            sanitize_plain_text(&edge.to)
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if m.service_graph
            .and_then(|graph| graph.node(name))
            .is_some_and(|node| node.completes_job)
        {
            then.push(style.warning(ENDS_JOB_LABEL));
        }
        let marker = if selected_name == Some(*name) {
            g.select
        } else {
            " "
        };
        let safe_name = sanitize_plain_text(name);
        if selected_name == Some(*name) {
            selected_row = Some(content.len());
        }
        // Sibling names often differ only at the end: keep both ends.
        let row = format!(
            "{marker} {} {} {} {} {} {}",
            pad_line(&layer.map_or_else(|| "-".to_string(), |l| l.to_string()), 5),
            pad_line(&ellipsize_middle(&safe_name, name_width, g), name_width),
            styled_state_label(style, state, &pad_line(state, STATE_COLUMN_WIDTH)),
            pad_line(&ready, READY_COLUMN_MAX_WIDTH),
            pad_line(&ellipsize_start(node, node_width, g), node_width),
            if then.is_empty() {
                style.muted("-")
            } else {
                then.join("  ")
            },
        );
        let row = fit_line(&row, inner);
        content.push(if selected_name == Some(*name) && style.color() {
            style.highlight(&row)
        } else {
            row
        });
    }

    content.push(String::new());
    content.extend(lifecycle_lines(m, &order, name_width, inner, g));

    let legend = [
        ("started", "service_started"),
        ("healthy", "service_healthy"),
        ("done", "service_completed_successfully"),
    ]
    .iter()
    .map(|(label, condition)| format!("{} {label}", dependency_connector(style, condition)))
    .collect::<Vec<_>>()
    .join("  ");
    let mut title = match m.service_graph.and_then(|graph| graph.job_name.as_deref()) {
        Some(job) => format!(
            "Service DAG & lifecycle {} {}",
            g.dot,
            sanitize_plain_text(job)
        ),
        None => "Service DAG & lifecycle".to_string(),
    };
    // The graph always shows every service; say so while the list is
    // filtered, so the change of scope is not silent.
    if m.filter.is_some() {
        title.push_str(&format!(" {} full topology", g.dot));
    }
    let rows = height.saturating_sub(2);
    let content = if content.len() > rows {
        let scroll = selected_row.map_or(0, |row| row.saturating_sub(rows / 2));
        scrolled_rows(content, rows, scroll, g, style).0
    } else {
        content
    };
    let heading = style.heading(&title);
    let right = style.muted(&legend);
    framed_panel(
        PanelChrome {
            title: &heading,
            right: &right,
            focused: true,
        },
        content,
        PaneSize::new(width, height),
        RenderStyle::new(g, style),
    )
}

/// The lifecycle timeline of all services in the order of the table.
pub(super) fn service_lifecycle_lines(
    m: &WatchFrameModel<'_>,
    inner: usize,
    g: &Glyphs,
) -> Vec<String> {
    let names = m
        .snapshot
        .services
        .iter()
        .map(|service| service.service_name.as_str());
    let order = names.clone().map(|name| (None, name)).collect::<Vec<_>>();
    let name_width = names
        .map(|name| visible_width(&sanitize_plain_text(name)))
        .chain(std::iter::once("LIFECYCLE".len()))
        .max()
        .unwrap_or(0)
        .min(20);
    lifecycle_lines(m, &order, name_width, inner, g)
}

/// The lifecycle timeline: one track per service from start to exit, with
/// the starting stretch (before the readiness probe passed) shaded.
fn lifecycle_lines(
    m: &WatchFrameModel<'_>,
    order: &[(Option<usize>, &str)],
    name_width: usize,
    inner: usize,
    g: &Glyphs,
) -> Vec<String> {
    let style = &m.style;
    let services = &m.snapshot.services;
    let Some(origin) = services
        .iter()
        .filter_map(|service| service.started_at)
        .min()
    else {
        return vec![style.muted("lifecycle: no service has started yet")];
    };
    let live_end = ((!m.archive_mode || m.replay_badge.is_some())
        && !m.snapshot.scheduler.terminal)
        .then_some(m.now);
    let end = services
        .iter()
        .flat_map(|service| [service.started_at, service.ready_at, service.finished_at])
        .flatten()
        .chain(live_end)
        .max()
        .unwrap_or(origin)
        .max(origin + 1);
    let span = end - origin;
    let cells = inner
        .saturating_sub(2 + name_width + 1 + 1 + LIFECYCLE_NOTE_WIDTH)
        .max(8);
    let mut lines = vec![format!(
        "  {} {}",
        style.muted(&pad_line("LIFECYCLE", name_width)),
        style.muted(&render_time_ruler(span as f64, cells)),
    )];
    for (_, name) in order {
        let service = services
            .iter()
            .find(|service| service.service_name == *name);
        let (track, note) = match service {
            Some(service) => lifecycle_track(service, origin, end, cells, g, style),
            None => (pad_line("", cells), style.muted("not started")),
        };
        lines.push(format!(
            "  {} {track} {note}",
            pad_line(
                &ellipsize_middle(&sanitize_plain_text(name), name_width, g),
                name_width
            )
        ));
    }
    lines.push(style.muted(&format!(
        "  {} starting (probe pending)  {} ready / running",
        g.empty, g.full
    )));
    lines
}

/// One service's lifecycle track over `[origin, end]` and its note.
fn lifecycle_track(
    service: &PsServiceRow,
    origin: u64,
    end: u64,
    cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> (String, String) {
    let Some(start) = service.started_at else {
        return (pad_line("", cells), style.muted("not started"));
    };
    let ready = service
        .ready_at
        .or_else(|| (service.readiness_configured != Some(true)).then_some(start));
    let stop = service.finished_at.unwrap_or(end).max(start);
    let span = (end - origin).max(1) as f64;
    let cell_of = |at: u64| ((at.saturating_sub(origin)) as f64 / span * cells as f64) as usize;
    let first = cell_of(start).min(cells - 1);
    let last = cell_of(stop).clamp(first + 1, cells);
    let ready_cell = ready.map(|at| cell_of(at).max(first));
    let failed =
        service_matches_failure(service) || service.last_exit_code.is_some_and(|code| code != 0);
    let paint_ready = |text: &str| {
        if failed {
            style.danger(text)
        } else {
            style.success(text)
        }
    };
    let starting_cells = match ready_cell {
        Some(ready_cell) => ready_cell.min(last) - first,
        None => last - first,
    };
    let ready_cells = last - first - starting_cells;
    let track = format!(
        "{}{}{}{}",
        " ".repeat(first),
        style.warning(&g.empty.repeat(starting_cells)),
        paint_ready(&g.full.repeat(ready_cells)),
        " ".repeat(cells - last),
    );
    let note = match (service.finished_at, ready) {
        (Some(finished), _) => {
            let code = service
                .last_exit_code
                .map_or_else(|| "-".to_string(), |code| code.to_string());
            let text = format!(
                "exit {code} {} {}",
                g.dot,
                format_compact_duration(finished.saturating_sub(start))
            );
            if failed {
                style.danger(&text)
            } else {
                style.muted(&text)
            }
        }
        (None, Some(ready)) if ready > start => style.muted(&format!(
            "ready after {}",
            format_compact_duration(ready - start)
        )),
        (None, Some(_)) => style.muted("running"),
        (None, None) => style.warning(&format!(
            "starting {} {}",
            g.dot,
            format_compact_duration(end.saturating_sub(start))
        )),
    };
    (track, fit_line(&note, LIFECYCLE_NOTE_WIDTH))
}
