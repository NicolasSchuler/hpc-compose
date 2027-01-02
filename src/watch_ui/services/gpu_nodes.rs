//! Per-node GPU utilization, memory, and power bars under the services table.

use super::node_column_width;
use crate::job::measurements::GpuNodeSummary;
use crate::job::observations::PsServiceRow;
use crate::term::StyleContext;
use crate::watch_ui::charts::{job_is_cpu_only, whole};
use crate::watch_ui::model::WatchFrameModel;
use crate::watch_ui::telemetry::WatchTelemetry;
use crate::watch_ui::text::{pad_line, sanitize_plain_text};
use crate::watch_ui::widgets::{Glyphs, ellipsize_start, gauge_bar, memory_usage_text, mib_to_gib};

const MAX_GPU_NODE_LINES: usize = 8;

/// Precomputed per-node GPU rows ready to measure for layout budgeting and
/// truncate once to the remaining pane height without re-expanding hostlists.
pub(super) struct PreparedGpuNodes {
    needs_separator: bool,
    title: String,
    entries: Vec<(String, usize)>,
}

impl PreparedGpuNodes {
    /// Row count when given the default uncapped budget (`MAX_GPU_NODE_LINES`
    /// plus title, optional separator, and overflow summary).
    pub(super) fn natural_len(&self) -> usize {
        let overhead = usize::from(self.needs_separator) + 1;
        let body = if self.entries.len() <= MAX_GPU_NODE_LINES {
            self.entries.len()
        } else {
            MAX_GPU_NODE_LINES + 1
        };
        overhead + body
    }

    pub(super) fn render(self, max_lines: usize, style: &StyleContext) -> Vec<String> {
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
pub(in crate::watch_ui) fn gpu_node_lines(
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

/// Resolved scope and ordered reporting/silent node entries for GPU rows.
struct GpuNodeScope<'a> {
    scoped_to_service: bool,
    silent_entries: Vec<(String, usize)>,
    ordered_nodes: Vec<(usize, &'a GpuNodeSummary)>,
}

fn resolve_gpu_node_scope<'a>(
    m: &WatchFrameModel<'_>,
    telemetry: &'a WatchTelemetry,
    selected: Option<&PsServiceRow>,
) -> GpuNodeScope<'a> {
    // Read expected allocation nodes from `node_coverage()` (which prefers
    // collector coverage over raw `telemetry.expected_nodes`).
    let expected_nodes = telemetry
        .node_coverage()
        .map_or(telemetry.expected_nodes, |(_, expected)| expected)
        .max(telemetry.gpu_nodes.len());
    let missing_count = expected_nodes.saturating_sub(telemetry.gpu_nodes.len());

    // Scope to the selected service's expanded nodelist when known and it
    // matches reporting or missing allocation nodes; otherwise show the full
    // allocation under an explicit `"Allocation GPUs"` heading.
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

    GpuNodeScope {
        scoped_to_service,
        silent_entries,
        ordered_nodes,
    }
}

pub(super) fn prepare_gpu_node_lines(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    has_preceding_details: bool,
) -> Option<PreparedGpuNodes> {
    let telemetry = m.telemetry.current?;
    if (telemetry.gpu_nodes.is_empty() && !telemetry.has_partial_gpu_coverage_now())
        || job_is_cpu_only(m)
    {
        return None;
    }
    let style = &m.style;
    // These are the newest readings; a finished run's means are in the
    // header and the telemetry panel.
    let settled = m.telemetry.finished.is_some()
        || (m.archive_mode && m.replay_badge.is_none())
        || m.snapshot.scheduler.terminal;
    let bar_cells = if width >= 44 { 10 } else { 6 };

    let scope = resolve_gpu_node_scope(m, telemetry, selected);
    let needs_separator = !scope.scoped_to_service && has_preceding_details;
    let base_title = if scope.scoped_to_service {
        "GPU per node"
    } else {
        "Allocation GPUs"
    };
    let title = style.muted(&if settled {
        format!("{base_title} {} last sample", g.dot)
    } else {
        base_title.to_string()
    });

    let reporting_names: Vec<String> = scope
        .ordered_nodes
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
            .chain(scope.silent_entries.iter().map(|(label, _)| label.as_str())),
    )
    .max(8);

    // Unobserved nodes first, then reporting nodes, in one unified list.
    let mut entries: Vec<(String, usize)> =
        Vec::with_capacity(scope.silent_entries.len() + scope.ordered_nodes.len());
    for (label, count) in scope.silent_entries {
        let line = format!(
            "{} {} {}",
            pad_line(&ellipsize_start(&label, name_width, g), name_width),
            style.warning(g.hatch),
            style.muted("no samples")
        );
        entries.push((line, count));
    }
    for (index, node) in scope.ordered_nodes {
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
