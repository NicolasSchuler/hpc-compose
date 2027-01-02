//! Service table, selected service detail, and per-node resource summaries.

mod detail;
mod gpu_nodes;
mod table;

pub(super) use self::detail::render_service_detail;
#[cfg(test)]
pub(super) use self::gpu_nodes::gpu_node_lines;
#[cfg(test)]
pub(super) use self::table::table_columns;
pub(super) use self::table::{
    ServicePaneOpts, left_pane_width, render_services_column, service_ready_label,
    styled_ready_label,
};

use super::model::{WatchFrameModel, job_is_queued};
use super::selection::{service_has_ended, service_matches_failure};
use crate::insight::service_graph::{service_was_launched, unmet_dependencies};
use crate::job::observations::PsServiceRow;
use crate::term::StyleContext;
use unicode_width::UnicodeWidthStr;

pub(super) const STATE_COLUMN_WIDTH: usize = 6;
/// Narrowest node-name column (the `NODE` header).
pub(super) const NODE_COLUMN_MIN_WIDTH: usize = 4;
/// Widest node-name column of the services table; longer names keep their
/// distinguishing tail behind an ellipsis.
pub(super) const NODE_COLUMN_MAX_WIDTH: usize = 14;
pub(super) const ENDS_JOB_LABEL: &str = "ends job";
/// Narrowest findings column that wraps a full summary under its title;
/// narrower ones state the one-line short summary.
pub(super) const FINDING_WRAP_MIN_WIDTH: usize = 100;
pub(super) const READY_COLUMN_MAX_WIDTH: usize = 14;
/// State label of a service a finished job never started.
pub(super) const NOT_STARTED_LABEL: &str = "NOTRUN";

/// Width of the node-name column: the longest of `names`, at least the
/// `NODE` header, at most [`NODE_COLUMN_MAX_WIDTH`].
pub(super) fn node_column_width<'a>(names: impl Iterator<Item = &'a str>) -> usize {
    names
        .map(UnicodeWidthStr::width)
        .max()
        .unwrap_or(0)
        .clamp(NODE_COLUMN_MIN_WIDTH, NODE_COLUMN_MAX_WIDTH)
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
