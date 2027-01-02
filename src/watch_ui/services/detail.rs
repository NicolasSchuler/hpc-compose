//! Compact and full-body detail views for a single tracked service.

use super::table::TableColumns;
use super::{readiness_label, service_display_label, waiting_for};
use crate::job::observations::PsServiceRow;
use crate::time_util::format_duration_human;
use crate::watch_ui::model::{WatchFrameModel, job_is_queued};
use crate::watch_ui::text::{fit_line, pad_line, sanitize_plain_text, visible_width, yes_no_short};
use crate::watch_ui::widgets::Glyphs;
use std::borrow::Cow;
use unicode_width::UnicodeWidthStr;

/// The selected service under the table: only what the table has no room
/// for (`columns` says what it shows). `Enter` shows everything.
pub(super) fn selected_detail_lines(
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

/// Builds the full-body detail panel for one service: everything the compact
/// table cannot show, using the same resolved display label (`WAIT`, `NOTRUN`,
/// `QUEUED`, ...) as the services table, header, and DAG. Lines are fit to
/// `width`; at most `height` rows return.
pub(in crate::watch_ui) fn render_service_detail(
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
