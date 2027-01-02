//! Tracked job picker overlay (`J`).

use super::overlay_centered_box;
use crate::output::layout::format_age_seconds;
use crate::watch_ui::jobs::{ListedJob, ListedJobState, same_job};
use crate::watch_ui::model::WatchFrameModel;
use crate::watch_ui::services::service_viewport_start;
use crate::watch_ui::text::{pad_line, sanitize_plain_text, visible_width};
use crate::watch_ui::widgets::{Glyphs, OVERLAY_FRAME_INSET_X, ellipsize, ellipsize_middle};

/// The `J` job picker: every tracked job with its state; the cursor row is
/// highlighted and the watched job is marked.
pub(in crate::watch_ui) fn overlay_job_picker(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    let style = &m.style;
    let current = &m.snapshot.record;
    // Jobs of different projects or cluster profiles say where they ran: a
    // numeric ID alone can repeat across clusters.
    let place = |job: &ListedJob| {
        let project = job
            .record
            .compose_file
            .parent()
            .and_then(|dir| dir.file_name())
            .map(|dir| dir.to_string_lossy().into_owned())
            .unwrap_or_default();
        match job.record.cluster_profile.as_deref() {
            Some(profile) => format!("{project}@{profile}"),
            None => project,
        }
    };
    let places = m.jobs.jobs.iter().map(place).collect::<Vec<_>>();
    let show_place = places.iter().any(|place| *place != places[0]);
    let place_width = if show_place {
        places
            .iter()
            .map(|place| visible_width(&sanitize_plain_text(place)))
            .max()
            .unwrap_or(0)
            .min(24)
    } else {
        0
    };
    let id_width = m
        .jobs
        .jobs
        .iter()
        .map(|job| visible_width(&sanitize_plain_text(&job.record.job_id)))
        .max()
        .unwrap_or(5);
    let name_width = m
        .jobs
        .jobs
        .iter()
        .map(|job| visible_width(&sanitize_plain_text(&job.name)))
        .max()
        .unwrap_or(4)
        .min(24);
    // Two frame rows, and the route to the full list when this one is cut.
    let below = if m.jobs.total > m.jobs.jobs.len() {
        4
    } else {
        2
    };
    let visible = body.len().saturating_sub(below).max(1);
    let first = service_viewport_start(m.jobs.picker_index, m.jobs.jobs.len(), visible);
    // The watched job's state is live; the others were read from their
    // state files, so they say how old that reading is: `as of 3m ago`, or
    // `3m ago` where that does not fit, never a cut number.
    let row_cells = 4 + id_width + 1 + name_width + 1 + place_width + usize::from(show_place) + 9;
    let age = |job: &ListedJob| {
        job.state_at_unix
            .filter(|_| job.state != ListedJobState::Unknown)
            .map(|at| format_age_seconds(m.now.saturating_sub(at)))
    };
    let widest_age = m
        .jobs
        .jobs
        .iter()
        .filter(|job| !same_job(&job.record, current))
        .filter_map(age)
        .map(|age| visible_width(&age))
        .max()
        .unwrap_or(0);
    let room = width
        .saturating_sub(OVERLAY_FRAME_INSET_X)
        .saturating_sub(row_cells);
    let age_prefix = if widest_age + 7 <= room {
        Some(" as of ")
    } else if widest_age < room {
        Some(" ")
    } else {
        None
    };
    let freshness = |job: &ListedJob| {
        if same_job(&job.record, current) {
            return " watching".to_string();
        }
        match (age_prefix, age(job)) {
            (Some(prefix), Some(age)) => format!("{prefix}{age}"),
            _ => String::new(),
        }
    };
    let mut lines = Vec::new();
    if m.jobs.jobs.is_empty() {
        lines.push(style.muted("no tracked jobs found"));
    }
    for (index, job) in m.jobs.jobs.iter().enumerate().skip(first).take(visible) {
        let cursor = if index == m.jobs.picker_index {
            g.select
        } else {
            " "
        };
        let safe_id = sanitize_plain_text(&job.record.job_id);
        let safe_name = sanitize_plain_text(&job.name);
        let place = if show_place {
            format!(
                "{} ",
                pad_line(
                    &ellipsize_middle(&sanitize_plain_text(&places[index]), place_width, g),
                    place_width
                )
            )
        } else {
            String::new()
        };
        let freshness = freshness(job);
        let row = |glyph: String| {
            format!(
                "{cursor} {glyph} {} {} {place}{}{freshness}",
                pad_line(&safe_id, id_width),
                pad_line(&ellipsize(&safe_name, name_width, g), name_width),
                pad_line(job.state.label(), 9),
            )
        };
        // The state glyph carries the colour; the row's text stays plain.
        lines.push(if index == m.jobs.picker_index && style.color() {
            style.highlight(&row(job.state.glyph(g).to_string()))
        } else {
            row(job.state.styled(style, job.state.glyph(g)))
        });
    }
    if m.jobs.total > m.jobs.jobs.len() {
        // The route to the jobs this list leaves out.
        lines.push(String::new());
        lines.push(style.muted("all tracked jobs: hpc-compose jobs list"));
    }
    // The list holds the most recent tracked jobs; say so when it is cut.
    let title = if m.jobs.total > m.jobs.jobs.len() {
        format!(
            " Recent jobs {} {} of {} ",
            g.dot,
            m.jobs.jobs.len(),
            m.jobs.total
        )
    } else {
        format!(" Recent jobs ({}) ", m.jobs.jobs.len())
    };
    overlay_centered_box(body, &title, lines, g, style, width)
}
