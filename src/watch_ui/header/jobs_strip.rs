//! Tracked-jobs navigation strip displayed in the watch header.

use crate::watch_ui::jobs::{ListedJob, same_job};
use crate::watch_ui::model::WatchFrameModel;
use crate::watch_ui::text::{sanitize_plain_text, visible_width};
use crate::watch_ui::widgets::{Glyphs, compose_left_right};

/// `JOBS  job 4 of 4 · ‹ 3 earlier  │  ● 94825 train    J list`:
/// the tracked jobs around the watched one, with its position and how many
/// jobs did not fit on either side. Job IDs are never cut: a job that does
/// not fit whole is counted, not shown.
pub(in crate::watch_ui) fn render_jobs_strip(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> String {
    let style = &m.style;
    let current = &m.snapshot.record;
    // The state glyph carries the colour; IDs and names stay plain.
    let segment = |job: &ListedJob, with_name: bool| {
        let job_id = sanitize_plain_text(&job.record.job_id);
        let label = if with_name {
            format!("{job_id} {}", sanitize_plain_text(&job.name))
        } else {
            job_id.into_owned()
        };
        let glyph = job.state.glyph(g);
        if same_job(&job.record, current) {
            if style.color() {
                style.highlight(&format!("{glyph} {label}"))
            } else {
                format!("[{glyph} {label}]")
            }
        } else {
            format!("{} {label}", job.state.styled(style, glyph))
        }
    };
    let total = m.jobs.jobs.len();
    let current_index = m
        .jobs
        .jobs
        .iter()
        .position(|job| same_job(&job.record, current))
        .unwrap_or(0);
    // The footer has the keys that switch jobs.
    let hint = style.muted("J list");
    let of = if m.jobs.total > total {
        format!(
            "job {} of {total} recent ({} tracked)",
            current_index + 1,
            m.jobs.total
        )
    } else {
        format!("job {} of {total}", current_index + 1)
    };
    let lead = format!("{}  {}", style.heading("JOBS"), style.muted(&of));
    let gap = format!("  {}  ", style.muted(g.dot));
    // At least three cells between the strip and the key hint.
    let budget_for = |hint: &str| {
        width.saturating_sub(visible_width(&lead) + visible_width(&gap) + visible_width(hint) + 3)
    };
    let separator = format!("  {}  ", style.muted(g.vbar));
    let sep_w = visible_width(&separator);
    let earlier_text = |count: usize| style.muted(&format!("{} {count} earlier", g.earlier));
    let later_text = |count: usize| style.muted(&format!("{} {count} later", g.more));
    let segments = m
        .jobs
        .jobs
        .iter()
        .map(|job| segment(job, true))
        .collect::<Vec<_>>();
    // Cells used by jobs `start..end` with their overflow markers.
    let used = |start: usize, end: usize, current_segment: &str| {
        let mut cells = 0usize;
        let mut parts = 0usize;
        if start > 0 {
            cells += visible_width(&earlier_text(start));
            parts += 1;
        }
        for (index, job_segment) in segments.iter().enumerate().take(end).skip(start) {
            cells += if index == current_index {
                visible_width(current_segment)
            } else {
                visible_width(job_segment)
            };
            parts += 1;
        }
        if end < total {
            cells += visible_width(&later_text(total - end));
            parts += 1;
        }
        cells + parts.saturating_sub(1) * sep_w
    };
    // The watched job with its name if that fits, else its ID alone.
    let named = segments[current_index].clone();
    let id_only = segment(&m.jobs.jobs[current_index], false);
    let budget = budget_for(&hint);
    let current_segment = if used(current_index, current_index + 1, &named) <= budget {
        named
    } else {
        id_only
    };
    // Show as many earlier jobs as fit, then as many later ones.
    let mut start = current_index;
    while start > 0 && used(start - 1, current_index + 1, &current_segment) <= budget {
        start -= 1;
    }
    let mut end = current_index + 1;
    while end < total && used(start, end + 1, &current_segment) <= budget {
        end += 1;
    }
    let mut parts = Vec::new();
    if start > 0 {
        parts.push(earlier_text(start));
    }
    for (index, job_segment) in segments.iter().enumerate().take(end).skip(start) {
        parts.push(if index == current_index {
            current_segment.clone()
        } else {
            job_segment.clone()
        });
    }
    if end < total {
        parts.push(later_text(total - end));
    }
    let left = format!("{lead}{gap}{}", parts.join(&separator));
    compose_left_right(&left, &hint, width)
}
