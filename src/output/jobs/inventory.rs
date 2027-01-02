//! Tracked-job inventory table renderer and lineage/submission label helpers
//! for `hpc-compose jobs list`.

use std::io::{self, Write};

use crate::job::{JobInventoryEntry, JobInventoryScan, LineageRelation, SubmissionKind};
use crate::memory::format_binary_bytes;
use crate::term::StyleContext;
use crate::time_util::format_duration_human;

use super::super::layout::{PLACEHOLDER, format_age_seconds, write_empty_state};
use super::super::table::{Cell, Column, Shrink, Table};

/// Typed parameters for rendering a tracked-job inventory table.
#[derive(Debug, Clone, Copy)]
pub(crate) struct InventoryView<'a> {
    pub(crate) report: &'a JobInventoryScan,
    pub(crate) disk_usage: bool,
    pub(crate) lineage: bool,
    pub(crate) total_jobs: usize,
}

#[cfg(test)]
pub(crate) fn print_job_inventory_scan(
    report: &JobInventoryScan,
    disk_usage: bool,
    lineage: bool,
) -> io::Result<()> {
    print_job_inventory_scan_with_total(report, disk_usage, lineage, report.jobs.len())
}

pub(crate) fn print_job_inventory_scan_with_total(
    report: &JobInventoryScan,
    disk_usage: bool,
    lineage: bool,
    total_jobs: usize,
) -> io::Result<()> {
    write_job_inventory_scan(
        &mut io::stdout(),
        &StyleContext::stdout(),
        &InventoryView {
            report,
            disk_usage,
            lineage,
            total_jobs,
        },
    )
}

pub(in crate::output) fn runtime_presence_label(
    runtime_present: bool,
    legacy_present: bool,
) -> &'static str {
    match (runtime_present, legacy_present) {
        (true, true) => "runtime+legacy",
        (true, false) => "runtime",
        (false, true) => "legacy",
        (false, false) => "missing",
    }
}

pub(super) fn submission_kind_label(kind: SubmissionKind) -> &'static str {
    match kind {
        SubmissionKind::Main => "main",
        SubmissionKind::Run => "run",
        SubmissionKind::Notebook => "notebook",
    }
}

pub(in crate::output) fn lineage_relation_label(relation: LineageRelation) -> &'static str {
    match relation {
        LineageRelation::Resume => "resume",
        LineageRelation::Rerun => "rerun",
        LineageRelation::Derived => "derived",
    }
}

fn inventory_display_name(job: &JobInventoryEntry) -> String {
    let base = job
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            let stem = job
                .compose_file
                .file_stem()
                .and_then(|s| s.to_str())
                .filter(|s| !s.is_empty());
            match stem {
                Some(stem) if !matches!(stem, "compose" | "hpc-compose") => stem.to_string(),
                _ => job
                    .compose_file
                    .parent()
                    .and_then(|parent| parent.file_name())
                    .and_then(|name| name.to_str())
                    .filter(|name| !name.is_empty())
                    .or(stem)
                    .unwrap_or(PLACEHOLDER)
                    .to_string(),
            }
        });
    match job.kind {
        SubmissionKind::Main => base,
        kind => format!("{base} ({})", submission_kind_label(kind)),
    }
}

pub(super) fn inventory_wall_display(job: &JobInventoryEntry) -> String {
    match (job.wall_elapsed_seconds, job.wall_limit_seconds) {
        (Some(elapsed), Some(limit)) => format!(
            "{} / {}",
            format_duration_human(elapsed),
            format_duration_human(limit)
        ),
        (Some(elapsed), None) => format_duration_human(elapsed),
        (None, Some(limit)) => format!("{PLACEHOLDER} / {}", format_duration_human(limit)),
        (None, None) => PLACEHOLDER.to_string(),
    }
}

pub(in crate::output) fn write_job_inventory_scan(
    writer: &mut impl Write,
    style: &StyleContext,
    view: &InventoryView<'_>,
) -> io::Result<()> {
    let report = view.report;
    writeln!(
        writer,
        "{} {}",
        style.heading("Tracked jobs in"),
        report.scan_root.display()
    )?;
    if report.jobs.is_empty() {
        return write_empty_state(
            writer,
            style,
            2,
            "no tracked jobs yet; preview one with `hpc-compose plan`",
        );
    }
    writeln!(writer)?;

    let mut columns = vec![
        Column::new("job"),
        Column::new("name").shrink(Shrink::End),
        Column::new("state"),
        Column::new("age").right(),
        Column::new("wall").right(),
        Column::new("dir").shrink(Shrink::Middle),
    ];
    if view.lineage {
        columns.push(Column::new("lineage"));
    }
    if view.disk_usage {
        columns.push(Column::new("disk").right());
    }
    // `latest` marks the job other commands use when no --job-id is given.
    columns.push(Column::new(""));
    let mut table = Table::new(columns);
    for job in &report.jobs {
        let state_cell = match job.scheduler_state.as_deref() {
            Some(state) if !state.is_empty() => Cell::marked_scheduler_state(style, state),
            _ => Cell::placeholder(),
        };
        let wall = inventory_wall_display(job);
        let wall_cell = if wall == PLACEHOLDER {
            Cell::muted(wall)
        } else {
            Cell::plain(wall)
        };
        let dir = crate::path_util::relative_display_path(&job.submit_dir, &report.scan_root);
        let mut row = vec![
            Cell::heading(job.job_id.as_str()),
            Cell::plain(inventory_display_name(job)),
            state_cell,
            Cell::plain(format_age_seconds(job.age_seconds)),
            wall_cell,
            Cell::muted(dir),
        ];
        if view.lineage {
            let cell = match &job.lineage {
                Some(edge) => Cell::plain(format!(
                    "{} <- {} (root {})",
                    lineage_relation_label(edge.relation),
                    edge.parent_job_id,
                    edge.root_job_id
                )),
                None => Cell::muted("-"),
            };
            row.push(cell);
        }
        if view.disk_usage {
            row.push(Cell::plain(format_binary_bytes(
                job.disk_usage_bytes.unwrap_or(0),
            )));
        }
        row.push(Cell::muted(if job.is_latest { "latest" } else { "" }));
        table.push_row(row);
    }
    table.write(writer, style)?;
    if view.total_jobs > report.jobs.len() {
        writeln!(writer)?;
        writeln!(
            writer,
            "{}",
            style.muted(&format!(
                "Showing {} of {} tracked jobs (newest first). Pass --all or --limit N to view more.",
                report.jobs.len(),
                view.total_jobs
            ))
        )?;
    }
    Ok(())
}
