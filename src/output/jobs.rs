//! Job inventory, cleanup, pairwise/spec diff, and N-way comparison matrix
//! output formatters.

use std::io::{self, Write};

use hpc_compose::cli::CsvOutputFormat;
use hpc_compose::job::{
    AllocationEvidence, CleanupReport, JobDiffChange, JobDiffMetricChange, JobDiffReport,
    JobInventoryScan, JobMatrixReport, JobMatrixRow, SpecDiffReport,
};
use hpc_compose::term::{self, StyleContext};

use crate::domain::format_energy_wh;
use crate::insight::run_telemetry::format_mib_as_gib;
use crate::memory::format_binary_bytes;
use crate::time_util::{format_duration_human, format_gpu_time};

use super::common::yes_no;
use super::layout::{
    PLACEHOLDER, csv_field_quoted, escape_md_cell, format_age_seconds, format_compact_number,
    sanitize_inline, write_empty_state, write_section,
};
use super::table::{Cell, Column, Shrink, Table};

/// Typed parameters for rendering a tracked-job inventory table.
#[derive(Debug, Clone, Copy)]
pub(crate) struct InventoryView<'a> {
    pub(crate) report: &'a JobInventoryScan,
    pub(crate) disk_usage: bool,
    pub(crate) lineage: bool,
    pub(crate) total_jobs: usize,
}

pub(crate) fn resolve_diff_matrix_format(format: Option<CsvOutputFormat>) -> CsvOutputFormat {
    format.unwrap_or(CsvOutputFormat::Text)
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

pub(crate) fn print_cleanup_report(report: &CleanupReport, disk_usage: bool) -> io::Result<()> {
    write_cleanup_report(&mut io::stdout(), report, disk_usage)
}

pub(crate) fn print_job_diff_report(report: &JobDiffReport) -> io::Result<()> {
    write_job_diff_report(&mut io::stdout(), &StyleContext::stdout(), report)
}

pub(crate) fn print_spec_diff_report(report: &SpecDiffReport) -> io::Result<()> {
    write_spec_diff_report(&mut io::stdout(), &StyleContext::stdout(), report)
}

pub(crate) fn print_job_matrix_report(report: &JobMatrixReport) -> io::Result<()> {
    write_job_matrix_report(&mut io::stdout(), &StyleContext::stdout(), report)
}

pub(super) fn runtime_presence_label(runtime_present: bool, legacy_present: bool) -> &'static str {
    match (runtime_present, legacy_present) {
        (true, true) => "runtime+legacy",
        (true, false) => "runtime",
        (false, true) => "legacy",
        (false, false) => "missing",
    }
}

pub(super) fn submission_kind_label(kind: hpc_compose::job::SubmissionKind) -> &'static str {
    match kind {
        hpc_compose::job::SubmissionKind::Main => "main",
        hpc_compose::job::SubmissionKind::Run => "run",
        hpc_compose::job::SubmissionKind::Notebook => "notebook",
    }
}

pub(super) fn lineage_relation_label(relation: hpc_compose::job::LineageRelation) -> &'static str {
    match relation {
        hpc_compose::job::LineageRelation::Resume => "resume",
        hpc_compose::job::LineageRelation::Rerun => "rerun",
        hpc_compose::job::LineageRelation::Derived => "derived",
    }
}

fn inventory_display_name(job: &hpc_compose::job::JobInventoryEntry) -> String {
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
        hpc_compose::job::SubmissionKind::Main => base,
        kind => format!("{base} ({})", submission_kind_label(kind)),
    }
}

fn inventory_wall_display(job: &hpc_compose::job::JobInventoryEntry) -> String {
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

pub(super) fn write_job_inventory_scan(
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

pub(super) fn write_cleanup_report(
    writer: &mut impl Write,
    report: &CleanupReport,
    disk_usage: bool,
) -> io::Result<()> {
    writeln!(
        writer,
        "{}",
        term::styled_label("compose file", &report.compose_file.display().to_string())
    )?;
    writeln!(writer, "{}", term::styled_label("mode", &report.mode))?;
    writeln!(
        writer,
        "{}",
        term::styled_label("dry run", yes_no(report.dry_run))
    )?;
    writeln!(
        writer,
        "effective latest before: {}",
        report.latest_job_id_before.as_deref().unwrap_or("<none>")
    )?;
    if let Some(job_id) = report.latest_pointer_job_id_before.as_deref() {
        writeln!(writer, "pointer before: {job_id}")?;
    }
    writeln!(
        writer,
        "effective latest after: {}",
        report.latest_job_id_after.as_deref().unwrap_or("<none>")
    )?;
    writeln!(writer, "selected jobs: {}", report.removed_job_ids.len())?;
    if !report.removed_job_ids.is_empty() {
        writeln!(writer, "selected ids: {}", report.removed_job_ids.join(","))?;
    }
    if !report.kept_job_ids.is_empty() {
        writeln!(writer, "kept ids: {}", report.kept_job_ids.join(","))?;
    }
    if disk_usage {
        writeln!(
            writer,
            "total bytes reclaimed: {}",
            format_binary_bytes(report.total_bytes_reclaimed.unwrap_or(0))
        )?;
    }
    if report.removed_job_ids.is_empty() {
        writeln!(writer, "no tracked jobs matched cleanup criteria")?;
    } else {
        let action = if report.dry_run {
            "would remove"
        } else {
            "removed"
        };
        for job in report.jobs.iter().filter(|job| job.selected) {
            write!(
                writer,
                "{} {} submit_dir={} runtime={}",
                action,
                job.inventory.job_id,
                job.inventory.submit_dir.display(),
                runtime_presence_label(
                    job.inventory.runtime_job_root_present,
                    job.inventory.legacy_runtime_job_root_present,
                )
            )?;
            if disk_usage {
                write!(
                    writer,
                    " size={}",
                    format_binary_bytes(job.bytes_reclaimed.unwrap_or(0))
                )?;
            }
            writeln!(writer)?;
        }
    }
    if let Some(deep) = &report.deep {
        write_deep_cleanup_details(writer, report, deep, disk_usage)?;
    }
    Ok(())
}

fn write_deep_cleanup_details(
    writer: &mut impl Write,
    report: &CleanupReport,
    deep: &hpc_compose::job::DeepCleanupDetails,
    disk_usage: bool,
) -> io::Result<()> {
    writeln!(writer, "{}", term::styled_section_header("Deep cleanup:"))?;
    writeln!(
        writer,
        "{}",
        term::styled_label("cache dir", &deep.cache_dir.display().to_string())
    )?;
    let action = if report.dry_run {
        "would remove"
    } else {
        "removed"
    };

    let selected_orphans = deep
        .orphan_runtime_dirs
        .iter()
        .filter(|entry| entry.selected)
        .collect::<Vec<_>>();
    writeln!(
        writer,
        "{} orphan runtime dirs: {}",
        action,
        selected_orphans.len()
    )?;
    for entry in selected_orphans {
        write!(
            writer,
            "  {} job_id={} reason={}",
            entry.path.display(),
            entry.job_id,
            entry.reason
        )?;
        if disk_usage {
            write!(
                writer,
                " size={}",
                format_binary_bytes(entry.bytes_reclaimed.unwrap_or(0))
            )?;
        }
        writeln!(writer)?;
    }
    Ok(())
}

/// Maximum number of `config` rows rendered in text diffs before the rest are
/// summarized; csv/json are uncapped.
const DIFF_CONFIG_TEXT_CAP: usize = 25;
/// Display value for a field that is absent on one side of a diff.
const DIFF_MISSING: &str = "<missing>";

struct DiffChangesView<'a> {
    noun: &'a str,
    changes: &'a [JobDiffChange],
    cap: usize,
    detail_flag: &'a str,
}

fn pairwise_diff_sections(
    report: &JobDiffReport,
) -> Vec<(&'static str, &'static str, &[JobDiffChange], usize)> {
    let mut sections: Vec<(&str, &str, &[JobDiffChange], usize)> = vec![(
        "Provenance",
        "provenance",
        &report.provenance_changes,
        usize::MAX,
    )];
    if !report.host_changes.is_empty() {
        sections.push(("Host", "host", &report.host_changes, usize::MAX));
    }
    sections.push((
        "Resources",
        "resource",
        &report.resource_changes,
        usize::MAX,
    ));
    sections.push((
        "Config",
        "config",
        &report.config_changes,
        DIFF_CONFIG_TEXT_CAP,
    ));
    sections
}

pub(super) fn write_job_diff_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &JobDiffReport,
) -> io::Result<()> {
    writeln!(
        writer,
        "{} {} -> {}",
        style.heading("Comparing jobs"),
        style.heading(&report.left.job_id),
        style.heading(&report.right.job_id)
    )?;
    write_section(writer, style, "Exit status")?;
    write_diff_changes(
        writer,
        style,
        &DiffChangesView {
            noun: "exit status",
            changes: &report.outcome_changes,
            cap: usize::MAX,
            detail_flag: "--format json",
        },
    )?;
    if !report.metric_changes.is_empty() {
        write_section(writer, style, "Metrics")?;
        write_diff_metric_changes(writer, style, &report.metric_changes)?;
    }
    for (title, noun, changes, cap) in pairwise_diff_sections(report) {
        write_section(writer, style, title)?;
        write_diff_changes(
            writer,
            style,
            &DiffChangesView {
                noun,
                changes,
                cap,
                detail_flag: "--format json",
            },
        )?;
    }
    write_report_notes(writer, style, &report.notes)
}

fn format_diff_metric_value(
    metric: &JobDiffMetricChange,
    value: Option<f64>,
    lower_bound: bool,
    unicode: bool,
) -> String {
    let Some(v) = value.filter(|v| v.is_finite()) else {
        return PLACEHOLDER.to_string();
    };
    let prefix = if lower_bound {
        if unicode { "≥ " } else { ">= " }
    } else {
        ""
    };
    let formatted = match metric.unit.as_deref().map(str::trim) {
        Some("s") if metric.app_reported && v.abs() < 10.0 && v.fract().abs() > 1e-9 => {
            format!("{}s", format_compact_number(v))
        }
        Some("s") => format_duration_human(v.max(0.0).round() as u64),
        Some("Wh") => format_energy_wh(v),
        Some("%") => format!("{v:.1}%"),
        Some("GPU-s") => format_gpu_time(v),
        Some("MiB") => format!("{} GiB", format_mib_as_gib(v, 1)),
        Some(u) if u.eq_ignore_ascii_case("ratio") => format_compact_number(v),
        Some(u) if !u.is_empty() => format!("{} {u}", format_compact_number(v)),
        _ => format_compact_number(v),
    };
    format!("{prefix}{formatted}")
}

struct MetricDeltaDisplay {
    text: String,
    muted: bool,
}

fn project_diff_metric_delta(metric: &JobDiffMetricChange) -> Option<MetricDeltaDisplay> {
    if let Some(reason) = metric.not_comparable_reason.as_deref() {
        return Some(MetricDeltaDisplay {
            text: format!("(not comparable: {reason})"),
            muted: true,
        });
    }
    if metric.unit.as_deref() == Some("%") {
        let d = metric.delta.filter(|d| d.is_finite())?;
        if d.abs() < 0.05 {
            return Some(MetricDeltaDisplay {
                text: "(0.0 percentage points)".to_string(),
                muted: true,
            });
        }
        let sign = if d > 0.0 { "+" } else { "" };
        return Some(MetricDeltaDisplay {
            text: format!("({sign}{d:.1} percentage points)"),
            muted: false,
        });
    }
    let dp = metric.delta_pct.filter(|d| d.is_finite())?;
    if dp.abs() < 0.05 {
        return Some(MetricDeltaDisplay {
            text: "(0%)".to_string(),
            muted: true,
        });
    }
    let sign = if dp > 0.0 { "+" } else { "" };
    let text = if dp.abs() >= 10.0 {
        format!("({sign}{dp:.0}%)")
    } else {
        format!("({sign}{dp:.1}%)")
    };
    Some(MetricDeltaDisplay { text, muted: false })
}

struct ProjectedDiffMetricRow {
    label: String,
    left: String,
    right: String,
    delta: Option<MetricDeltaDisplay>,
}

fn project_diff_metric_rows(
    changes: &[JobDiffMetricChange],
    unicode: bool,
) -> Vec<ProjectedDiffMetricRow> {
    changes
        .iter()
        .map(|m| ProjectedDiffMetricRow {
            label: m.label.clone(),
            left: format_diff_metric_value(m, m.left, m.left_lower_bound, unicode),
            right: format_diff_metric_value(m, m.right, m.right_lower_bound, unicode),
            delta: project_diff_metric_delta(m),
        })
        .collect()
}

fn write_diff_metric_changes(
    writer: &mut impl Write,
    style: &StyleContext,
    changes: &[JobDiffMetricChange],
) -> io::Result<()> {
    let rows = project_diff_metric_rows(changes, style.unicode());
    let has_delta = rows.iter().any(|row| row.delta.is_some());
    let left_width = rows
        .iter()
        .map(|row| unicode_width::UnicodeWidthStr::width(row.left.as_str()))
        .max()
        .unwrap_or(0);
    let mut columns = vec![Column::new(""), Column::new("")];
    if has_delta {
        columns.push(Column::new(""));
    }
    let mut table = Table::new(columns).indent(2);
    for row in rows {
        let left_clean = sanitize_inline(&row.left);
        let right_clean = sanitize_inline(&row.right);
        let left_pad =
            left_width.saturating_sub(unicode_width::UnicodeWidthStr::width(left_clean.as_str()));
        let transition = format!(
            "{}{} -> {}",
            style.muted(&left_clean),
            " ".repeat(left_pad),
            right_clean,
        );
        let mut cells = vec![Cell::plain(row.label), Cell::plain(transition)];
        if has_delta {
            cells.push(match row.delta {
                Some(delta) if delta.muted => Cell::muted(delta.text),
                Some(delta) => Cell::plain(delta.text),
                None => Cell::plain(""),
            });
        }
        table.push_row(cells);
    }
    table.write(writer, style)
}

/// Renders a `diff --against-spec` report: what the current compose file's
/// effective config changed relative to one tracked run's snapshot. Mirrors
/// [`write_job_diff_report`]'s section style but carries only the two sections
/// that exist for a spec comparison (`Resources` / `Config`).
pub(super) fn write_spec_diff_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &SpecDiffReport,
) -> io::Result<()> {
    let now = crate::time_util::unix_timestamp_now();
    let submitted = format_age_seconds(now.saturating_sub(report.submitted_at));
    if !report.has_changes() {
        writeln!(
            writer,
            "{} no changes since job {} {}",
            style.success(style.glyph_ok()),
            style.heading(&report.job_id),
            style.muted(&format!("(submitted {submitted})"))
        )?;
    } else {
        writeln!(
            writer,
            "{} changes since job {} {}",
            style.warning(style.glyph_warn()),
            style.heading(&report.job_id),
            style.muted(&format!("(submitted {submitted})"))
        )?;
        write_section(writer, style, "Resources")?;
        write_diff_changes(
            writer,
            style,
            &DiffChangesView {
                noun: "resource",
                changes: &report.resource_changes,
                cap: usize::MAX,
                detail_flag: "--format json",
            },
        )?;
        write_section(writer, style, "Config")?;
        write_diff_changes(
            writer,
            style,
            &DiffChangesView {
                noun: "config",
                changes: &report.config_changes,
                cap: DIFF_CONFIG_TEXT_CAP,
                detail_flag: "--format json",
            },
        )?;
    }
    write_report_notes(writer, style, &report.notes)
}

/// Writes `path  old -> new` rows through a headerless table so field paths
/// align and control characters are sanitized, or a muted empty state when
/// nothing changed.
fn write_diff_changes(
    writer: &mut impl Write,
    style: &StyleContext,
    view: &DiffChangesView<'_>,
) -> io::Result<()> {
    if view.changes.is_empty() {
        return write_empty_state(writer, style, 2, &format!("no {} changes", view.noun));
    }
    let shown = &view.changes[..view.changes.len().min(view.cap)];
    let mut table = Table::new(vec![Column::new(""), Column::new("")]).indent(2);
    for change in shown {
        let left = sanitize_inline(change.left.as_deref().unwrap_or(DIFF_MISSING));
        let right = sanitize_inline(change.right.as_deref().unwrap_or(DIFF_MISSING));
        table.push_row(vec![
            Cell::plain(&change.path),
            Cell::plain(format!("{} -> {}", style.muted(&left), right)),
        ]);
    }
    table.write(writer, style)?;
    write_truncation_note(
        writer,
        style,
        view.noun,
        view.changes.len(),
        view.cap,
        view.detail_flag,
    )
}

fn write_truncation_note(
    writer: &mut impl Write,
    style: &StyleContext,
    noun: &str,
    total: usize,
    cap: usize,
    detail_flag: &str,
) -> io::Result<()> {
    if total > cap {
        writeln!(
            writer,
            "  {}",
            style.muted(&format!(
                "... {} more {noun} changes; use {detail_flag} for full detail",
                total - cap
            ))
        )?;
    }
    Ok(())
}

/// Report notes are part of the command's result (they also appear in JSON),
/// so they stay on stdout, muted, after the main content.
pub(super) fn write_report_notes(
    writer: &mut impl Write,
    style: &StyleContext,
    notes: &[String],
) -> io::Result<()> {
    if notes.is_empty() {
        return Ok(());
    }
    writeln!(writer)?;
    for note in notes {
        writeln!(writer, "{}", style.muted(&format!("note: {note}")))?;
    }
    Ok(())
}

fn matrix_sections(report: &JobMatrixReport) -> Vec<(&'static str, &'static str, &'static str)> {
    let has_host_rows = report.rows.iter().any(|row| row.section == "host");
    let has_evidence_rows = report.rows.iter().any(|row| row.section == "evidence");
    let has_metrics_rows = report.rows.iter().any(|row| row.section == "metrics");
    let has_phase_rows = report.rows.iter().any(|row| row.section == "phases");
    let mut sections = vec![
        ("outcome", "Exit status", "exit status"),
        ("provenance", "Provenance", "provenance"),
    ];
    if has_host_rows {
        sections.push(("host", "Host", "host"));
    }
    sections.push(("resources", "Resources", "resource"));
    sections.push(("config", "Config", "config"));
    if has_evidence_rows {
        sections.push(("evidence", "Evidence", "evidence"));
    }
    if has_metrics_rows {
        sections.push(("metrics", "Metrics", "metric"));
    }
    if has_phase_rows {
        sections.push(("phases", "Phases", "phase"));
    }
    sections
}

enum MatrixCellValue {
    Present(String),
    Missing,
}

fn project_matrix_row(
    report: &JobMatrixReport,
    section: &str,
    row: &JobMatrixRow,
) -> (String, Vec<MatrixCellValue>) {
    let is_coverage_ratio = row.path == "coverage_ratio" || row.path.ends_with(".coverage_ratio");
    let label = humanize_matrix_row_label(section, &row.path);
    let values = row
        .values
        .iter()
        .enumerate()
        .map(|(col_idx, value)| {
            let cell_ev = matrix_metric_cell_evidence(report, col_idx, section, &row.path);
            match value.as_deref() {
                Some(_) if cell_ev == Some(AllocationEvidence::PartialNodeScope) => {
                    MatrixCellValue::Missing
                }
                Some(value) if is_coverage_ratio => {
                    if let Ok(ratio) = value.parse::<f64>()
                        && ratio.is_finite()
                    {
                        MatrixCellValue::Present(format!(
                            "{:.1}%",
                            (ratio * 100.0).clamp(0.0, 100.0)
                        ))
                    } else {
                        MatrixCellValue::Present(value.to_string())
                    }
                }
                Some(value)
                    if cell_ev == Some(AllocationEvidence::LowerBound)
                        && !value.starts_with('≥') =>
                {
                    MatrixCellValue::Present(format!("≥{value}"))
                }
                Some(value) => MatrixCellValue::Present(value.to_string()),
                None => MatrixCellValue::Missing,
            }
        })
        .collect();
    (label, values)
}

pub(super) fn write_job_matrix_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &JobMatrixReport,
) -> io::Result<()> {
    writeln!(
        writer,
        "{} {}",
        style.heading(&format!("Comparing {} jobs:", report.runs.len())),
        report
            .runs
            .iter()
            .map(|run| run.job_id.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    )?;

    for (section, title, noun) in matrix_sections(report) {
        write_section(writer, style, title)?;
        let section_rows: Vec<&JobMatrixRow> = report
            .rows
            .iter()
            .filter(|row| row.section == section)
            .collect();
        if section_rows.is_empty() {
            write_empty_state(writer, style, 2, &format!("no {noun} changes"))?;
            continue;
        }
        let cap = if section == "config" {
            DIFF_CONFIG_TEXT_CAP
        } else {
            usize::MAX
        };
        let mut columns = vec![Column::new("field").shrink(Shrink::Middle)];
        columns.extend(
            report
                .runs
                .iter()
                .map(|run| Column::new(run.job_id.as_str()).shrink(Shrink::End)),
        );
        let mut table = Table::new(columns).indent(2);
        for row in section_rows.iter().take(cap) {
            let (label, values) = project_matrix_row(report, section, row);
            let mut cells = vec![Cell::plain(label)];
            cells.extend(values.into_iter().map(|cell| match cell {
                MatrixCellValue::Present(text) => Cell::plain(text),
                MatrixCellValue::Missing => Cell::muted(DIFF_MISSING),
            }));
            table.push_row(cells);
        }
        table.write(writer, style)?;
        write_truncation_note(
            writer,
            style,
            noun,
            section_rows.len(),
            cap,
            "--format json",
        )?;
    }
    write_report_notes(writer, style, &report.notes)
}

/// Human-readable display labels for machine-oriented snake_case evidence and
/// telemetry keys in `diff --jobs` text tables (`CLI-19`). JSON and CSV output
/// keep the raw canonical field paths unchanged.
fn humanize_matrix_row_label(section: &str, path: &str) -> String {
    if section == "evidence" || section == "metrics" {
        match path {
            "coverage_ratio" => return "telemetry coverage".to_string(),
            "gpu.supports_allocation_conclusions" => return "GPU covers allocation".to_string(),
            "cpu.supports_allocation_conclusions" => return "CPU covers allocation".to_string(),
            "slurm.supports_allocation_conclusions" => {
                return "Slurm covers allocation".to_string();
            }
            "gpu.degraded" => return "GPU telemetry degraded".to_string(),
            "cpu.degraded" => return "CPU telemetry degraded".to_string(),
            "slurm.degraded" => return "Slurm telemetry degraded".to_string(),
            "gpu.scope" => return "GPU observation scope".to_string(),
            "cpu.scope" => return "CPU observation scope".to_string(),
            "slurm.scope" => return "Slurm observation scope".to_string(),
            _ => {}
        }
        if let Some(prefix) = path.strip_suffix(".coverage_ratio") {
            return format!("{prefix} telemetry coverage");
        }
        if let Some(prefix) = path.strip_suffix(".supports_allocation_conclusions") {
            return format!("{prefix} covers allocation");
        }
    }
    path.to_string()
}

/// Looks up the allocation-wide evidence class for a matrix metric cell so
/// human-readable text and Markdown tables mark lower bounds (`≥`) and omit
/// partial-node totals while CSV/JSON rows remain strictly numeric.
fn matrix_metric_cell_evidence(
    report: &JobMatrixReport,
    col_idx: usize,
    section: &str,
    path: &str,
) -> Option<AllocationEvidence> {
    if section != "metrics" {
        return None;
    }
    let run_evidence = report.evidence.get(col_idx)?;
    match path {
        "gpu_energy_j" | "gpu_energy_wh" => run_evidence.gpu_energy_evidence,
        "idle_gpu_s" => run_evidence.idle_gpu_evidence,
        _ => None,
    }
}

/// Renders the N-way matrix as CSV: `section,field,<job_id>...` with every cell
/// quoted via [`csv_field_quoted`] (empty string for an absent cell).
pub(crate) fn job_matrix_csv(report: &JobMatrixReport) -> String {
    let mut header = vec![csv_field_quoted("section"), csv_field_quoted("field")];
    header.extend(report.runs.iter().map(|run| csv_field_quoted(&run.job_id)));
    let mut lines = vec![header.join(",")];
    for row in &report.rows {
        let mut fields = vec![csv_field_quoted(&row.section), csv_field_quoted(&row.path)];
        fields.extend(
            row.values
                .iter()
                .map(|cell| csv_field_quoted(cell.as_deref().unwrap_or(""))),
        );
        lines.push(fields.join(","));
    }
    lines.join("\n")
}

/// Prints a pairwise [`JobDiffReport`] as GitHub-Flavored Markdown.
pub(crate) fn print_job_diff_markdown(report: &JobDiffReport) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_job_diff_markdown(&mut stdout, report)
}

/// Writes a pairwise [`JobDiffReport`] as GitHub-Flavored Markdown.
pub(crate) fn write_job_diff_markdown(
    writer: &mut impl Write,
    report: &JobDiffReport,
) -> io::Result<()> {
    let left_id = escape_md_cell(&report.left.job_id);
    let right_id = escape_md_cell(&report.right.job_id);
    writeln!(writer, "# Comparing jobs {left_id} -> {right_id}")?;

    writeln!(writer)?;
    writeln!(writer, "## Exit status")?;
    writeln!(writer)?;
    write_diff_changes_markdown(
        writer,
        "exit status",
        &left_id,
        &right_id,
        &report.outcome_changes,
    )?;

    if !report.metric_changes.is_empty() {
        writeln!(writer)?;
        writeln!(writer, "## Metrics")?;
        writeln!(writer)?;
        write_diff_metric_changes_markdown(writer, &left_id, &right_id, &report.metric_changes)?;
    }

    for (title, noun, changes, _) in pairwise_diff_sections(report) {
        writeln!(writer)?;
        writeln!(writer, "## {title}")?;
        writeln!(writer)?;
        write_diff_changes_markdown(writer, noun, &left_id, &right_id, changes)?;
    }

    write_report_notes_markdown(writer, &report.notes)
}

/// Prints a `diff --against-spec` [`SpecDiffReport`] as GitHub-Flavored Markdown.
pub(crate) fn print_spec_diff_markdown(report: &SpecDiffReport) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_spec_diff_markdown(&mut stdout, report)
}

/// Writes a `diff --against-spec` [`SpecDiffReport`] as GitHub-Flavored Markdown.
pub(crate) fn write_spec_diff_markdown(
    writer: &mut impl Write,
    report: &SpecDiffReport,
) -> io::Result<()> {
    let job_id = escape_md_cell(&report.job_id);
    writeln!(writer, "# Spec diff against job {job_id}")?;
    writeln!(writer)?;
    if !report.has_changes() {
        writeln!(writer, "No changes since job `{job_id}`.")?;
    } else {
        let left_col = format!("Job {job_id}");
        writeln!(writer, "## Resources")?;
        writeln!(writer)?;
        write_diff_changes_markdown(
            writer,
            "resource",
            &left_col,
            "Current spec",
            &report.resource_changes,
        )?;
        writeln!(writer)?;
        writeln!(writer, "## Config")?;
        writeln!(writer)?;
        write_diff_changes_markdown(
            writer,
            "config",
            &left_col,
            "Current spec",
            &report.config_changes,
        )?;
    }
    if report.redacted_uncomparable_count > 0 {
        writeln!(writer)?;
        writeln!(
            writer,
            "_Redacted fields omitted from comparison: {} ({})._",
            report.redacted_uncomparable_count,
            report
                .redacted_uncomparable_paths
                .iter()
                .map(|p| format!("`{}`", sanitize_inline(p)))
                .collect::<Vec<_>>()
                .join(", ")
        )?;
    }
    write_report_notes_markdown(writer, &report.notes)
}

/// Prints an N-way [`JobMatrixReport`] as GitHub-Flavored Markdown.
pub(crate) fn print_job_matrix_markdown(report: &JobMatrixReport) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_job_matrix_markdown(&mut stdout, report)
}

/// Writes an N-way [`JobMatrixReport`] as GitHub-Flavored Markdown.
pub(crate) fn write_job_matrix_markdown(
    writer: &mut impl Write,
    report: &JobMatrixReport,
) -> io::Result<()> {
    let run_ids: Vec<String> = report
        .runs
        .iter()
        .map(|run| escape_md_cell(&run.job_id))
        .collect();
    writeln!(
        writer,
        "# Comparing {} jobs: {}",
        report.runs.len(),
        run_ids.join(", ")
    )?;

    for (section, title, noun) in matrix_sections(report) {
        writeln!(writer)?;
        writeln!(writer, "## {title}")?;
        writeln!(writer)?;
        let section_rows: Vec<&JobMatrixRow> = report
            .rows
            .iter()
            .filter(|row| row.section == section)
            .collect();
        if section_rows.is_empty() {
            writeln!(writer, "_No {noun} changes._")?;
            continue;
        }
        let mut header = vec!["Field".to_string()];
        header.extend(run_ids.iter().cloned());
        let mut sep = vec!["---"; header.len()];
        if section == "metrics" {
            for col in sep.iter_mut().skip(1) {
                *col = "---:";
            }
        }
        writeln!(writer, "| {} |", header.join(" | "))?;
        writeln!(writer, "| {} |", sep.join(" | "))?;
        for row in section_rows {
            let (label, values) = project_matrix_row(report, section, row);
            let mut cells = vec![escape_md_cell(&label)];
            cells.extend(values.into_iter().map(|cell| match cell {
                MatrixCellValue::Present(text) => escape_md_cell(&text),
                MatrixCellValue::Missing => format!("`{DIFF_MISSING}`"),
            }));
            writeln!(writer, "| {} |", cells.join(" | "))?;
        }
    }

    write_report_notes_markdown(writer, &report.notes)
}

fn write_diff_changes_markdown(
    writer: &mut impl Write,
    noun: &str,
    left_heading: &str,
    right_heading: &str,
    changes: &[JobDiffChange],
) -> io::Result<()> {
    if changes.is_empty() {
        return writeln!(writer, "_No {noun} changes._");
    }
    writeln!(writer, "| Field | {left_heading} | {right_heading} |")?;
    writeln!(writer, "| --- | --- | --- |")?;
    for change in changes {
        let left = change
            .left
            .as_deref()
            .map(escape_md_cell)
            .unwrap_or_else(|| format!("`{DIFF_MISSING}`"));
        let right = change
            .right
            .as_deref()
            .map(escape_md_cell)
            .unwrap_or_else(|| format!("`{DIFF_MISSING}`"));
        writeln!(
            writer,
            "| {} | {left} | {right} |",
            escape_md_cell(&change.path)
        )?;
    }
    Ok(())
}

fn write_diff_metric_changes_markdown(
    writer: &mut impl Write,
    left_heading: &str,
    right_heading: &str,
    changes: &[JobDiffMetricChange],
) -> io::Result<()> {
    writeln!(
        writer,
        "| Metric | {left_heading} | {right_heading} | Delta |"
    )?;
    writeln!(writer, "| --- | ---: | ---: | ---: |")?;
    for row in project_diff_metric_rows(changes, true) {
        let delta_cell = match row.delta {
            Some(delta) => escape_md_cell(&delta.text),
            None => PLACEHOLDER.to_string(),
        };
        writeln!(
            writer,
            "| {} | {} | {} | {delta_cell} |",
            escape_md_cell(&row.label),
            escape_md_cell(&row.left),
            escape_md_cell(&row.right),
        )?;
    }
    Ok(())
}

fn write_report_notes_markdown(writer: &mut impl Write, notes: &[String]) -> io::Result<()> {
    if notes.is_empty() {
        return Ok(());
    }
    writeln!(writer)?;
    writeln!(writer, "## Notes")?;
    writeln!(writer)?;
    for note in notes {
        writeln!(writer, "- {}", sanitize_inline(note))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use hpc_compose::job::{
        AllocationEvidence, JobDiffChange, JobDiffMetricChange, JobDiffReport, JobDiffSide,
        JobMatrixReport, JobMatrixRow, JobMatrixRun, JobMatrixRunEvidence, SpecDiffReport,
        SubmissionBackend, SubmissionKind,
    };
    use hpc_compose::term::StyleContext;

    use super::{
        job_matrix_csv, write_job_diff_markdown, write_job_matrix_markdown,
        write_job_matrix_report, write_spec_diff_markdown,
    };

    fn sample_side(job_id: &str) -> JobDiffSide {
        JobDiffSide {
            job_id: job_id.to_string(),
            submitted_at: 1_700_000_000,
            compose_file: PathBuf::from("compose.yaml"),
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            scheduler_state: Some("COMPLETED".to_string()),
            scheduler_failed: Some(false),
            first_failure: None,
            services: Vec::new(),
            provenance: None,
        }
    }

    #[test]
    fn job_diff_markdown_renders_gfm_tables_escapes_pipes_and_preserves_lower_bounds() {
        let report = JobDiffReport {
            left: sample_side("101"),
            right: sample_side("102"),
            outcome_changes: vec![JobDiffChange {
                path: "scheduler.state".to_string(),
                left: Some("COMPLETED".to_string()),
                right: Some("FAILED".to_string()),
            }],
            provenance_changes: Vec::new(),
            host_changes: Vec::new(),
            resource_changes: vec![JobDiffChange {
                path: "slurm.gpus".to_string(),
                left: Some("1".to_string()),
                right: Some("2".to_string()),
            }],
            config_changes: vec![JobDiffChange {
                path: "services.app.environment.FILTER".to_string(),
                left: Some("foo|bar\\<tag>\nnext".to_string()),
                right: None,
            }],
            metric_changes: vec![
                JobDiffMetricChange {
                    metric: "gpu_energy_wh".to_string(),
                    label: "GPU energy".to_string(),
                    unit: Some("Wh".to_string()),
                    app_reported: false,
                    left: Some(120.0),
                    right: Some(150.0),
                    left_lower_bound: true,
                    right_lower_bound: false,
                    delta: None,
                    delta_pct: None,
                    not_comparable_reason: Some("telemetry uptime spread > 5 pp".to_string()),
                },
                JobDiffMetricChange {
                    metric: "wall_seconds".to_string(),
                    label: "wall time".to_string(),
                    unit: Some("s".to_string()),
                    app_reported: false,
                    left: Some(100.0),
                    right: Some(120.0),
                    left_lower_bound: false,
                    right_lower_bound: false,
                    delta: Some(20.0),
                    delta_pct: Some(20.0),
                    not_comparable_reason: None,
                },
                JobDiffMetricChange {
                    metric: "app:step_latency".to_string(),
                    label: "step latency".to_string(),
                    unit: Some("s".to_string()),
                    app_reported: true,
                    left: Some(0.42),
                    right: Some(1.25),
                    left_lower_bound: false,
                    right_lower_bound: false,
                    delta: Some(0.83),
                    delta_pct: Some(197.6),
                    not_comparable_reason: None,
                },
            ],
            notes: vec!["redacted secrets were omitted from diff".to_string()],
        };

        let mut buf = Vec::new();
        write_job_diff_markdown(&mut buf, &report).expect("job diff markdown");
        let md = String::from_utf8(buf).expect("utf8");
        assert!(md.contains("# Comparing jobs 101 -> 102"), "{md}");
        assert!(md.contains("| Metric | 101 | 102 | Delta |"), "{md}");
        assert!(
            md.contains(
                "| GPU energy | ≥ 120.0 Wh | 150.0 Wh | (not comparable: telemetry uptime spread &gt; 5 pp) |"
            ),
            "{md}"
        );
        assert!(md.contains("| wall time | 1m 40s | 2m | (+20%) |"), "{md}");
        assert!(
            md.contains("| step latency | 0.420s | 1.250s | (+198%) |"),
            "{md}"
        );
        assert!(
            md.contains(
                "| services.app.environment.FILTER | foo\\|bar\\\\&lt;tag&gt; next | `<missing>` |"
            ),
            "{md}"
        );
        assert!(md.contains("_No provenance changes._"), "{md}");
        assert!(
            md.contains("- redacted secrets were omitted from diff"),
            "{md}"
        );
    }

    #[test]
    fn spec_diff_markdown_renders_changes_and_redaction_disclosure() {
        let report = SpecDiffReport {
            job_id: "404".to_string(),
            submitted_at: 1_700_000_000,
            compose_file: PathBuf::from("compose.yaml"),
            config_changes: vec![JobDiffChange {
                path: "services.train.environment.LR".to_string(),
                left: Some("1e-4".to_string()),
                right: Some("3e-4".to_string()),
            }],
            resource_changes: Vec::new(),
            redacted_uncomparable_count: 1,
            redacted_uncomparable_paths: vec!["slurm.cache_dir".to_string()],
            notes: vec!["normalized host-default cache_dir".to_string()],
        };

        let mut buf = Vec::new();
        write_spec_diff_markdown(&mut buf, &report).expect("spec diff markdown");
        let md = String::from_utf8(buf).expect("utf8");
        assert!(md.contains("# Spec diff against job 404"), "{md}");
        assert!(md.contains("| Field | Job 404 | Current spec |"), "{md}");
        assert!(
            md.contains("| services.train.environment.LR | 1e-4 | 3e-4 |"),
            "{md}"
        );
        assert!(
            md.contains("Redacted fields omitted from comparison: 1 (`slurm.cache_dir`)."),
            "{md}"
        );
        assert!(md.contains("- normalized host-default cache_dir"), "{md}");

        let unchanged = SpecDiffReport {
            job_id: "405".to_string(),
            submitted_at: 1_700_000_000,
            compose_file: PathBuf::from("compose.yaml"),
            config_changes: Vec::new(),
            resource_changes: Vec::new(),
            redacted_uncomparable_count: 0,
            redacted_uncomparable_paths: Vec::new(),
            notes: Vec::new(),
        };
        let mut clean_buf = Vec::new();
        write_spec_diff_markdown(&mut clean_buf, &unchanged).expect("clean spec diff md");
        let clean_md = String::from_utf8(clean_buf).expect("utf8");
        assert!(
            clean_md.contains("No changes since job `405`."),
            "{clean_md}"
        );
    }

    #[test]
    fn job_matrix_markdown_renders_n_way_tables_with_lower_bounds_and_escaping() {
        let make_run = |id: &str| JobMatrixRun {
            job_id: id.to_string(),
            submitted_at: 1_700_000_000,
            compose_file: PathBuf::from("compose.yaml"),
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            scheduler_state: Some("COMPLETED".to_string()),
            scheduler_failed: Some(false),
        };
        let report = JobMatrixReport {
            runs: vec![make_run("101"), make_run("102"), make_run("103")],
            rows: vec![
                JobMatrixRow {
                    section: "config".to_string(),
                    path: "services.vllm.command".to_string(),
                    values: vec![Some("a|b".to_string()), Some("c".to_string()), None],
                },
                JobMatrixRow {
                    section: "evidence".to_string(),
                    path: "coverage_ratio".to_string(),
                    values: vec![
                        Some("0.985".to_string()),
                        Some("0.712".to_string()),
                        Some("1.00".to_string()),
                    ],
                },
                JobMatrixRow {
                    section: "metrics".to_string(),
                    path: "gpu_energy_wh".to_string(),
                    values: vec![
                        Some("120 Wh".to_string()),
                        Some("≥ 95.0 Wh".to_string()),
                        Some("110 Wh".to_string()),
                    ],
                },
            ],
            phase_summaries: Vec::new(),
            notes: vec!["3-way comparison note".to_string()],
            evidence: Vec::new(),
        };

        let mut buf = Vec::new();
        write_job_matrix_markdown(&mut buf, &report).expect("matrix markdown");
        let md = String::from_utf8(buf).expect("utf8");
        assert!(md.contains("# Comparing 3 jobs: 101, 102, 103"), "{md}");
        assert!(md.contains("| Field | 101 | 102 | 103 |"), "{md}");
        assert!(
            md.contains("| services.vllm.command | a\\|b | c | `<missing>` |"),
            "{md}"
        );
        assert!(
            md.contains("| telemetry coverage | 98.5% | 71.2% | 100.0% |"),
            "{md}"
        );
        assert!(
            md.contains("| gpu_energy_wh | 120 Wh | ≥ 95.0 Wh | 110 Wh |"),
            "{md}"
        );
        assert!(md.contains("- 3-way comparison note"), "{md}");
    }

    #[test]
    fn matrix_text_and_markdown_qualify_allocation_evidence_while_csv_stays_numeric() {
        let make_run = |id: &str| JobMatrixRun {
            job_id: id.to_string(),
            submitted_at: 1_700_000_000,
            compose_file: PathBuf::from("compose.yaml"),
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            scheduler_state: Some("COMPLETED".to_string()),
            scheduler_failed: Some(false),
        };
        let make_ev = |ev: AllocationEvidence| JobMatrixRunEvidence {
            gpu_energy_evidence: Some(ev),
            idle_gpu_evidence: Some(ev),
            ..Default::default()
        };
        let report = JobMatrixReport {
            runs: vec![make_run("201"), make_run("202"), make_run("203")],
            rows: vec![
                JobMatrixRow {
                    section: "metrics".to_string(),
                    path: "gpu_energy_wh".to_string(),
                    values: vec![
                        Some("10.0000".to_string()),
                        Some("8.0000".to_string()),
                        Some("6.0000".to_string()),
                    ],
                },
                JobMatrixRow {
                    section: "metrics".to_string(),
                    path: "idle_gpu_s".to_string(),
                    values: vec![
                        Some("5.00".to_string()),
                        Some("4.00".to_string()),
                        Some("3.00".to_string()),
                    ],
                },
            ],
            phase_summaries: Vec::new(),
            notes: Vec::new(),
            evidence: vec![
                make_ev(AllocationEvidence::Complete),
                make_ev(AllocationEvidence::LowerBound),
                make_ev(AllocationEvidence::PartialNodeScope),
            ],
        };

        let csv = job_matrix_csv(&report);
        assert!(
            csv.contains("\"metrics\",\"gpu_energy_wh\",\"10.0000\",\"8.0000\",\"6.0000\""),
            "{csv}"
        );
        assert!(
            csv.contains("\"metrics\",\"idle_gpu_s\",\"5.00\",\"4.00\",\"3.00\""),
            "{csv}"
        );

        let mut md_buf = Vec::new();
        write_job_matrix_markdown(&mut md_buf, &report).expect("md");
        let md = String::from_utf8(md_buf).expect("utf8");
        assert!(
            md.contains("| gpu_energy_wh | 10.0000 | ≥8.0000 | `<missing>` |"),
            "{md}"
        );
        assert!(
            md.contains("| idle_gpu_s | 5.00 | ≥4.00 | `<missing>` |"),
            "{md}"
        );

        let mut txt_buf = Vec::new();
        let style = StyleContext::plain();
        write_job_matrix_report(&mut txt_buf, &style, &report).expect("txt");
        let txt = String::from_utf8(txt_buf).expect("utf8");
        assert!(txt.contains("≥8.0000") && txt.contains("≥4.00"), "{txt}");
        assert!(
            !txt.contains("6.0000") && !txt.contains("3.00"),
            "partial-node totals must be suppressed in text table:\n{txt}"
        );
    }

    fn sample_inventory_entry(job_id: &str) -> hpc_compose::job::JobInventoryEntry {
        serde_json::from_value(serde_json::json!({
            "compose_file": "/repo/compose.yaml",
            "compose_metadata_root": "/repo/.hpc-compose",
            "job_id": job_id,
            "kind": "main",
            "is_latest": false,
            "submitted_at": 1_700_000_000,
            "age_seconds": 3600,
            "submit_dir": "/repo",
            "record_path": format!("/repo/.hpc-compose/jobs/{job_id}.json"),
            "runtime_job_root": format!("/repo/.hpc-compose/{job_id}"),
            "runtime_job_root_present": true,
            "legacy_runtime_job_root": format!("/repo/.hpc-compose/legacy-{job_id}"),
            "legacy_runtime_job_root_present": false,
            "wall_limit_seconds": 300
        }))
        .expect("inventory entry")
    }

    #[test]
    fn cleanup_report_writes_empty_selected_and_deep_cleanup_details() {
        use hpc_compose::job::{
            CleanupJobReport, CleanupReport, DeepCleanupDetails, OrphanRuntimeDirReport,
        };

        // Dry-run with no selected jobs, kept jobs, disk usage, and deep cleanup orphan dirs.
        let dry_report = CleanupReport {
            compose_file: PathBuf::from("/repo/compose.yaml"),
            mode: "age>=7d".to_string(),
            dry_run: true,
            removed_job_ids: Vec::new(),
            kept_job_ids: vec!["900".to_string()],
            latest_pointer_job_id_before: Some("900".to_string()),
            latest_job_id_before: Some("900".to_string()),
            latest_job_id_after: Some("900".to_string()),
            total_bytes_reclaimed: Some(2048),
            jobs: Vec::new(),
            deep: Some(DeepCleanupDetails {
                cache_dir: PathBuf::from("/scratch/cache"),
                orphan_runtime_dirs: vec![
                    OrphanRuntimeDirReport {
                        job_id: "701".to_string(),
                        path: PathBuf::from("/scratch/cache/runtime/701"),
                        selected: true,
                        reason: "no matching tracked record".to_string(),
                        modified_at: Some(1_700_000_000),
                        bytes_reclaimed: Some(4096),
                    },
                    OrphanRuntimeDirReport {
                        job_id: "702".to_string(),
                        path: PathBuf::from("/scratch/cache/runtime/702"),
                        selected: false,
                        reason: "active".to_string(),
                        modified_at: None,
                        bytes_reclaimed: None,
                    },
                ],
            }),
        };

        let mut dry_buf = Vec::new();
        super::write_cleanup_report(&mut dry_buf, &dry_report, true).expect("dry cleanup");
        let dry_txt = String::from_utf8(dry_buf).expect("utf8");
        assert!(dry_txt.contains("no tracked jobs matched cleanup criteria"));
        assert!(dry_txt.contains("kept ids: 900"));
        assert!(dry_txt.contains("Deep cleanup:"));
        assert!(dry_txt.contains("would remove orphan runtime dirs: 1"));
        assert!(dry_txt.contains("job_id=701"));
        assert!(dry_txt.contains("size="));

        // Real (non-dry-run) cleanup with selected jobs and deep cleanup without disk_usage.
        let real_report = CleanupReport {
            compose_file: PathBuf::from("/repo/compose.yaml"),
            mode: "all-except-latest".to_string(),
            dry_run: false,
            removed_job_ids: vec!["801".to_string()],
            kept_job_ids: vec!["900".to_string()],
            latest_pointer_job_id_before: Some("900".to_string()),
            latest_job_id_before: Some("900".to_string()),
            latest_job_id_after: Some("900".to_string()),
            total_bytes_reclaimed: Some(1024),
            jobs: vec![CleanupJobReport {
                inventory: sample_inventory_entry("801"),
                selected: true,
                bytes_reclaimed: Some(1024),
                removable_paths: vec![],
            }],
            deep: Some(DeepCleanupDetails {
                cache_dir: PathBuf::from("/scratch/cache"),
                orphan_runtime_dirs: vec![OrphanRuntimeDirReport {
                    job_id: "703".to_string(),
                    path: PathBuf::from("/scratch/cache/runtime/703"),
                    selected: true,
                    reason: "orphan".to_string(),
                    modified_at: None,
                    bytes_reclaimed: None,
                }],
            }),
        };

        let mut real_buf = Vec::new();
        super::write_cleanup_report(&mut real_buf, &real_report, true).expect("real cleanup");
        let real_txt = String::from_utf8(real_buf).expect("utf8");
        assert!(real_txt.contains("selected ids: 801"));
        assert!(real_txt.contains("removed 801"));
        assert!(real_txt.contains("removed orphan runtime dirs: 1"));
    }

    #[test]
    fn helper_formatters_and_text_diff_cover_deltas_host_changes_and_truncation() {
        assert_eq!(super::submission_kind_label(SubmissionKind::Main), "main");
        assert_eq!(crate::domain::format_energy_wh(f64::NAN), "—");
        assert_eq!(crate::domain::format_energy_wh(0.5), "0.50 Wh");
        assert_eq!(super::format_compact_number(42.0), "42.00");
        assert_eq!(super::sanitize_inline("a\tb\nc\x07d"), "a b cd");

        let entry = sample_inventory_entry("501");
        assert_eq!(super::inventory_wall_display(&entry), "- / 5m");

        // Build 27 config changes to trigger DIFF_CONFIG_TEXT_CAP truncation note.
        let config_changes: Vec<JobDiffChange> = (0..27)
            .map(|i| JobDiffChange {
                path: format!("services.app.environment.K{i}"),
                left: Some(format!("v{i}")),
                right: Some(format!("w{i}")),
            })
            .collect();

        let report = JobDiffReport {
            left: sample_side("301"),
            right: sample_side("302"),
            outcome_changes: Vec::new(),
            provenance_changes: Vec::new(),
            host_changes: vec![JobDiffChange {
                path: "host.gpu_model".to_string(),
                left: Some("A100".to_string()),
                right: Some("H100".to_string()),
            }],
            resource_changes: Vec::new(),
            config_changes,
            metric_changes: vec![
                JobDiffMetricChange {
                    metric: "unitless_score".to_string(),
                    label: "score".to_string(),
                    unit: None,
                    app_reported: true,
                    left: Some(42.0),
                    right: Some(44.27),
                    left_lower_bound: false,
                    right_lower_bound: false,
                    delta: Some(2.27),
                    delta_pct: Some(5.4),
                    not_comparable_reason: None,
                },
                JobDiffMetricChange {
                    metric: "gpu_util_pct".to_string(),
                    label: "GPU util".to_string(),
                    unit: Some("%".to_string()),
                    app_reported: false,
                    left: Some(80.0),
                    right: Some(80.01),
                    left_lower_bound: false,
                    right_lower_bound: false,
                    delta: Some(0.01),
                    delta_pct: None,
                    not_comparable_reason: None,
                },
                JobDiffMetricChange {
                    metric: "cpu_util_pct".to_string(),
                    label: "CPU util".to_string(),
                    unit: Some("%".to_string()),
                    app_reported: false,
                    left: Some(50.0),
                    right: None,
                    left_lower_bound: false,
                    right_lower_bound: false,
                    delta: None,
                    delta_pct: None,
                    not_comparable_reason: None,
                },
            ],
            notes: vec!["diff note".to_string()],
        };

        let mut txt_buf = Vec::new();
        super::write_job_diff_report(&mut txt_buf, &StyleContext::plain(), &report)
            .expect("text diff");
        let txt = String::from_utf8(txt_buf).expect("utf8");
        assert!(txt.contains("Host"));
        assert!(txt.contains("A100"));
        assert!(txt.contains("(+5.4%)"), "{txt}");
        assert!(txt.contains("(0.0 percentage points)"), "{txt}");
        assert!(txt.contains("... 2 more config changes; use --format json for full detail"));
        assert!(
            !txt.contains('\x1b'),
            "plain diff output must not leak escapes"
        );

        let hostile_diff = JobDiffReport {
            left: sample_side("301"),
            right: sample_side("302"),
            outcome_changes: Vec::new(),
            provenance_changes: Vec::new(),
            host_changes: Vec::new(),
            resource_changes: Vec::new(),
            config_changes: vec![JobDiffChange {
                path: "services.app.env.X\nINJECT".to_string(),
                left: Some("bad\x1b[2J\x07val".to_string()),
                right: Some("good\r\nnext".to_string()),
            }],
            metric_changes: Vec::new(),
            notes: Vec::new(),
        };
        let mut hostile_buf = Vec::new();
        super::write_job_diff_report(&mut hostile_buf, &StyleContext::plain(), &hostile_diff)
            .expect("hostile diff");
        let hostile_txt = String::from_utf8(hostile_buf).expect("utf8");
        assert!(
            !hostile_txt.contains('\x1b') && !hostile_txt.contains('\x07'),
            "headerless diff table must sanitize control chars: {hostile_txt:?}"
        );
        assert!(
            hostile_txt.contains("services.app.env.X\\nINJECT"),
            "{hostile_txt:?}"
        );

        let mut md_buf = Vec::new();
        write_job_diff_markdown(&mut md_buf, &report).expect("md diff");
        let md = String::from_utf8(md_buf).expect("utf8");
        assert!(md.contains("## Host"), "{md}");
    }

    #[test]
    fn matrix_reports_cover_host_phases_and_evidence_label_humanization() {
        let make_run = |id: &str| JobMatrixRun {
            job_id: id.to_string(),
            submitted_at: 1_700_000_000,
            compose_file: PathBuf::from("compose.yaml"),
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            scheduler_state: Some("COMPLETED".to_string()),
            scheduler_failed: Some(false),
        };
        let report = JobMatrixReport {
            runs: vec![make_run("401"), make_run("402")],
            rows: vec![
                JobMatrixRow {
                    section: "host".to_string(),
                    path: "gpu_model".to_string(),
                    values: vec![Some("A100".to_string()), Some("H100".to_string())],
                },
                JobMatrixRow {
                    section: "phases".to_string(),
                    path: "train".to_string(),
                    values: vec![Some("10s".to_string()), Some("12s".to_string())],
                },
                JobMatrixRow {
                    section: "evidence".to_string(),
                    path: "slurm.supports_allocation_conclusions".to_string(),
                    values: vec![Some("true".to_string()), Some("false".to_string())],
                },
                JobMatrixRow {
                    section: "evidence".to_string(),
                    path: "slurm.degraded".to_string(),
                    values: vec![Some("false".to_string()), Some("true".to_string())],
                },
                JobMatrixRow {
                    section: "evidence".to_string(),
                    path: "slurm.scope".to_string(),
                    values: vec![Some("job".to_string()), Some("step".to_string())],
                },
                JobMatrixRow {
                    section: "evidence".to_string(),
                    path: "gpu.coverage_ratio".to_string(),
                    values: vec![Some("0.95".to_string()), Some("n/a".to_string())],
                },
                JobMatrixRow {
                    section: "evidence".to_string(),
                    path: "custom.supports_allocation_conclusions".to_string(),
                    values: vec![Some("true".to_string()), Some("true".to_string())],
                },
            ],
            phase_summaries: Vec::new(),
            notes: Vec::new(),
            evidence: Vec::new(),
        };

        let mut txt_buf = Vec::new();
        write_job_matrix_report(&mut txt_buf, &StyleContext::plain(), &report).expect("txt");
        let txt = String::from_utf8(txt_buf).expect("utf8");
        assert!(txt.contains("Host"));
        assert!(txt.contains("Phases"));
        assert!(txt.contains("Slurm covers allocation"));
        assert!(txt.contains("Slurm telemetry degraded"));
        assert!(txt.contains("Slurm observation scope"));
        assert!(txt.contains("gpu telemetry coverage"));
        assert!(txt.contains("custom covers allocation"));
        assert!(txt.contains("n/a"));

        let mut md_buf = Vec::new();
        write_job_matrix_markdown(&mut md_buf, &report).expect("md");
        let md = String::from_utf8(md_buf).expect("utf8");
        assert!(md.contains("## Host"));
        assert!(md.contains("## Phases"));
        assert!(md.contains("| gpu telemetry coverage | 95.0% | n/a |"));
    }
}
