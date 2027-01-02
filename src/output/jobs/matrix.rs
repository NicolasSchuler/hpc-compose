//! N-way job comparison matrix renderers (text, Markdown, and CSV) for
//! `hpc-compose diff --jobs`.

use std::io::{self, Write};

use crate::job::{AllocationEvidence, JobMatrixReport, JobMatrixRow};
use crate::term::StyleContext;

use super::super::layout::{csv_field_quoted, escape_md_cell, write_empty_state, write_section};
use super::super::table::{Cell, Column, Shrink, Table};
use super::{
    DIFF_CONFIG_TEXT_CAP, DIFF_MISSING, write_report_notes, write_report_notes_markdown,
    write_truncation_note,
};

pub(crate) fn print_job_matrix_report(report: &JobMatrixReport) -> io::Result<()> {
    write_job_matrix_report(&mut io::stdout(), &StyleContext::stdout(), report)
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

pub(in crate::output) fn write_job_matrix_report(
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
/// telemetry keys in `diff --jobs` text tables. JSON and CSV output keep the
/// raw canonical field paths unchanged.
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

/// Prints an N-way [`JobMatrixReport`] as GitHub-Flavored Markdown.
pub(crate) fn print_job_matrix_markdown(report: &JobMatrixReport) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_job_matrix_markdown(&mut stdout, report)
}

/// Writes an N-way [`JobMatrixReport`] as GitHub-Flavored Markdown.
pub(super) fn write_job_matrix_markdown(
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
