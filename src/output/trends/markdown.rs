//! GitHub-Flavored Markdown renderer for `hpc-compose jobs trends --format markdown`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use crate::job::{JobTrendEntry, JobTrendsReport};
use crate::time_util::format_duration_human;

use super::super::layout::{escape_md_cell, sanitize_inline};
use super::{
    TrendRunsTableSpec, format_totals_energy, format_totals_gpu_hours, visible_columns_for_runs,
};

/// Prints [`JobTrendsReport`] as GitHub-Flavored Markdown (`hpc-compose jobs trends --format markdown`).
pub(crate) fn print_job_trends_markdown(report: &JobTrendsReport) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_job_trends_markdown(&mut stdout, report)
}

/// Writes [`JobTrendsReport`] as GitHub-Flavored Markdown.
pub(crate) fn write_job_trends_markdown(
    out: &mut impl Write,
    report: &JobTrendsReport,
) -> io::Result<()> {
    writeln!(out, "# Experiment trends")?;
    writeln!(out)?;
    if report.runs.is_empty() {
        writeln!(out, "_No tracked runs found for trend analysis._")?;
        if report.totals.is_some() {
            writeln!(out)?;
            write_totals_markdown(out, report)?;
        }
        return Ok(());
    }

    let shown = report.runs.len();
    let scope_note = if report.total_runs_found > shown {
        format!(
            "Showing last {shown} of {} runs, oldest -> newest.",
            report.total_runs_found
        )
    } else {
        format!(
            "{shown} {}, oldest -> newest.",
            if shown == 1 { "run" } else { "runs" }
        )
    };
    writeln!(out, "_{scope_note}_")?;

    if report.totals.is_some() {
        writeln!(out)?;
        write_totals_markdown(out, report)?;
    }

    if report.groups.len() > 1 {
        let by_id: BTreeMap<&str, &JobTrendEntry> = report
            .runs
            .iter()
            .map(|run| (run.job_id.as_str(), run))
            .collect();
        for group in &report.groups {
            let group_runs: Vec<&JobTrendEntry> = group
                .job_ids
                .iter()
                .filter_map(|id| by_id.get(id.as_str()).copied())
                .collect();
            if group_runs.is_empty() {
                continue;
            }
            let count = group_runs.len();
            writeln!(out)?;
            writeln!(
                out,
                "### {} ({count} {})",
                sanitize_inline(&group.name),
                if count == 1 { "run" } else { "runs" }
            )?;
            writeln!(out)?;
            let group_columns = visible_columns_for_runs(&group_runs, None);
            write_runs_markdown_table(
                out,
                &group_runs,
                &group.selected_app_metrics,
                &group_columns,
            )?;
        }
        return Ok(());
    }

    writeln!(out)?;
    if let Some(single) = report.groups.first() {
        writeln!(out, "### {}", sanitize_inline(&single.name))?;
    } else {
        writeln!(out, "### Runs")?;
    }
    writeln!(out)?;
    let all_runs: Vec<&JobTrendEntry> = report.runs.iter().collect();
    let columns = visible_columns_for_runs(
        &all_runs,
        (!report.non_empty_columns.is_empty()).then_some(report.non_empty_columns.as_slice()),
    );
    write_runs_markdown_table(out, &all_runs, &report.selected_app_metrics, &columns)
}

fn write_totals_markdown(out: &mut impl Write, report: &JobTrendsReport) -> io::Result<()> {
    let Some(totals) = report.totals.as_ref() else {
        return Ok(());
    };
    match totals
        .since
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(since) => writeln!(out, "### Period totals (since {})", sanitize_inline(since))?,
        None => writeln!(out, "### Period totals")?,
    }
    writeln!(out)?;
    writeln!(out, "| Metric | Value |")?;
    writeln!(out, "| --- | --- |")?;
    let run_noun = if totals.runs == 1 { "run" } else { "runs" };
    writeln!(
        out,
        "| Runs | {} {} ({} completed, {} failed) |",
        totals.runs, run_noun, totals.completed_runs, totals.failed_runs
    )?;
    writeln!(
        out,
        "| Wall time | {} |",
        escape_md_cell(&format_duration_human(totals.wall_seconds_total))
    )?;
    writeln!(
        out,
        "| GPU hours | {} |",
        escape_md_cell(&format_totals_gpu_hours(report))
    )?;
    writeln!(
        out,
        "| GPU energy | {} |",
        escape_md_cell(&format_totals_energy(report, true))
    )?;
    writeln!(out)?;
    writeln!(out, "_Scope: {}_", sanitize_inline(&totals.scope_note))?;
    Ok(())
}

fn write_runs_markdown_table(
    out: &mut impl Write,
    runs: &[&JobTrendEntry],
    selected_app_metrics: &[String],
    visible_columns: &BTreeSet<String>,
) -> io::Result<()> {
    let spec = TrendRunsTableSpec::new(visible_columns, selected_app_metrics);

    let mut headers: Vec<String> = vec!["Job".to_string(), "State".to_string()];
    let mut aligns: Vec<&str> = vec!["---", "---"];
    if spec.show_git {
        headers.push("Git".to_string());
        aligns.push("---");
    }
    if spec.show_wall {
        headers.push("Wall".to_string());
        aligns.push("---:");
    }
    if spec.show_gpu {
        headers.push("GPU%".to_string());
        aligns.push("---:");
    }
    if spec.show_vram {
        headers.push("VRAM".to_string());
        aligns.push("---:");
    }
    if spec.show_energy {
        headers.push("Energy".to_string());
        aligns.push("---:");
    }
    for metric_name in spec.selected_app_metrics {
        headers.push(escape_md_cell(metric_name));
        aligns.push("---:");
    }
    if spec.show_changes {
        headers.push("Changes vs prev".to_string());
        aligns.push("---");
    }

    writeln!(out, "| {} |", headers.join(" | "))?;
    writeln!(out, "| {} |", aligns.join(" | "))?;

    for run in runs {
        let mut cells: Vec<String> = vec![escape_md_cell(&run.job_id), escape_md_cell(&run.state)];
        cells.extend(
            spec.project_extra_cells(run, true)
                .into_iter()
                .map(|cell| escape_md_cell(&cell)),
        );
        writeln!(out, "| {} |", cells.join(" | "))?;
    }
    Ok(())
}
