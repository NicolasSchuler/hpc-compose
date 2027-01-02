//! Terminal text and sparkline renderers for `hpc-compose jobs trends`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use unicode_width::UnicodeWidthStr;

use crate::job::{JobTrendEntry, JobTrendSparkline, JobTrendsReport};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;

use super::super::layout::{sanitize_inline, write_empty_state, write_kv_block, write_section};
use super::super::table::{Cell, Column, Shrink, Table};
use super::{
    TrendRunsTableSpec, format_sparkline_delta, format_sparkline_range, format_sparkline_value,
    format_totals_energy, format_totals_gpu_hours, render_sparkline_bar, visible_columns_for_runs,
};

/// Prints a human-readable experiment trend summary (sparklines + per-run table).
pub(crate) fn print_job_trends_report(report: &JobTrendsReport) -> io::Result<()> {
    let style = StyleContext::stdout();
    let mut stdout = io::stdout().lock();
    write_job_trends_report(&mut stdout, report, &style)
}

pub(crate) fn write_job_trends_report(
    out: &mut impl Write,
    report: &JobTrendsReport,
    style: &StyleContext,
) -> io::Result<()> {
    if report.runs.is_empty() {
        write_empty_state(
            out,
            style,
            0,
            "no tracked runs found for trend analysis; submit with `hpc-compose up` or pass `--archive-root <DIR>`",
        )?;
        write_totals_section(out, style, report)?;
        return Ok(());
    }

    let shown = report.runs.len();
    let scope_note = if report.total_runs_found > shown {
        format!(
            "showing last {shown} of {} runs, oldest -> newest",
            report.total_runs_found
        )
    } else {
        format!(
            "{shown} {}, oldest -> newest",
            if shown == 1 { "run" } else { "runs" }
        )
    };
    writeln!(
        out,
        "{} {}",
        style.heading("Experiment trends"),
        style.muted(&format!("({scope_note})"))
    )?;
    write_totals_section(out, style, report)?;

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
            write_section(
                out,
                style,
                &format!(
                    "{} ({count} {})",
                    sanitize_inline(&group.name),
                    if count == 1 { "run" } else { "runs" }
                ),
            )?;
            write_sparkline_rows(
                out,
                style,
                &group.sparklines,
                &group.gpu_energy_lower_bounds,
            )?;
            if !group.sparklines.is_empty() {
                writeln!(out)?;
            }
            let group_columns = visible_columns_for_runs(&group_runs, None);
            write_runs_table(
                out,
                style,
                &group_runs,
                &group.selected_app_metrics,
                &group_columns,
            )?;
        }
        return Ok(());
    }

    let (sparklines, lower_bounds) = if !report.sparklines.is_empty() {
        (
            report.sparklines.as_slice(),
            report.gpu_energy_lower_bounds.as_slice(),
        )
    } else if let Some(single) = report.groups.first() {
        (
            single.sparklines.as_slice(),
            single.gpu_energy_lower_bounds.as_slice(),
        )
    } else {
        (&[][..], &[][..])
    };
    if !sparklines.is_empty() {
        write_section(out, style, "Trends")?;
        write_sparkline_rows(out, style, sparklines, lower_bounds)?;
    }

    write_section(out, style, "Runs")?;
    let all_runs: Vec<&JobTrendEntry> = report.runs.iter().collect();
    let columns = visible_columns_for_runs(
        &all_runs,
        (!report.non_empty_columns.is_empty()).then_some(report.non_empty_columns.as_slice()),
    );
    write_runs_table(
        out,
        style,
        &all_runs,
        &report.selected_app_metrics,
        &columns,
    )?;
    Ok(())
}

pub(super) fn write_sparkline_rows(
    out: &mut impl Write,
    style: &StyleContext,
    sparklines: &[JobTrendSparkline],
    energy_lower_bounds: &[bool],
) -> io::Result<()> {
    if sparklines.is_empty() {
        return Ok(());
    }
    let sanitized_labels: Vec<String> = sparklines
        .iter()
        .map(|s| sanitize_inline(&s.label))
        .collect();
    let label_w = sanitized_labels
        .iter()
        .map(|s| UnicodeWidthStr::width(s.as_str()))
        .max()
        .unwrap_or(10)
        .clamp(10, 24);
    let ranges: Vec<String> = sparklines
        .iter()
        .map(|spark| format_sparkline_range(spark, style))
        .collect();
    let range_w = ranges
        .iter()
        .map(|range| UnicodeWidthStr::width(range.as_str()))
        .max()
        .unwrap_or(0);
    for ((spark, clean_label), range) in sparklines.iter().zip(&sanitized_labels).zip(&ranges) {
        let is_energy = spark.name == "gpu_energy_wh";
        let lower_bounds = if is_energy { energy_lower_bounds } else { &[] };
        let styled_bar = render_sparkline_bar(spark, lower_bounds, style);
        let range_cell = if range_w > 0 {
            let fill = range_w - UnicodeWidthStr::width(range.as_str());
            format!(" {}{}", style.muted(range), " ".repeat(fill))
        } else {
            String::new()
        };
        let latest_s = format_sparkline_value(spark, style);
        let delta_s = format_sparkline_delta(spark, style);
        let lb_note = if is_energy {
            let lb_count = energy_lower_bounds.iter().filter(|&&lb| lb).count();
            if lb_count > 0 {
                let ge = if style.unicode() { "≥" } else { ">=" };
                format!(
                    " {}",
                    style.warning(&format!(
                        "[{lb_count}/{} {ge} lower bound]",
                        energy_lower_bounds.len()
                    ))
                )
            } else {
                String::new()
            }
        } else {
            String::new()
        };
        let source_tag = if spark.app_reported {
            format!(" {}", style.muted("[app]"))
        } else {
            String::new()
        };
        let pad = label_w.saturating_sub(UnicodeWidthStr::width(clean_label.as_str()));
        writeln!(
            out,
            "  {}{:pad$}  {}{}  {:>14}  {}{}{}",
            clean_label,
            "",
            styled_bar,
            range_cell,
            latest_s,
            delta_s,
            lb_note,
            source_tag,
            pad = pad
        )?;
    }
    Ok(())
}

fn write_runs_table(
    out: &mut impl Write,
    style: &StyleContext,
    runs: &[&JobTrendEntry],
    selected_app_metrics: &[String],
    visible_columns: &BTreeSet<String>,
) -> io::Result<()> {
    let spec = TrendRunsTableSpec::new(visible_columns, selected_app_metrics);

    let mut columns = vec![Column::new("JOB"), Column::new("STATE")];
    if spec.show_git {
        columns.push(Column::new("GIT"));
    }
    if spec.show_wall {
        columns.push(Column::new("WALL").right());
    }
    if spec.show_gpu {
        columns.push(Column::new("GPU%").right());
    }
    if spec.show_vram {
        columns.push(Column::new("VRAM").right());
    }
    if spec.show_energy {
        columns.push(Column::new("ENERGY").right());
    }
    for name in spec.selected_app_metrics {
        columns.push(Column::new(name).right().shrink(Shrink::End));
    }
    if spec.show_changes {
        columns.push(Column::new("CHANGES VS PREV").shrink(Shrink::End));
    }

    let mut table = Table::new(columns);
    for run in runs {
        let state_cell = if run.failed {
            Cell::danger(&run.state)
        } else if run.state == "COMPLETED" {
            Cell::success(&run.state)
        } else {
            Cell::scheduler_state(&run.state)
        };
        let mut row = vec![Cell::plain(&run.job_id), state_cell];
        row.extend(
            spec.project_extra_cells(run, style.unicode())
                .into_iter()
                .map(Cell::plain),
        );
        table.push_row(row);
    }

    table.write(out, style)
}

fn write_totals_section(
    out: &mut impl Write,
    style: &StyleContext,
    report: &JobTrendsReport,
) -> io::Result<()> {
    let Some(totals) = report.totals.as_ref() else {
        return Ok(());
    };
    let heading = match totals
        .since
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(since) => format!("Period totals (since {})", sanitize_inline(since)),
        None => "Period totals".to_string(),
    };
    write_section(out, style, &heading)?;
    let run_noun = if totals.runs == 1 { "run" } else { "runs" };
    let pairs = [
        (
            "Runs",
            format!(
                "{} {} ({} completed, {} failed)",
                totals.runs, run_noun, totals.completed_runs, totals.failed_runs
            ),
        ),
        (
            "Wall time",
            format_duration_human(totals.wall_seconds_total),
        ),
        ("GPU hours", format_totals_gpu_hours(report)),
        ("GPU energy", format_totals_energy(report, style.unicode())),
    ];
    write_kv_block(out, style, 2, &pairs)?;
    writeln!(
        out,
        "  {}",
        style.muted(&format!("Scope: {}", sanitize_inline(&totals.scope_note)))
    )?;
    Ok(())
}
