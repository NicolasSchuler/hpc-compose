//! Terminal and CSV rendering for `hpc-compose jobs trends`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::{self, Write};

use hpc_compose::job::{AllocationEvidence, JobTrendEntry, JobTrendSparkline, JobTrendsReport};
use hpc_compose::term::StyleContext;
use unicode_width::UnicodeWidthStr;

use super::layout::{PLACEHOLDER, escape_md_cell, write_empty_state, write_section};
use super::table::{Cell, Column, Shrink, Table};
use crate::insight::run_telemetry::format_mib_as_gib;
use crate::time_util::format_duration_human;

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

fn visible_columns_for_runs(
    runs: &[&JobTrendEntry],
    declared: Option<&[String]>,
) -> BTreeSet<String> {
    if let Some(cols) = declared {
        return cols.iter().cloned().collect();
    }
    let mut cols = BTreeSet::from(["job".to_string(), "state".to_string()]);
    if runs.iter().any(|r| r.git_sha.is_some()) {
        cols.insert("git".to_string());
    }
    if runs.iter().any(|r| r.wall_seconds.is_some()) {
        cols.insert("wall".to_string());
    }
    if runs.iter().any(|r| r.gpu_util_mean_pct.is_some()) {
        cols.insert("gpu_util".to_string());
    }
    if runs.iter().any(|r| r.peak_gpu_memory_mib.is_some()) {
        cols.insert("vram".to_string());
    }
    if runs.iter().any(|r| {
        r.gpu_energy_wh.is_some()
            && r.gpu_energy_evidence != Some(AllocationEvidence::PartialNodeScope)
    }) {
        cols.insert("energy".to_string());
    }
    if runs.iter().any(|r| !r.config_changes_vs_prev.is_empty()) {
        cols.insert("changes_vs_prev".to_string());
    }
    cols
}

fn write_sparkline_rows(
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

/// Changes below this share of the largest value draw as a flat line.
const FLAT_RELATIVE_RANGE: f64 = 0.05;

/// Whether every observed value lies within [`FLAT_RELATIVE_RANGE`]: scaling
/// such a series from bottom to top would turn jitter into a trend.
fn sparkline_is_flat(spark: &JobTrendSparkline) -> bool {
    let (Some(min), Some(max)) = (spark.min, spark.max) else {
        return false;
    };
    observed_points(spark) >= 2 && (max - min) / max.abs().max(f64::EPSILON) < FLAT_RELATIVE_RANGE
}

fn observed_points(spark: &JobTrendSparkline) -> usize {
    spark
        .values
        .iter()
        .flatten()
        .filter(|value| value.is_finite())
        .count()
}

/// The sparkline's bar: one glyph per run, lower-bound runs in the warning
/// color, and a dimmed mid-height line for a flat series (runs without a
/// value keep their placeholder).
fn render_sparkline_bar(
    spark: &JobTrendSparkline,
    lower_bounds: &[bool],
    style: &StyleContext,
) -> String {
    let (glyphs, missing, level) = if style.unicode() {
        (&spark.sparkline_unicode, '·', '▄')
    } else {
        (&spark.sparkline_ascii, '?', '-')
    };
    let flat = sparkline_is_flat(spark);
    let glyph = |ch: char| if flat && ch != missing { level } else { ch };
    let tone = |text: &str| {
        if flat {
            style.muted(text)
        } else {
            style.info(text)
        }
    };
    if !lower_bounds.contains(&true) {
        return tone(&glyphs.chars().map(glyph).collect::<String>());
    }
    glyphs
        .chars()
        .enumerate()
        .map(|(index, ch)| {
            let cell = glyph(ch).to_string();
            if lower_bounds.get(index).copied().unwrap_or(false) {
                style.warning(&cell)
            } else {
                tone(&cell)
            }
        })
        .collect()
}

/// `[20.0–20.5 GiB]`: the values the sparkline's bottom and top stand for,
/// each in the format of the latest value. Empty with fewer than two values.
fn format_sparkline_range(spark: &JobTrendSparkline, style: &StyleContext) -> String {
    let (Some(min), Some(max)) = (spark.min, spark.max) else {
        return String::new();
    };
    if observed_points(spark) < 2 {
        return String::new();
    }
    let low = format_metric_value(spark, min);
    let high = format_metric_value(spark, max);
    if low == high {
        return format!("[{high}]");
    }
    let separator = match (min < 0.0, style.unicode()) {
        // A dash next to a minus sign would be misread.
        (true, _) => " to ",
        (false, true) => "–",
        (false, false) => "-",
    };
    // Durations also end in a letter, so only a shared unit is stated once.
    let unit = (spark.name != "wall_seconds")
        .then(|| high.trim_start_matches(|ch: char| ch.is_ascii_digit() || "+-.".contains(ch)))
        .filter(|unit| !unit.is_empty());
    let low = unit.and_then(|unit| low.strip_suffix(unit)).unwrap_or(&low);
    format!("[{low}{separator}{high}]")
}

fn write_runs_table(
    out: &mut impl Write,
    style: &StyleContext,
    runs: &[&JobTrendEntry],
    selected_app_metrics: &[String],
    visible_columns: &BTreeSet<String>,
) -> io::Result<()> {
    let show_git = visible_columns.contains("git");
    let show_wall = visible_columns.contains("wall");
    let show_gpu = visible_columns.contains("gpu_util");
    let show_vram = visible_columns.contains("vram");
    let show_energy = visible_columns.contains("energy");
    let show_changes = visible_columns.contains("changes_vs_prev");

    let mut columns = vec![Column::new("JOB"), Column::new("STATE")];
    if show_git {
        columns.push(Column::new("GIT"));
    }
    if show_wall {
        columns.push(Column::new("WALL").right());
    }
    if show_gpu {
        columns.push(Column::new("GPU%").right());
    }
    if show_vram {
        columns.push(Column::new("VRAM").right());
    }
    if show_energy {
        columns.push(Column::new("ENERGY").right());
    }
    for name in selected_app_metrics {
        columns.push(Column::new(name).right().shrink(Shrink::End));
    }
    if show_changes {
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
        if show_git {
            let git_str = match run.git_sha.as_deref() {
                Some(sha) => {
                    let short: String = sha.chars().take(7).collect();
                    if run.git_dirty == Some(true) {
                        format!("{short}*")
                    } else {
                        short
                    }
                }
                None => PLACEHOLDER.to_string(),
            };
            row.push(Cell::plain(git_str));
        }
        if show_wall {
            let wall_str = run
                .wall_seconds
                .map(format_duration_human)
                .unwrap_or_else(|| PLACEHOLDER.to_string());
            row.push(Cell::plain(wall_str));
        }
        if show_gpu {
            let gpu_str = run
                .gpu_util_mean_pct
                .map(|v| format!("{v:.1}%"))
                .unwrap_or_else(|| PLACEHOLDER.to_string());
            row.push(Cell::plain(gpu_str));
        }
        if show_vram {
            let vram_str = run
                .peak_gpu_memory_mib
                .map(|mib| format!("{} GiB", format_mib_as_gib(mib as f64, 1)))
                .unwrap_or_else(|| PLACEHOLDER.to_string());
            row.push(Cell::plain(vram_str));
        }
        if show_energy {
            let energy_str = match (run.gpu_energy_wh, run.gpu_energy_evidence) {
                (Some(_), Some(AllocationEvidence::PartialNodeScope)) => PLACEHOLDER.to_string(),
                (Some(wh), Some(AllocationEvidence::LowerBound)) => {
                    let prefix = if style.unicode() { "≥ " } else { ">= " };
                    format!("{prefix}{}", format_wh_compact(wh))
                }
                (Some(wh), _) => format_wh_compact(wh),
                (None, _) => PLACEHOLDER.to_string(),
            };
            row.push(Cell::plain(energy_str));
        }
        for metric_name in selected_app_metrics {
            let val_s = run
                .app_metrics
                .get(metric_name)
                .map(|m| format_app_metric_display(m.last, m.unit.as_deref()))
                .unwrap_or_else(|| PLACEHOLDER.to_string());
            row.push(Cell::plain(val_s));
        }
        if show_changes {
            let changes_str = if run.config_changes_vs_prev.is_empty() {
                PLACEHOLDER.to_string()
            } else {
                let mut joined = run.config_changes_vs_prev.join(", ");
                let extra = run
                    .config_change_count
                    .saturating_sub(run.config_changes_vs_prev.len());
                if extra > 0 {
                    let _ = write!(joined, " (+{extra} more)");
                }
                joined
            };
            row.push(Cell::plain(changes_str));
        }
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
    writeln!(
        out,
        "  Runs:       {} {} ({} completed, {} failed)",
        totals.runs, run_noun, totals.completed_runs, totals.failed_runs
    )?;
    writeln!(
        out,
        "  Wall time:  {}",
        format_duration_human(totals.wall_seconds_total)
    )?;
    writeln!(out, "  GPU hours:  {}", format_totals_gpu_hours(report))?;
    writeln!(
        out,
        "  GPU energy: {}",
        format_totals_energy(report, style.unicode())
    )?;
    writeln!(
        out,
        "  {}",
        style.muted(&format!("Scope: {}", sanitize_inline(&totals.scope_note)))
    )?;
    Ok(())
}

fn format_gpu_hours_value(hours: f64) -> String {
    if !hours.is_finite() || hours < 0.0 {
        return PLACEHOLDER.to_string();
    }
    let abs = hours.abs();
    if abs >= 100.0 {
        format!("{abs:.0} GPU-h")
    } else if abs >= 10.0 {
        format!("{abs:.1} GPU-h")
    } else {
        format!("{abs:.2} GPU-h")
    }
}

fn format_totals_gpu_hours(report: &JobTrendsReport) -> String {
    let Some(totals) = report.totals.as_ref() else {
        return PLACEHOLDER.to_string();
    };
    let run_noun = if totals.runs == 1 { "run" } else { "runs" };
    match (totals.allocated_gpu_hours, totals.used_gpu_hours) {
        (Some(alloc), Some(used)) => {
            let coverage = if totals.gpu_usage_measured_runs < totals.runs {
                format!(
                    " (active measured for {} of {} {run_noun})",
                    totals.gpu_usage_measured_runs, totals.runs
                )
            } else {
                String::new()
            };
            format!(
                "{} allocated, {} used{coverage}",
                format_gpu_hours_value(alloc),
                format_gpu_hours_value(used)
            )
        }
        (Some(alloc), None) => format!(
            "{} allocated (active GPU usage unmeasured)",
            format_gpu_hours_value(alloc)
        ),
        (None, Some(used)) => format!("{} used", format_gpu_hours_value(used)),
        (None, None) => PLACEHOLDER.to_string(),
    }
}

fn format_totals_energy(report: &JobTrendsReport, unicode: bool) -> String {
    let Some(totals) = report.totals.as_ref() else {
        return PLACEHOLDER.to_string();
    };
    let run_noun = if totals.runs == 1 { "run" } else { "runs" };
    match totals.gpu_energy_wh {
        Some(wh) => {
            let prefix = if totals.gpu_energy_is_lower_bound {
                if unicode { "≥ " } else { ">= " }
            } else {
                ""
            };
            format!(
                "{prefix}{} (energy measured for {} of {} {run_noun})",
                format_wh_compact(wh),
                totals.energy_measured_runs,
                totals.runs
            )
        }
        None => format!(
            "{PLACEHOLDER} (energy measured for 0 of {} {run_noun})",
            totals.runs
        ),
    }
}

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
    let show_git = visible_columns.contains("git");
    let show_wall = visible_columns.contains("wall");
    let show_gpu = visible_columns.contains("gpu_util");
    let show_vram = visible_columns.contains("vram");
    let show_energy = visible_columns.contains("energy");
    let show_changes = visible_columns.contains("changes_vs_prev");

    let mut headers: Vec<String> = vec!["Job".to_string(), "State".to_string()];
    let mut aligns: Vec<&str> = vec!["---", "---"];
    if show_git {
        headers.push("Git".to_string());
        aligns.push("---");
    }
    if show_wall {
        headers.push("Wall".to_string());
        aligns.push("---:");
    }
    if show_gpu {
        headers.push("GPU%".to_string());
        aligns.push("---:");
    }
    if show_vram {
        headers.push("VRAM".to_string());
        aligns.push("---:");
    }
    if show_energy {
        headers.push("Energy".to_string());
        aligns.push("---:");
    }
    for metric_name in selected_app_metrics {
        headers.push(escape_md_cell(metric_name));
        aligns.push("---:");
    }
    if show_changes {
        headers.push("Changes vs prev".to_string());
        aligns.push("---");
    }

    writeln!(out, "| {} |", headers.join(" | "))?;
    writeln!(out, "| {} |", aligns.join(" | "))?;

    for run in runs {
        let mut cells: Vec<String> = vec![escape_md_cell(&run.job_id), escape_md_cell(&run.state)];
        if show_git {
            let git_str = match run.git_sha.as_deref() {
                Some(sha) => {
                    let short: String = sha.chars().take(7).collect();
                    if run.git_dirty == Some(true) {
                        format!("{short}*")
                    } else {
                        short
                    }
                }
                None => PLACEHOLDER.to_string(),
            };
            cells.push(escape_md_cell(&git_str));
        }
        if show_wall {
            let wall_str = run
                .wall_seconds
                .map(format_duration_human)
                .unwrap_or_else(|| PLACEHOLDER.to_string());
            cells.push(escape_md_cell(&wall_str));
        }
        if show_gpu {
            let gpu_str = run
                .gpu_util_mean_pct
                .map(|v| format!("{v:.1}%"))
                .unwrap_or_else(|| PLACEHOLDER.to_string());
            cells.push(escape_md_cell(&gpu_str));
        }
        if show_vram {
            let vram_str = run
                .peak_gpu_memory_mib
                .map(|mib| format!("{} GiB", format_mib_as_gib(mib as f64, 1)))
                .unwrap_or_else(|| PLACEHOLDER.to_string());
            cells.push(escape_md_cell(&vram_str));
        }
        if show_energy {
            let energy_str = match (run.gpu_energy_wh, run.gpu_energy_evidence) {
                (Some(_), Some(AllocationEvidence::PartialNodeScope)) => PLACEHOLDER.to_string(),
                (Some(wh), Some(AllocationEvidence::LowerBound)) => {
                    format!("≥ {}", format_wh_compact(wh))
                }
                (Some(wh), _) => format_wh_compact(wh),
                (None, _) => PLACEHOLDER.to_string(),
            };
            cells.push(escape_md_cell(&energy_str));
        }
        for metric_name in selected_app_metrics {
            let val_s = run
                .app_metrics
                .get(metric_name)
                .map(|m| format_app_metric_display(m.last, m.unit.as_deref()))
                .unwrap_or_else(|| PLACEHOLDER.to_string());
            cells.push(escape_md_cell(&val_s));
        }
        if show_changes {
            let changes_str = if run.config_changes_vs_prev.is_empty() {
                PLACEHOLDER.to_string()
            } else {
                let mut joined = run.config_changes_vs_prev.join(", ");
                let extra = run
                    .config_change_count
                    .saturating_sub(run.config_changes_vs_prev.len());
                if extra > 0 {
                    let _ = write!(joined, " (+{extra} more)");
                }
                joined
            };
            cells.push(escape_md_cell(&changes_str));
        }
        writeln!(out, "| {} |", cells.join(" | "))?;
    }
    Ok(())
}

fn format_app_metric_display(value: f64, unit: Option<&str>) -> String {
    let num = format_compact_metric(value);
    match unit.map(str::trim).filter(|u| !u.is_empty()) {
        Some("%") => format!("{num}%"),
        Some(u) if u.eq_ignore_ascii_case("ratio") => num,
        Some(u) => format!("{num} {}", sanitize_inline(u)),
        None => num,
    }
}

/// Renders [`JobTrendsReport`] as RFC-4180 CSV (`hpc-compose jobs trends --format csv`).
#[must_use]
pub(crate) fn job_trends_csv(report: &JobTrendsReport) -> String {
    let mut out = String::new();
    let mut header = vec![
        "job_id".to_string(),
        "submitted_at".to_string(),
        "state".to_string(),
        "git_sha".to_string(),
        "wall_s".to_string(),
        "telemetry_uptime_pct".to_string(),
        "gpu_util_mean_pct".to_string(),
        "peak_gpu_memory_mib".to_string(),
        "gpu_energy_wh".to_string(),
        "gpu_energy_evidence".to_string(),
    ];
    for metric in &report.selected_app_metrics {
        header.push(format!("app:{metric}"));
    }
    header.push("changes_vs_prev".to_string());
    out.push_str(&csv_row(&header));
    out.push('\n');

    for run in &report.runs {
        let mut fields = vec![
            run.job_id.clone(),
            run.submitted_at.to_string(),
            run.state.clone(),
            run.git_sha.clone().unwrap_or_default(),
            run.wall_seconds.map(|v| v.to_string()).unwrap_or_default(),
            run.telemetry_uptime_pct
                .map(|v| format!("{v:.1}"))
                .unwrap_or_default(),
            run.gpu_util_mean_pct
                .map(|v| format!("{v:.2}"))
                .unwrap_or_default(),
            run.peak_gpu_memory_mib
                .map(|v| v.to_string())
                .unwrap_or_default(),
            run.gpu_energy_wh
                .map(|v| format!("{v:.3}"))
                .unwrap_or_default(),
            run.gpu_energy_evidence
                .map(|ev| match ev {
                    AllocationEvidence::Complete => "complete",
                    AllocationEvidence::LowerBound => "lower_bound",
                    AllocationEvidence::PartialNodeScope => "partial_node_scope",
                })
                .unwrap_or("")
                .to_string(),
        ];
        for metric in &report.selected_app_metrics {
            fields.push(
                run.app_metrics
                    .get(metric)
                    .map(|m| format!("{:.6}", m.last))
                    .unwrap_or_default(),
            );
        }
        fields.push(run.config_changes_vs_prev.join("; "));
        out.push_str(&csv_row(&fields));
        out.push('\n');
    }
    out
}

fn format_wh_compact(wh: f64) -> String {
    if wh >= 1000.0 {
        format!("{:.2} kWh", wh / 1000.0)
    } else if wh >= 100.0 {
        format!("{wh:.0} Wh")
    } else if wh >= 10.0 {
        format!("{wh:.1} Wh")
    } else {
        format!("{wh:.2} Wh")
    }
}

fn format_compact_metric(value: f64) -> String {
    let abs = value.abs();
    if abs >= 100.0 {
        format!("{value:.1}")
    } else if abs >= 10.0 || abs == 0.0 {
        format!("{value:.2}")
    } else {
        format!("{value:.3}")
    }
}

fn sanitize_inline(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if matches!(ch, '\n' | '\r' | '\t') {
            out.push(' ');
        } else if !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

fn format_sparkline_value(spark: &JobTrendSparkline, style: &StyleContext) -> String {
    let Some(latest) = spark.latest else {
        return PLACEHOLDER.to_string();
    };
    let lower_prefix = if spark.latest_lower_bound {
        if style.unicode() { "≥ " } else { ">= " }
    } else {
        ""
    };
    format!("{lower_prefix}{}", format_metric_value(spark, latest))
}

/// One value of `spark`'s metric with its unit.
fn format_metric_value(spark: &JobTrendSparkline, value: f64) -> String {
    match spark.name.as_str() {
        "wall_seconds" => format_duration_human(value.max(0.0).round() as u64),
        "gpu_energy_wh" => format_wh_compact(value),
        "peak_gpu_memory_gib" => format!("{} GiB", format_mib_as_gib(value * 1024.0, 1)),
        _ => format_app_metric_display(value, spark.unit.as_deref()),
    }
}

fn format_sparkline_delta(spark: &JobTrendSparkline, style: &StyleContext) -> String {
    let Some(delta) = spark.delta_vs_prev_pct.filter(|d| d.is_finite()) else {
        return style.muted("(baseline)");
    };
    if delta.abs() < 0.05 {
        return style.muted("(0.0% vs prev)");
    }
    let sign = if delta > 0.0 { "+" } else { "" };
    let text = format!("({sign}{delta:.1}% vs prev)");
    match spark.direction.as_deref() {
        Some("higher_is_better") => {
            if delta > 0.0 {
                style.success(&text)
            } else {
                style.warning(&text)
            }
        }
        Some("lower_is_better") => {
            if delta < 0.0 {
                style.success(&text)
            } else {
                style.warning(&text)
            }
        }
        _ => style.muted(&text),
    }
}

fn csv_row(fields: &[String]) -> String {
    fields
        .iter()
        .map(|f| {
            if f.contains([',', '"', '\n', '\r']) {
                format!("\"{}\"", f.replace('"', "\"\""))
            } else {
                f.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparkline_formatting_respects_lower_bound_and_normalizes_negative_zero_delta() {
        let style_uni = StyleContext::for_virtual_terminal(false, true, 120);
        let style_asc = StyleContext::for_virtual_terminal(false, false, 120);
        let spark = JobTrendSparkline {
            name: "gpu_energy_wh".to_string(),
            label: "GPU Energy\x1b[31m".to_string(),
            app_reported: false,
            unit: Some("Wh".to_string()),
            direction: Some("lower_is_better".to_string()),
            values: vec![Some(100.0), Some(99.97)],
            min: Some(99.97),
            max: Some(100.0),
            latest: Some(99.97),
            latest_lower_bound: true,
            delta_vs_prev_pct: Some(-0.03),
            sparkline_unicode: "█▁".to_string(),
            sparkline_ascii: "%.".to_string(),
        };

        assert_eq!(format_sparkline_value(&spark, &style_uni), "≥ 100.0 Wh");
        assert_eq!(format_sparkline_value(&spark, &style_asc), ">= 100.0 Wh");
        assert_eq!(format_sparkline_delta(&spark, &style_uni), "(0.0% vs prev)");
        assert!(!sanitize_inline(&spark.label).contains('\x1b'));
    }

    /// A sparkline of `values` whose stored glyphs span the full height, as
    /// `job::trends` scales them.
    fn spark(name: &str, unit: Option<&str>, values: &[Option<f64>]) -> JobTrendSparkline {
        let observed = || values.iter().copied().flatten();
        let max = observed().reduce(f64::max);
        let pick = |high: char, low: char, missing: char| {
            values
                .iter()
                .map(|value| match value {
                    None => missing,
                    value if *value == max => high,
                    Some(_) => low,
                })
                .collect::<String>()
        };
        JobTrendSparkline {
            name: name.to_string(),
            label: name.to_string(),
            app_reported: false,
            unit: unit.map(str::to_string),
            direction: None,
            values: values.to_vec(),
            min: observed().reduce(f64::min),
            max,
            latest: observed().last(),
            latest_lower_bound: false,
            delta_vs_prev_pct: None,
            sparkline_unicode: pick('█', '▁', '·'),
            sparkline_ascii: pick('%', '.', '?'),
        }
    }

    #[test]
    fn sparklines_state_the_range_their_height_stands_for() {
        let unicode = StyleContext::for_virtual_terminal(false, true, 120);
        let ascii = StyleContext::for_virtual_terminal(false, false, 120);
        let range = |spark: &JobTrendSparkline| {
            (
                format_sparkline_range(spark, &unicode),
                format_sparkline_range(spark, &ascii),
            )
        };
        let vram = spark("peak_gpu_memory_gib", None, &[Some(20.0), Some(20.5)]);
        assert_eq!(
            range(&vram),
            ("[20.0–20.5 GiB]".into(), "[20.0-20.5 GiB]".into())
        );
        let accuracy = spark("lm_eval_acc", Some("ratio"), &[Some(0.56), Some(0.688)]);
        assert_eq!(range(&accuracy).0, "[0.560–0.688]");
        let wall = spark("wall_seconds", None, &[Some(125.0), Some(45.0)]);
        assert_eq!(range(&wall).0, "[45s–2m 05s]");
        // Units that differ are both stated; negative ends never join a dash.
        let energy = spark("gpu_energy_wh", None, &[Some(900.0), Some(1200.0)]);
        assert_eq!(range(&energy).0, "[900 Wh–1.20 kWh]");
        let loss = spark("loss", None, &[Some(-2.0), Some(-1.0)]);
        assert_eq!(range(&loss).0, "[-2.000 to -1.000]");
        // One value has no range.
        assert_eq!(range(&spark("loss", None, &[Some(1.0), None])).0, "");

        let mut out = Vec::new();
        write_sparkline_rows(&mut out, &unicode, &[accuracy], &[]).expect("rows");
        let row = String::from_utf8(out).expect("utf8");
        assert!(row.contains("▁█ [0.560–0.688]"), "{row}");
    }

    #[test]
    fn changes_below_five_percent_draw_a_flat_dimmed_line() {
        let unicode = StyleContext::for_test(false, true);
        let ascii = StyleContext::for_test(false, false);
        let colored = StyleContext::for_test(true, true);
        let jitter = spark(
            "peak_gpu_memory_gib",
            None,
            &[Some(20.5), Some(20.0), None, Some(20.5)],
        );
        assert_eq!(render_sparkline_bar(&jitter, &[], &unicode), "▄▄·▄");
        assert_eq!(render_sparkline_bar(&jitter, &[], &ascii), "--?-");
        assert_eq!(
            render_sparkline_bar(&jitter, &[], &colored),
            colored.muted("▄▄·▄")
        );
        // Lower-bound runs stay marked on a flat line.
        assert!(
            render_sparkline_bar(&jitter, &[true, false, false, false], &colored)
                .starts_with(&colored.warning("▄"))
        );
        // Exactly 5% is a change; a single value is not a flat series.
        let edge = spark("loss", None, &[Some(95.0), Some(100.0)]);
        assert_eq!(render_sparkline_bar(&edge, &[], &unicode), "▁█");
        assert!(!sparkline_is_flat(&spark("loss", None, &[Some(1.0)])));
        assert!(sparkline_is_flat(&spark(
            "loss",
            None,
            &[Some(0.0), Some(0.0)]
        )));
    }

    #[test]
    fn grouped_trends_hides_empty_columns_marks_lower_bounds_and_avoids_vram_double_rounding() {
        use hpc_compose::job::{JobTrendAppMetric, JobTrendGroup, SubmissionKind};

        let make_run = |id: &str, group: &str, mib: u64, wh: f64, lb: bool, acc: Option<f64>| {
            let mut app_metrics = BTreeMap::new();
            if let Some(v) = acc {
                app_metrics.insert(
                    "lm_eval_acc".to_string(),
                    JobTrendAppMetric {
                        last: v,
                        min: v,
                        max: v,
                        count: 1,
                        unit: Some("ratio".to_string()),
                        direction: Some("higher_is_better".to_string()),
                    },
                );
            }
            JobTrendEntry {
                job_id: id.to_string(),
                submitted_at: 100,
                kind: SubmissionKind::Main,
                spec_group: Some(group.to_string()),
                compared_against_job_id: None,
                script_changed_vs_prev: false,
                state: "COMPLETED".to_string(),
                failed: false,
                git_sha: None,
                git_dirty: None,
                config_changes_vs_prev: Vec::new(),
                config_change_count: 0,
                wall_seconds: Some(127),
                telemetry_uptime_pct: Some(if lb { 71.2 } else { 97.0 }),
                gpu_util_mean_pct: Some(53.2),
                gpu_util_p95_pct: Some(99.0),
                peak_gpu_memory_mib: Some(mib),
                gpu_energy_wh: Some(wh),
                gpu_energy_evidence: Some(if lb {
                    AllocationEvidence::LowerBound
                } else {
                    AllocationEvidence::Complete
                }),
                idle_gpu_seconds: Some(45.0),
                cpu_util_mean_pct: Some(2.1),
                app_metrics,
            }
        };

        let report = JobTrendsReport {
            total_runs_found: 2,
            selected_app_metrics: vec!["lm_eval_acc".to_string()],
            runs: vec![
                make_run("194", "bench-blackout", 600, 3.0, true, None),
                make_run("205", "bench-phase-eval", 21_042, 6.14, false, Some(0.56)),
            ],
            sparklines: Vec::new(),
            groups: vec![
                JobTrendGroup {
                    name: "bench-blackout".to_string(),
                    job_ids: vec!["194".to_string()],
                    selected_app_metrics: Vec::new(),
                    sparklines: vec![JobTrendSparkline {
                        name: "gpu_energy_wh".to_string(),
                        label: "gpu_energy".to_string(),
                        app_reported: false,
                        unit: Some("Wh".to_string()),
                        direction: Some("lower_is_better".to_string()),
                        values: vec![Some(3.0)],
                        min: Some(3.0),
                        max: Some(3.0),
                        latest: Some(3.0),
                        latest_lower_bound: true,
                        delta_vs_prev_pct: None,
                        sparkline_unicode: "▄".to_string(),
                        sparkline_ascii: "=".to_string(),
                    }],
                    gpu_energy_lower_bounds: vec![true],
                },
                JobTrendGroup {
                    name: "bench-phase-eval".to_string(),
                    job_ids: vec!["205".to_string()],
                    selected_app_metrics: vec!["lm_eval_acc".to_string()],
                    sparklines: vec![JobTrendSparkline {
                        name: "peak_gpu_memory_gib".to_string(),
                        label: "peak_vram".to_string(),
                        app_reported: false,
                        unit: Some("GiB".to_string()),
                        direction: None,
                        values: vec![Some(21_042.0 / 1024.0)],
                        min: Some(21_042.0 / 1024.0),
                        max: Some(21_042.0 / 1024.0),
                        latest: Some(21_042.0 / 1024.0),
                        latest_lower_bound: false,
                        delta_vs_prev_pct: None,
                        sparkline_unicode: "▄".to_string(),
                        sparkline_ascii: "=".to_string(),
                    }],
                    gpu_energy_lower_bounds: vec![false],
                },
            ],
            non_empty_columns: vec![
                "job".to_string(),
                "state".to_string(),
                "wall".to_string(),
                "gpu_util".to_string(),
                "vram".to_string(),
                "energy".to_string(),
            ],
            gpu_energy_lower_bounds: vec![true, false],
            totals: None,
        };

        let mut out = Vec::new();
        let style = StyleContext::for_virtual_terminal(false, true, 120);
        write_job_trends_report(&mut out, &report, &style).expect("render grouped trends");
        let text = String::from_utf8(out).expect("utf8");
        assert!(text.contains("bench-blackout (1 run):"), "{text}");
        assert!(text.contains("bench-phase-eval (1 run):"), "{text}");
        assert!(text.contains("[1/1 ≥ lower bound]"), "{text}");
        assert!(
            !text.contains("GIT"),
            "empty GIT column must be hidden:\n{text}"
        );
        // 21042 MiB = 20.5488 GiB -> single-step 20.5 GiB in both sparkline header and table row.
        assert_eq!(text.matches("20.5 GiB").count(), 2, "{text}");
        assert!(!text.contains("20.55"), "{text}");
        assert!(
            text.contains("0.560") && !text.contains("0.560 ratio"),
            "{text}"
        );
    }

    #[test]
    fn totals_text_and_markdown_render_coverage_lower_bound_and_escape_pipes() {
        let report: JobTrendsReport = serde_json::from_value(serde_json::json!({
            "total_runs_found": 77,
            "selected_app_metrics": ["tok|s"],
            "runs": [
                {
                    "job_id": "101",
                    "submitted_at": 1700001000,
                    "kind": "main",
                    "spec_group": "train-llm",
                    "state": "COMPLETED",
                    "failed": false,
                    "git_sha": "abcdef123456",
                    "git_dirty": true,
                    "config_changes_vs_prev": [],
                    "config_change_count": 0,
                    "wall_seconds": 3600,
                    "gpu_util_mean_pct": 85.0,
                    "peak_gpu_memory_mib": 20480,
                    "gpu_energy_wh": 450.0,
                    "gpu_energy_evidence": "complete",
                    "app_metrics": {
                        "tok|s": {
                            "last": 1200.0,
                            "min": 1200.0,
                            "max": 1200.0,
                            "count": 1,
                            "unit": "tok/s"
                        }
                    }
                },
                {
                    "job_id": "102",
                    "submitted_at": 1700002000,
                    "kind": "main",
                    "spec_group": "train-llm",
                    "state": "FAILED",
                    "failed": true,
                    "git_sha": "fedcba987654",
                    "git_dirty": false,
                    "config_changes_vs_prev": ["CMD=a|b\\<x>\nline2"],
                    "config_change_count": 1,
                    "wall_seconds": 1800,
                    "gpu_util_mean_pct": 40.0,
                    "peak_gpu_memory_mib": 10240,
                    "gpu_energy_wh": 200.0,
                    "gpu_energy_evidence": "lower_bound",
                    "app_metrics": {}
                }
            ],
            "sparklines": [],
            "groups": [
                {
                    "name": "train-llm",
                    "job_ids": ["101", "102"],
                    "selected_app_metrics": ["tok|s"],
                    "sparklines": [],
                    "gpu_energy_lower_bounds": [false, true]
                }
            ],
            "non_empty_columns": ["job", "state", "git", "wall", "gpu_util", "vram", "energy", "changes_vs_prev"],
            "gpu_energy_lower_bounds": [false, true],
            "totals": {
                "since": "30d",
                "runs": 77,
                "completed_runs": 70,
                "failed_runs": 5,
                "allocated_gpu_hours": 120.5,
                "used_gpu_hours": 92.25,
                "gpu_usage_measured_runs": 71,
                "gpu_energy_wh": 14250.0,
                "gpu_energy_is_lower_bound": true,
                "energy_measured_runs": 71,
                "wall_seconds_total": 45000,
                "scope_note": "Includes hpc-compose tracked runs only."
            }
        }))
        .expect("deserialize trends report with totals");

        // Text output with Unicode.
        let mut text_buf = Vec::new();
        let style_uni = StyleContext::for_virtual_terminal(false, true, 120);
        write_job_trends_report(&mut text_buf, &report, &style_uni).expect("text totals");
        let text = String::from_utf8(text_buf).expect("utf8");
        assert!(text.contains("Period totals (since 30d):"), "{text}");
        assert!(text.contains("77 runs (70 completed, 5 failed)"), "{text}");
        assert!(
            text.contains("120 GPU-h allocated, 92.2 GPU-h used")
                || text.contains("121 GPU-h allocated, 92.2 GPU-h used"),
            "{text}"
        );
        assert!(
            text.contains("≥ 14.25 kWh (energy measured for 71 of 77 runs)"),
            "{text}"
        );
        assert!(
            text.contains("Scope: Includes hpc-compose tracked runs only."),
            "{text}"
        );

        // Text output with ASCII fallback.
        let mut ascii_buf = Vec::new();
        let style_asc = StyleContext::for_virtual_terminal(false, false, 120);
        write_job_trends_report(&mut ascii_buf, &report, &style_asc).expect("ascii totals");
        let ascii = String::from_utf8(ascii_buf).expect("utf8");
        assert!(
            ascii.contains(">= 14.25 kWh (energy measured for 71 of 77 runs)"),
            "{ascii}"
        );

        // Markdown output.
        let mut md_buf = Vec::new();
        write_job_trends_markdown(&mut md_buf, &report).expect("markdown");
        let md = String::from_utf8(md_buf).expect("utf8");
        assert!(md.contains("# Experiment trends"), "{md}");
        assert!(md.contains("### Period totals (since 30d)"), "{md}");
        assert!(
            md.contains("| Runs | 77 runs (70 completed, 5 failed) |"),
            "{md}"
        );
        assert!(
            md.contains("| GPU energy | ≥ 14.25 kWh (energy measured for 71 of 77 runs) |"),
            "{md}"
        );
        assert!(
            md.contains("_Scope: Includes hpc-compose tracked runs only._"),
            "{md}"
        );
        assert!(md.contains("### train-llm"), "{md}");
        assert!(md.contains("tok\\|s"), "pipe in metric name escaped:\n{md}");
        assert!(
            md.contains("CMD=a\\|b\\\\&lt;x&gt; line2"),
            "special markdown chars and newline in changes escaped:\n{md}"
        );
        assert!(
            md.contains("| ≥ 200 Wh |"),
            "lower-bound energy preserved:\n{md}"
        );
    }

    #[test]
    fn trends_markdown_renders_multi_group_headings_and_empty_totals() {
        let multi: JobTrendsReport = serde_json::from_value(serde_json::json!({
            "total_runs_found": 2,
            "selected_app_metrics": [],
            "runs": [
                {
                    "job_id": "11",
                    "submitted_at": 1700001000,
                    "kind": "main",
                    "spec_group": "exp-a",
                    "state": "COMPLETED",
                    "failed": false,
                    "wall_seconds": 60
                },
                {
                    "job_id": "12",
                    "submitted_at": 1700002000,
                    "kind": "main",
                    "spec_group": "exp-b",
                    "state": "COMPLETED",
                    "failed": false,
                    "wall_seconds": 90
                }
            ],
            "groups": [
                {"name": "exp-a", "job_ids": ["11"]},
                {"name": "exp-b", "job_ids": ["12"]}
            ]
        }))
        .expect("multi group");
        let mut buf = Vec::new();
        write_job_trends_markdown(&mut buf, &multi).expect("multi md");
        let md = String::from_utf8(buf).expect("utf8");
        assert!(md.contains("### exp-a (1 run)"), "{md}");
        assert!(md.contains("### exp-b (1 run)"), "{md}");

        let empty: JobTrendsReport = serde_json::from_value(serde_json::json!({
            "total_runs_found": 0,
            "runs": [],
            "totals": {
                "since": "7d",
                "runs": 0,
                "completed_runs": 0,
                "failed_runs": 0,
                "wall_seconds_total": 0,
                "scope_note": "Includes hpc-compose tracked runs only."
            }
        }))
        .expect("empty with totals");
        let mut empty_buf = Vec::new();
        write_job_trends_markdown(&mut empty_buf, &empty).expect("empty md");
        let empty_md = String::from_utf8(empty_buf).expect("utf8");
        assert!(
            empty_md.contains("_No tracked runs found for trend analysis._"),
            "{empty_md}"
        );
        assert!(
            empty_md.contains("### Period totals (since 7d)"),
            "{empty_md}"
        );
        assert!(
            empty_md.contains("| Runs | 0 runs (0 completed, 0 failed) |"),
            "{empty_md}"
        );
    }
}
