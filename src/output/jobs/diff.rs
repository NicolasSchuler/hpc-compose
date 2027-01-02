//! Pairwise job diff and `--against-spec` diff text and Markdown renderers
//! for `hpc-compose diff`.

use std::io::{self, Write};

use crate::domain::format_energy_wh;
use crate::insight::run_telemetry::format_mib_as_gib;
use crate::job::{JobDiffChange, JobDiffMetricChange, JobDiffReport, SpecDiffReport};
use crate::term::StyleContext;
use crate::time_util::{format_duration_human, format_gpu_time};

use super::super::layout::{
    PLACEHOLDER, escape_md_cell, format_age_seconds, format_compact_number, sanitize_inline,
    write_empty_state, write_section,
};
use super::super::table::{Cell, Column, Table};
use super::{
    DIFF_CONFIG_TEXT_CAP, DIFF_MISSING, write_report_notes, write_report_notes_markdown,
    write_truncation_note,
};

struct DiffChangesView<'a> {
    noun: &'a str,
    changes: &'a [JobDiffChange],
    cap: usize,
    detail_flag: &'a str,
}

pub(crate) fn print_job_diff_report(report: &JobDiffReport) -> io::Result<()> {
    write_job_diff_report(&mut io::stdout(), &StyleContext::stdout(), report)
}

pub(crate) fn print_spec_diff_report(report: &SpecDiffReport) -> io::Result<()> {
    write_spec_diff_report(&mut io::stdout(), &StyleContext::stdout(), report)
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

pub(in crate::output) fn write_job_diff_report(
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

/// Prints a pairwise [`JobDiffReport`] as GitHub-Flavored Markdown.
pub(crate) fn print_job_diff_markdown(report: &JobDiffReport) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_job_diff_markdown(&mut stdout, report)
}

/// Writes a pairwise [`JobDiffReport`] as GitHub-Flavored Markdown.
pub(super) fn write_job_diff_markdown(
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
pub(super) fn write_spec_diff_markdown(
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
