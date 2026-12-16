//! Terminal and CSV rendering for `hpc-compose jobs trends`.

use std::fmt::Write as _;
use std::io::{self, Write};

use hpc_compose::job::{AllocationEvidence, JobTrendSparkline, JobTrendsReport};
use hpc_compose::term::StyleContext;
use unicode_width::UnicodeWidthStr;

use super::layout::{PLACEHOLDER, write_empty_state, write_section};
use super::table::{Cell, Column, Shrink, Table};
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

    if !report.sparklines.is_empty() {
        write_section(out, style, "Trends")?;
        let sanitized_labels: Vec<String> = report
            .sparklines
            .iter()
            .map(|s| sanitize_inline(&s.label))
            .collect();
        let label_w = sanitized_labels
            .iter()
            .map(|s| UnicodeWidthStr::width(s.as_str()))
            .max()
            .unwrap_or(10)
            .clamp(10, 24);
        for (spark, clean_label) in report.sparklines.iter().zip(&sanitized_labels) {
            let glyph_bar = if style.unicode() {
                spark.sparkline_unicode.as_str()
            } else {
                spark.sparkline_ascii.as_str()
            };
            let latest_s = format_sparkline_value(spark, style);
            let delta_s = format_sparkline_delta(spark, style);
            let source_tag = if spark.app_reported {
                format!(" {}", style.muted("[app]"))
            } else {
                String::new()
            };
            let pad = label_w.saturating_sub(UnicodeWidthStr::width(clean_label.as_str()));
            writeln!(
                out,
                "  {}{:pad$}  {}  {:>14}  {}{}",
                clean_label,
                "",
                style.info(glyph_bar),
                latest_s,
                delta_s,
                source_tag,
                pad = pad
            )?;
        }
    }

    write_section(out, style, "Runs")?;

    let mut columns = vec![
        Column::new("JOB"),
        Column::new("STATE"),
        Column::new("GIT"),
        Column::new("WALL").right(),
        Column::new("GPU%").right(),
        Column::new("VRAM").right(),
        Column::new("ENERGY").right(),
    ];
    for name in &report.selected_app_metrics {
        columns.push(Column::new(name).right().shrink(Shrink::End));
    }
    columns.push(Column::new("CHANGES VS PREV").shrink(Shrink::End));

    let mut table = Table::new(columns);
    for run in &report.runs {
        let state_cell = if run.failed {
            Cell::danger(&run.state)
        } else if run.state == "COMPLETED" {
            Cell::success(&run.state)
        } else {
            Cell::scheduler_state(&run.state)
        };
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
        let wall_str = run
            .wall_seconds
            .map(format_duration_human)
            .unwrap_or_else(|| PLACEHOLDER.to_string());
        let gpu_str = run
            .gpu_util_mean_pct
            .map(|v| format!("{v:.1}%"))
            .unwrap_or_else(|| PLACEHOLDER.to_string());
        let vram_str = run
            .peak_gpu_memory_mib
            .map(|mib| format!("{:.1} GiB", mib as f64 / 1024.0))
            .unwrap_or_else(|| PLACEHOLDER.to_string());
        let energy_str = match (run.gpu_energy_wh, run.gpu_energy_evidence) {
            (Some(_), Some(AllocationEvidence::PartialNodeScope)) => PLACEHOLDER.to_string(),
            (Some(wh), Some(AllocationEvidence::LowerBound)) => {
                let prefix = if style.unicode() { "≥ " } else { ">= " };
                format!("{prefix}{}", format_wh_compact(wh))
            }
            (Some(wh), _) => format_wh_compact(wh),
            (None, _) => PLACEHOLDER.to_string(),
        };
        let mut row = vec![
            Cell::plain(&run.job_id),
            state_cell,
            Cell::plain(git_str),
            Cell::plain(wall_str),
            Cell::plain(gpu_str),
            Cell::plain(vram_str),
            Cell::plain(energy_str),
        ];
        for metric_name in &report.selected_app_metrics {
            let val_s = run
                .app_metrics
                .get(metric_name)
                .map(|m| {
                    let num = format_compact_metric(m.last);
                    match m.unit.as_deref().filter(|u| !u.trim().is_empty()) {
                        Some("%") => format!("{num}%"),
                        Some(unit) => format!("{num} {unit}"),
                        None => num,
                    }
                })
                .unwrap_or_else(|| PLACEHOLDER.to_string());
            row.push(Cell::plain(val_s));
        }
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
        table.push_row(row);
    }

    table.write(out, style)?;
    Ok(())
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
    if spark.name == "wall_seconds" {
        return format!(
            "{lower_prefix}{}",
            format_duration_human(latest.max(0.0).round() as u64)
        );
    }
    if spark.name == "gpu_energy_wh" {
        return format!("{lower_prefix}{}", format_wh_compact(latest));
    }
    let num = format_compact_metric(latest);
    match spark.unit.as_deref().filter(|u| !u.trim().is_empty()) {
        Some("%") => format!("{lower_prefix}{num}%"),
        Some(unit) => format!("{lower_prefix}{num} {}", sanitize_inline(unit)),
        None => format!("{lower_prefix}{num}"),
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
}
