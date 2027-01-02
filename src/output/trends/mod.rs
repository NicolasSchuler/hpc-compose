//! Terminal, Markdown, and CSV renderers for `hpc-compose jobs trends`.

mod csv;
mod markdown;
mod text;

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fmt::Write as _;

use crate::domain::format_energy_wh;
use crate::insight::run_telemetry::format_mib_as_gib;
use crate::job::{AllocationEvidence, JobTrendEntry, JobTrendSparkline, JobTrendsReport};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;

use super::layout::{PLACEHOLDER, format_compact_number, format_resource_hours, sanitize_inline};

pub(crate) use csv::job_trends_csv;
pub(crate) use markdown::print_job_trends_markdown;
#[cfg(test)]
pub(crate) use markdown::write_job_trends_markdown;
pub(crate) use text::print_job_trends_report;
#[cfg(test)]
pub(crate) use text::write_job_trends_report;

/// Changes below this share of the largest value draw as a flat line.
const FLAT_RELATIVE_RANGE: f64 = 0.05;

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

struct TrendRunsTableSpec<'a> {
    show_git: bool,
    show_wall: bool,
    show_gpu: bool,
    show_vram: bool,
    show_energy: bool,
    show_changes: bool,
    selected_app_metrics: &'a [String],
}

impl<'a> TrendRunsTableSpec<'a> {
    fn new(visible_columns: &BTreeSet<String>, selected_app_metrics: &'a [String]) -> Self {
        Self {
            show_git: visible_columns.contains("git"),
            show_wall: visible_columns.contains("wall"),
            show_gpu: visible_columns.contains("gpu_util"),
            show_vram: visible_columns.contains("vram"),
            show_energy: visible_columns.contains("energy"),
            show_changes: visible_columns.contains("changes_vs_prev"),
            selected_app_metrics,
        }
    }

    fn project_extra_cells(&self, run: &JobTrendEntry, unicode: bool) -> Vec<String> {
        let mut cells = Vec::new();
        if self.show_git {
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
            cells.push(git_str);
        }
        if self.show_wall {
            cells.push(
                run.wall_seconds
                    .map(format_duration_human)
                    .unwrap_or_else(|| PLACEHOLDER.to_string()),
            );
        }
        if self.show_gpu {
            cells.push(
                run.gpu_util_mean_pct
                    .map(|v| format!("{v:.1}%"))
                    .unwrap_or_else(|| PLACEHOLDER.to_string()),
            );
        }
        if self.show_vram {
            cells.push(
                run.peak_gpu_memory_mib
                    .map(|mib| format!("{} GiB", format_mib_as_gib(mib as f64, 1)))
                    .unwrap_or_else(|| PLACEHOLDER.to_string()),
            );
        }
        if self.show_energy {
            let energy_str = match (run.gpu_energy_wh, run.gpu_energy_evidence) {
                (Some(_), Some(AllocationEvidence::PartialNodeScope)) => PLACEHOLDER.to_string(),
                (Some(wh), Some(AllocationEvidence::LowerBound)) => {
                    let prefix = if unicode { "≥ " } else { ">= " };
                    format!("{prefix}{}", format_energy_wh(wh))
                }
                (Some(wh), _) => format_energy_wh(wh),
                (None, _) => PLACEHOLDER.to_string(),
            };
            cells.push(energy_str);
        }
        for metric_name in self.selected_app_metrics {
            cells.push(
                run.app_metrics
                    .get(metric_name)
                    .map(|m| format_app_metric_display(m.last, m.unit.as_deref()))
                    .unwrap_or_else(|| PLACEHOLDER.to_string()),
            );
        }
        if self.show_changes {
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
            cells.push(changes_str);
        }
        cells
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
                format_resource_hours(alloc, "GPU-h"),
                format_resource_hours(used, "GPU-h")
            )
        }
        (Some(alloc), None) => format!(
            "{} allocated (active GPU usage unmeasured)",
            format_resource_hours(alloc, "GPU-h")
        ),
        (None, Some(used)) => format!("{} used", format_resource_hours(used, "GPU-h")),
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
                format_energy_wh(wh),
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

fn format_app_metric_display(value: f64, unit: Option<&str>) -> String {
    let num = format_compact_number(value);
    match unit.map(str::trim).filter(|u| !u.is_empty()) {
        Some("%") => format!("{num}%"),
        Some(u) if u.eq_ignore_ascii_case("ratio") => num,
        Some(u) => format!("{num} {}", sanitize_inline(u)),
        None => num,
    }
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
        "gpu_energy_wh" => format_energy_wh(value),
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
