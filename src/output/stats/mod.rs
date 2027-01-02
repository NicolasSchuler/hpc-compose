//! Text, CSV, and JSONL renderers for `hpc-compose stats` snapshots.

mod csv;
mod jsonl;
mod telemetry;
mod text;

#[cfg(test)]
mod tests;

use std::io;
use std::path::Path;

use crate::insight::run_telemetry::{
    CpuUtilizationBreakdown, SamplingAdequacy, metrics_explicitly_off,
};
use crate::job::{RunTelemetrySummary, StatsSnapshot};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;

use super::layout::PLACEHOLDER;
use super::table::Cell;

#[cfg(test)]
pub(crate) use csv::write_stats_snapshot_csv;
pub(crate) use csv::write_stats_snapshot_csv_with_window;
pub(crate) use jsonl::{StatsJsonlRecord, write_stats_snapshot_jsonl};
#[cfg(test)]
pub(super) use text::write_stats_snapshot;
pub(super) use text::write_stats_snapshot_with_context;

/// Extra insight context attached to human-readable `stats` text output.
#[derive(Debug, Clone, Default)]
pub(crate) struct StatsTextContext<'a> {
    /// Node-wide vs job-level CPU breakdown derived from `LoadedRunTelemetry`.
    pub(crate) cpu_breakdown: Option<&'a CpuUtilizationBreakdown>,
    /// Sampling adequacy assessment for coarse/insufficient cadence warnings.
    pub(crate) sampling_adequacy: Option<&'a SamplingAdequacy>,
    /// True when the job requested no GPUs and host facts list none.
    pub(crate) cpu_only_job: bool,
    /// True when `--window A..B` was requested.
    pub(crate) windowed: bool,
    /// Optional inclusive `[start_unix, end_unix]` analysis window.
    pub(crate) window: Option<(u64, u64)>,
    /// Optional archive root boundary confining fallback file reads.
    pub(crate) archive_boundary: Option<&'a Path>,
    /// `-v`: a finished job also shows its host, watchdog, collectors, last
    /// samples and Slurm steps. A running job always does.
    pub(crate) details: bool,
}

pub(crate) fn print_stats_snapshot(snapshot: &StatsSnapshot) -> io::Result<()> {
    print_stats_snapshot_with_context(snapshot, &StatsTextContext::default())
}

pub(crate) fn print_stats_snapshot_with_context(
    snapshot: &StatsSnapshot,
    ctx: &StatsTextContext<'_>,
) -> io::Result<()> {
    write_stats_snapshot_with_context(&mut io::stdout(), &StyleContext::stdout(), snapshot, ctx)
}

/// Placeholder-aware cell for a raw Slurm statistics value.
fn stats_cell(value: &str) -> Cell {
    if value.is_empty() {
        Cell::placeholder()
    } else {
        Cell::plain(value)
    }
}

fn optional_stats_cell(value: Option<&str>) -> Cell {
    stats_cell(value.unwrap_or_default())
}

fn summary_has_no_metrics_recorded(
    snapshot: &StatsSnapshot,
    summary: &RunTelemetrySummary,
) -> bool {
    summary.observed_seconds <= 0.0
        && summary.parsed_jsonl_lines == 0
        && summary.gpu_util_pct.is_none()
        && summary.cpu_util_pct.is_none()
        && summary.gpu_energy_wh.is_none()
        && summary.idle_gpu_seconds.is_none()
        && (metrics_explicitly_off(snapshot) || snapshot.sampler.is_none())
}

/// A duration recorded in fractional seconds, printed through the shared
/// duration formatter after rounding to whole seconds.
fn format_seconds_human(seconds: f64) -> String {
    if !seconds.is_finite() {
        return PLACEHOLDER.to_string();
    }
    format_duration_human(seconds.max(0.0).round() as u64)
}

/// Rounds numeric telemetry strings (such as temperature `55.64` or power
/// `113.01`) to one decimal place for human-readable tables, leaving
/// non-numeric labels intact.
fn format_one_decimal_metric(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Ok(value) = trimmed.parse::<f64>()
        && value.is_finite()
    {
        format!("{value:.1}")
    } else {
        trimmed.to_string()
    }
}

pub(super) fn format_tres_map(values: &std::collections::BTreeMap<String, String>) -> String {
    values
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join(";")
}

pub(super) fn format_optional_f64(value: Option<f64>) -> Option<String> {
    value.map(|value| format!("{value:.6}"))
}
