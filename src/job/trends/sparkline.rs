//! Sparkline series construction and Unicode/ASCII glyph rendering for trend reports.

use crate::job::telemetry_summary::AllocationEvidence;

use super::types::{JobTrendEntry, JobTrendSparkline};

const UNICODE_SPARK_BLOCKS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
const ASCII_SPARK_BLOCKS: [char; 8] = ['.', '_', '-', '=', '+', '*', '#', '%'];

pub(super) fn build_sparklines(
    runs: &[JobTrendEntry],
    selected_app_metrics: &[String],
) -> Vec<JobTrendSparkline> {
    let mut out = Vec::new();

    let push_if_any = |out: &mut Vec<JobTrendSparkline>,
                       name: &str,
                       label: &str,
                       app_reported: bool,
                       unit: Option<String>,
                       direction: Option<String>,
                       values: Vec<Option<f64>>| {
        if values.iter().any(|v| v.is_some_and(f64::is_finite)) {
            out.push(make_sparkline(
                name,
                label,
                app_reported,
                unit,
                direction,
                values,
            ));
        }
    };

    push_if_any(
        &mut out,
        "wall_seconds",
        "wall_time",
        false,
        Some("s".to_string()),
        Some("lower_is_better".to_string()),
        runs.iter()
            .map(|r| r.wall_seconds.map(|v| v as f64))
            .collect(),
    );
    push_if_any(
        &mut out,
        "gpu_util_mean_pct",
        "gpu_util_mean",
        false,
        Some("%".to_string()),
        Some("higher_is_better".to_string()),
        runs.iter().map(|r| r.gpu_util_mean_pct).collect(),
    );
    push_if_any(
        &mut out,
        "peak_gpu_memory_gib",
        "peak_vram",
        false,
        Some("GiB".to_string()),
        None,
        runs.iter()
            .map(|r| r.peak_gpu_memory_mib.map(|m| m as f64 / 1024.0))
            .collect(),
    );
    let latest_energy_lower_bound = runs
        .iter()
        .rev()
        .find_map(|r| match r.gpu_energy_evidence {
            Some(AllocationEvidence::PartialNodeScope) => None,
            Some(AllocationEvidence::LowerBound) if r.gpu_energy_wh.is_some() => Some(true),
            _ if r.gpu_energy_wh.is_some() => Some(false),
            _ => None,
        })
        .unwrap_or(false);
    push_if_any(
        &mut out,
        "gpu_energy_wh",
        "gpu_energy",
        false,
        Some("Wh".to_string()),
        Some("lower_is_better".to_string()),
        runs.iter()
            .map(|r| match r.gpu_energy_evidence {
                Some(AllocationEvidence::PartialNodeScope) => None,
                _ => r.gpu_energy_wh,
            })
            .collect(),
    );
    if latest_energy_lower_bound
        && let Some(spark) = out.iter_mut().find(|s| s.name == "gpu_energy_wh")
    {
        spark.latest_lower_bound = true;
    }
    if !runs.iter().any(|r| r.gpu_util_mean_pct.is_some()) {
        push_if_any(
            &mut out,
            "cpu_util_mean_pct",
            "cpu_util_mean",
            false,
            Some("%".to_string()),
            None,
            runs.iter().map(|r| r.cpu_util_mean_pct).collect(),
        );
    }

    for metric_name in selected_app_metrics {
        let unit = runs
            .iter()
            .rev()
            .find_map(|r| r.app_metrics.get(metric_name).and_then(|m| m.unit.clone()));
        let direction = runs.iter().rev().find_map(|r| {
            r.app_metrics
                .get(metric_name)
                .and_then(|m| m.direction.clone())
        });
        let values = runs
            .iter()
            .map(|r| r.app_metrics.get(metric_name).map(|m| m.last))
            .collect();
        push_if_any(
            &mut out,
            metric_name,
            metric_name,
            true,
            unit,
            direction,
            values,
        );
    }

    out
}

fn make_sparkline(
    name: &str,
    label: &str,
    app_reported: bool,
    unit: Option<String>,
    direction: Option<String>,
    values: Vec<Option<f64>>,
) -> JobTrendSparkline {
    let finite: Vec<f64> = values
        .iter()
        .filter_map(|v| v.filter(|x| x.is_finite()))
        .collect();
    let min = finite.iter().copied().reduce(f64::min);
    let max = finite.iter().copied().reduce(f64::max);
    let latest = finite.last().copied();
    let delta_vs_prev_pct = if finite.len() >= 2 {
        let prev = finite[finite.len() - 2];
        let curr = finite[finite.len() - 1];
        if prev.abs() > 1e-12 {
            Some(((curr - prev) / prev.abs()) * 100.0).filter(|d| d.is_finite())
        } else {
            None
        }
    } else {
        None
    };

    let (sparkline_unicode, sparkline_ascii) = render_sparkline_glyphs(&values, min, max);

    JobTrendSparkline {
        name: name.to_string(),
        label: label.to_string(),
        app_reported,
        unit,
        direction,
        values,
        min,
        max,
        latest,
        latest_lower_bound: false,
        delta_vs_prev_pct,
        sparkline_unicode,
        sparkline_ascii,
    }
}

/// Renders paired `(unicode, ascii)` sparklines with explicit missing-value
/// placeholders (`·` / `?`) so unobserved runs never render as zero.
pub(crate) fn render_sparkline_glyphs(
    values: &[Option<f64>],
    min: Option<f64>,
    max: Option<f64>,
) -> (String, String) {
    let mut uni = String::with_capacity(values.len() * 3);
    let mut asc = String::with_capacity(values.len());
    let (Some(lo), Some(hi)) = (min, max) else {
        for _ in values {
            uni.push('·');
            asc.push('?');
        }
        return (uni, asc);
    };
    let span = hi - lo;
    for val in values {
        match val.filter(|v| v.is_finite()) {
            None => {
                uni.push('·');
                asc.push('?');
            }
            Some(v) => {
                let idx = if !span.is_finite() || span.abs() < 1e-12 {
                    3
                } else {
                    (((v - lo) / span).clamp(0.0, 1.0) * 7.0).round() as usize
                };
                uni.push(UNICODE_SPARK_BLOCKS[idx.min(7)]);
                asc.push(ASCII_SPARK_BLOCKS[idx.min(7)]);
            }
        }
    }
    (uni, asc)
}
