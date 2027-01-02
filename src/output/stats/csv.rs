//! RFC-4180 CSV renderers for `hpc-compose stats` steps, telemetry summaries,
//! phase breakdowns, and accounting snapshots.

use std::io::{self, Write};

use crate::insight::run_telemetry::format_mib_as_gib;
use crate::job::{
    AllocationEvidence, PhaseTelemetryReport, RunTelemetrySummary, StatsSnapshot,
    allocation_totals_evidence, collector_coverage_summaries, format_coverage_ratio,
    format_uptime_pct_floor, scheduler_source_label,
};

use super::super::layout::csv_field_quoted as csv_field;
use super::{format_optional_f64, format_tres_map, summary_has_no_metrics_recorded};

#[cfg(test)]
pub(crate) fn write_stats_snapshot_csv(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
) -> io::Result<()> {
    write_stats_snapshot_csv_with_window(writer, snapshot, false)
}

pub(crate) fn write_stats_snapshot_csv_with_window(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
    windowed: bool,
) -> io::Result<()> {
    if snapshot.accounting.is_some() {
        return write_accounting_snapshot_csv(writer, snapshot);
    }
    if let Some(phases) = &snapshot.phases {
        return write_phase_telemetry_csv(writer, &snapshot.job_id, phases);
    }
    if let Some(summary) = &snapshot.summary {
        return write_telemetry_summary_csv(writer, snapshot, summary, windowed);
    }
    writeln!(
        writer,
        "job_id,scheduler_state,scheduler_source,stats_source,step_id,ntasks,ave_cpu,ave_rss,max_rss,alloc_tres,tres_usage_in_ave,gpu_count,gpu_util,gpu_mem,alloc_tres_map,usage_tres_in_ave_map"
    )?;
    for step in &snapshot.steps {
        writeln!(
            writer,
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            csv_field(&snapshot.job_id),
            csv_field(&snapshot.scheduler.state),
            csv_field(scheduler_source_label(snapshot.scheduler.source)),
            csv_field(&snapshot.source),
            csv_field(&step.step_id),
            csv_field(&step.ntasks),
            csv_field(&step.ave_cpu),
            csv_field(&step.ave_rss),
            csv_field(&step.max_rss),
            csv_field(&step.alloc_tres),
            csv_field(&step.tres_usage_in_ave),
            csv_field(step.gpu_count.as_deref().unwrap_or("")),
            csv_field(step.gpu_util.as_deref().unwrap_or("")),
            csv_field(step.gpu_mem.as_deref().unwrap_or("")),
            csv_field(&format_tres_map(&step.alloc_tres_map)),
            csv_field(&format_tres_map(&step.usage_tres_in_ave_map)),
        )?;
    }
    Ok(())
}

pub(super) fn write_telemetry_summary_csv(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
    summary: &RunTelemetrySummary,
    windowed: bool,
) -> io::Result<()> {
    writeln!(writer, "metric,value,unit,notes")?;
    let mut row = |metric: &str, value: &str, unit: &str, notes: &str| -> io::Result<()> {
        writeln!(
            writer,
            "{},{},{},{}",
            csv_field(metric),
            csv_field(value),
            csv_field(unit),
            csv_field(notes),
        )
    };
    let sampler_coverage = snapshot
        .sampler
        .as_ref()
        .map(|sampler| collector_coverage_summaries(&sampler.collectors, 1))
        .unwrap_or_default();
    let gpu_covers_allocation = sampler_coverage
        .iter()
        .filter(|collector| collector.collector == "gpu")
        .all(|collector| collector.coverage.supports_allocation_conclusions(1));
    let (energy_evidence, idle_evidence) =
        allocation_totals_evidence(Some(summary), gpu_covers_allocation);
    let evidence_note = |ev: AllocationEvidence| match ev {
        AllocationEvidence::Complete if summary.uncovered_seconds <= 0.0 => "complete (no gaps)",
        AllocationEvidence::Complete => "complete",
        AllocationEvidence::LowerBound => "lower bound",
        AllocationEvidence::PartialNodeScope => "partial node coverage",
    };

    if !windowed {
        if let Some(qw) = summary.queue_wait_seconds {
            row("queue_wait_seconds", &qw.to_string(), "s", "")?;
        }
        if let Some(ttr) = summary.time_to_ready_seconds {
            row("time_to_ready_seconds", &ttr.to_string(), "s", "")?;
        }
    }
    if let Some(wall) = summary.wall_seconds {
        let name = if windowed {
            "window_length_seconds"
        } else {
            "wall_seconds"
        };
        row(
            name,
            &wall.to_string(),
            "s",
            if windowed { "window" } else { "" },
        )?;
    }
    if summary_has_no_metrics_recorded(snapshot, summary) {
        row("telemetry_status", "", "", "metrics were off for this run")?;
        return Ok(());
    }
    row(
        "observed_seconds",
        &format!("{:.2}", summary.observed_seconds),
        "s",
        "",
    )?;
    row(
        "uncovered_seconds",
        &format!("{:.2}", summary.uncovered_seconds),
        "s",
        "",
    )?;
    if let Some(ratio) = summary.coverage_ratio {
        let pct = format_uptime_pct_floor(ratio * 100.0, summary.uncovered_seconds);
        row(
            "telemetry_uptime_pct",
            &format!("{pct:.1}"),
            "%",
            evidence_note(energy_evidence),
        )?;
    }
    if let Some(gpu) = &summary.gpu_util_pct {
        if let Some(mean) = gpu.mean {
            row("gpu_util_mean_pct", &format!("{mean:.2}"), "%", "")?;
        }
        if let Some(p95) = gpu.p95 {
            row(
                "gpu_util_p95_pct",
                &format!("{p95:.2}"),
                "%",
                "time-weighted",
            )?;
        }
        if let Some(max) = gpu.max {
            row("gpu_util_max_pct", &format!("{max:.2}"), "%", "")?;
        }
    }
    if let Some(cpu) = &summary.cpu_util_pct {
        if let Some(mean) = cpu.mean {
            row("cpu_util_mean_pct", &format!("{mean:.2}"), "%", "node CPU")?;
        }
        if let Some(p95) = cpu.p95 {
            row("cpu_util_p95_pct", &format!("{p95:.2}"), "%", "node CPU")?;
        }
        if let Some(max) = cpu.max {
            row("cpu_util_max_pct", &format!("{max:.2}"), "%", "node CPU")?;
        }
    }
    if let Some(peak_mib) = summary.peak_gpu_memory_mib {
        row(
            "peak_gpu_memory_mib",
            &peak_mib.to_string(),
            "MiB",
            &format!("{} GiB", format_mib_as_gib(peak_mib as f64, 1)),
        )?;
    }
    if let Some(idle_s) = summary.idle_gpu_seconds {
        row(
            "idle_gpu_seconds",
            &format!("{idle_s:.2}"),
            "GPU-s",
            evidence_note(idle_evidence),
        )?;
    }
    if let Some(wh) = summary.gpu_energy_wh {
        row(
            "gpu_energy_wh",
            &format!("{wh:.4}"),
            "Wh",
            evidence_note(energy_evidence),
        )?;
    }
    if let Some(j) = summary.gpu_energy_joules {
        row(
            "gpu_energy_joules",
            &format!("{j:.2}"),
            "J",
            evidence_note(energy_evidence),
        )?;
    }
    if let Some(w) = summary.gpu_power_mean_w {
        let den_note = summary.power_denominator_note().unwrap_or_default();
        row("gpu_power_mean_w", &format!("{w:.2}"), "W", &den_note)?;
    }
    Ok(())
}

pub(super) fn write_phase_telemetry_csv(
    writer: &mut impl Write,
    job_id: &str,
    report: &PhaseTelemetryReport,
) -> io::Result<()> {
    writeln!(
        writer,
        "job_id,phase,track,kind,iterations,duration_seconds,observed_seconds,uncovered_seconds,coverage_ratio,gpu_util_mean_pct,gpu_util_p95_pct,cpu_util_mean_pct,peak_gpu_memory_mib,idle_gpu_seconds,declared_idle_gpu_seconds,undeclared_idle_gpu_seconds,gpu_energy_wh,gpu_power_mean_w,sub_interval,overrun,too_short"
    )?;
    let opt_f = |v: Option<f64>, prec: usize| v.map(|x| format!("{x:.prec$}")).unwrap_or_default();
    for row in &report.phases {
        writeln!(
            writer,
            "{},{},{},{},{},{:.2},{:.2},{:.2},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            csv_field(job_id),
            csv_field(&row.name),
            csv_field(&row.track),
            csv_field(&row.kind),
            row.iteration_count,
            row.duration_seconds,
            row.observed_seconds,
            row.uncovered_seconds,
            csv_field(
                &row.coverage_ratio
                    .map(format_coverage_ratio)
                    .unwrap_or_default()
            ),
            csv_field(&opt_f(row.gpu_util_pct.as_ref().and_then(|u| u.mean), 2)),
            csv_field(&opt_f(row.gpu_util_pct.as_ref().and_then(|u| u.p95), 2)),
            csv_field(&opt_f(row.cpu_util_pct.as_ref().and_then(|u| u.mean), 2)),
            csv_field(
                &row.peak_gpu_memory_mib
                    .map(|v| v.to_string())
                    .unwrap_or_default()
            ),
            csv_field(&opt_f(row.idle_gpu_seconds, 2)),
            csv_field(&opt_f(row.declared_idle_gpu_seconds, 2)),
            csv_field(&opt_f(row.undeclared_idle_gpu_seconds, 2)),
            csv_field(&opt_f(row.gpu_energy_wh, 4)),
            csv_field(&opt_f(row.gpu_power_mean_w, 2)),
            row.sub_interval,
            row.overrun,
            row.too_short,
        )?;
    }
    Ok(())
}

fn write_accounting_snapshot_csv(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
) -> io::Result<()> {
    writeln!(
        writer,
        "job_id,accounting_available,accounting_reason,allocated_cpu_hours,total_cpu_hours,allocated_gpu_hours,allocated_memory_byte_seconds,memory_basis,max_rss_bytes"
    )?;
    let accounting = snapshot.accounting.as_ref();
    let summary = accounting.and_then(|accounting| accounting.summary.as_ref());
    writeln!(
        writer,
        "{},{},{},{},{},{},{},{},{}",
        csv_field(&snapshot.job_id),
        csv_field(if accounting.is_some_and(|item| item.available) {
            "true"
        } else {
            "false"
        }),
        csv_field(
            accounting
                .and_then(|item| item.reason.as_deref())
                .unwrap_or("")
        ),
        csv_field(
            &format_optional_f64(summary.and_then(|summary| summary.allocated_cpu_hours))
                .unwrap_or_default()
        ),
        csv_field(
            &format_optional_f64(summary.and_then(|summary| summary.total_cpu_hours))
                .unwrap_or_default()
        ),
        csv_field(
            &format_optional_f64(summary.and_then(|summary| summary.allocated_gpu_hours))
                .unwrap_or_default()
        ),
        csv_field(
            &format_optional_f64(
                summary.and_then(|summary| { summary.allocated_memory_byte_seconds })
            )
            .unwrap_or_default()
        ),
        csv_field(
            summary
                .map(|summary| summary.memory_basis.as_str())
                .unwrap_or("")
        ),
        csv_field(
            &summary
                .and_then(|summary| summary.max_rss_bytes)
                .map(|value| value.to_string())
                .unwrap_or_default()
        ),
    )
}
