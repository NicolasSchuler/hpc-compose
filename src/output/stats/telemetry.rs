//! Telemetry rollup, requested-vs-used, phase breakdown, and sampler snapshot
//! text renderers for `hpc-compose stats`.

use std::io::{self, Write};
use std::path::Path;

use crate::domain::format_energy_wh;
use crate::insight::run_telemetry::{
    RequestedVsUsedOptions, derive_requested_vs_used, device_display_name, format_mib_as_gib,
    node_cpu_label, work_end_unix,
};
use crate::job::{
    AllocationEvidence, GpuDeviceSample, GpuProcessSample, JobState, PhaseSourceKind,
    PhaseTelemetryReport, RunTelemetrySummary, SamplerSnapshot, StatsSnapshot, UtilizationSummary,
    allocation_totals_evidence, format_uptime_pct_floor,
};
use crate::term::StyleContext;
use crate::time_util::{format_duration_human, format_gpu_time, parse_rfc3339_utc_unix};

use super::super::layout::{
    PLACEHOLDER, format_decimal, value_or_placeholder, write_kv_block, write_section,
};
use super::super::table::{Cell, Column, Shrink, Table};
use super::{
    StatsTextContext, format_one_decimal_metric, format_seconds_human, optional_stats_cell,
    stats_cell, summary_has_no_metrics_recorded,
};

/// The GPU of a process row as the text process table names it: `GPU
/// <index>`, the name every other surface gives a GPU
/// ([`device_display_name`]), when a sampled device row of the same node
/// carries the UUID of the process row and recorded an index; otherwise the
/// UUID as recorded. The machine-readable forms keep `gpu_uuid`.
fn process_gpu_name(process: &GpuProcessSample, devices: &[GpuDeviceSample]) -> String {
    let recorded = process.gpu_uuid.as_deref().unwrap_or_default();
    let uuid = recorded.trim();
    if uuid.is_empty() {
        return recorded.to_string();
    }
    devices
        .iter()
        .filter(|device| {
            device.node == process.node && device.uuid.as_deref().map(str::trim) == Some(uuid)
        })
        .find_map(|device| {
            device
                .index
                .as_deref()
                .filter(|index| !index.trim().is_empty())
        })
        .map_or_else(
            || recorded.to_string(),
            |index| device_display_name(Some(index), uuid),
        )
}

/// Allocation-wide total paired with its evidence classification and supporting
/// phrasing context.
struct EvidenceTotal<'a> {
    class: AllocationEvidence,
    value: &'a str,
    detail: &'a str,
    observed_verb: &'a str,
    telemetry_uptime: Option<&'a str>,
}

/// States an allocation-wide total by its evidence class, the way the tiles
/// of the report do: the value itself when the evidence is complete; `≥`
/// and the words "lower bound" when stretches without telemetry are left
/// out; and no total at all when the allocation was never observed as a
/// whole, in which case the line says what the observed GPUs showed
/// (`observed_verb` joins "the observed GPUs" and the value).
fn total_by_evidence(style: &StyleContext, total: &EvidenceTotal<'_>) -> String {
    let parenthesized = |parts: &[&str]| {
        let parts: Vec<&str> = parts
            .iter()
            .copied()
            .filter(|part| !part.is_empty())
            .collect();
        if parts.is_empty() {
            String::new()
        } else {
            format!(" ({})", parts.join("; "))
        }
    };
    match total.class {
        AllocationEvidence::Complete => {
            format!("{}{}", total.value, parenthesized(&[total.detail]))
        }
        AllocationEvidence::LowerBound => {
            let at_least = if style.unicode() { "≥" } else { ">=" };
            let reason = total.telemetry_uptime.map_or_else(
                || "lower bound, gaps excluded".to_string(),
                |uptime| format!("lower bound, telemetry uptime {uptime}"),
            );
            format!(
                "{at_least} {}{}",
                total.value,
                parenthesized(&[&reason, total.detail])
            )
        }
        AllocationEvidence::PartialNodeScope => {
            let observed = format!("the observed GPUs {} {}", total.observed_verb, total.value);
            format!(
                "not stated{}",
                parenthesized(&["allocation only partly observed", &observed, total.detail])
            )
        }
    }
}

fn format_idle_threshold_detail(threshold_pct: f64) -> String {
    if (threshold_pct - threshold_pct.round()).abs() < 0.05 {
        format!("GPU busy <= {:.0}%", threshold_pct.round())
    } else {
        format!("GPU busy <= {threshold_pct:.1}%")
    }
}

pub(super) fn write_telemetry_rollup_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatsSnapshot,
    summary: &RunTelemetrySummary,
    gpu_covers_allocation: bool,
    ctx: &StatsTextContext<'_>,
) -> io::Result<()> {
    write_section(writer, style, "Summary")?;
    let mut pairs: Vec<(String, String)> = Vec::new();
    if !ctx.windowed {
        if let Some(queue_wait) = summary.queue_wait_seconds {
            pairs.push(("queue wait".to_string(), format_duration_human(queue_wait)));
        }
        if let Some(ttr) = summary.time_to_ready_seconds {
            pairs.push(("time to ready".to_string(), format_duration_human(ttr)));
        }
    }
    if let Some(wall) = summary.wall_seconds {
        let label = if ctx.windowed {
            "window length"
        } else {
            "wall time"
        };
        pairs.push((label.to_string(), format_duration_human(wall)));
    }
    if let Some(scope) = summary.attempt_scope.as_deref() {
        pairs.push(("attempt scope".to_string(), scope.to_string()));
    }
    let (energy_evidence, idle_evidence) =
        allocation_totals_evidence(Some(summary), gpu_covers_allocation);
    let telemetry_uptime = summary.coverage_ratio.map(|ratio| {
        format!(
            "{:.1}%",
            format_uptime_pct_floor(ratio * 100.0, summary.uncovered_seconds)
        )
    });
    if summary_has_no_metrics_recorded(snapshot, summary) {
        pairs.push((
            "telemetry".to_string(),
            "metrics were off for this run".to_string(),
        ));
    } else {
        let observed = format!(
            "{} observed, {} not observed",
            format_seconds_human(summary.observed_seconds),
            format_seconds_human(summary.uncovered_seconds)
        );
        let quality_suffix = match energy_evidence {
            AllocationEvidence::Complete if summary.uncovered_seconds <= 0.0 => {
                "; complete (no gaps)"
            }
            AllocationEvidence::Complete => "; complete",
            _ => "",
        };
        pairs.push((
            "telemetry uptime".to_string(),
            match &telemetry_uptime {
                Some(uptime) => format!("{uptime} ({observed}{quality_suffix})"),
                None => format!("{observed}{quality_suffix}"),
            },
        ));
    }
    if let Some(tail) = summary
        .unobserved_tail_seconds
        .filter(|&s| s > 0 && ctx.details)
    {
        pairs.push((
            "unobserved tail".to_string(),
            format!("{} (after sampler stop)", format_duration_human(tail)),
        ));
    }
    if summary.skipped_jsonl_lines > 0 {
        pairs.push((
            "jsonl rows".to_string(),
            format!(
                "{} parsed, {} malformed skipped",
                summary.parsed_jsonl_lines, summary.skipped_jsonl_lines
            ),
        ));
    }
    let format_util = |u: &UtilizationSummary| {
        let pct = |v: Option<f64>| {
            v.map_or_else(|| PLACEHOLDER.to_string(), |value| format!("{value:.1}%"))
        };
        format!(
            "min {}  mean {}  p95 {}  max {} ({} samples)",
            pct(u.min),
            pct(u.mean),
            pct(u.p95),
            pct(u.max),
            u.sample_count
        )
    };
    if let Some(breakdown) = ctx.cpu_breakdown
        && let (Some(busy), Some(req), Some(pct)) = (
            breakdown.job_busy_cores,
            breakdown.requested_cpus,
            breakdown.job_cpu_util_pct,
        )
    {
        let core_word = if req == 1 { "core" } else { "cores" };
        pairs.push((
            "CPU".to_string(),
            format!("about {busy:.1} of {req} booked {core_word} busy ({pct:.0}%)"),
        ));
    }
    if let Some(cpu) = &summary.cpu_util_pct {
        let cpu_label = ctx
            .cpu_breakdown
            .map(|b| b.node_cpu_label.clone())
            .unwrap_or_else(|| {
                let cores = snapshot
                    .sampler
                    .as_ref()
                    .and_then(|s| s.cpu.as_ref())
                    .and_then(|c| c.summary.total_core_count);
                node_cpu_label(cores)
            });
        pairs.push((cpu_label, format_util(cpu)));
    }
    if let Some(gpu) = &summary.gpu_util_pct {
        pairs.push(("GPU util".to_string(), format_util(gpu)));
    }
    if let Some(peak_mem) = summary.peak_gpu_memory_mib {
        pairs.push((
            "peak VRAM".to_string(),
            format!("{} GiB", format_mib_as_gib(peak_mem as f64, 1)),
        ));
    }
    if let Some(idle_s) = summary.idle_gpu_seconds {
        let idle_line = if idle_evidence == AllocationEvidence::LowerBound && idle_s <= 0.0 {
            match telemetry_uptime.as_deref() {
                Some(uptime) => format!("unknown (only {uptime} measured)"),
                None => "unknown (partially measured)".to_string(),
            }
        } else {
            let gpu_idle_value = format_gpu_time(idle_s);
            let idle_detail = format_idle_threshold_detail(summary.idle_gpu_threshold_pct);
            total_by_evidence(
                style,
                &EvidenceTotal {
                    class: idle_evidence,
                    value: &gpu_idle_value,
                    detail: &idle_detail,
                    observed_verb: "were idle for",
                    telemetry_uptime: telemetry_uptime.as_deref(),
                },
            )
        };
        pairs.push(("GPU idle".to_string(), idle_line));
    }
    let energy_wh = summary
        .gpu_energy_wh
        .or_else(|| summary.gpu_energy_joules.map(|j| j / 3_600.0));
    if let Some(wh) = energy_wh {
        let energy_value = format_energy_wh(wh);
        let detail = summary
            .gpu_power_mean_w
            .map(|watts| format!("average {watts:.0} W"))
            .unwrap_or_default();
        pairs.push((
            "GPU energy".to_string(),
            total_by_evidence(
                style,
                &EvidenceTotal {
                    class: energy_evidence,
                    value: &energy_value,
                    detail: &detail,
                    observed_verb: "used",
                    telemetry_uptime: telemetry_uptime.as_deref(),
                },
            ),
        ));
    }
    write_kv_block(writer, style, 2, &pairs)?;
    if let Some(den_note) = summary.power_denominator_note() {
        writeln!(writer, "  {}", style.muted(&format!("note: {den_note}")))?;
    }
    Ok(())
}

pub(super) fn write_requested_vs_used_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatsSnapshot,
    gpu_covers_allocation: bool,
    ctx: &StatsTextContext<'_>,
) -> io::Result<()> {
    let derived = derive_requested_vs_used(
        snapshot,
        &RequestedVsUsedOptions {
            gpu_covers_allocation,
            cpu_only_job: ctx.cpu_only_job,
            expected_nodes: None,
            archive_boundary: ctx.archive_boundary,
            window: ctx.window,
            scan_slurm_jsonl: true,
            preloaded_slurm_peak: None,
        },
    );
    let mut pairs: Vec<(&str, String)> = Vec::new();
    let sep = if style.unicode() { "—" } else { "--" };

    if let (Some(wall_s), Some(req_s)) = (derived.wall_seconds, derived.requested_walltime_seconds)
    {
        let pct = ((wall_s as f64 / req_s as f64) * 100.0).round() as u64;
        let base = format!(
            "{} of {} ({pct}%)",
            format_duration_human(wall_s),
            format_duration_human(req_s)
        );
        let is_timeout = snapshot
            .scheduler
            .state
            .split_whitespace()
            .next()
            .is_some_and(|tok| tok.trim_end_matches('+').eq_ignore_ascii_case("TIMEOUT"));
        let is_terminal =
            snapshot.scheduler.terminal || JobState::parse(&snapshot.scheduler.state).is_terminal();
        let line = if is_timeout || wall_s >= req_s {
            format!("{base} {sep} {}", style.warning("Hit the time limit"))
        } else if is_terminal
            && req_s > wall_s
            && (req_s - wall_s) >= 60
            && (wall_s as f64 / req_s as f64) <= 0.80
        {
            let diff_s = req_s - wall_s;
            format!(
                "{base} {sep} Ended {} before the {} limit",
                format_duration_human(diff_s),
                format_duration_human(req_s)
            )
        } else {
            base
        };
        pairs.push(("time", line));
    }

    if let (Some(peak_mib), Some(req_mib)) = (derived.peak_rss_mib, derived.requested_memory_mib) {
        let step_count = derived.peak_rss_step_count.unwrap_or(1);
        let pct = ((peak_mib as f64 / req_mib as f64) * 100.0).round() as u64;
        let qualifier = if step_count > 1 {
            format!("{pct}%; sum of {step_count} concurrent step peaks")
        } else {
            format!("{pct}%")
        };
        let value = if peak_mib < 1024 && req_mib < 1024 {
            format!("{peak_mib} of {req_mib} MiB peak ({qualifier})")
        } else {
            format!(
                "{} of {} GiB peak ({qualifier})",
                format_mib_as_gib(peak_mib as f64, 1),
                format_mib_as_gib(req_mib as f64, 1)
            )
        };
        pairs.push(("memory", value));
    }

    if let (Some(peak_mib), Some(cap_mib)) =
        (derived.peak_gpu_memory_mib, derived.gpu_memory_capacity_mib)
        && cap_mib > 0
    {
        let pct = ((peak_mib as f64 / cap_mib as f64) * 100.0).round() as u64;
        let suffix = if derived.gpu_memory_per_gpu_fallback {
            format!("({pct}%, per GPU)")
        } else {
            format!("({pct}%)")
        };
        let value = if peak_mib < 1024 && cap_mib < 1024 {
            format!("{peak_mib} of {cap_mib} MiB {suffix}")
        } else {
            format!(
                "{} of {} GiB {suffix}",
                format_mib_as_gib(peak_mib as f64, 1),
                format_mib_as_gib(cap_mib as f64, 1)
            )
        };
        pairs.push(("GPU memory", value));
    }

    if pairs.is_empty() {
        return Ok(());
    }
    write_section(writer, style, "Requested vs used")?;
    write_kv_block(writer, style, 2, &pairs)
}

pub(super) fn write_phase_telemetry_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &PhaseTelemetryReport,
) -> io::Result<()> {
    let source_label = match report.source {
        PhaseSourceKind::CanonicalBuiltin => "automatic",
        PhaseSourceKind::Declared => "declared",
    };
    write_section(
        writer,
        style,
        &format!(
            "Phases ({source_label}; sampled every {})",
            format_duration_human(report.sampler_interval_seconds)
        ),
    )?;
    let mut table = Table::new(vec![
        Column::new("phase"),
        Column::new("track"),
        Column::new("dur").right(),
        Column::new("telemetry uptime").right(),
        Column::new("gpu mean").right(),
        Column::new("idle (planned/unplanned)").right(),
        Column::new("energy Wh").right(),
        Column::new("flags"),
    ])
    .indent(2);

    for row in &report.phases {
        let name = if row.iteration_count > 1 {
            format!("{} ×{}", row.name, row.iteration_count)
        } else {
            row.name.clone()
        };
        let dur = format_seconds_human(row.duration_seconds);
        let telemetry_uptime = if row.unobserved {
            "unobserved".to_string()
        } else {
            row.coverage_ratio.map_or_else(
                || PLACEHOLDER.to_string(),
                |r| {
                    format!(
                        "{}%",
                        format_uptime_pct_floor(r * 100.0, row.uncovered_seconds)
                    )
                },
            )
        };
        let gpu_mean = if row.unobserved {
            PLACEHOLDER.to_string()
        } else {
            row.gpu_util_pct
                .as_ref()
                .and_then(|u| u.mean)
                .map_or_else(|| PLACEHOLDER.to_string(), |v| format!("{v:.1}%"))
        };
        let idle = match (
            row.declared_idle_gpu_seconds,
            row.undeclared_idle_gpu_seconds,
        ) {
            (Some(d), Some(u)) => format!("{} / {}", format_gpu_time(d), format_gpu_time(u)),
            _ => PLACEHOLDER.to_string(),
        };
        let energy = if row.sub_interval {
            format!(
                "— (<{})",
                format_duration_human(report.sampler_interval_seconds)
            )
        } else {
            row.gpu_energy_wh
                .map_or_else(|| PLACEHOLDER.to_string(), |w| format!("{w:.2}"))
        };
        let mut flags = Vec::new();
        if row.active {
            flags.push("active");
        }
        if row.overrun {
            flags.push("overrun");
        }
        if row.too_short {
            flags.push("too short");
        }
        if row.degraded_coverage && !row.unobserved {
            flags.push("partly measured");
        }
        if row.sub_interval {
            flags.push("too short to measure");
        }
        let flags_text = flags.join(", ");
        table.push_row(vec![
            Cell::plain(name),
            Cell::muted(row.track.as_str()),
            Cell::plain(dur),
            if row.degraded_coverage || row.unobserved {
                Cell::warning(telemetry_uptime)
            } else {
                Cell::plain(telemetry_uptime)
            },
            Cell::plain(gpu_mean),
            Cell::plain(idle),
            Cell::plain(energy),
            if row.overrun || row.too_short {
                Cell::warning(flags_text)
            } else if flags.is_empty() {
                Cell::muted("—")
            } else {
                Cell::muted(flags_text)
            },
        ]);
    }
    table.write(writer, style)?;

    let c = &report.conservation;
    let lead = match (c.conserved_within_tolerance, c.gpu_energy_wh_total) {
        (true, Some(wh)) => format!("phases add up to the run total ({})", format_energy_wh(wh)),
        (true, None) => "phases add up to the run total".to_string(),
        (false, Some(wh)) => format!(
            "phase energy residual against run total ({})",
            format_energy_wh(wh)
        ),
        (false, None) => "phase energy residual against run total".to_string(),
    };
    let mut cons_parts = vec![lead];
    if let Some(withheld) = c.withheld_sub_interval_gpu_energy_wh
        && withheld > 0.0
    {
        cons_parts.push(format!("{withheld:.3} Wh in phases too short to measure"));
    }
    if let Some(res) = c.partial_coverage_residual_gpu_energy_wh
        && res.abs() > 1e-6
    {
        cons_parts.push(format!("{res:.2} Wh residual from partly measured phases"));
    }
    if c.unattributed_duration_seconds > 0.0 {
        cons_parts.push(format!(
            "{} unattributed",
            format_seconds_human(c.unattributed_duration_seconds)
        ));
    }
    writeln!(writer, "  {}", style.muted(&cons_parts.join("; ")))
}

fn sample_taken_at_or_after_work_end(
    snapshot: &StatsSnapshot,
    sampled_at: &str,
    work_end_unix: Option<u64>,
) -> bool {
    let Some(sample_ts) = parse_rfc3339_utc_unix(sampled_at) else {
        return false;
    };
    if let Some(work_end) = work_end_unix {
        return sample_ts >= work_end;
    }
    snapshot.summary.as_ref().is_some_and(|summary| {
        summary.unobserved_tail_known && summary.unobserved_tail_seconds.unwrap_or(0) == 0
    })
}

pub(super) fn write_sampler_telemetry(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatsSnapshot,
    sampler: &SamplerSnapshot,
    terminal: bool,
    cpu_only_job: bool,
    archive_boundary: Option<&Path>,
) -> io::Result<()> {
    let enabled: Vec<_> = sampler
        .collectors
        .iter()
        .filter(|collector| collector.enabled && !(cpu_only_job && collector.name == "gpu"))
        .collect();
    if enabled.is_empty() && sampler.gpu.is_none() && sampler.cpu.is_none() {
        return Ok(());
    }
    write_section(writer, style, "Telemetry")?;
    if !enabled.is_empty() {
        let mut collectors = Table::new(vec![
            Column::new("collector"),
            Column::new("state"),
            Column::new("last sample"),
            // How many of the expected nodes reported, not telemetry uptime.
            Column::new("node coverage"),
        ])
        .indent(2);
        for collector in enabled {
            collectors.push_row(vec![
                Cell::plain(collector.name.as_str()),
                if collector.available {
                    Cell::success("available")
                } else {
                    Cell::warning("unavailable")
                },
                collector
                    .last_sampled_at
                    .as_deref()
                    .map_or_else(|| Cell::muted("never"), Cell::plain),
                collector
                    .coverage
                    .as_ref()
                    .map_or_else(Cell::placeholder, |coverage| {
                        let text = format!(
                            "{} {}/{}{}",
                            coverage.scope.as_str(),
                            coverage.observed_nodes,
                            coverage.expected_nodes,
                            if coverage.degraded { " degraded" } else { "" }
                        );
                        if coverage.degraded {
                            Cell::warning(text)
                        } else {
                            Cell::plain(text)
                        }
                    }),
            ]);
        }
        collectors.write(writer, style)?;
    }
    let work_end_unix = terminal
        .then(|| work_end_unix(snapshot, None, archive_boundary))
        .flatten();
    if let Some(gpu) = &sampler.gpu {
        writeln!(writer)?;
        let gpu_heading = if terminal {
            if sample_taken_at_or_after_work_end(snapshot, &gpu.sampled_at, work_end_unix) {
                "Last sample (after the work ended)"
            } else {
                "Last sample"
            }
        } else {
            "GPU snapshot"
        };
        writeln!(
            writer,
            "  {} {}",
            style.heading(gpu_heading),
            style.muted(&gpu.sampled_at)
        )?;
        let mut nodes = Table::new(vec![
            Column::new("node"),
            Column::new("gpus").right(),
            Column::new("avg util").right(),
            Column::new("memory").right(),
        ])
        .indent(2);
        for node in &gpu.nodes {
            nodes.push_row(vec![
                optional_stats_cell(node.node.as_deref()),
                Cell::plain(node.gpu_count.to_string()),
                Cell::optional(node.avg_utilization_gpu.map(|value| format!("{value:.1}%"))),
                Cell::plain(format!(
                    "{} / {} MiB",
                    value_or_placeholder(node.memory_used_mib),
                    value_or_placeholder(node.memory_total_mib)
                )),
            ]);
        }
        if !nodes.is_empty() {
            nodes.write(writer, style)?;
        }
        if !gpu.gpus.is_empty() {
            writeln!(writer)?;
            let mut devices = Table::new(vec![
                Column::new("gpu"),
                Column::new("node"),
                Column::new("name").shrink(Shrink::End),
                Column::new("service"),
                Column::new("util %").right(),
                Column::new("mem bandwidth %").right(),
                Column::new("memory").right(),
                Column::new("temp C").right(),
                Column::new("power (W)").right(),
            ])
            .indent(2);
            for device in &gpu.gpus {
                devices.push_row(vec![
                    optional_stats_cell(device.index.as_deref()),
                    optional_stats_cell(device.node.as_deref()),
                    optional_stats_cell(device.name.as_deref()),
                    optional_stats_cell(device.service.as_deref()),
                    optional_stats_cell(device.utilization_gpu.as_deref()),
                    optional_stats_cell(device.utilization_memory.as_deref()),
                    Cell::plain(format!(
                        "{} / {} MiB",
                        device.memory_used_mib.as_deref().unwrap_or(PLACEHOLDER),
                        device.memory_total_mib.as_deref().unwrap_or(PLACEHOLDER)
                    )),
                    optional_stats_cell(
                        device
                            .temperature_c
                            .as_deref()
                            .map(format_one_decimal_metric)
                            .as_deref(),
                    ),
                    Cell::plain(format!(
                        "{} / {}",
                        device
                            .power_draw_w
                            .as_deref()
                            .map(format_one_decimal_metric)
                            .unwrap_or_else(|| PLACEHOLDER.to_string()),
                        device
                            .power_limit_w
                            .as_deref()
                            .map(format_one_decimal_metric)
                            .unwrap_or_else(|| PLACEHOLDER.to_string()),
                    )),
                ]);
            }
            devices.write(writer, style)?;
        }
        if !gpu.processes.is_empty() {
            writeln!(writer)?;
            let mut processes = Table::new(vec![
                Column::new("pid").right(),
                Column::new("process").shrink(Shrink::End),
                Column::new("service"),
                Column::new("gpu").shrink(Shrink::Middle),
                Column::new("memory").right(),
            ])
            .indent(2);
            for process in &gpu.processes {
                processes.push_row(vec![
                    optional_stats_cell(process.pid.as_deref()),
                    optional_stats_cell(process.process_name.as_deref()),
                    optional_stats_cell(process.service.as_deref()),
                    stats_cell(&process_gpu_name(process, &gpu.gpus)),
                    Cell::optional(
                        process
                            .used_memory_mib
                            .as_deref()
                            .filter(|value| !value.is_empty())
                            .map(|value| format!("{value} MiB")),
                    ),
                ]);
            }
            processes.write(writer, style)?;
        }
    }
    if let Some(cpu) = &sampler.cpu {
        writeln!(writer)?;
        let cpu_heading = if terminal {
            if sample_taken_at_or_after_work_end(snapshot, &cpu.sampled_at, work_end_unix) {
                "Last CPU sample (after the work ended)"
            } else {
                "Last CPU sample"
            }
        } else {
            "CPU snapshot"
        };
        writeln!(
            writer,
            "  {} {}",
            style.heading(cpu_heading),
            style.muted(&cpu.sampled_at)
        )?;
        let mut nodes = Table::new(vec![
            Column::new("node"),
            Column::new("util").right(),
            Column::new("cores").right(),
            Column::new("load 1m").right(),
        ])
        .indent(2);
        for node in &cpu.nodes {
            nodes.push_row(vec![
                optional_stats_cell(node.node.as_deref()),
                Cell::optional(node.cpu_util_pct.map(|value| format!("{value:.1}%"))),
                Cell::optional(node.core_count.map(|value| value.to_string())),
                Cell::optional(node.loadavg_1m.map(format_decimal)),
            ]);
        }
        if !nodes.is_empty() {
            nodes.write(writer, style)?;
        }
        if cpu.summary.node_count > 1 {
            let percent = |value: Option<f64>| {
                value.map_or_else(|| PLACEHOLDER.to_string(), |value| format!("{value:.1}%"))
            };
            writeln!(
                writer,
                "  {}",
                style.muted(&format!(
                    "{} nodes  mean util {}  max util {}  {} cores",
                    cpu.summary.node_count,
                    percent(cpu.summary.mean_util_pct),
                    percent(cpu.summary.max_util_pct),
                    value_or_placeholder(cpu.summary.total_core_count),
                ))
            )?;
        }
    }
    Ok(())
}
