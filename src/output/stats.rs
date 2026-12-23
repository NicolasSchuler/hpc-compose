use std::collections::BTreeMap;
use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;

use hpc_compose::job::{
    AllocationEvidence, JobState, StatsSnapshot, TypedConfigSnapshot, allocation_totals_evidence,
    collector_coverage_summaries, scheduler_source_label,
};
use hpc_compose::term::StyleContext;

use crate::insight::run_telemetry::{
    CpuUtilizationBreakdown, SamplingAdequacy, device_display_name, format_mib_as_gib,
    node_cpu_label,
};
use crate::memory::{format_binary_bytes, parse_memory_bytes, parse_slurm_memory_request_bytes};
use crate::spec::parse_slurm_time_limit;
use crate::time_util::{format_duration_human, format_gpu_time};
use crate::tracked_paths::MetricsFile;

use super::jobs::{csv_field, format_wh_human, write_report_notes, yes_no};
use super::layout::{
    PLACEHOLDER, format_decimal, format_human_timestamp, value_or_placeholder, write_empty_state,
    write_kv_block, write_section, write_verdict_line,
};
use super::status::scheduler_source_text;
use super::status::{write_telemetry_coverage_warnings, write_watchdog_snapshot};
use super::table::{Cell, Column, Shrink, Table};

/// Extra insight context attached to human-readable `stats` text output
/// (`ANA-03`, `ANA-10`, `ANA-21`, `ANA-27`).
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

/// The GPU of a process row as the text process table names it: `GPU
/// <index>`, the name every other surface gives a GPU
/// ([`device_display_name`]), when a sampled device row of the same node
/// carries the UUID of the process row and recorded an index; otherwise the
/// UUID as recorded. The machine-readable forms keep `gpu_uuid`.
fn process_gpu_name(
    process: &hpc_compose::job::GpuProcessSample,
    devices: &[hpc_compose::job::GpuDeviceSample],
) -> String {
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

fn snapshot_metrics_explicitly_off(snapshot: &StatsSnapshot) -> bool {
    snapshot
        .record
        .as_ref()
        .and_then(|rec| rec.config_snapshot_yaml.as_deref())
        .and_then(|yaml| crate::spec::parse_upgraded_snapshot_yaml(yaml).ok())
        .and_then(|doc| doc.get("slurm").and_then(|s| s.get("metrics")).cloned())
        .is_some_and(|metrics| {
            metrics.as_bool() == Some(false)
                || metrics
                    .get("enabled")
                    .and_then(serde_norway::Value::as_bool)
                    == Some(false)
        })
}

fn summary_has_no_metrics_recorded(
    snapshot: &StatsSnapshot,
    summary: &hpc_compose::job::RunTelemetrySummary,
) -> bool {
    summary.observed_seconds <= 0.0
        && summary.parsed_jsonl_lines == 0
        && summary.gpu_util_pct.is_none()
        && summary.cpu_util_pct.is_none()
        && summary.gpu_energy_wh.is_none()
        && summary.idle_gpu_seconds.is_none()
        && (snapshot_metrics_explicitly_off(snapshot) || snapshot.sampler.is_none())
}

fn format_step_memory(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return PLACEHOLDER.to_string();
    }
    parse_memory_bytes(trimmed)
        .map(format_binary_bytes)
        .unwrap_or_else(|| trimmed.to_string())
}

fn parse_slurm_elapsed_seconds(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (days, rest) = match trimmed.split_once('-') {
        Some((d, r)) => (d.parse::<u64>().ok()?, r),
        None => (0, trimmed),
    };
    let parts: Vec<&str> = rest.split(':').collect();
    let parse_sec = |s: &str| -> Option<u64> {
        let f: f64 = s.parse().ok()?;
        (f.is_finite() && f >= 0.0).then_some(f.round() as u64)
    };
    let (hours, mins, secs) = match parts.as_slice() {
        [h, m, s] => (
            h.parse::<u64>().ok()?,
            m.parse::<u64>().ok()?,
            parse_sec(s)?,
        ),
        [m, s] => (0, m.parse::<u64>().ok()?, parse_sec(s)?),
        _ => return None,
    };
    Some(days * 86_400 + hours * 3_600 + mins * 60 + secs)
}

fn format_step_cpu_time(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return PLACEHOLDER.to_string();
    }
    parse_slurm_elapsed_seconds(trimmed)
        .map(format_duration_human)
        .unwrap_or_else(|| trimmed.to_string())
}

/// Returns true when a stats `notes` entry merely repeats `snapshot.reason`
/// (for example both reporting that `sstat` is not available).
fn stats_note_duplicates_reason(note: &str, reason: Option<&str>) -> bool {
    let Some(reason) = reason else {
        return false;
    };
    let note_norm = note.trim().to_ascii_lowercase();
    let reason_norm = reason.trim().to_ascii_lowercase();
    if note_norm.is_empty() || reason_norm.is_empty() {
        return false;
    }
    if note_norm == reason_norm
        || note_norm.contains(&reason_norm)
        || reason_norm.contains(&note_norm)
    {
        return true;
    }
    let mentions_missing_sstat = |text: &str| {
        text.contains("sstat")
            && (text.contains("not available")
                || text.contains("unavailable")
                || text.contains("not found")
                || text.contains("no such file"))
    };
    mentions_missing_sstat(&note_norm) && mentions_missing_sstat(&reason_norm)
}

#[cfg(test)]
pub(super) fn write_stats_snapshot(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatsSnapshot,
) -> io::Result<()> {
    let ctx = StatsTextContext {
        details: true,
        ..StatsTextContext::default()
    };
    write_stats_snapshot_with_context(writer, style, snapshot, &ctx)
}

pub(super) fn write_stats_snapshot_with_context(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatsSnapshot,
    ctx: &StatsTextContext<'_>,
) -> io::Result<()> {
    let attempt = snapshot.attempt.map(|attempt| format!("attempt {attempt}"));
    write_verdict_line(
        writer,
        style,
        &snapshot.job_id,
        &snapshot.scheduler.state,
        Some(scheduler_source_text(
            snapshot.scheduler.source,
            snapshot.scheduler.terminal,
        )),
        attempt.as_deref(),
    )?;
    let finished_summary_mode = snapshot.scheduler.terminal && snapshot.summary.is_some();
    let brief = finished_summary_mode && !ctx.details;
    let mut header_meta = Vec::new();
    if !finished_summary_mode {
        header_meta.push(("stats source", snapshot.source.clone()));
    }
    if let Some(detail) = &snapshot.scheduler.detail {
        header_meta.push(("scheduler note", detail.clone()));
    }
    if !finished_summary_mode && let Some(metrics_dir) = &snapshot.metrics_dir {
        header_meta.push(("metrics dir", metrics_dir.display().to_string()));
    }
    if let Some(is_resume) = snapshot.is_resume {
        header_meta.push(("resumed", yes_no(is_resume).to_string()));
    }
    if let Some(resume_dir) = &snapshot.resume_dir {
        header_meta.push(("resume dir", resume_dir.display().to_string()));
    }
    // Why Slurm's step statistics are missing; a finished job only shows them
    // with the details.
    if !brief && let Some(reason) = &snapshot.reason {
        let reason = if snapshot.available {
            reason.clone()
        } else {
            style.warning(reason)
        };
        header_meta.push(("stats reason", reason));
    }
    if !header_meta.is_empty() {
        write_kv_block(writer, style, 2, &header_meta)?;
    }
    let sampler_coverage: Vec<_> = snapshot
        .sampler
        .as_ref()
        .map(|sampler| collector_coverage_summaries(&sampler.collectors, 1))
        .unwrap_or_default()
        .into_iter()
        .filter(|cov| !(ctx.cpu_only_job && cov.collector == "gpu"))
        .collect();
    let watchdog_coverage: Vec<_> = snapshot
        .watchdog
        .as_ref()
        .map(|watchdog| watchdog.telemetry_coverage.as_slice())
        .unwrap_or_default()
        .iter()
        .filter(|cov| !(ctx.cpu_only_job && cov.collector == "gpu"))
        .cloned()
        .collect();
    write_telemetry_coverage_warnings(
        writer,
        style,
        &[sampler_coverage.as_slice(), watchdog_coverage.as_slice()],
    )?;
    // Without a single sample, the summary's telemetry line says so already.
    let adequacy = ctx
        .sampling_adequacy
        .filter(|adequacy| adequacy.sample_count > 0 || snapshot.summary.is_none());
    if let Some(warn) = adequacy.and_then(|adequacy| adequacy.warning.as_deref()) {
        writeln!(writer)?;
        writeln!(
            writer,
            "{} {}",
            style.warning(style.glyph_warn()),
            style.warning(warn)
        )?;
    }
    let filtered_notes: Vec<String> = snapshot
        .notes
        .iter()
        .filter(|note| !stats_note_duplicates_reason(note, snapshot.reason.as_deref()))
        .cloned()
        .collect();
    write_report_notes(writer, style, &filtered_notes)?;
    let gpu_covers_allocation = if ctx.cpu_only_job {
        true
    } else {
        sampler_coverage
            .iter()
            .filter(|collector| collector.collector == "gpu")
            .all(|collector| collector.coverage.supports_allocation_conclusions(1))
    };
    if let Some(summary) = &snapshot.summary {
        // Building the stats snapshot has already raised each collector's
        // expected node count to the run's, so none is passed here. A
        // snapshot without sampler metadata reads as covering the
        // allocation, as it does in the report.
        write_telemetry_rollup_summary(
            writer,
            style,
            snapshot,
            summary,
            gpu_covers_allocation,
            ctx,
        )?;
    }
    if !ctx.windowed {
        write_requested_vs_used_summary(writer, style, snapshot, gpu_covers_allocation, ctx)?;
    }
    if let Some(phases) = &snapshot.phases {
        write_phase_telemetry_report(writer, style, phases)?;
    }
    if let Some(watchdog) = &snapshot.watchdog
        && (!brief || !watchdog.observations.is_empty())
    {
        write_watchdog_snapshot(writer, style, watchdog)?;
    }
    if let Some(accounting) = &snapshot.accounting {
        write_accounting_summary(writer, style, accounting)?;
    }
    if !brief && let Some(host_facts) = &snapshot.host_facts {
        write_host_facts_summary(writer, style, host_facts)?;
    }
    if let Some(failure) = &snapshot.first_failure {
        write_section(writer, style, "First failure")?;
        let mut pairs = vec![
            ("service", style.danger(&failure.service)),
            ("exit code", failure.exit_code.to_string()),
        ];
        let known = [
            ("at", failure.at_unix.map(format_human_timestamp)),
            ("node", failure.node.clone()),
            ("rank", failure.rank.clone()),
        ];
        pairs.extend(
            known
                .into_iter()
                .filter_map(|(key, value)| Some((key, value?))),
        );
        write_kv_block(writer, style, 2, &pairs)?;
    }
    if brief {
        writeln!(writer)?;
        return writeln!(
            writer,
            "{}",
            style.muted(
                "Add -v for the host, the collectors, the last samples and the Slurm steps."
            )
        );
    }
    if let Some(sampler) = &snapshot.sampler {
        write_sampler_telemetry(
            writer,
            style,
            snapshot,
            sampler,
            snapshot.scheduler.terminal,
            ctx.cpu_only_job,
        )?;
    }
    if !snapshot.available || snapshot.steps.is_empty() {
        return Ok(());
    }
    write_section(writer, style, "Steps")?;
    let show_gpu = snapshot
        .steps
        .iter()
        .any(|step| step.gpu_count.is_some() || step.gpu_util.is_some() || step.gpu_mem.is_some());
    let show_alloc_tres = snapshot
        .steps
        .iter()
        .any(|step| !step.alloc_tres.trim().is_empty());
    let mut columns = vec![
        Column::new("step"),
        Column::new("ntasks").right(),
        Column::new("avg cpu/task").right(),
        Column::new("ave rss").right(),
        Column::new("max rss").right(),
    ];
    if show_gpu {
        columns.extend([
            Column::new("gpus").right(),
            Column::new("gpu util").right(),
            Column::new("gpu mem").right(),
        ]);
    }
    if show_alloc_tres {
        columns.push(Column::new("alloc tres").shrink(Shrink::End));
    }
    let mut table = Table::new(columns).indent(2);
    for step in &snapshot.steps {
        let mut row = vec![
            Cell::plain(step.step_id.as_str()),
            stats_cell(&step.ntasks),
            Cell::plain(format_step_cpu_time(&step.ave_cpu)),
            Cell::plain(format_step_memory(&step.ave_rss)),
            Cell::plain(format_step_memory(&step.max_rss)),
        ];
        if show_gpu {
            row.extend([
                optional_stats_cell(step.gpu_count.as_deref()),
                optional_stats_cell(step.gpu_util.as_deref()),
                optional_stats_cell(step.gpu_mem.as_deref()),
            ]);
        }
        if show_alloc_tres {
            row.push(stats_cell(&step.alloc_tres));
        }
        table.push_row(row);
    }
    table.write(writer, style)
}

fn write_accounting_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    accounting: &hpc_compose::job::AccountingSnapshot,
) -> io::Result<()> {
    write_section(writer, style, "Accounting")?;
    let mut pairs = vec![("source", accounting.source.clone())];
    if !accounting.available {
        pairs.push((
            "reason",
            style.warning(accounting.reason.as_deref().unwrap_or("unavailable")),
        ));
    }
    if let Some(summary) = &accounting.summary {
        let hours =
            |value: Option<f64>| value.map_or_else(|| PLACEHOLDER.to_string(), format_decimal);
        pairs.push(("allocated cpu hours", hours(summary.allocated_cpu_hours)));
        pairs.push(("total cpu hours", hours(summary.total_cpu_hours)));
        pairs.push(("allocated gpu hours", hours(summary.allocated_gpu_hours)));
        pairs.push((
            "allocated memory",
            summary.allocated_memory_byte_seconds.map_or_else(
                || PLACEHOLDER.to_string(),
                |byte_seconds| {
                    format!(
                        "{} GiB-hours  {}",
                        format_decimal(byte_seconds / crate::memory::GIB as f64 / 3_600.0),
                        style.muted(&format!("({} basis)", summary.memory_basis))
                    )
                },
            ),
        ));
        pairs.push((
            "max rss",
            summary
                .max_rss_bytes
                .map_or_else(|| PLACEHOLDER.to_string(), format_binary_bytes),
        ));
    }
    write_kv_block(writer, style, 2, &pairs)
}

fn write_host_facts_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    host: &hpc_compose::job::HostFacts,
) -> io::Result<()> {
    write_section(writer, style, "Host facts")?;
    let mut pairs = Vec::new();
    if let Some(runtime) = host.runtime_backend.as_deref() {
        let ver = host
            .runtime_version
            .as_deref()
            .map(|v| format!(" ({v})"))
            .unwrap_or_default();
        pairs.push(("runtime", format!("{runtime}{ver}")));
    }
    if let Some(kernel) = host.kernel.as_deref() {
        let arch = host
            .arch
            .as_deref()
            .map(|a| format!(" ({a})"))
            .unwrap_or_default();
        pairs.push(("kernel", format!("{kernel}{arch}")));
    } else if let Some(arch) = host.arch.as_deref() {
        pairs.push(("arch", arch.to_string()));
    }
    if let Some(slurm) = host.slurm_version.as_deref() {
        pairs.push(("slurm", slurm.to_string()));
    }
    if let Some(nodelist) = host.nodelist.as_deref() {
        let count = host
            .node_count
            .map(|n| {
                if n == 1 {
                    " (1 node)".to_string()
                } else {
                    format!(" ({n} nodes)")
                }
            })
            .unwrap_or_default();
        pairs.push(("nodes", format!("{nodelist}{count}")));
    } else if let Some(count) = host.node_count {
        pairs.push(("nodes", count.to_string()));
    }
    if let Some(primary) = host.primary_node.as_deref() {
        pairs.push(("primary node", primary.to_string()));
    }
    if !host.gpus.is_empty() {
        let gpu_desc = host
            .gpus
            .iter()
            .map(|gpu| {
                let name = gpu.name.as_deref().unwrap_or("GPU");
                let mut meta = Vec::new();
                if let Some(vendor) = gpu.vendor.as_deref() {
                    meta.push(vendor.to_string());
                }
                if let Some(mib) = gpu.memory_total_mib {
                    meta.push(format!("{mib} MiB"));
                }
                if let Some(driver) = gpu.driver_version.as_deref() {
                    meta.push(format!("driver {driver}"));
                }
                if let Some(mig) = gpu
                    .mig_mode
                    .as_deref()
                    .filter(|m| m.eq_ignore_ascii_case("enabled"))
                {
                    meta.push(format!("MIG {mig}"));
                }
                if meta.is_empty() {
                    name.to_string()
                } else {
                    format!("{name} ({})", meta.join(", "))
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        pairs.push(("gpus", format!("{} ({gpu_desc})", host.gpus.len())));
    }
    if pairs.is_empty() {
        return write_empty_state(writer, style, 2, "no host facts recorded");
    }
    write_kv_block(writer, style, 2, &pairs)
}

/// A duration recorded in fractional seconds, printed through the shared
/// duration formatter after rounding to whole seconds.
fn format_seconds_human(seconds: f64) -> String {
    if !seconds.is_finite() {
        return PLACEHOLDER.to_string();
    }
    format_duration_human(seconds.max(0.0).round() as u64)
}

/// States an allocation-wide total by its evidence class, the way the tiles
/// of the report do: the value itself when the evidence is complete; `≥`
/// and the words "lower bound" when stretches without telemetry are left
/// out; and no total at all when the allocation was never observed as a
/// whole, in which case the line says what the observed GPUs showed
/// (`observed_verb` joins "the observed GPUs" and the value).
fn total_by_evidence(
    style: &StyleContext,
    class: AllocationEvidence,
    value: &str,
    detail: &str,
    observed_verb: &str,
    telemetry_uptime: Option<&str>,
) -> String {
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
    match class {
        AllocationEvidence::Complete => format!("{value}{}", parenthesized(&[detail])),
        AllocationEvidence::LowerBound => {
            let at_least = if style.unicode() { "≥" } else { ">=" };
            let reason = telemetry_uptime.map_or_else(
                || "lower bound, gaps excluded".to_string(),
                |uptime| format!("lower bound, telemetry uptime {uptime}"),
            );
            format!("{at_least} {value}{}", parenthesized(&[&reason, detail]))
        }
        AllocationEvidence::PartialNodeScope => {
            let observed = format!("the observed GPUs {observed_verb} {value}");
            format!(
                "not stated{}",
                parenthesized(&["allocation only partly observed", &observed, detail])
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

fn write_telemetry_rollup_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatsSnapshot,
    summary: &hpc_compose::job::RunTelemetrySummary,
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
            hpc_compose::job::format_uptime_pct_floor(ratio * 100.0, summary.uncovered_seconds)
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
    let format_util = |u: &hpc_compose::job::UtilizationSummary| {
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
            total_by_evidence(
                style,
                idle_evidence,
                &format_gpu_time(idle_s),
                &format_idle_threshold_detail(summary.idle_gpu_threshold_pct),
                "were idle for",
                telemetry_uptime.as_deref(),
            )
        };
        pairs.push(("GPU idle".to_string(), idle_line));
    }
    let energy_wh = summary
        .gpu_energy_wh
        .or_else(|| summary.gpu_energy_joules.map(|j| j / 3_600.0));
    if let Some(wh) = energy_wh {
        let detail = summary
            .gpu_power_mean_w
            .map(|watts| format!("average {watts:.0} W"))
            .unwrap_or_default();
        pairs.push((
            "GPU energy".to_string(),
            total_by_evidence(
                style,
                energy_evidence,
                &format_wh_human(wh),
                &detail,
                "used",
                telemetry_uptime.as_deref(),
            ),
        ));
    }
    write_kv_block(writer, style, 2, &pairs)?;
    if let Some(den_note) = summary.power_denominator_note() {
        writeln!(writer, "  {}", style.muted(&format!("note: {den_note}")))?;
    }
    Ok(())
}

#[derive(serde::Deserialize)]
struct SlurmRssLine {
    #[serde(default)]
    sampled_at: Option<String>,
    #[serde(default)]
    step_id: Option<String>,
    #[serde(default)]
    ntasks: Option<String>,
    #[serde(default)]
    ave_rss: Option<String>,
    #[serde(default)]
    max_rss: Option<String>,
}

fn bytes_to_mib_rounded(bytes: u64) -> Option<u64> {
    (bytes > 0).then(|| (bytes.saturating_add(524_288) / 1_048_576).max(1))
}

fn estimated_step_rss_bytes(
    max_rss: Option<&str>,
    ave_rss: Option<&str>,
    ntasks: Option<&str>,
) -> Option<u64> {
    let max_bytes = max_rss.and_then(parse_memory_bytes);
    let ave_total = ave_rss.and_then(parse_memory_bytes).map(|bytes| {
        let tasks = ntasks
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .unwrap_or(1)
            .max(1);
        bytes.saturating_mul(tasks)
    });
    match (max_bytes, ave_total) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(v), None) | (None, Some(v)) => Some(v),
        (None, None) => None,
    }
    .filter(|&bytes| bytes > 0)
}

fn stats_requested_walltime_s(snapshot: &StatsSnapshot) -> Option<u64> {
    let record = snapshot.record.as_ref()?;
    if let Some(walltime) = record.requested_walltime.as_ref() {
        if walltime.seconds > 0 {
            return Some(walltime.seconds);
        }
        if let Ok(parsed) = parse_slurm_time_limit(&walltime.original)
            && parsed > 0
        {
            return Some(parsed);
        }
    }
    record
        .config_snapshot_yaml
        .as_deref()
        .and_then(|yaml| TypedConfigSnapshot::from_yaml_str(yaml).ok())
        .and_then(|parsed| parsed.effective_slurm()?.time.clone())
        .and_then(|raw| parse_slurm_time_limit(&raw).ok())
        .filter(|&seconds| seconds > 0)
}

fn stats_requested_memory_mib(snapshot: &StatsSnapshot) -> Option<u64> {
    if let Some(record) = snapshot.record.as_ref()
        && let Some(yaml) = record.config_snapshot_yaml.as_deref()
        && let Ok(parsed) = TypedConfigSnapshot::from_yaml_str(yaml)
        && let Some(slurm) = parsed.effective_slurm()
    {
        let nodes = slurm
            .nodes
            .filter(|&n| n > 0)
            .or_else(|| {
                snapshot
                    .host_facts
                    .as_ref()
                    .and_then(|h| h.node_count)
                    .filter(|&n| n > 0)
                    .map(u64::from)
            })
            .unwrap_or(1);
        if let Some(mem_raw) = slurm.mem.as_deref()
            && let Some(per_node_bytes) = parse_slurm_memory_request_bytes(mem_raw)
            && per_node_bytes > 0
        {
            return bytes_to_mib_rounded(per_node_bytes.saturating_mul(nodes));
        }
        if let Some(per_gpu_raw) = slurm.mem_per_gpu.as_deref()
            && let Some(per_gpu_bytes) = parse_slurm_memory_request_bytes(per_gpu_raw)
            && per_gpu_bytes > 0
        {
            let total_gpus = slurm
                .gpus
                .filter(|&g| g > 0)
                .map(u64::from)
                .or_else(|| {
                    slurm
                        .gpus_per_node
                        .filter(|&g| g > 0)
                        .map(|g| u64::from(g).saturating_mul(nodes))
                })
                .or_else(|| {
                    snapshot
                        .host_facts
                        .as_ref()
                        .map(|h| (h.gpus.len() as u64).saturating_mul(nodes))
                        .filter(|&g| g > 0)
                });
            if let Some(gpus) = total_gpus {
                return bytes_to_mib_rounded(per_gpu_bytes.saturating_mul(gpus));
            }
        }
    }
    let tres_mem = |map: &BTreeMap<String, String>| {
        map.get("mem")
            .or_else(|| map.get("memory"))
            .and_then(|raw| parse_memory_bytes(raw))
            .filter(|&bytes| bytes > 0)
    };
    if let Some(accounting) = snapshot.accounting.as_ref() {
        let from_req = accounting
            .rows
            .iter()
            .filter_map(|row| tres_mem(&row.req_tres_map))
            .max();
        let from_alloc = accounting
            .rows
            .iter()
            .filter_map(|row| tres_mem(&row.alloc_tres_map))
            .max();
        if let Some(bytes) = from_req.or(from_alloc) {
            return bytes_to_mib_rounded(bytes);
        }
    }
    snapshot
        .steps
        .iter()
        .filter_map(|step| tres_mem(&step.alloc_tres_map))
        .max()
        .and_then(bytes_to_mib_rounded)
}

fn scan_slurm_jsonl_peak_rss(path: &Path) -> Option<(u64, usize)> {
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return None;
    }
    let file = fs::File::open(path).ok()?;
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let mut per_tick: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new();
    let mut row_index = 0usize;
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(row) = serde_json::from_str::<SlurmRssLine>(trimmed) else {
                    continue;
                };
                let Some(bytes) = estimated_step_rss_bytes(
                    row.max_rss.as_deref(),
                    row.ave_rss.as_deref(),
                    row.ntasks.as_deref(),
                ) else {
                    continue;
                };
                let tick_key = row
                    .sampled_at
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("row-{row_index}"));
                let step_key = row
                    .step_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("step-{row_index}"));
                row_index += 1;
                per_tick
                    .entry(tick_key)
                    .or_default()
                    .entry(step_key)
                    .and_modify(|existing| *existing = (*existing).max(bytes))
                    .or_insert(bytes);
            }
            Err(_) => break,
        }
    }
    per_tick
        .values()
        .map(|steps| {
            let sum = steps.values().copied().fold(0u64, u64::saturating_add);
            (sum, steps.len())
        })
        .filter(|(sum, _)| *sum > 0)
        .max_by_key(|(sum, _)| *sum)
}

fn stats_peak_rss_mib(snapshot: &StatsSnapshot) -> Option<(u64, usize)> {
    let from_slurm = snapshot
        .metrics_dir
        .as_deref()
        .map(|dir| MetricsFile::Slurm.path_in(dir))
        .and_then(|path| scan_slurm_jsonl_peak_rss(&path));
    let from_accounting = snapshot
        .accounting
        .as_ref()
        .and_then(|acc| acc.summary.as_ref())
        .and_then(|sum| sum.max_rss_bytes)
        .filter(|&bytes| bytes > 0)
        .map(|bytes| (bytes, 1usize));
    let chosen = match (from_slurm, from_accounting) {
        (Some((sb, sc)), Some((ab, ac))) => {
            if ab > sb {
                Some((ab, ac))
            } else {
                Some((sb, sc))
            }
        }
        (Some(v), None) | (None, Some(v)) => Some(v),
        (None, None) => {
            let mut count = 0usize;
            let mut sum = 0u64;
            for step in &snapshot.steps {
                if let Some(bytes) = estimated_step_rss_bytes(
                    Some(&step.max_rss),
                    Some(&step.ave_rss),
                    Some(&step.ntasks),
                ) {
                    sum = sum.saturating_add(bytes);
                    count += 1;
                }
            }
            (sum > 0).then_some((sum, count))
        }
    };
    chosen.and_then(|(bytes, count)| bytes_to_mib_rounded(bytes).map(|mib| (mib, count)))
}

fn stats_total_gpu_memory_mib(
    snapshot: &StatsSnapshot,
    gpu_covers_allocation: bool,
) -> Option<u64> {
    if let Some(host) = snapshot.host_facts.as_ref() {
        let node_count = host.node_count.filter(|&n| n > 0).unwrap_or(1) as u64;
        if gpu_covers_allocation || node_count == 1 {
            let per_node: u64 = host.gpus.iter().filter_map(|g| g.memory_total_mib).sum();
            let total = per_node.saturating_mul(node_count);
            if total > 0 {
                return Some(total);
            }
        }
    }
    let gpu = snapshot.sampler.as_ref()?.gpu.as_ref()?;
    let from_nodes: u64 = gpu
        .nodes
        .iter()
        .filter_map(|node| node.memory_total_mib)
        .sum();
    if from_nodes > 0 {
        return Some(from_nodes);
    }
    let from_devices: u64 = gpu
        .gpus
        .iter()
        .filter(|d| {
            !d.device_kind
                .as_deref()
                .is_some_and(|k| k.eq_ignore_ascii_case("mig"))
        })
        .filter_map(|d| d.memory_total_mib.as_deref())
        .filter_map(|raw| raw.trim().parse::<u64>().ok())
        .sum();
    (from_devices > 0).then_some(from_devices)
}

fn stats_single_gpu_memory_mib(snapshot: &StatsSnapshot) -> Option<u64> {
    if let Some(host) = snapshot.host_facts.as_ref()
        && let Some(max_dev) = host.gpus.iter().filter_map(|g| g.memory_total_mib).max()
        && max_dev > 0
    {
        return Some(max_dev);
    }
    let gpu = snapshot.sampler.as_ref()?.gpu.as_ref()?;
    if let Some(max_dev) = gpu
        .gpus
        .iter()
        .filter(|d| {
            !d.device_kind
                .as_deref()
                .is_some_and(|k| k.eq_ignore_ascii_case("mig"))
        })
        .filter_map(|d| d.memory_total_mib.as_deref())
        .filter_map(|raw| raw.trim().parse::<u64>().ok())
        .max()
        && max_dev > 0
    {
        return Some(max_dev);
    }
    gpu.nodes
        .iter()
        .filter(|node| node.gpu_count > 0)
        .filter_map(|node| node.memory_total_mib.map(|tot| tot / node.gpu_count as u64))
        .max()
        .filter(|&per_gpu| per_gpu > 0)
}

fn write_requested_vs_used_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatsSnapshot,
    gpu_covers_allocation: bool,
    ctx: &StatsTextContext<'_>,
) -> io::Result<()> {
    let mut pairs: Vec<(&str, String)> = Vec::new();
    let sep = if style.unicode() { "—" } else { "--" };

    let wall_s = snapshot
        .phases
        .as_ref()
        .and_then(|phases| phases.conservation.wall_seconds_total)
        .or_else(|| snapshot.summary.as_ref().and_then(|s| s.wall_seconds))
        .filter(|&s| s > 0);
    if let (Some(wall_s), Some(req_s)) = (wall_s, stats_requested_walltime_s(snapshot)) {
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

    if let (Some((peak_mib, step_count)), Some(req_mib)) = (
        stats_peak_rss_mib(snapshot),
        stats_requested_memory_mib(snapshot),
    ) {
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

    if !ctx.cpu_only_job
        && let Some(summary) = snapshot.summary.as_ref()
    {
        let gpu_mem_row = if let (Some(peak_fleet_mib), Some(total_gpu_mib)) = (
            summary.peak_fleet_gpu_memory_mib,
            stats_total_gpu_memory_mib(snapshot, gpu_covers_allocation),
        ) {
            Some((peak_fleet_mib, total_gpu_mib, false))
        } else if let (Some(peak_device_mib), Some(single_gpu_mib)) = (
            summary.peak_gpu_memory_mib,
            stats_single_gpu_memory_mib(snapshot),
        ) {
            Some((peak_device_mib, single_gpu_mib, true))
        } else {
            None
        };
        if let Some((peak_mib, cap_mib, per_gpu_fallback)) = gpu_mem_row
            && cap_mib > 0
        {
            let pct = ((peak_mib as f64 / cap_mib as f64) * 100.0).round() as u64;
            let suffix = if per_gpu_fallback {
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
    }

    if pairs.is_empty() {
        return Ok(());
    }
    write_section(writer, style, "Requested vs used")?;
    write_kv_block(writer, style, 2, &pairs)
}

fn write_phase_telemetry_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &hpc_compose::job::PhaseTelemetryReport,
) -> io::Result<()> {
    let source_label = match report.source {
        hpc_compose::job::PhaseSourceKind::CanonicalBuiltin => "automatic",
        hpc_compose::job::PhaseSourceKind::Declared => "declared",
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
                        hpc_compose::job::format_uptime_pct_floor(r * 100.0, row.uncovered_seconds)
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
        (true, Some(wh)) => format!("phases add up to the run total ({})", format_wh_human(wh)),
        (true, None) => "phases add up to the run total".to_string(),
        (false, Some(wh)) => format!(
            "phase energy residual against run total ({})",
            format_wh_human(wh)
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

fn load_runtime_state_for_stats(
    snapshot: &StatsSnapshot,
) -> Option<hpc_compose::job::ServiceRuntimeStateFile> {
    let metrics_dir = snapshot.metrics_dir.as_deref()?;
    let job_dir = metrics_dir.parent()?;
    let candidates = [
        job_dir.join(crate::tracked_paths::STATE_FILE_NAME),
        job_dir
            .parent()
            .and_then(Path::parent)
            .map(|root| root.join(crate::tracked_paths::STATE_FILE_NAME))
            .unwrap_or_default(),
    ];
    for path in candidates {
        if path.as_os_str().is_empty() {
            continue;
        }
        if !fs::symlink_metadata(&path).is_ok_and(|meta| meta.file_type().is_file()) {
            continue;
        }
        if let Ok(raw) = fs::read_to_string(&path)
            && let Ok(state) = serde_json::from_str(&raw)
        {
            return Some(state);
        }
    }
    None
}

fn stats_work_end_unix(snapshot: &StatsSnapshot) -> Option<u64> {
    if let Some(phases) = snapshot.phases.as_ref() {
        if let Some(teardown_start) = phases
            .phases
            .iter()
            .find(|p| p.track == "main" && p.name == "teardown")
            .and_then(|p| p.start_unix)
        {
            return Some(teardown_start);
        }
        if let Some(active_end) = phases
            .phases
            .iter()
            .find(|p| p.track == "main" && p.name == "active_run")
            .and_then(|p| p.end_unix)
        {
            return Some(active_end);
        }
    }
    if let Some(state) = load_runtime_state_for_stats(snapshot) {
        let non_stopped_end = state
            .services
            .iter()
            .filter(|svc| svc.stop_reason.is_none())
            .filter_map(|svc| svc.finished_at)
            .max();
        if let Some(ts) = non_stopped_end {
            return Some(ts);
        }
        if let Some(ts) = state.job_finished_at {
            return Some(ts);
        }
        if let Some(ts) = state
            .services
            .iter()
            .filter_map(|svc| svc.finished_at)
            .max()
        {
            return Some(ts);
        }
    }
    None
}

fn sample_taken_at_or_after_work_end(
    snapshot: &StatsSnapshot,
    sampled_at: &str,
    work_end_unix: Option<u64>,
) -> bool {
    let Some(sample_ts) = crate::time_util::parse_rfc3339_utc_unix(sampled_at) else {
        return false;
    };
    if let Some(work_end) = work_end_unix {
        return sample_ts >= work_end;
    }
    snapshot.summary.as_ref().is_some_and(|summary| {
        summary.unobserved_tail_known && summary.unobserved_tail_seconds.unwrap_or(0) == 0
    })
}

fn write_sampler_telemetry(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatsSnapshot,
    sampler: &hpc_compose::job::SamplerSnapshot,
    terminal: bool,
    cpu_only_job: bool,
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
    let work_end_unix = terminal.then(|| stats_work_end_unix(snapshot)).flatten();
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

fn write_telemetry_summary_csv(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
    summary: &hpc_compose::job::RunTelemetrySummary,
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
        let pct =
            hpc_compose::job::format_uptime_pct_floor(ratio * 100.0, summary.uncovered_seconds);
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

fn write_phase_telemetry_csv(
    writer: &mut impl Write,
    job_id: &str,
    report: &hpc_compose::job::PhaseTelemetryReport,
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
                    .map(hpc_compose::job::format_coverage_ratio)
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

pub(crate) fn write_stats_snapshot_jsonl(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
) -> io::Result<()> {
    write_jsonl_record(
        writer,
        &serde_json::json!({
            "record_type": "summary",
            "job_id": snapshot.job_id,
            "scheduler_state": snapshot.scheduler.state,
            "scheduler_source": scheduler_source_label(snapshot.scheduler.source),
            "stats_source": snapshot.source,
            "available": snapshot.available,
            "reason": snapshot.reason,
            "metrics_dir": snapshot.metrics_dir,
            "attempt": snapshot.attempt,
            "is_resume": snapshot.is_resume,
            "resume_dir": snapshot.resume_dir,
            "first_failure": snapshot.first_failure,
            "accounting": snapshot.accounting,
        }),
    )?;
    if let Some(accounting) = &snapshot.accounting {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "accounting_summary",
                "job_id": snapshot.job_id,
                "available": accounting.available,
                "reason": accounting.reason,
                "source": accounting.source,
                "summary": accounting.summary,
            }),
        )?;
        for row in &accounting.rows {
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "accounting_row",
                    "job_id": snapshot.job_id,
                    "row": row,
                }),
            )?;
        }
    }
    if let Some(host_facts) = &snapshot.host_facts {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "host_facts",
                "job_id": snapshot.job_id,
                "host_facts": host_facts,
            }),
        )?;
    }
    if let Some(summary) = &snapshot.summary {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "telemetry_summary",
                "job_id": snapshot.job_id,
                "summary": summary,
            }),
        )?;
    }
    if let Some(phases) = &snapshot.phases {
        for row in &phases.phases {
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "phase",
                    "job_id": snapshot.job_id,
                    "phase": row,
                }),
            )?;
        }
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "phase_conservation",
                "job_id": snapshot.job_id,
                "source": phases.source,
                "sampler_interval_seconds": phases.sampler_interval_seconds,
                "conservation": phases.conservation,
            }),
        )?;
    }
    for note in &snapshot.notes {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "note",
                "job_id": snapshot.job_id,
                "message": note,
            }),
        )?;
    }
    if let Some(watchdog) = &snapshot.watchdog {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "watchdog",
                "job_id": snapshot.job_id,
                "watchdog": watchdog,
            }),
        )?;
        for observation in &watchdog.observations {
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "watchdog_observation",
                    "job_id": snapshot.job_id,
                    "observation": observation,
                }),
            )?;
        }
    }
    if let Some(sampler) = &snapshot.sampler {
        for collector in &sampler.collectors {
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "collector",
                    "job_id": snapshot.job_id,
                    "name": collector.name,
                    "enabled": collector.enabled,
                    "available": collector.available,
                    "note": collector.note,
                    "last_sampled_at": collector.last_sampled_at,
                    "coverage": collector.coverage,
                }),
            )?;
        }
        if let Some(gpu) = &sampler.gpu {
            for device in &gpu.gpus {
                write_jsonl_record(
                    writer,
                    &serde_json::json!({
                        "record_type": "gpu_device",
                        "job_id": snapshot.job_id,
                        "sampled_at": gpu.sampled_at,
                        "device": device,
                    }),
                )?;
            }
            for process in &gpu.processes {
                write_jsonl_record(
                    writer,
                    &serde_json::json!({
                        "record_type": "gpu_process",
                        "job_id": snapshot.job_id,
                        "sampled_at": gpu.sampled_at,
                        "process": process,
                    }),
                )?;
            }
        }
        if let Some(cpu) = &sampler.cpu {
            for node in &cpu.nodes {
                write_jsonl_record(
                    writer,
                    &serde_json::json!({
                        "record_type": "cpu_node",
                        "job_id": snapshot.job_id,
                        "sampled_at": cpu.sampled_at,
                        "node": node,
                    }),
                )?;
            }
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "cpu_summary",
                    "job_id": snapshot.job_id,
                    "sampled_at": cpu.sampled_at,
                    "summary": cpu.summary,
                }),
            )?;
        }
    }
    for step in &snapshot.steps {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "step",
                "job_id": snapshot.job_id,
                "scheduler_state": snapshot.scheduler.state,
                "scheduler_source": scheduler_source_label(snapshot.scheduler.source),
                "stats_source": snapshot.source,
                "step": step,
            }),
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

fn write_jsonl_record(writer: &mut impl Write, value: &serde_json::Value) -> io::Result<()> {
    serde_json::to_writer(&mut *writer, value).map_err(io::Error::other)?;
    writeln!(writer)
}

/// Rounds numeric telemetry strings (such as temperature `55.64` or power
/// `113.01`) to one decimal place for human-readable tables (`CLI-19`),
/// leaving non-numeric labels intact.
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

#[cfg(test)]
mod tests {
    use super::*;
    use hpc_compose::job::{
        StatsOptions, build_stats_snapshot_from_record_bounded,
        load_submission_record_from_archive_root,
    };

    fn load_archived_snapshot(job_id: &str) -> StatsSnapshot {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
        let record = load_submission_record_from_archive_root(&root, Some(job_id))
            .expect("load fixture record");
        let options = StatsOptions {
            summary: true,
            by_phase: true,
            ..StatsOptions::default()
        };
        let canon_root = fs::canonicalize(&root).expect("canonical fixture root");
        build_stats_snapshot_from_record_bounded(record, &options, true, Some(&canon_root))
            .expect("build archived stats snapshot")
    }

    #[test]
    fn stats_text_prints_requested_vs_used_with_early_finish_note_for_job_205() {
        let snapshot = load_archived_snapshot("205");
        let mut out = Vec::new();
        write_stats_snapshot_with_context(
            &mut out,
            &StyleContext::for_test(false, true),
            &snapshot,
            &StatsTextContext::default(),
        )
        .expect("write stats");
        let text = String::from_utf8(out).expect("utf8");
        assert!(text.contains("\nRequested vs used:\n"), "{text}");
        assert!(
            text.contains("2m 07s of 30m (7%) — Ended 27m 53s before the 30m limit"),
            "{text}"
        );
        assert!(
            text.contains("21.5 of 48.0 GiB peak (45%; sum of 2 concurrent step peaks)"),
            "{text}"
        );
        assert!(text.contains("20.5 of 24.0 GiB (86%)"), "{text}");

        // ASCII terminal style uses `--` instead of Unicode em-dash.
        let mut ascii_out = Vec::new();
        write_stats_snapshot_with_context(
            &mut ascii_out,
            &StyleContext::plain(),
            &snapshot,
            &StatsTextContext::default(),
        )
        .expect("write ascii stats");
        let ascii_text = String::from_utf8(ascii_out).expect("utf8");
        assert!(
            ascii_text.contains("2m 07s of 30m (7%) -- Ended 27m 53s before the 30m limit"),
            "{ascii_text}"
        );
    }

    #[test]
    fn stats_requested_vs_used_handles_timeout_running_windowed_and_preserves_json_csv() {
        let mut snapshot = load_archived_snapshot("205");
        snapshot.scheduler.state = "TIMEOUT".to_string();
        snapshot.scheduler.terminal = true;
        snapshot.scheduler.failed = true;
        if let Some(summary) = snapshot.summary.as_mut() {
            summary.wall_seconds = Some(1_800);
        }
        if let Some(phases) = snapshot.phases.as_mut() {
            phases.conservation.wall_seconds_total = Some(1_800);
        }
        let mut timeout_out = Vec::new();
        write_stats_snapshot_with_context(
            &mut timeout_out,
            &StyleContext::plain(),
            &snapshot,
            &StatsTextContext::default(),
        )
        .expect("timeout stats");
        let timeout_text = String::from_utf8(timeout_out).expect("utf8");
        assert!(
            timeout_text.contains("30m of 30m (100%) -- Hit the time limit"),
            "{timeout_text}"
        );

        // Running job omits "Ended ... before the ... limit".
        snapshot.scheduler.state = "RUNNING".to_string();
        snapshot.scheduler.terminal = false;
        snapshot.scheduler.failed = false;
        if let Some(summary) = snapshot.summary.as_mut() {
            summary.wall_seconds = Some(127);
        }
        if let Some(phases) = snapshot.phases.as_mut() {
            phases.conservation.wall_seconds_total = Some(127);
        }
        let mut running_out = Vec::new();
        write_stats_snapshot_with_context(
            &mut running_out,
            &StyleContext::plain(),
            &snapshot,
            &StatsTextContext::default(),
        )
        .expect("running stats");
        let running_text = String::from_utf8(running_out).expect("utf8");
        assert!(
            running_text.contains("2m 07s of 30m (7%)"),
            "{running_text}"
        );
        assert!(!running_text.contains("Ended "), "{running_text}");

        // Windowed mode omits Requested vs used completely.
        let mut win_out = Vec::new();
        write_stats_snapshot_with_context(
            &mut win_out,
            &StyleContext::plain(),
            &snapshot,
            &StatsTextContext {
                windowed: true,
                ..StatsTextContext::default()
            },
        )
        .expect("windowed stats");
        let win_text = String::from_utf8(win_out).expect("utf8");
        assert!(!win_text.contains("Requested vs used:"), "{win_text}");

        // JSON serialization stays unchanged.
        let json = serde_json::to_value(&snapshot).expect("json");
        assert_eq!(json["job_id"], "205");
        assert!(json.get("requested_vs_used").is_none());
    }
}
