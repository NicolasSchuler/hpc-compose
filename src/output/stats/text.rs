//! Human-readable text renderers for `hpc-compose stats` headers, Slurm steps,
//! accounting rollups, and host facts.

use std::io::{self, Write};

use crate::job::{AccountingSnapshot, HostFacts, StatsSnapshot, collector_coverage_summaries};
use crate::memory::{format_binary_bytes, parse_memory_bytes};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;

use super::super::common::yes_no;
use super::super::jobs::write_report_notes;
use super::super::layout::{
    PLACEHOLDER, format_decimal, format_human_timestamp, write_empty_state, write_kv_block,
    write_section, write_verdict_line,
};
use super::super::status::{
    scheduler_source_text, write_telemetry_coverage_warnings, write_watchdog_snapshot,
};
use super::super::table::{Cell, Column, Shrink, Table};
use super::telemetry::{
    write_phase_telemetry_report, write_requested_vs_used_summary, write_sampler_telemetry,
    write_telemetry_rollup_summary,
};
use super::{StatsTextContext, optional_stats_cell, stats_cell};

pub(super) fn format_step_memory(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return PLACEHOLDER.to_string();
    }
    parse_memory_bytes(trimmed)
        .map(format_binary_bytes)
        .unwrap_or_else(|| trimmed.to_string())
}

pub(super) fn parse_slurm_elapsed_seconds(raw: &str) -> Option<u64> {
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

pub(super) fn format_step_cpu_time(raw: &str) -> String {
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
pub(super) fn stats_note_duplicates_reason(note: &str, reason: Option<&str>) -> bool {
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
pub(in crate::output) fn write_stats_snapshot(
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

pub(in crate::output) fn write_stats_snapshot_with_context(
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
            ctx.archive_boundary,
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

pub(super) fn write_accounting_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    accounting: &AccountingSnapshot,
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

pub(super) fn write_host_facts_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    host: &HostFacts,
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
