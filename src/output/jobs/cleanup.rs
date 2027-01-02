//! Cleanup and deep-cleanup report text renderer for `hpc-compose clean`.

use std::io::{self, Write};

use crate::job::{CleanupReport, DeepCleanupDetails};
use crate::memory::format_binary_bytes;
use crate::term;

use super::super::common::yes_no;
use super::inventory::runtime_presence_label;

pub(crate) fn print_cleanup_report(report: &CleanupReport, disk_usage: bool) -> io::Result<()> {
    write_cleanup_report(&mut io::stdout(), report, disk_usage)
}

pub(in crate::output) fn write_cleanup_report(
    writer: &mut impl Write,
    report: &CleanupReport,
    disk_usage: bool,
) -> io::Result<()> {
    writeln!(
        writer,
        "{}",
        term::styled_label("compose file", &report.compose_file.display().to_string())
    )?;
    writeln!(writer, "{}", term::styled_label("mode", &report.mode))?;
    writeln!(
        writer,
        "{}",
        term::styled_label("dry run", yes_no(report.dry_run))
    )?;
    writeln!(
        writer,
        "effective latest before: {}",
        report.latest_job_id_before.as_deref().unwrap_or("<none>")
    )?;
    if let Some(job_id) = report.latest_pointer_job_id_before.as_deref() {
        writeln!(writer, "pointer before: {job_id}")?;
    }
    writeln!(
        writer,
        "effective latest after: {}",
        report.latest_job_id_after.as_deref().unwrap_or("<none>")
    )?;
    writeln!(writer, "selected jobs: {}", report.removed_job_ids.len())?;
    if !report.removed_job_ids.is_empty() {
        writeln!(writer, "selected ids: {}", report.removed_job_ids.join(","))?;
    }
    if !report.kept_job_ids.is_empty() {
        writeln!(writer, "kept ids: {}", report.kept_job_ids.join(","))?;
    }
    if disk_usage {
        writeln!(
            writer,
            "total bytes reclaimed: {}",
            format_binary_bytes(report.total_bytes_reclaimed.unwrap_or(0))
        )?;
    }
    if report.removed_job_ids.is_empty() {
        writeln!(writer, "no tracked jobs matched cleanup criteria")?;
    } else {
        let action = if report.dry_run {
            "would remove"
        } else {
            "removed"
        };
        for job in report.jobs.iter().filter(|job| job.selected) {
            write!(
                writer,
                "{} {} submit_dir={} runtime={}",
                action,
                job.inventory.job_id,
                job.inventory.submit_dir.display(),
                runtime_presence_label(
                    job.inventory.runtime_job_root_present,
                    job.inventory.legacy_runtime_job_root_present,
                )
            )?;
            if disk_usage {
                write!(
                    writer,
                    " size={}",
                    format_binary_bytes(job.bytes_reclaimed.unwrap_or(0))
                )?;
            }
            writeln!(writer)?;
        }
    }
    if let Some(deep) = &report.deep {
        write_deep_cleanup_details(writer, report, deep, disk_usage)?;
    }
    Ok(())
}

fn write_deep_cleanup_details(
    writer: &mut impl Write,
    report: &CleanupReport,
    deep: &DeepCleanupDetails,
    disk_usage: bool,
) -> io::Result<()> {
    writeln!(writer, "{}", term::styled_section_header("Deep cleanup:"))?;
    writeln!(
        writer,
        "{}",
        term::styled_label("cache dir", &deep.cache_dir.display().to_string())
    )?;
    let action = if report.dry_run {
        "would remove"
    } else {
        "removed"
    };

    let selected_orphans = deep
        .orphan_runtime_dirs
        .iter()
        .filter(|entry| entry.selected)
        .collect::<Vec<_>>();
    writeln!(
        writer,
        "{} orphan runtime dirs: {}",
        action,
        selected_orphans.len()
    )?;
    for entry in selected_orphans {
        write!(
            writer,
            "  {} job_id={} reason={}",
            entry.path.display(),
            entry.job_id,
            entry.reason
        )?;
        if disk_usage {
            write!(
                writer,
                " size={}",
                format_binary_bytes(entry.bytes_reclaimed.unwrap_or(0))
            )?;
        }
        writeln!(writer)?;
    }
    Ok(())
}
