//! Job inventory, cleanup, pairwise/spec diff, and N-way comparison matrix
//! output formatters.

mod cleanup;
mod diff;
mod inventory;
mod matrix;

#[cfg(test)]
mod tests;

use std::io::{self, Write};

use crate::cli::CsvOutputFormat;
use crate::term::StyleContext;

use super::layout::sanitize_inline;

pub(crate) use cleanup::print_cleanup_report;
#[cfg(test)]
pub(super) use cleanup::write_cleanup_report;
#[cfg(test)]
pub(super) use diff::write_job_diff_report;
pub(crate) use diff::{
    print_job_diff_markdown, print_job_diff_report, print_spec_diff_markdown,
    print_spec_diff_report,
};
pub(super) use inventory::lineage_relation_label;
pub(crate) use inventory::print_job_inventory_scan_with_total;
#[cfg(test)]
pub(crate) use inventory::{InventoryView, print_job_inventory_scan};
#[cfg(test)]
pub(super) use inventory::{runtime_presence_label, write_job_inventory_scan};
#[cfg(test)]
pub(super) use matrix::write_job_matrix_report;
pub(crate) use matrix::{job_matrix_csv, print_job_matrix_markdown, print_job_matrix_report};

/// Maximum number of `config` rows rendered in text diffs before the rest are
/// summarized; csv/json are uncapped.
const DIFF_CONFIG_TEXT_CAP: usize = 25;
/// Display value for a field that is absent on one side of a diff.
const DIFF_MISSING: &str = "<missing>";

pub(crate) fn resolve_diff_matrix_format(format: Option<CsvOutputFormat>) -> CsvOutputFormat {
    format.unwrap_or(CsvOutputFormat::Text)
}

fn write_truncation_note(
    writer: &mut impl Write,
    style: &StyleContext,
    noun: &str,
    total: usize,
    cap: usize,
    detail_flag: &str,
) -> io::Result<()> {
    if total > cap {
        writeln!(
            writer,
            "  {}",
            style.muted(&format!(
                "... {} more {noun} changes; use {detail_flag} for full detail",
                total - cap
            ))
        )?;
    }
    Ok(())
}

/// Report notes are part of the command's result (they also appear in JSON),
/// so they stay on stdout, muted, after the main content.
pub(super) fn write_report_notes(
    writer: &mut impl Write,
    style: &StyleContext,
    notes: &[String],
) -> io::Result<()> {
    if notes.is_empty() {
        return Ok(());
    }
    writeln!(writer)?;
    for note in notes {
        writeln!(writer, "{}", style.muted(&format!("note: {note}")))?;
    }
    Ok(())
}

fn write_report_notes_markdown(writer: &mut impl Write, notes: &[String]) -> io::Result<()> {
    if notes.is_empty() {
        return Ok(());
    }
    writeln!(writer)?;
    writeln!(writer, "## Notes")?;
    writeln!(writer)?;
    for note in notes {
        writeln!(writer, "- {}", sanitize_inline(note))?;
    }
    Ok(())
}
