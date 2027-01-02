//! Artifact export report text renderer for `hpc-compose artifacts`.

use std::io::{self, Write};

use crate::job::ArtifactExportReport;
use crate::term;

use super::super::common::yes_no;

pub(crate) fn print_artifact_export_report(report: &ArtifactExportReport) -> io::Result<()> {
    write_artifact_export_report(&mut io::stdout(), report)
}

pub(in crate::output) fn write_artifact_export_report(
    writer: &mut impl Write,
    report: &ArtifactExportReport,
) -> io::Result<()> {
    writeln!(
        writer,
        "{}",
        term::styled_label("job id", &report.record.job_id)
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("manifest", &report.manifest_path.display().to_string())
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("payload dir", &report.payload_dir.display().to_string())
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("export dir", &report.export_dir.display().to_string())
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("collect policy", &report.manifest.collect_policy)
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("job outcome", &report.manifest.job_outcome)
    )?;
    if let Some(attempt) = report.manifest.attempt {
        writeln!(writer, "attempt: {attempt}")?;
    }
    if let Some(is_resume) = report.manifest.is_resume {
        writeln!(writer, "is resume: {}", yes_no(is_resume))?;
    }
    if let Some(resume_dir) = &report.manifest.resume_dir {
        writeln!(writer, "resume dir: {}", resume_dir.display())?;
    }
    writeln!(
        writer,
        "declared patterns: {}",
        report.manifest.declared_source_patterns.len()
    )?;
    writeln!(
        writer,
        "matched source paths: {}",
        report.manifest.matched_source_paths.len()
    )?;
    writeln!(
        writer,
        "selected bundles: {}",
        report.selected_bundles.join(",")
    )?;
    writeln!(writer, "bundle reports: {}", report.bundles.len())?;
    writeln!(writer, "exported paths: {}", report.exported_paths.len())?;
    for warning in &report.warnings {
        writeln!(writer, "warning: {warning}")?;
    }
    for bundle in &report.bundles {
        writeln!(
            writer,
            "bundle '{}': exported={} provenance={} checksum={}{}",
            bundle.name,
            bundle.exported_paths.len(),
            bundle.provenance_path.display(),
            bundle.checksum_path.display(),
            match &bundle.tarball_path {
                Some(path) => format!(" tarball={}", path.display()),
                None => String::new(),
            }
        )?;
        for warning in &bundle.warnings {
            writeln!(writer, "bundle warning '{}': {warning}", bundle.name)?;
        }
    }
    for path in &report.exported_paths {
        writeln!(writer, "exported: {}", path.display())?;
    }
    Ok(())
}
