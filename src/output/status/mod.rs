//! Status, scheduler, watchdog, verification, and log-file renderers for
//! `hpc-compose status`, plus submodules for `ps`, `events`, and `artifacts`.

mod artifacts;
mod events;
mod ps;

use std::collections::BTreeSet;
use std::io::{self, Write};
use std::path::Path;

use crate::job::{
    CollectorCoverageSummary, QueueDiagnostics, SchedulerSource, StatusSnapshot,
    StatusVerificationReport, WatchdogSnapshot, WatchdogStatus, scheduler_source_label,
    telemetry_coverage_warnings,
};
use crate::spec::WatchdogAction;
use crate::term::StyleContext;
use crate::time_util::format_duration_human;

use super::common::yes_no;
use super::hints::{DiagnosisContext, write_run_diagnosis};
use super::jobs::lineage_relation_label;
use super::layout::{
    PLACEHOLDER, format_age_seconds, write_empty_state, write_kv_block, write_section,
    write_verdict_line,
};
use super::table::{Cell, Column, Shrink, Table};

pub(crate) use artifacts::print_artifact_export_report;
#[cfg(test)]
pub(super) use artifacts::write_artifact_export_report;
pub(crate) use events::print_events_report;
#[cfg(test)]
pub(super) use events::write_events_report;
pub(crate) use ps::print_ps_snapshot;
#[cfg(test)]
pub(super) use ps::{
    exit_code_cell_for_service, readiness_cell, write_array_status, write_ps_snapshot,
};

/// Prints `status`. With `diagnosis_context` (the `-f`/`--profile` arguments to
/// repeat in suggestions) a failed or queued run gets a `Diagnosis:` section;
/// `debug` passes `None` because it leads with its own diagnosis.
#[cfg(test)]
pub(crate) fn print_status_snapshot(
    snapshot: &StatusSnapshot,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    print_status_view(
        snapshot,
        diagnosis_context,
        StatusView {
            archive: matches!(diagnosis_context, Some(DiagnosisContext::Archive(_))),
            details: true,
            logs: true,
            cwd: None,
        },
    )
}

/// Where the scheduler state came from, in the words of the verdict line.
pub(super) fn scheduler_source_text(source: SchedulerSource, terminal: bool) -> &'static str {
    if source == SchedulerSource::LocalOnly && terminal {
        "from saved files; Slurm not asked"
    } else {
        scheduler_source_label(source)
    }
}

/// How much of a tracked job the `status` text shows.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct StatusView<'a> {
    /// The job comes from an exported archive, so a missing log was left out
    /// of the export rather than not created yet.
    pub(crate) archive: bool,
    /// `-v`: also the paths and the script hash of the submission.
    pub(crate) details: bool,
    /// List the log files. `debug` prints their last lines instead.
    pub(crate) logs: bool,
    /// Log paths below this directory are shown relative to it.
    pub(crate) cwd: Option<&'a Path>,
}

/// Prints `status` as described by `view`.
pub(crate) fn print_status_view(
    snapshot: &StatusSnapshot,
    diagnosis_context: Option<DiagnosisContext<'_>>,
    view: StatusView<'_>,
) -> io::Result<()> {
    write_status_view(
        &mut io::stdout(),
        &StyleContext::stdout(),
        snapshot,
        diagnosis_context,
        view,
    )
}

#[cfg(test)]
pub(super) fn write_status_snapshot(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatusSnapshot,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    let view = StatusView {
        archive: matches!(diagnosis_context, Some(DiagnosisContext::Archive(_))),
        details: true,
        logs: true,
        cwd: None,
    };
    write_status_view(writer, style, snapshot, diagnosis_context, view)
}

pub(super) fn write_status_view(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatusSnapshot,
    diagnosis_context: Option<DiagnosisContext<'_>>,
    view: StatusView<'_>,
) -> io::Result<()> {
    let attempt = snapshot.attempt.map(|attempt| format!("attempt {attempt}"));
    write_verdict_line(
        writer,
        style,
        &snapshot.record.job_id,
        &snapshot.scheduler.state,
        Some(scheduler_source_text(
            snapshot.scheduler.source,
            snapshot.scheduler.terminal,
        )),
        attempt.as_deref(),
    )?;
    write_scheduler_details(
        writer,
        style,
        snapshot.scheduler.detail.as_deref(),
        // Once a job has ended, when it was eligible and started is history.
        snapshot
            .queue_diagnostics
            .as_ref()
            .filter(|_| view.details || !snapshot.scheduler.terminal),
    )?;
    if let Some(diagnosis_context) = diagnosis_context {
        write_run_diagnosis(
            writer,
            style,
            snapshot.scheduler.attributed_state(),
            snapshot.failed_service(),
            snapshot.queue_diagnostics.as_ref(),
            &snapshot.record.job_id,
            diagnosis_context,
        )?;
    }
    let watchdog_coverage = snapshot
        .watchdog
        .as_ref()
        .map(|watchdog| watchdog.telemetry_coverage.as_slice())
        .unwrap_or_default();
    write_telemetry_coverage_warnings(
        writer,
        style,
        &[snapshot.telemetry_coverage.as_slice(), watchdog_coverage],
    )?;
    if let Some(verification) = &snapshot.verification {
        write_status_verification(writer, style, verification)?;
    }
    // Hide pending/idle watchdog noise on terminal jobs (especially archived
    // runs where the watchdog never had anything to trigger on).
    if let Some(watchdog) = &snapshot.watchdog
        && (!snapshot.scheduler.terminal || !watchdog.observations.is_empty())
    {
        write_watchdog_snapshot(writer, style, watchdog)?;
    }
    ps::write_status_services(writer, style, snapshot)?;
    if let Some(array) = &snapshot.array {
        ps::write_array_status(writer, style, array)?;
    }

    let mut runtime = Vec::new();
    if view.details {
        runtime.extend([
            (
                "compose file",
                snapshot.record.compose_file.display().to_string(),
            ),
            ("script", snapshot.record.script_path.display().to_string()),
            ("cache dir", snapshot.record.cache_dir.display().to_string()),
            ("log dir", snapshot.log_dir.display().to_string()),
        ]);
    }
    if let Some(is_resume) = snapshot.is_resume {
        runtime.push(("resumed", yes_no(is_resume).to_string()));
    }
    if let Some(resume_dir) = &snapshot.resume_dir {
        runtime.push(("resume dir", resume_dir.display().to_string()));
    }
    if view.details
        && let Some(sha) = &snapshot.record.script_sha256
    {
        let short: String = sha.chars().take(12).collect();
        runtime.push(("script sha256", short));
    }
    if let Some(lineage) = &snapshot.record.lineage {
        runtime.push((
            "lineage",
            format!(
                "{} of job {} (root {})",
                lineage_relation_label(lineage.relation),
                lineage.parent_job_id,
                lineage.root_job_id
            ),
        ));
    }
    if !runtime.is_empty() {
        write_section(writer, style, "Runtime")?;
        write_kv_block(writer, style, 2, &runtime)?;
    }
    if view.logs {
        write_log_files(writer, style, snapshot, view)?;
    }
    Ok(())
}

/// Context explaining why a log file or directory is absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LogAbsenceState {
    archive: bool,
    job_ended: bool,
}

/// Observation of a single log file's presence and last-modified age.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LogFilePresence {
    present: bool,
    updated_age_seconds: Option<u64>,
}

/// Lists the batch log and the service logs, or says once that there are none.
fn write_log_files(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatusSnapshot,
    view: StatusView<'_>,
) -> io::Result<()> {
    let absence = LogAbsenceState {
        archive: view.archive,
        job_ended: snapshot.scheduler.terminal,
    };
    let batch = &snapshot.batch_log;
    if !batch.present
        && !snapshot.services.iter().any(|service| service.present)
        && (!view.details || view.archive)
    {
        return write_no_logs_for_state(writer, style, absence);
    }
    write_section(writer, style, "Logs")?;
    let mut logs = Table::new(vec![
        Column::new(""),
        Column::new("").shrink(Shrink::Middle),
        Column::new(""),
    ])
    .indent(2);
    let mut push = |name: Cell, path: &Path, presence: LogFilePresence| {
        let path = view.cwd.map_or_else(
            || path.display().to_string(),
            |cwd| crate::path_util::relative_display_path(path, cwd),
        );
        logs.push_row(vec![
            name,
            Cell::plain(path),
            Cell::muted(log_freshness(presence, absence)),
        ]);
    };
    push(
        Cell::muted("batch"),
        &batch.path,
        LogFilePresence {
            present: batch.present,
            updated_age_seconds: batch.updated_age_seconds,
        },
    );
    for service in ps::ordered_service_rows(&snapshot.record, &snapshot.services) {
        push(
            Cell::plain(service.service_name.as_str()),
            &service.path,
            LogFilePresence {
                present: service.present,
                updated_age_seconds: service.updated_age_seconds,
            },
        );
    }
    logs.write(writer, style)
}

/// The one line for a job without any log file.
pub(crate) fn write_no_logs(
    writer: &mut impl Write,
    style: &StyleContext,
    archive: bool,
    job_ended: bool,
) -> io::Result<()> {
    write_no_logs_for_state(writer, style, LogAbsenceState { archive, job_ended })
}

fn write_no_logs_for_state(
    writer: &mut impl Write,
    style: &StyleContext,
    absence: LogAbsenceState,
) -> io::Result<()> {
    let text = if absence.archive {
        "not part of this export (add them with `jobs export --include-logs`)"
    } else if absence.job_ended {
        "none found"
    } else {
        "none yet"
    };
    writeln!(writer)?;
    writeln!(writer, "{}  {}", style.heading("Logs:"), style.muted(text))
}

/// Human freshness of a log file: `updated 3m ago`, or why it is missing.
fn log_freshness(presence: LogFilePresence, absence: LogAbsenceState) -> String {
    match (presence.present, presence.updated_age_seconds) {
        (true, Some(seconds)) => format!("updated {}", format_age_seconds(seconds)),
        (true, None) => "present".to_string(),
        (false, _) if absence.archive => "not exported".to_string(),
        (false, _) if absence.job_ended => "not found".to_string(),
        (false, _) => "not created yet".to_string(),
    }
}

/// Writes the optional `Scheduler:` section (scheduler note and queue
/// diagnostics). Omitted entirely when there is nothing beyond the verdict.
fn write_scheduler_details(
    writer: &mut impl Write,
    style: &StyleContext,
    detail: Option<&str>,
    queue: Option<&QueueDiagnostics>,
) -> io::Result<()> {
    let mut pairs: Vec<(&str, String)> = Vec::new();
    if let Some(detail) = detail {
        pairs.push(("note", detail.to_string()));
    }
    if let Some(queue) = queue {
        if let Some(reason) = &queue.pending_reason {
            pairs.push(("pending reason", style.warning(reason)));
        }
        if let Some(eligible_time) = &queue.eligible_time {
            pairs.push(("eligible time", eligible_time.clone()));
        }
        if let Some(start_time) = &queue.start_time {
            pairs.push(("start time", start_time.clone()));
        }
    }
    if pairs.is_empty() {
        return Ok(());
    }
    write_section(writer, style, "Scheduler")?;
    write_kv_block(writer, style, 2, &pairs)
}

pub(super) fn write_watchdog_snapshot(
    writer: &mut impl Write,
    style: &StyleContext,
    watchdog: &WatchdogSnapshot,
) -> io::Result<()> {
    if !watchdog.enabled {
        return Ok(());
    }
    write_section(writer, style, "Watchdog")?;
    if watchdog.observations.is_empty() {
        return match watchdog.status {
            WatchdogStatus::Warning => writeln!(
                writer,
                "  {} {}",
                style.warning(style.glyph_warn()),
                style.warning(&watchdog.message)
            ),
            _ => writeln!(writer, "  {}", watchdog.message),
        };
    }
    let status = match watchdog.status.as_str() {
        "warning" => style.warning("warning"),
        "ok" => style.success("ok"),
        other => other.to_string(),
    };
    let action = match watchdog.action {
        WatchdogAction::Warn => "warn",
        WatchdogAction::Cancel => "cancel",
    };
    write_kv_block(
        writer,
        style,
        2,
        &[
            (
                "status",
                format!(
                    "{status}  action={action} grace={}",
                    format_duration_human(watchdog.grace_period_seconds)
                ),
            ),
            ("message", watchdog.message.clone()),
        ],
    )?;
    for observation in &watchdog.observations {
        let percent = |value: Option<f64>| {
            value.map_or_else(|| PLACEHOLDER.to_string(), |value| format!("{value:.1}%"))
        };
        writeln!(
            writer,
            "  {}: {} status={} observed={}/{} samples={} mean_compute={} max_compute={} memory={} signal={}",
            format!("{:?}", observation.resource).to_ascii_lowercase(),
            observation.classification.as_str(),
            observation.status.as_str(),
            format_duration_human(observation.observed_seconds),
            format_duration_human(observation.window_seconds),
            observation.sample_count,
            percent(observation.mean_compute_pct),
            percent(observation.max_compute_pct),
            percent(observation.memory_resident_pct),
            observation.memory_signal.as_deref().unwrap_or(PLACEHOLDER)
        )?;
        writeln!(writer, "    {}", style.muted(&observation.message))?;
    }
    Ok(())
}

pub(super) fn write_telemetry_coverage_warnings(
    writer: &mut impl Write,
    style: &StyleContext,
    coverage_groups: &[&[CollectorCoverageSummary]],
) -> io::Result<()> {
    let mut written = BTreeSet::new();
    for coverage in coverage_groups {
        for warning in telemetry_coverage_warnings(coverage) {
            if written.insert(warning.clone()) {
                if written.len() == 1 {
                    writeln!(writer)?;
                }
                writeln!(
                    writer,
                    "{} {}",
                    style.warning(style.glyph_warn()),
                    style.warning(&warning)
                )?;
            }
        }
    }
    Ok(())
}

fn write_status_verification(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &StatusVerificationReport,
) -> io::Result<()> {
    write_section(writer, style, "Verification")?;
    let state = if report.errors > 0 {
        style.danger("drift detected")
    } else if report.warnings > 0 {
        style.warning("warnings")
    } else {
        style.success("ok")
    };
    write_kv_block(
        writer,
        style,
        2,
        &[(
            "state",
            format!(
                "{state} (errors: {}, warnings: {})",
                report.errors, report.warnings
            ),
        )],
    )?;
    if report.checks.is_empty() {
        return write_empty_state(writer, style, 2, "no verification checks ran");
    }
    for check in &report.checks {
        let tag = format!("[{}:{}]", check.severity, check.status);
        let tag = match check.severity.as_str() {
            "error" => style.danger(&tag),
            "warning" => style.warning(&tag),
            _ => style.muted(&tag),
        };
        writeln!(writer, "  {tag} {}", check.summary)?;
        if let Some(detail) = &check.detail {
            writeln!(writer, "    {} {detail}", style.muted("detail:"))?;
        }
        if let Some(suggestion) = &check.suggestion {
            writeln!(writer, "    {} {suggestion}", style.muted("next:"))?;
        }
    }
    Ok(())
}
