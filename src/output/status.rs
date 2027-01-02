//! Status, process (`ps`), watchdog, verification, array, lifecycle event,
//! and artifact-export output formatters.

use std::collections::BTreeSet;
use std::io::{self, Write};
use std::path::Path;

use hpc_compose::job::{
    ArtifactExportReport, PsSnapshot, StatusSnapshot, StatusVerificationReport, WatchdogSnapshot,
    WatchdogStatus, scheduler_source_label, telemetry_coverage_warnings,
};
use hpc_compose::term::{self, StyleContext};

use crate::time_util::format_duration_human;

use super::common::yes_no;
use super::hints::{
    DiagnosisContext, diagnose_tracked_run, diagnosis_next_command_for_context, write_run_diagnosis,
};
use super::jobs::lineage_relation_label;
use super::layout::{
    PLACEHOLDER, format_age_seconds, value_or_placeholder, write_empty_state, write_kv_block,
    write_section, write_verdict_line,
};
use super::table::{Cell, Column, Shrink, Table};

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
pub(super) fn scheduler_source_text(
    source: hpc_compose::job::SchedulerSource,
    terminal: bool,
) -> &'static str {
    if source == hpc_compose::job::SchedulerSource::LocalOnly && terminal {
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

/// Prints `ps`; `diagnosis_context` enables the likely-cause/fix lines as in
/// [`print_status_snapshot`].
pub(crate) fn print_ps_snapshot(
    snapshot: &PsSnapshot,
    verbose: bool,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    write_ps_snapshot(
        &mut io::stdout(),
        &StyleContext::stdout(),
        snapshot,
        verbose,
        diagnosis_context,
    )
}

pub(crate) fn print_artifact_export_report(report: &ArtifactExportReport) -> io::Result<()> {
    write_artifact_export_report(&mut io::stdout(), report)
}

pub(crate) fn print_events_report(
    report: &hpc_compose::job::JobEventsReport,
    verbose: bool,
) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_events_report(&mut stdout, &StyleContext::stdout(), report, verbose)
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
    write_status_services(writer, style, snapshot)?;
    if let Some(array) = &snapshot.array {
        write_array_status(writer, style, array)?;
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
    for service in ordered_service_rows(&snapshot.record, &snapshot.services) {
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
    queue: Option<&hpc_compose::job::QueueDiagnostics>,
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
        hpc_compose::spec::WatchdogAction::Warn => "warn",
        hpc_compose::spec::WatchdogAction::Cancel => "cancel",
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
    coverage_groups: &[&[hpc_compose::job::CollectorCoverageSummary]],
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

/// Orders service rows in topological dependency order (matching `plan`) using
/// the tracked config snapshot, preserving original order as tie-breaker.
fn ordered_service_rows<'a>(
    record: &hpc_compose::job::SubmissionRecord,
    services: &'a [hpc_compose::job::PsServiceRow],
) -> Vec<&'a hpc_compose::job::PsServiceRow> {
    if services.len() <= 1 {
        return services.iter().collect();
    }
    let names: Vec<String> = services
        .iter()
        .map(|row| row.service_name.clone())
        .collect();
    let graph = crate::insight::service_graph::build_service_graph(record, &names);
    let position = |name: &str| {
        graph
            .nodes
            .iter()
            .position(|node| node.name == name)
            .unwrap_or(usize::MAX)
    };
    let mut ordered: Vec<&hpc_compose::job::PsServiceRow> = services.iter().collect();
    ordered.sort_by_key(|row| position(&row.service_name));
    ordered
}

/// Writes the `Services:` table (running and finished jobs alike) followed by
/// per-service detail blocks for non-default failure policies, assertions,
/// and multi-node placement.
fn write_status_services(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatusSnapshot,
) -> io::Result<()> {
    write_section(writer, style, "Services")?;
    if snapshot.services.is_empty() {
        return write_empty_state(writer, style, 2, "no service state recorded yet");
    }
    let ordered = ordered_service_rows(&snapshot.record, &snapshot.services);
    let mut table = Table::new(vec![
        Column::new("service"),
        Column::new("status"),
        Column::new("ready"),
        Column::new("exit").right(),
        Column::new("restarts").right(),
        Column::new("duration").right(),
    ])
    .indent(2);
    for service in &ordered {
        table.push_row(vec![
            Cell::plain(service.service_name.as_str()),
            service_status_cell(service),
            readiness_cell(service, snapshot.scheduler.terminal),
            exit_code_cell_for_service(service),
            restarts_cell(service),
            Cell::optional(service.duration_seconds.map(format_duration_human)),
        ]);
    }
    table.write(writer, style)?;
    for service in &ordered {
        let details = status_service_details(style, service);
        if details.is_empty() {
            continue;
        }
        writeln!(writer)?;
        writeln!(writer, "  {}", style.heading(&service.service_name))?;
        write_kv_block(writer, style, 4, &details)?;
    }
    Ok(())
}

/// Service status cell that presents intentional `complete_on` / teardown stops
/// cleanly instead of a raw failure-looking status.
fn service_status_cell(service: &hpc_compose::job::PsServiceRow) -> Cell {
    match service.stop_reason.as_deref() {
        Some("completed_trigger" | "complete_on") => Cell::muted("stopped by complete_on"),
        Some("graceful_stop") => Cell::muted("stopped (graceful)"),
        Some("cleanup") => Cell::muted("stopped (cleanup)"),
        _ => Cell::service_status(service.status.as_deref().unwrap_or("unknown")),
    }
}

/// Readiness outcome for one service, shared across `status` and `ps`:
/// `passed`, `failed` (a finished job whose launcher reported it never became
/// healthy), `waiting` (running job still probing), `unchecked` (a finished
/// job with a configured probe but no recorded health result, so there is no
/// evidence either way), or the placeholder when no readiness check is
/// configured or known.
pub(super) fn readiness_cell(service: &hpc_compose::job::PsServiceRow, terminal: bool) -> Cell {
    if service.readiness_configured == Some(false) {
        return Cell::placeholder();
    }
    let configured = service.readiness_configured == Some(true);
    match service.healthy {
        Some(true) => Cell::success("passed"),
        Some(false) if terminal => Cell::danger("failed"),
        None if configured && terminal => Cell::muted("unchecked"),
        _ if configured && !terminal => Cell::warning("waiting"),
        _ => Cell::placeholder(),
    }
}

/// Exit code cell that renders intentional supervisor stops (`0` or `SIGTERM`
/// from `complete_on` / teardown) cleanly while keeping crash and forced-kill
/// codes (`1`, `137`, `139`, etc.) highlighted as danger instead of masking
/// them as expected.
pub(super) fn exit_code_cell_for_service(service: &hpc_compose::job::PsServiceRow) -> Cell {
    if service.stop_reason.is_some() {
        return match service.last_exit_code {
            Some(0) => Cell::plain("0"),
            Some(143) => Cell::muted("SIGTERM (expected)"),
            Some(code) => Cell::danger(code.to_string()),
            None => Cell::placeholder(),
        };
    }
    match service.last_exit_code {
        Some(0) => Cell::plain("0"),
        Some(code) => Cell::danger(code.to_string()),
        None => Cell::placeholder(),
    }
}

/// `count/max` when a restart budget exists, otherwise the bare count.
/// When manual restarts push the total above the automatic failure-restart
/// limit, displays `count (max auto max)` instead of a misleading `4/3`.
fn restarts_cell(service: &hpc_compose::job::PsServiceRow) -> Cell {
    match (service.restart_count, service.max_restarts) {
        (Some(count), Some(max)) if max > 0 => {
            if count > max {
                Cell::plain(format!("{count} (max auto {max})"))
            } else {
                Cell::plain(format!("{count}/{max}"))
            }
        }
        (Some(count), _) => Cell::plain(count.to_string()),
        (None, _) => Cell::placeholder(),
    }
}

fn status_service_details(
    style: &StyleContext,
    service: &hpc_compose::job::PsServiceRow,
) -> Vec<(&'static str, String)> {
    let mut details = Vec::new();
    if let Some(mode) = service
        .failure_policy_mode
        .as_deref()
        .filter(|mode| *mode != "fail_job")
    {
        let window = match (
            mode,
            service.window_seconds,
            service.max_restarts_in_window,
            service.restart_failures_in_window,
        ) {
            ("restart_on_failure", Some(window), Some(max), Some(failures)) => {
                format!(", {failures}/{max} failures in {window}s window")
            }
            _ => String::new(),
        };
        details.push(("failure policy", format!("{mode}{window}")));
    }
    if let Some(assertions) = &service.assertions
        && (assertions.configured || assertions.status.as_deref() != Some("none"))
    {
        let status = assertions.status.as_deref().unwrap_or("unknown");
        let mut text = format!(
            "{}  exit_code={} artifacts_contain={} duration={}/{}s",
            style.service_status(status),
            value_or_placeholder(assertions.expected_exit_code),
            assertions
                .artifacts_contain
                .as_deref()
                .unwrap_or(PLACEHOLDER),
            value_or_placeholder(assertions.duration_seconds),
            value_or_placeholder(assertions.max_duration_seconds),
        );
        for failure in &assertions.failures {
            text.push('\n');
            text.push_str(&format!("{} {failure}", style.danger(style.glyph_fail())));
        }
        details.push(("assertions", text));
    }
    if let Some(mode) = service.placement_mode.as_deref()
        && (mode != "primary_node" || service.nodes.is_some_and(|nodes| nodes > 1))
    {
        details.push((
            "placement",
            format!(
                "{mode} nodes={} ntasks={} ntasks_per_node={} nodelist={}",
                value_or_placeholder(service.nodes),
                value_or_placeholder(service.ntasks),
                value_or_placeholder(service.ntasks_per_node),
                service.nodelist.as_deref().unwrap_or(PLACEHOLDER),
            ),
        ));
    }
    details
}

pub(super) fn write_array_status(
    writer: &mut impl Write,
    style: &StyleContext,
    array: &hpc_compose::job::ArrayStatusSnapshot,
) -> io::Result<()> {
    write_section(writer, style, "Array tasks")?;
    let mut pairs = vec![(
        "parent job",
        format!(
            "{}{}",
            array.parent_job_id,
            array
                .filtered_task_id
                .map(|task| format!(" (task {task})"))
                .unwrap_or_default()
        ),
    )];
    if let Some(reason) = &array.reason {
        pairs.push(("note", reason.clone()));
    }
    let counts = if array.state_counts.is_empty() {
        style.muted("none")
    } else {
        array
            .state_counts
            .iter()
            .map(|(state, count)| format!("{}={count}", style.scheduler_state(state)))
            .collect::<Vec<_>>()
            .join(" ")
    };
    pairs.push(("counts", counts));
    if let Some(rerun) = &array.rerun_array {
        pairs.push((
            "rerun failed",
            format!("slurm.array: \"{rerun}\" (or sbatch --array={rerun})"),
        ));
    }
    write_kv_block(writer, style, 2, &pairs)?;
    if array.tasks.is_empty() {
        return write_empty_state(writer, style, 2, "no array tasks reported");
    }
    writeln!(writer)?;
    let mut table = Table::new(vec![
        Column::new("task").right(),
        Column::new("state"),
        Column::new("source"),
        Column::new("exit"),
        Column::new("elapsed").right(),
        Column::new("reason").shrink(Shrink::End),
    ])
    .indent(2);
    for task in &array.tasks {
        table.push_row(vec![
            Cell::plain(
                task.task_id
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| task.job_id_raw.clone()),
            ),
            Cell::scheduler_state(task.state.as_str()),
            Cell::muted(scheduler_source_label(task.source)),
            Cell::optional(task.exit_code.clone()),
            Cell::optional(task.elapsed.clone()),
            Cell::optional(task.reason.clone()),
        ]);
    }
    table.write(writer, style)
}

pub(super) fn write_ps_snapshot(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &PsSnapshot,
    verbose: bool,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    let attempt = snapshot.attempt.map(|attempt| format!("attempt {attempt}"));
    write_verdict_line(
        writer,
        style,
        &snapshot.record.job_id,
        &snapshot.scheduler.state,
        Some(scheduler_source_label(snapshot.scheduler.source)),
        attempt.as_deref(),
    )?;
    if let Some(reason) = snapshot
        .queue_diagnostics
        .as_ref()
        .and_then(|queue| queue.pending_reason.as_deref())
    {
        write_kv_block(
            writer,
            style,
            2,
            &[("pending reason", style.warning(reason))],
        )?;
    }
    let failed = hpc_compose::job::PsServiceRow::first_failed(&snapshot.services);
    if let Some(diagnosis_context) = diagnosis_context
        && let Some(diagnosis) = diagnose_tracked_run(
            snapshot.scheduler.attributed_state(),
            failed,
            snapshot.queue_diagnostics.as_ref(),
            &snapshot.record.job_id,
            diagnosis_context,
        )
    {
        let service = failed.map(|service| service.service_name.as_str());
        let mut rows = vec![
            ("likely cause", diagnosis.likely_cause),
            ("fix", diagnosis.fix),
        ];
        if let Some(next) = diagnosis_next_command_for_context(
            diagnosis.next_step,
            diagnosis_context,
            &snapshot.record.job_id,
            service,
        ) {
            rows.push(("next", next));
        }
        write_kv_block(writer, style, 2, &rows)?;
    }
    writeln!(writer)?;
    if snapshot.services.is_empty() {
        write_empty_state(writer, style, 2, "no service state recorded yet")?;
    } else {
        let ordered = ordered_service_rows(&snapshot.record, &snapshot.services);
        let mut columns = vec![
            Column::new("service"),
            Column::new("step").shrink(Shrink::End),
            Column::new("pid").right(),
            Column::new("ready"),
            Column::new("status"),
            Column::new("restarts").right(),
            Column::new("exit").right(),
        ];
        if verbose {
            columns.push(Column::new("log").shrink(Shrink::Middle));
        }
        let mut table = Table::new(columns).indent(2);
        for service in ordered {
            let mut row = vec![
                Cell::plain(service.service_name.as_str()),
                Cell::optional(service.step_name.clone()),
                Cell::optional(service.launcher_pid.map(|pid| pid.to_string())),
                readiness_cell(service, snapshot.scheduler.terminal),
                service_status_cell(service),
                restarts_cell(service),
                exit_code_cell_for_service(service),
            ];
            if verbose {
                row.push(Cell::muted(service.path.display().to_string()));
            }
            table.push_row(row);
        }
        table.write(writer, style)?;
    }
    writeln!(writer)?;
    writeln!(
        writer,
        "  {} {}",
        style.muted("logs:"),
        snapshot.log_dir.display()
    )
}

pub(super) fn write_artifact_export_report(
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

fn format_relative_elapsed(seconds: u64) -> String {
    if seconds < 3_600 {
        format!("+{}:{:02}", seconds / 60, seconds % 60)
    } else {
        format!(
            "+{}:{:02}:{:02}",
            seconds / 3_600,
            (seconds % 3_600) / 60,
            seconds % 60
        )
    }
}

fn format_utc_clock(unix_secs: u64) -> String {
    let sod = unix_secs % 86_400;
    format!(
        "{:02}:{:02}:{:02}Z",
        sod / 3_600,
        (sod % 3_600) / 60,
        sod % 60
    )
}

fn describe_event(ev: &hpc_compose::job::JobEvent) -> String {
    let svc = ev.service.as_deref();
    let phase = ev.phase.as_deref();
    let mut desc = match ev.kind.as_str() {
        "job.started" => "job started".to_string(),
        "job.requeued" => "job requeued".to_string(),
        "job.graceful_stop_requested" => "graceful stop requested".to_string(),
        "job.complete_on_triggered" => match svc {
            Some(name) => format!("complete_on triggered by {name}"),
            None => "complete_on triggered".to_string(),
        },
        "job.signal_received" => match ev.signal.as_deref() {
            Some(sig) => format!("signal {sig} received"),
            None => "signal received".to_string(),
        },
        "job.signal_forwarded" => match ev.signal.as_deref() {
            Some(sig) => format!("signal {sig} forwarded"),
            None => "signal forwarded".to_string(),
        },
        "job.stage_out_failed" => "stage-out failed".to_string(),
        "job.finished" => {
            let mut parts = vec!["job finished".to_string()];
            if let Some(status) = ev.job_status.as_deref() {
                parts.push(status.to_string());
            }
            if let Some(code) = ev.exit_code {
                parts.push(format!("(exit {code})"));
            }
            parts.join(" ")
        }
        "service.started" => match svc {
            Some(name) => format!("{name} started"),
            None => "service started".to_string(),
        },
        "service.ready" => match svc {
            Some(name) => format!("{name} ready"),
            None => "service ready".to_string(),
        },
        "service.readiness_failed" => match svc {
            Some(name) => format!("{name} readiness failed"),
            None => "service readiness failed".to_string(),
        },
        "service.restart_requested" => match svc {
            Some(name) => format!("{name} restart requested"),
            None => "service restart requested".to_string(),
        },
        "service.backoff" => {
            let base = match svc {
                Some(name) => format!("{name} backoff"),
                None => "service backoff".to_string(),
            };
            match ev.backoff_seconds {
                Some(secs) => format!("{base} ({})", format_duration_human(secs)),
                None => base,
            }
        }
        "service.restarted" => match svc {
            Some(name) => format!("{name} restarted"),
            None => "service restarted".to_string(),
        },
        "service.exited" => {
            let mut base = match svc {
                Some(name) => format!("{name} exited"),
                None => "service exited".to_string(),
            };
            let mut details = Vec::new();
            if let Some(code) = ev.exit_code {
                details.push(format!("exit {code}"));
            }
            if let Some(reason) = ev.stop_reason.as_deref() {
                details.push(reason.to_string());
            }
            if !details.is_empty() {
                base.push_str(&format!(" ({})", details.join(", ")));
            }
            base
        }
        "phase.entered" => {
            let mut base = match phase {
                Some(name) => format!("phase {name} started"),
                None => "phase started".to_string(),
            };
            if let Some(track) = ev.track.as_deref().filter(|t| *t != "main") {
                base.push_str(&format!(" [{track}]"));
            }
            base
        }
        "phase.exited" => {
            let mut base = match phase {
                Some(name) => format!("phase {name} ended"),
                None => "phase ended".to_string(),
            };
            if let Some(elapsed) = ev.elapsed_seconds {
                base.push_str(&format!(" ({})", format_duration_human(elapsed)));
            }
            base
        }
        "phase.overrun" => {
            let mut base = match phase {
                Some(name) => format!("phase {name} overrun"),
                None => "phase overrun".to_string(),
            };
            if let Some(elapsed) = ev.elapsed_seconds {
                base.push_str(&format!(" ({})", format_duration_human(elapsed)));
            }
            base
        }
        "phase.too_short" => {
            let mut base = match phase {
                Some(name) => format!("phase {name} too short"),
                None => "phase too short".to_string(),
            };
            if let Some(elapsed) = ev.elapsed_seconds {
                base.push_str(&format!(" ({})", format_duration_human(elapsed)));
            }
            base
        }
        other => {
            let mut base = other.to_string();
            if let Some(name) = svc {
                base.push_str(&format!(" {name}"));
            }
            if let Some(name) = phase {
                base.push_str(&format!(" {name}"));
            }
            base
        }
    };
    if let Some(node) = ev.node.as_deref() {
        desc.push_str(&format!(" on {node}"));
    }
    desc
}

pub(super) fn write_events_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &hpc_compose::job::JobEventsReport,
    verbose: bool,
) -> io::Result<()> {
    writeln!(
        writer,
        "Job {} events ({})",
        report.job_id,
        report.events_path.display()
    )?;
    if !report.present {
        writeln!(writer, "  (events.jsonl not present)")?;
        return Ok(());
    }
    if report.events.is_empty() {
        writeln!(
            writer,
            "  (no matching events; latest_seq={})",
            report.latest_seq
        )?;
        return Ok(());
    }
    let t0 = report.events.first().map(|ev| ev.ts_unix).unwrap_or(0);
    let mut rows = Vec::with_capacity(report.events.len());
    let mut prev_ts: Option<u64> = None;
    for ev in &report.events {
        let rel = format_relative_elapsed(ev.ts_unix.saturating_sub(t0));
        let clock = format_utc_clock(ev.ts_unix);
        let delta = match prev_ts {
            Some(prev) => format!(
                "(+{})",
                format_duration_human(ev.ts_unix.saturating_sub(prev))
            ),
            None => String::new(),
        };
        prev_ts = Some(ev.ts_unix);
        let desc = describe_event(ev);
        let meta = if verbose {
            let mut parts = vec![
                format!("#{:03}", ev.seq),
                format!("ts={}", ev.ts_unix),
                format!("attempt={}", ev.attempt),
            ];
            if let Some(offset) = ev.log_offset {
                parts.push(format!("log_offset={offset}"));
            }
            format!("[{}]", parts.join(" "))
        } else {
            String::new()
        };
        rows.push((rel, clock, delta, desc, meta));
    }
    let has_delta = rows.iter().any(|(_, _, delta, _, _)| !delta.is_empty());
    let mut columns = vec![Column::new("").right(), Column::new("")];
    if has_delta {
        columns.push(Column::new("").right());
    }
    columns.push(Column::new(""));
    if verbose {
        columns.push(Column::new(""));
    }
    let mut table = Table::new(columns).indent(2);
    for (rel, clock, delta, desc, meta) in rows {
        let mut cells = vec![Cell::plain(rel), Cell::muted(clock)];
        if has_delta {
            cells.push(Cell::muted(delta));
        }
        cells.push(Cell::plain(desc));
        if verbose {
            cells.push(Cell::muted(meta));
        }
        table.push_row(cells);
    }
    table.write(writer, style)?;
    if report.truncated {
        writeln!(
            writer,
            "  (output truncated; latest_seq={})",
            report.latest_seq
        )?;
    }
    if report.skipped_jsonl_lines > 0 {
        writeln!(
            writer,
            "  note: skipped {} malformed line(s) in events.jsonl",
            report.skipped_jsonl_lines
        )?;
    }
    Ok(())
}
