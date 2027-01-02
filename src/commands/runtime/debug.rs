use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    observations::{SchedulerOptions, build_status_snapshot_from_record, ps_snapshot_from_status},
    repository::load_submission_record_from_archive_root,
};

use super::common::resolve_tracked_record;
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::output;
use crate::output::runtime::{DebugLogTail, DebugReport, DebugSummary};

/// Options for `hpc-compose debug`.
#[derive(Debug, Clone, Default)]
pub(crate) struct DebugOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) service: Option<String>,
    pub(crate) lines: usize,
    pub(crate) run_preflight_again: bool,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) quiet: bool,
    pub(crate) verbose: bool,
    pub(crate) full: bool,
}

pub(crate) fn debug(context: ResolvedContext, options: DebugOptions) -> Result<()> {
    let DebugOptions {
        job_id,
        archive_root,
        service,
        lines,
        run_preflight_again,
        format,
        quiet,
        verbose,
        full,
    } = options;
    let output_format = output::resolve_output_format(format);
    let mut notes = Vec::new();
    let mut preflight_report = None;
    let mut preflight_failed = false;
    let archive_mode = archive_root.is_some();

    let record = if let Some(archive_root) = archive_root.as_deref() {
        match load_submission_record_from_archive_root(archive_root, job_id.as_deref()) {
            Ok(record) => Some(record),
            Err(err) => {
                notes.push(format!("{err:#}"));
                None
            }
        }
    } else {
        match resolve_tracked_record(&context, job_id.as_deref()) {
            Ok(record) => record,
            Err(err) => {
                notes.push(format!("{err:#}"));
                None
            }
        }
    };
    let preflight_context = if run_preflight_again {
        match record.as_ref() {
            Some(record) if record.compose_files() != context.effective_compose_files() => Some(
                resolve_context_for_tracked_compose(&context, record.compose_files())?,
            ),
            Some(_) => Some(context.clone()),
            None => None,
        }
    } else {
        None
    };

    if run_preflight_again {
        let preflight_context = match preflight_context.as_ref() {
            Some(preflight_context) => preflight_context,
            None => &context,
        };
        let runtime_plan =
            load::load_runtime_plan(load::LoadRequest::from_context(preflight_context))?;
        let cluster_profile = load_discovered_cluster_profile(preflight_context)?;
        let preflight_opts =
            load::preflight_options(preflight_context, true, false, false, cluster_profile);
        let report = load::run_preflight_checks_for_context(
            &runtime_plan,
            preflight_context,
            &preflight_opts,
        );
        preflight_failed = report.has_errors();
        if output_format == OutputFormat::Text && (!quiet || report.has_errors()) {
            output::print_report("Preflight", &report, verbose);
        }
        preflight_report = Some(report.grouped());
    }

    let Some(record) = record else {
        let (next_command, recommendation) = if let Some(root) = archive_root.as_deref() {
            let archive =
                crate::shell_quote::quote_if_needed_for_display(&root.display().to_string());
            let next = format!("hpc-compose status --archive-root {archive} --verify");
            let message = format!(
                "Check the archive path and job ID. Use `{next}` to verify its default record."
            );
            (next, message)
        } else {
            let command_context =
                output::command_context_args(&context, &context.compose_file.value);
            let next = format!("hpc-compose plan{command_context}");
            let message = format!(
                "No tracked run was found. Run `{next}` before `hpc-compose up{command_context}`."
            );
            (next, message)
        };
        let report = DebugReport {
            schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
            tracked: false,
            compose_file: context.compose_file.value.clone(),
            job_id,
            summary: DebugSummary {
                scheduler_state: None,
                failed_service: None,
                exit_code: None,
                log_path: None,
                likely_cause: None,
                fix: None,
                next_command,
            },
            status: None,
            ps: None,
            batch_log: None,
            service_logs: Vec::new(),
            notes,
            recommendation,
            preflight: preflight_report,
        };
        emit_debug_report(&report, output_format, archive_mode, true, verbose)?;
        if preflight_failed {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new("preflight failed"),
            ));
        }
        return Ok(());
    };
    let debug_compose_file = record.compose_file.clone();

    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    let status_snapshot = build_status_snapshot_from_record(
        record.clone(),
        &scheduler_options,
        false,
        None,
        true,
        archive_mode,
    )?;
    let ps_snapshot = ps_snapshot_from_status(&status_snapshot);
    let missing_archive_log_note =
        "logs are not part of this export (re-export with jobs export --include-logs)";
    let batch_log = DebugLogTail {
        service_name: None,
        path: status_snapshot.batch_log.path.clone(),
        present: status_snapshot.batch_log.present,
        lines: tail_file_lines(&status_snapshot.batch_log.path, lines)?,
        note: (!status_snapshot.batch_log.present).then(|| {
            if archive_mode {
                missing_archive_log_note.to_string()
            } else {
                "batch log is missing; the job may not have started or the scheduler wrote elsewhere"
                    .to_string()
            }
        }),
    };
    let selected_services = if let Some(service_name) = service.as_deref() {
        let matching = status_snapshot
            .services
            .iter()
            .filter(|entry| entry.service_name == service_name)
            .collect::<Vec<_>>();
        if matching.is_empty() {
            let candidates = status_snapshot
                .services
                .iter()
                .map(|entry| entry.service_name.as_str())
                .collect::<Vec<_>>();
            bail!(
                "{}",
                crate::suggest::unknown_name_in(
                    "service",
                    service_name,
                    &format!("tracked job {}", record.job_id),
                    &candidates,
                )
            );
        }
        matching
    } else {
        status_snapshot.services.iter().collect::<Vec<_>>()
    };
    let mut service_logs = Vec::with_capacity(selected_services.len());
    for service in selected_services {
        service_logs.push(DebugLogTail {
            service_name: Some(service.service_name.clone()),
            path: service.path.clone(),
            present: service.present,
            lines: tail_file_lines(&service.path, lines)?,
            note: (!service.present).then(|| {
                if archive_mode {
                    missing_archive_log_note.to_string()
                } else {
                    "service log is missing; check the batch log for launch-time failures"
                        .to_string()
                }
            }),
        });
    }
    let command_context = output::command_context_args(&context, &debug_compose_file);
    let diagnosis_context = archive_root.as_deref().map_or(
        output::DiagnosisContext::Live(&command_context),
        output::DiagnosisContext::Archive,
    );
    let diagnosis = output::diagnose_tracked_run(
        status_snapshot.scheduler.attributed_state(),
        status_snapshot.failed_service(),
        status_snapshot.queue_diagnostics.as_ref(),
        &status_snapshot.record.job_id,
        diagnosis_context,
    )
    .or_else(|| {
        let failed = status_snapshot.failed_service()?;
        crate::terminal_state::diagnose_log_line(failure_line(&service_logs, &failed.service_name)?)
    });
    let (next_command, recommendation) = debug_guidance(
        diagnosis_context,
        &status_snapshot,
        service.as_deref(),
        run_preflight_again,
        diagnosis.as_ref(),
    );
    let summary = build_debug_summary(&status_snapshot, next_command, diagnosis);
    let report = DebugReport {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        tracked: true,
        compose_file: debug_compose_file,
        job_id: Some(record.job_id.clone()),
        summary,
        status: Some(status_snapshot),
        ps: Some(ps_snapshot),
        batch_log: Some(batch_log),
        service_logs,
        notes,
        recommendation,
        preflight: preflight_report,
    };
    emit_debug_report(
        &report,
        output_format,
        archive_mode,
        full || run_preflight_again,
        verbose,
    )?;
    if preflight_failed {
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new("preflight failed"),
        ));
    }
    Ok(())
}

pub(super) use super::secrets::resolve_context_for_tracked_compose;

fn build_debug_summary(
    status: &hpc_compose::job::observations::StatusSnapshot,
    next_command: String,
    diagnosis: Option<crate::terminal_state::RunDiagnosis>,
) -> DebugSummary {
    let failed = status.failed_service();
    let (likely_cause, fix) = diagnosis
        .map(|diagnosis| (Some(diagnosis.likely_cause), Some(diagnosis.fix)))
        .unwrap_or_default();
    DebugSummary {
        scheduler_state: Some(status.scheduler.state.clone()),
        failed_service: failed.map(|service| service.service_name.clone()),
        exit_code: failed.and_then(|service| service.last_exit_code.map(i64::from)),
        log_path: failed.map(|service| service.path.clone()).or_else(|| {
            status
                .batch_log
                .present
                .then(|| status.batch_log.path.clone())
        }),
        likely_cause,
        fix,
        next_command,
    }
}

fn emit_debug_report(
    report: &DebugReport,
    output_format: OutputFormat,
    archive_mode: bool,
    full: bool,
    verbose: bool,
) -> Result<()> {
    match output_format {
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(report)
                    .context("failed to serialize debug output")?
            );
        }
        OutputFormat::Text => {
            if !report.tracked {
                for note in &report.notes {
                    println!("{note}");
                }
                // The note for a folder without jobs names the next step.
                if report.notes.is_empty() || archive_mode {
                    println!("{}", report.recommendation);
                }
                return Ok(());
            }
            if let Some(verdict) = build_debug_verdict(report) {
                println!("{verdict}");
            }
            // A job that succeeded has nothing to debug: the verdict and one
            // next step are the whole answer unless more was asked for.
            let succeeded = report
                .status
                .as_ref()
                .is_some_and(|status| status.scheduler.terminal && !status.scheduler.failed)
                && report.summary.failed_service.is_none();
            if succeeded && !full {
                println!("Next: {}", report.summary.next_command);
                for note in &report.notes {
                    println!("note: {note}");
                }
                return Ok(());
            }
            print_debug_summary(&report.summary, &report.recommendation);
            if let Some(status) = report.status.as_ref() {
                // `status` renders the job header and the service table once
                // (`ANA-17`, `CLI-20`). The diagnosis is above and the logs
                // follow below, so both are left out here.
                output::print_status_view(
                    status,
                    None,
                    output::StatusView {
                        archive: archive_mode,
                        details: verbose,
                        logs: false,
                        cwd: None,
                    },
                )
                .context("failed to write debug status output")?;
            } else if let Some(ps) = report.ps.as_ref() {
                println!(
                    "{}",
                    hpc_compose::term::styled_label(
                        "compose file",
                        &report.compose_file.display().to_string()
                    )
                );
                println!(
                    "{}",
                    hpc_compose::term::styled_section_header("Per-service state:")
                );
                output::print_ps_snapshot(ps, true, None)
                    .context("failed to write debug ps output")?;
            }
            let logs = || report.batch_log.iter().chain(&report.service_logs);
            if logs().any(|log| log.present) {
                let failed = report.summary.failed_service.as_deref().filter(|_| !full);
                let (shown, others) = logs_to_show(logs().collect(), failed);
                for log in shown {
                    print_debug_log_tail(log.service_name.as_deref().unwrap_or("batch"), log);
                }
                if !others.is_empty() {
                    println!("\nOther logs: {}. Add -v to see them.", others.join(", "));
                }
            } else {
                output::write_no_logs(
                    &mut std::io::stdout(),
                    &hpc_compose::term::StyleContext::stdout(),
                    archive_mode,
                    report
                        .status
                        .as_ref()
                        .is_some_and(|status| status.scheduler.terminal),
                )
                .context("failed to write debug log output")?;
            }
            for note in &report.notes {
                println!("note: {note}");
            }
        }
    }
    Ok(())
}

/// The logs worth reading first, and the names of the rest. With a failed
/// service these are its own log and a batch log that says something; without
/// one, all of them.
fn logs_to_show<'a>(
    logs: Vec<&'a DebugLogTail>,
    failed_service: Option<&str>,
) -> (Vec<&'a DebugLogTail>, Vec<&'a str>) {
    let Some(failed_service) = failed_service else {
        return (logs, Vec::new());
    };
    let (shown, rest): (Vec<_>, Vec<_>) =
        logs.into_iter()
            .partition(|log| match log.service_name.as_deref() {
                Some(service) => service == failed_service,
                None => !log.lines.is_empty(),
            });
    let others = rest
        .into_iter()
        .filter(|log| !log.lines.is_empty())
        .map(|log| log.service_name.as_deref().unwrap_or("batch"))
        .collect();
    (shown, others)
}

/// The line of a service's log that best says why it failed: the last error,
/// or the start of a traceback when nothing names the error itself.
fn failure_line<'a>(logs: &'a [DebugLogTail], service: &str) -> Option<&'a str> {
    let log = logs
        .iter()
        .find(|log| log.service_name.as_deref() == Some(service))?;
    crate::insight::files::best_failure_log_line(&log.lines)
}

/// Concise top-line verdict for `debug` text output, answering whether anything
/// actually failed before printing detailed evidence.
fn build_debug_verdict(report: &DebugReport) -> Option<String> {
    let status = report.status.as_ref()?;
    let job_id = &status.record.job_id;
    let style = hpc_compose::term::StyleContext::stdout();
    if let Some(failed) = status.failed_service() {
        let exit_detail = failed
            .last_exit_code
            .map(|code| format!(" (exit {code})"))
            .unwrap_or_default();
        let duration_detail = failed
            .duration_seconds
            .map(|secs| format!(" after {}", crate::time_util::format_duration_human(secs)))
            .unwrap_or_default();
        let first_err = failure_line(&report.service_logs, &failed.service_name)
            .map(|line| format!("; log: {line}"));
        return Some(format!(
            "{} service '{}' failed{exit_detail}{duration_detail}{}",
            style.danger("Verdict:"),
            failed.service_name,
            first_err.unwrap_or_default(),
        ));
    }
    if status.scheduler.terminal && !status.scheduler.failed {
        let slowest = status
            .services
            .iter()
            .filter_map(|svc| {
                svc.duration_seconds
                    .map(|secs| (svc.service_name.as_str(), secs))
            })
            .max_by_key(|(_, secs)| *secs)
            .map(|(name, secs)| {
                format!(
                    " Longest service: {name} ({}).",
                    crate::time_util::format_duration_human(secs)
                )
            })
            .unwrap_or_default();
        return Some(format!(
            "{} job {job_id} completed normally (all services succeeded). Nothing to debug.{slowest}",
            style.success("Verdict:"),
        ));
    }
    if status.scheduler.failed {
        let cause = report
            .summary
            .likely_cause
            .as_deref()
            .map(|c| format!(" — {c}"))
            .unwrap_or_default();
        return Some(format!(
            "{} job {job_id} ended in {}{cause}",
            style.danger("Verdict:"),
            status.scheduler.state,
        ));
    }
    Some(format!(
        "{} job {job_id} is currently {}",
        style.heading("Verdict:"),
        status.scheduler.state,
    ))
}

/// The answer below the verdict: cause, fix and next command of a diagnosed
/// failure, or the recommendation, which names the next command itself. State,
/// service and exit code are on the verdict line.
fn print_debug_summary(summary: &DebugSummary, recommendation: &str) {
    if summary.likely_cause.is_none() && summary.fix.is_none() {
        println!("  {recommendation}");
        return;
    }
    if let Some(cause) = summary.likely_cause.as_deref() {
        println!("  likely cause: {cause}");
    }
    if let Some(fix) = summary.fix.as_deref() {
        println!("  fix: {fix}");
    }
    println!("  next command: {}", summary.next_command);
}

fn print_debug_log_tail(label: &str, log: &DebugLogTail) {
    println!();
    println!(
        "{} {}",
        hpc_compose::term::styled_section_header(&format!("{label} log:")),
        log.path.display(),
    );
    if let Some(note) = &log.note {
        println!("  {note}");
    } else if log.lines.is_empty() {
        println!("  (empty)");
    }
    for line in &log.lines {
        println!("  {line}");
    }
}

fn tail_file_lines(path: &Path, lines: usize) -> Result<Vec<String>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    Ok(hpc_compose::job::observations::tail_lines(path, lines).unwrap_or_default())
}

/// Chooses the debug summary's next command and closing recommendation. A
/// diagnosed failure (out of memory, timeout, cancellation, node failure, a
/// signal or missing-command exit code) gets its specific next step; other
/// states fall back to the generic failed/terminal/active guidance.
fn debug_guidance(
    diagnosis_context: output::DiagnosisContext<'_>,
    snapshot: &hpc_compose::job::observations::StatusSnapshot,
    service: Option<&str>,
    preflight_was_run: bool,
    diagnosis: Option<&crate::terminal_state::RunDiagnosis>,
) -> (String, String) {
    let snapshot_failed_service = snapshot
        .failed_service()
        .map(|failed| failed.service_name.as_str());
    let failed_service = service.or(snapshot_failed_service);
    let command_context = match diagnosis_context {
        output::DiagnosisContext::Live(context) => context,
        output::DiagnosisContext::Archive(root) => {
            let archive =
                crate::shell_quote::quote_if_needed_for_display(&root.display().to_string());
            let id = crate::shell_quote::quote_if_needed_for_display(&snapshot.record.job_id);
            let logs_present =
                snapshot.batch_log.present || snapshot.services.iter().any(|svc| svc.present);
            let completed = snapshot.scheduler.terminal
                && !snapshot.scheduler.failed
                && snapshot_failed_service.is_none();
            if completed && diagnosis.is_none() {
                let next =
                    format!("hpc-compose stats --archive-root {archive} --job-id {id} --receipt");
                let recommendation = format!("Review the run summary with `{next}`.");
                return (next, recommendation);
            }
            let step = diagnosis.map_or(crate::terminal_state::NextStep::Logs, |d| d.next_step);
            let next = if step == crate::terminal_state::NextStep::Logs
                && !logs_present
                && failed_service.is_none()
            {
                format!("hpc-compose events --archive-root {archive} --job-id {id}")
            } else {
                output::diagnosis_next_command_for_context(
                    step,
                    diagnosis_context,
                    &snapshot.record.job_id,
                    failed_service,
                )
                .unwrap_or_else(|| {
                    format!("hpc-compose events --archive-root {archive} --job-id {id}")
                })
            };
            let recommendation = format!("Review the archived evidence with `{next}`.");
            return (next, recommendation);
        }
    };
    let target = format!(
        "{command_context} --job-id {}",
        crate::shell_quote::quote_if_needed_for_display(&snapshot.record.job_id)
    );
    let service_arg = service
        .map(|name| {
            format!(
                " --service {}",
                crate::shell_quote::quote_if_needed_for_display(name)
            )
        })
        .unwrap_or_default();
    let logs = format!("hpc-compose logs{target}{service_arg}");
    if let Some(diagnosis) = diagnosis {
        let step = match diagnosis.next_step {
            // `debug --preflight` already ran: the logs are the next stop.
            crate::terminal_state::NextStep::Preflight if preflight_was_run => {
                crate::terminal_state::NextStep::Logs
            }
            step => step,
        };
        let next = output::diagnosis_next_command(
            step,
            command_context,
            &snapshot.record.job_id,
            failed_service,
        );
        let recommendation = format!(
            "Likely cause: {}. Fix: {}. Next: `{next}`.",
            diagnosis.likely_cause, diagnosis.fix
        );
        return (next, recommendation);
    }
    if (snapshot.scheduler.failed || snapshot.scheduler.terminal)
        && let Some(failed) = snapshot_failed_service
    {
        let target_service = service.unwrap_or(failed);
        let name = crate::shell_quote::quote_if_needed_for_display(target_service);
        let next = format!("hpc-compose logs{target} --service {name}");
        let recommendation = format!("Read the end of its log; `{next}` prints the whole file.");
        return (next, recommendation);
    }
    if snapshot.scheduler.failed {
        let next = if preflight_was_run {
            logs
        } else {
            format!("hpc-compose debug{target}{service_arg} --preflight")
        };
        let recommendation = if preflight_was_run {
            format!(
                "The tracked job failed. Read the batch log, and use `{next}` for service logs."
            )
        } else {
            format!(
                "The tracked job failed. Read the batch log, and use `{next}` to check prerequisites."
            )
        };
        (next, recommendation)
    } else if snapshot.scheduler.terminal {
        let export_configured = snapshot
            .record
            .artifact_export_dir
            .as_deref()
            .is_some_and(|path| !path.trim().is_empty());
        let next = if export_configured {
            format!("hpc-compose artifacts{target}")
        } else if service.is_some() {
            logs
        } else {
            format!("hpc-compose stats{target} --receipt")
        };
        let recommendation = if export_configured {
            format!("The tracked job is terminal. Use `{next}` to export its configured artifacts.")
        } else if service.is_some() {
            format!(
                "The tracked job is terminal. Use `{next}` to review its service logs; no artifact export directory was configured."
            )
        } else {
            format!("The tracked job is terminal. Use `{next}` to review the run.")
        };
        (next, recommendation)
    } else if snapshot.scheduler.source == hpc_compose::job::repository::SchedulerSource::LocalOnly
        && snapshot.record.backend == hpc_compose::job::repository::SubmissionBackend::Slurm
    {
        let next = format!("hpc-compose status{target}");
        (
            next.clone(),
            format!(
                "Scheduler state is unavailable; the job may still be queued, running, or finished. Check the scheduler note above, then retry `{next}`. Existing logs remain available with `{logs}`."
            ),
        )
    } else {
        let next = format!("hpc-compose watch{target}{service_arg}");
        (
            next.clone(),
            format!(
                "The tracked job is still active. Use `{next}` to monitor it or `{logs} --follow` to follow its service logs."
            ),
        )
    }
}

#[cfg(test)]
#[path = "debug_tests.rs"]
mod tests;
