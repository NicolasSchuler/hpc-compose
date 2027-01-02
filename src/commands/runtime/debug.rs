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

#[allow(clippy::too_many_arguments)]
pub(crate) fn debug(
    context: ResolvedContext,
    job_id: Option<String>,
    archive_root: Option<PathBuf>,
    service: Option<String>,
    lines: usize,
    run_preflight_again: bool,
    format: Option<OutputFormat>,
    quiet: bool,
    verbose: bool,
    full: bool,
) -> Result<()> {
    let output_format = output::resolve_output_format(format);
    let mut notes = Vec::new();
    let mut preflight_json = None;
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
        preflight_json = Some(
            serde_json::to_value(report.grouped())
                .context("failed to serialize preflight report")?,
        );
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
            preflight: preflight_json,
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
        preflight: preflight_json,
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
    let last = |matches: fn(&str) -> bool| {
        let line = log.lines.iter().rev().find(|line| matches(line))?;
        Some(line.trim())
    };
    last(|line| line_looks_like_failure_cause(line) && !starts_traceback(line))
        .or_else(|| last(starts_traceback))
}

fn starts_traceback(line: &str) -> bool {
    contains_ascii_word(&line.to_ascii_lowercase(), "traceback")
}

/// Whether the line starts with an exception's name, as the last line of a
/// Python traceback does: `torch.OutOfMemoryError: CUDA out of memory`.
fn names_an_exception(line: &str) -> bool {
    let name = line.trim().split(':').next().unwrap_or_default();
    (name.ends_with("Error") || name.ends_with("Exception"))
        && name
            .bytes()
            .all(|byte| is_ascii_word_byte(byte) || byte == b'.')
}

fn is_ascii_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn contains_ascii_word(lower: &str, needle: &str) -> bool {
    let bytes = lower.as_bytes();
    let nlen = needle.len();
    let mut offset = 0;
    while let Some(rel) = lower[offset..].find(needle) {
        let start = offset + rel;
        let end = start + nlen;
        let left_ok = start == 0 || !is_ascii_word_byte(bytes[start - 1]);
        let right_ok = end == bytes.len() || !is_ascii_word_byte(bytes[end]);
        if left_ok && right_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn is_zero_error_occurrence(lower: &str, start: usize, end: usize) -> bool {
    let before = lower[..start].trim_end();
    if let Some(prev_token) = before
        .rsplit(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
        .next()
        && matches!(prev_token, "0" | "no" | "zero")
        && before.ends_with(prev_token)
    {
        return true;
    }
    let after = lower[end..].trim_start();
    if let Some(rest) = after.strip_prefix(':').or_else(|| after.strip_prefix('='))
        && let Some(after_zero) = rest.trim_start().strip_prefix('0')
    {
        let next_is_word_or_dot = after_zero
            .as_bytes()
            .first()
            .is_some_and(|&b| is_ascii_word_byte(b) || b == b'.');
        if !next_is_word_or_dot {
            return true;
        }
    }
    false
}

fn contains_non_zero_error_word(lower: &str) -> bool {
    let bytes = lower.as_bytes();
    let mut offset = 0;
    while let Some(rel) = lower[offset..].find("error") {
        let start = offset + rel;
        let mut end = start + "error".len();
        if bytes.get(end) == Some(&b's') {
            end += 1;
        }
        let left_ok = start == 0 || !is_ascii_word_byte(bytes[start - 1]);
        let right_ok = end == bytes.len() || !is_ascii_word_byte(bytes[end]);
        if left_ok && right_ok && !is_zero_error_occurrence(lower, start, end) {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn line_looks_like_failure_cause(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    contains_ascii_word(&lower, "fatal")
        || contains_ascii_word(&lower, "traceback")
        || contains_ascii_word(&lower, "oom")
        || contains_ascii_word(&lower, "killed")
        || contains_non_zero_error_word(&lower)
        || names_an_exception(line)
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
mod tests {
    use super::*;

    #[test]
    fn debug_report_preserves_exact_pretty_json_bytes() {
        let report = DebugReport {
            schema_version: 1,
            tracked: false,
            compose_file: PathBuf::from("compose.yaml"),
            job_id: None,
            summary: DebugSummary {
                scheduler_state: None,
                failed_service: None,
                exit_code: None,
                log_path: None,
                likely_cause: None,
                fix: None,
                next_command: "hpc-compose up -f compose.yaml".to_string(),
            },
            status: None,
            ps: None,
            batch_log: Some(DebugLogTail {
                service_name: None,
                path: PathBuf::from("logs/batch.log"),
                present: false,
                lines: Vec::new(),
                note: Some("batch log missing".to_string()),
            }),
            service_logs: Vec::new(),
            notes: Vec::new(),
            recommendation: "run plan first".to_string(),
            preflight: None,
        };

        let actual = crate::output::to_pretty_json(&report).expect("serialize debug fixture");
        let expected = r#"{
  "schema_version": 1,
  "tracked": false,
  "compose_file": "compose.yaml",
  "job_id": null,
  "summary": {
    "scheduler_state": null,
    "failed_service": null,
    "exit_code": null,
    "log_path": null,
    "next_command": "hpc-compose up -f compose.yaml"
  },
  "status": null,
  "ps": null,
  "batch_log": {
    "service_name": null,
    "path": "logs/batch.log",
    "present": false,
    "lines": [],
    "note": "batch log missing"
  },
  "service_logs": [],
  "notes": [],
  "recommendation": "run plan first",
  "preflight": null
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));
    }

    #[test]
    fn failure_cause_matcher_requires_word_boundaries_and_ignores_zero_error_summaries() {
        for benign in [
            "loading bloom weights from checkpoint",
            "room temperature calibrated",
            "completed build with 0 errors and 2 warnings",
            "validation summary: errors: 0, skipped: 1",
            "linter finished: errors=0",
            "error: 0",
            "no errors detected",
            "zero errors found",
            "skilledup worker ready",
            "fatalistic heuristic disabled",
        ] {
            assert!(
                !line_looks_like_failure_cause(benign),
                "benign line must not match failure cause: {benign:?}"
            );
        }

        for real_failure in [
            "ERROR: connection refused on port 8000",
            "slurmstepd: error: Detected 1 oom-kill event",
            "OOM killer terminated rank 0",
            "Traceback (most recent call last):",
            "FATAL: checkpoint directory missing",
            "Process killed by signal 9",
            "finished with 3 errors",
            "errors: 2 failed checks",
            "ERROR: aborting (0 errors allowed)",
            "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 2.00 GiB",
            "KeyError: 'lr'",
        ] {
            assert!(
                line_looks_like_failure_cause(real_failure),
                "failure line must match: {real_failure:?}"
            );
        }
    }

    fn log(service: Option<&str>, lines: &[&str]) -> DebugLogTail {
        DebugLogTail {
            service_name: service.map(str::to_string),
            path: PathBuf::from("unused.log"),
            present: true,
            lines: lines.iter().map(|line| line.to_string()).collect(),
            note: None,
        }
    }

    #[test]
    fn a_traceback_is_summed_up_by_the_error_it_ends_with() {
        let traceback = "Traceback (most recent call last):";
        let named = [log(
            Some("trainer"),
            &["step 12", traceback, "  File \"t.py\"", "KeyError: 'lr'"],
        )];
        assert_eq!(failure_line(&named, "trainer"), Some("KeyError: 'lr'"));
        assert_eq!(failure_line(&named, "other"), None);
        // Cut off before the error: the traceback itself is still a lead.
        let cut = [log(Some("trainer"), &[traceback, "  File \"t.py\""])];
        assert_eq!(failure_line(&cut, "trainer"), Some(traceback));
    }

    #[test]
    fn a_failed_service_shows_its_own_log_and_names_the_others() {
        let logs = [
            log(None, &[]),
            log(Some("tensorboard"), &["ready"]),
            log(Some("trainer"), &["boom"]),
        ];
        let names = |logs: &[&DebugLogTail]| -> Vec<Option<String>> {
            logs.iter().map(|log| log.service_name.clone()).collect()
        };
        let (shown, others) = logs_to_show(logs.iter().collect(), Some("trainer"));
        assert_eq!(names(&shown), [Some("trainer".to_string())]);
        assert_eq!(others, ["tensorboard"]);
        let (shown, others) = logs_to_show(logs.iter().collect(), None);
        assert_eq!((shown.len(), others.len()), (3, 0));
    }

    fn sample_status_snapshot(
        state: &str,
        terminal: bool,
        failed: bool,
        failed_service: Option<&str>,
    ) -> hpc_compose::job::observations::StatusSnapshot {
        use hpc_compose::job::observations::{BatchLogStatus, PsServiceRow, SchedulerStatus};
        use hpc_compose::job::repository::{
            SchedulerSource, SubmissionBackend, SubmissionKind, SubmissionRecord,
        };
        let services = if let Some(name) = failed_service {
            vec![PsServiceRow {
                service_name: name.to_string(),
                path: PathBuf::from(format!("{name}.log")),
                present: true,
                updated_at: None,
                updated_age_seconds: None,
                log_path: None,
                step_name: None,
                launch_index: Some(0),
                launcher_pid: None,
                healthy: Some(false),
                completed_successfully: Some(false),
                readiness_configured: None,
                status: Some("failed".to_string()),
                failure_policy_mode: None,
                restart_count: None,
                max_restarts: None,
                window_seconds: None,
                max_restarts_in_window: None,
                restart_failures_in_window: None,
                last_exit_code: Some(137),
                started_at: Some(10),
                ready_at: None,
                finished_at: Some(85),
                stop_reason: None,
                duration_seconds: Some(75),
                assertions: None,
                placement_mode: None,
                nodes: None,
                ntasks: None,
                ntasks_per_node: None,
                nodelist: None,
            }]
        } else {
            Vec::new()
        };
        hpc_compose::job::observations::StatusSnapshot {
            record: SubmissionRecord {
                schema_version: 3,
                backend: SubmissionBackend::Slurm,
                kind: SubmissionKind::Main,
                job_id: "9001".to_string(),
                submitted_at: 1,
                compose_file: PathBuf::from("compose.yaml"),
                overlay_files: Vec::new(),
                submit_dir: PathBuf::from("/work"),
                script_path: PathBuf::from("job.sbatch"),
                cache_dir: PathBuf::from("/work/cache"),
                runtime_root: None,
                batch_log: PathBuf::from("slurm-9001.out"),
                batch_log_managed: false,
                service_logs: std::collections::BTreeMap::new(),
                artifact_export_dir: None,
                resume_dir: None,
                service_name: None,
                command_override: None,
                requested_walltime: None,
                slurm_array: None,
                config_snapshot_yaml: None,
                cached_artifacts: Vec::new(),
                provenance: None,
                script_sha256: None,
                archived_script_path: None,
                lineage: None,
                cluster_profile: None,
            },
            scheduler: SchedulerStatus {
                state: state.to_string(),
                source: SchedulerSource::Squeue,
                terminal,
                failed,
                detail: None,
            },
            queue_diagnostics: None,
            array: None,
            verification: None,
            log_dir: PathBuf::from("/work/logs"),
            batch_log: BatchLogStatus {
                path: PathBuf::from("slurm-9001.out"),
                present: true,
                updated_at: None,
                updated_age_seconds: None,
            },
            services,
            telemetry_coverage: Vec::new(),
            watchdog: None,
            attempt: None,
            is_resume: None,
            resume_dir: None,
            attention: Default::default(),
            freshness: Default::default(),
            phase_strip: None,
            job_started_at_unix: None,
        }
    }

    fn report_from_status(
        status: Option<hpc_compose::job::observations::StatusSnapshot>,
        ps: Option<hpc_compose::job::observations::PsSnapshot>,
        tracked: bool,
    ) -> DebugReport {
        let summary = status
            .as_ref()
            .map(|s| build_debug_summary(s, "hpc-compose logs --job-id 9001".to_string(), None))
            .unwrap_or(DebugSummary {
                scheduler_state: None,
                failed_service: None,
                exit_code: None,
                log_path: None,
                likely_cause: None,
                fix: None,
                next_command: "hpc-compose plan".to_string(),
            });
        DebugReport {
            schema_version: 1,
            tracked,
            compose_file: PathBuf::from("compose.yaml"),
            job_id: tracked.then(|| "9001".to_string()),
            summary,
            status,
            ps,
            batch_log: None,
            service_logs: Vec::new(),
            notes: Vec::new(),
            recommendation: "check logs".to_string(),
            preflight: None,
        }
    }

    #[test]
    fn build_debug_verdict_covers_failed_service_scheduler_failure_and_active_states() {
        // Failed service with duration + error line
        let failed_svc_status = sample_status_snapshot("FAILED", true, true, Some("trainer"));
        let mut report = report_from_status(Some(failed_svc_status), None, true);
        report.service_logs = vec![log(Some("trainer"), &["OOM killer terminated rank 0"])];
        let verdict = build_debug_verdict(&report).expect("failed service verdict");
        assert!(verdict.contains("trainer"));
        assert!(verdict.contains("exit 137"));
        assert!(verdict.contains("after 1m 15s"));
        assert!(verdict.contains("OOM killer"));

        // Scheduler failed without a failed service, with likely_cause
        let sched_failed = sample_status_snapshot("OUT_OF_MEMORY", true, true, None);
        let mut sched_report = report_from_status(Some(sched_failed), None, true);
        assert_eq!(
            sched_report.summary.log_path,
            Some(PathBuf::from("slurm-9001.out"))
        );
        sched_report.summary.likely_cause = Some("exceeded memory limit".to_string());
        let sched_verdict = build_debug_verdict(&sched_report).expect("scheduler failed verdict");
        assert!(sched_verdict.contains("ended in OUT_OF_MEMORY"));
        assert!(sched_verdict.contains("exceeded memory limit"));

        // Running / active job
        let running = sample_status_snapshot("RUNNING", false, false, None);
        let running_report = report_from_status(Some(running), None, true);
        let active_verdict = build_debug_verdict(&running_report).expect("active verdict");
        assert!(active_verdict.contains("is currently RUNNING"));
    }

    #[test]
    fn emit_debug_report_covers_untracked_succeeded_ps_fallback_and_log_tails() {
        // Untracked archive report with notes
        let mut untracked = report_from_status(None, None, false);
        untracked.notes = vec!["archive note".to_string()];
        emit_debug_report(&untracked, OutputFormat::Text, true, false, false)
            .expect("emit untracked");

        // Tracked succeeded report with notes (short path)
        let ok_status = sample_status_snapshot("COMPLETED", true, false, None);
        let mut ok_report = report_from_status(Some(ok_status), None, true);
        ok_report.notes = vec!["completed note".to_string()];
        emit_debug_report(&ok_report, OutputFormat::Text, false, false, false)
            .expect("emit succeeded");

        // Tracked report with status=None and ps=Some, diagnosed summary, other logs, empty & noted logs
        let failed_status = sample_status_snapshot("FAILED", true, true, Some("trainer"));
        let ps = ps_snapshot_from_status(&failed_status);
        let mut ps_report = report_from_status(None, Some(ps), true);
        ps_report.summary.failed_service = Some("trainer".to_string());
        ps_report.summary.likely_cause = Some("OOM".to_string());
        ps_report.summary.fix = Some("increase mem".to_string());
        ps_report.batch_log = Some(DebugLogTail {
            service_name: None,
            path: PathBuf::from("slurm-9001.out"),
            present: true,
            lines: Vec::new(),
            note: None,
        });
        ps_report.service_logs = vec![
            DebugLogTail {
                service_name: Some("trainer".to_string()),
                path: PathBuf::from("trainer.log"),
                present: true,
                lines: Vec::new(),
                note: Some("log truncated".to_string()),
            },
            log(Some("helper"), &["still alive"]),
        ];
        ps_report.notes = vec!["extra note".to_string()];
        emit_debug_report(&ps_report, OutputFormat::Text, false, false, false)
            .expect("emit ps fallback");

        // Empty present log tail (no note) hits "(empty)" branch
        print_debug_log_tail("batch", ps_report.batch_log.as_ref().unwrap());
    }

    #[test]
    fn debug_guidance_covers_archive_diagnosed_failed_terminal_and_active_branches() {
        use crate::terminal_state::{NextStep, RunDiagnosis};

        // Archive mode without logs or failed service falls back to `events --archive-root`.
        let mut archive_snap = sample_status_snapshot("FAILED", true, true, None);
        archive_snap.batch_log.present = false;
        let (next, rec) = debug_guidance(
            output::DiagnosisContext::Archive(Path::new("/tmp/archive")),
            &archive_snap,
            None,
            false,
            None,
        );
        assert!(next.contains("hpc-compose events --archive-root"), "{next}");
        assert!(rec.contains("archived evidence"));

        // Live mode with diagnosis NextStep::Preflight when preflight already ran switches to Logs.
        let diag = RunDiagnosis {
            likely_cause: "bad env".to_string(),
            fix: "fix env".to_string(),
            next_step: NextStep::Preflight,
        };
        let (next, _) = debug_guidance(
            output::DiagnosisContext::Live(""),
            &archive_snap,
            Some("trainer"),
            true,
            Some(&diag),
        );
        assert!(next.contains("hpc-compose logs"), "{next}");

        // Live mode failed service without diagnosis points directly to service logs.
        let failed_svc = sample_status_snapshot("FAILED", true, true, Some("trainer"));
        let (next, rec) = debug_guidance(
            output::DiagnosisContext::Live(""),
            &failed_svc,
            None,
            false,
            None,
        );
        assert!(next.contains("--service trainer"), "{next}");
        assert!(rec.contains("prints the whole file"));

        // Live mode scheduler failure without failed service: preflight not run vs already run.
        let sched_fail = sample_status_snapshot("FAILED", true, true, None);
        let (next_no_pf, rec_no_pf) = debug_guidance(
            output::DiagnosisContext::Live(""),
            &sched_fail,
            None,
            false,
            None,
        );
        assert!(next_no_pf.contains("--preflight"), "{next_no_pf}");
        assert!(rec_no_pf.contains("check prerequisites"));
        let (next_pf, rec_pf) = debug_guidance(
            output::DiagnosisContext::Live(""),
            &sched_fail,
            None,
            true,
            None,
        );
        assert!(next_pf.contains("hpc-compose logs"), "{next_pf}");
        assert!(rec_pf.contains("service logs"));

        // Live mode terminal job with artifact_export_dir configured suggests `artifacts`.
        let mut terminal_export = sample_status_snapshot("COMPLETED", true, false, None);
        terminal_export.record.artifact_export_dir = Some("/exports".to_string());
        let (next_art, rec_art) = debug_guidance(
            output::DiagnosisContext::Live(""),
            &terminal_export,
            None,
            false,
            None,
        );
        assert!(next_art.contains("hpc-compose artifacts"), "{next_art}");
        assert!(rec_art.contains("export its configured artifacts"));

        // Live mode active job suggests `watch`.
        let active = sample_status_snapshot("RUNNING", false, false, None);
        let (next_watch, rec_watch) = debug_guidance(
            output::DiagnosisContext::Live(""),
            &active,
            Some("trainer"),
            false,
            None,
        );
        assert!(next_watch.contains("hpc-compose watch"), "{next_watch}");
        assert!(rec_watch.contains("still active"));
    }

    #[test]
    fn debug_command_rejects_unknown_service_and_propagates_preflight_failure() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let cache_dir = root.join("cache");
        std::fs::create_dir_all(&cache_dir).unwrap();
        let compose = root.join("compose.yaml");
        std::fs::write(
            &compose,
            format!(
                "name: dbg-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
                cache_dir.display()
            ),
        )
        .unwrap();

        let squeue = root.join("fake-squeue");
        let sacct = root.join("fake-sacct");
        crate::platform::write_test_script(&squeue, "#!/bin/sh\necho COMPLETED\n");
        crate::platform::write_test_script(&sacct, "#!/bin/sh\necho COMPLETED\n");

        let context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: root.to_path_buf(),
            compose_file_override: Some(compose.clone()),
            binary_overrides: hpc_compose::context::BinaryOverrides {
                sbatch: Some("/definitely/missing-sbatch".to_string()),
                srun: Some("/definitely/missing-srun".to_string()),
                enroot: Some("/definitely/missing-enroot".to_string()),
                squeue: Some(squeue.display().to_string()),
                sacct: Some(sacct.display().to_string()),
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();

        let loaded =
            load::load_submission_inputs(load::LoadRequest::from_context(&context)).unwrap();
        let record = hpc_compose::job::repository::build_submission_record_with_options(
            &compose,
            root,
            &root.join("job.sbatch"),
            &loaded.runtime_plan,
            "9123",
            &hpc_compose::job::repository::SubmissionRecordBuildOptions::default(),
        )
        .unwrap();
        hpc_compose::job::repository::write_submission_record(&record).unwrap();

        // Unknown service produces suggestion error.
        let unknown_err = debug(
            context.clone(),
            Some("9123".to_string()),
            None,
            Some("nonexistent".to_string()),
            20,
            false,
            Some(OutputFormat::Json),
            true,
            false,
            false,
        )
        .expect_err("unknown service");
        assert!(
            unknown_err.to_string().contains("nonexistent"),
            "{unknown_err:#}"
        );

        // Re-running preflight with explicit missing binaries reports preflight failure (exit 3).
        let pf_err = debug(
            context,
            Some("9123".to_string()),
            None,
            None,
            20,
            true,
            Some(OutputFormat::Text),
            false,
            false,
            false,
        )
        .expect_err("preflight failure");
        assert_eq!(crate::exit::exit_code_for(&pf_err), 3);
    }
}
