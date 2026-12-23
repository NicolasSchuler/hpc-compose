use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    observations::{SchedulerOptions, build_status_snapshot_from_record, ps_snapshot_from_status},
    repository::load_submission_record_from_archive_root,
};

use super::{load_discovered_cluster_profile, resolve_tracked_record};
use crate::commands::load;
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
        emit_debug_report(&report, output_format, archive_mode)?;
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
    );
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
    emit_debug_report(&report, output_format, archive_mode)?;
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
                println!(
                    "{}",
                    hpc_compose::term::styled_label(
                        "compose file",
                        &report.compose_file.display().to_string()
                    )
                );
                println!("tracked job: none");
                print_debug_summary(&report.summary);
                for note in &report.notes {
                    println!("note: {note}");
                }
                println!("recommendation: {}", report.recommendation);
                return Ok(());
            }
            if let Some(verdict) = build_debug_verdict(report) {
                println!("{verdict}");
            }
            print_debug_summary(&report.summary);
            if let Some(status) = report.status.as_ref() {
                // The verdict and diagnosis already lead the debug summary
                // above; `status` renders the job header, service table, and
                // compose file once (`ANA-17`, `CLI-20`), so we neither repeat
                // `compose file:` above nor duplicate a second `ps` table here.
                output::print_status_snapshot_for_mode(status, None, archive_mode)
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
            if let Some(batch_log) = report.batch_log.as_ref() {
                print_debug_log_tail("Batch log", batch_log);
            }
            if !report.service_logs.is_empty() {
                println!(
                    "{}",
                    hpc_compose::term::styled_section_header("Service log tails:")
                );
                for log in &report.service_logs {
                    let label = log.service_name.as_deref().unwrap_or("service");
                    print_debug_log_tail(label, log);
                }
            }
            for note in &report.notes {
                println!("note: {note}");
            }
            println!("recommendation: {}", report.recommendation);
        }
    }
    Ok(())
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
        let first_err = report
            .service_logs
            .iter()
            .find(|log| log.service_name.as_deref() == Some(failed.service_name.as_str()))
            .and_then(|log| {
                log.lines
                    .iter()
                    .rev()
                    .find(|line| line_looks_like_failure_cause(line))
            })
            .map(|line| format!("; log: {}", line.trim()));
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

fn print_debug_summary(summary: &DebugSummary) {
    println!(
        "{}",
        hpc_compose::term::styled_section_header("Debug summary:")
    );
    if let Some(state) = summary.scheduler_state.as_deref() {
        println!("  scheduler state: {state}");
    }
    if let Some(service) = summary.failed_service.as_deref() {
        println!("  failed service: {service}");
    }
    if let Some(exit_code) = summary.exit_code {
        println!("  exit code: {exit_code}");
    }
    if let Some(cause) = summary.likely_cause.as_deref() {
        println!("  likely cause: {cause}");
    }
    if let Some(fix) = summary.fix.as_deref() {
        println!("  fix: {fix}");
    }
    println!("  next command: {}", summary.next_command);
    if let Some(path) = summary.log_path.as_ref() {
        println!("  relevant log: {}", path.display());
    }
}

fn print_debug_log_tail(label: &str, log: &DebugLogTail) {
    println!(
        "{} {} (present: {})",
        hpc_compose::term::styled_section_header(label),
        log.path.display(),
        if log.present { "yes" } else { "no" }
    );
    if let Some(note) = &log.note {
        println!("  note: {note}");
    }
    if log.lines.is_empty() {
        println!("  <no log lines>");
    } else {
        for line in &log.lines {
            println!("  {line}");
        }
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
    let failed_service = service.or_else(|| {
        snapshot
            .failed_service()
            .map(|failed| failed.service_name.as_str())
    });
    let command_context = match diagnosis_context {
        output::DiagnosisContext::Live(context) => context,
        output::DiagnosisContext::Archive(root) => {
            let archive =
                crate::shell_quote::quote_if_needed_for_display(&root.display().to_string());
            let id = crate::shell_quote::quote_if_needed_for_display(&snapshot.record.job_id);
            let logs_present =
                snapshot.batch_log.present || snapshot.services.iter().any(|svc| svc.present);
            let completed = snapshot.scheduler.terminal && !snapshot.scheduler.failed;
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
    if snapshot.scheduler.failed {
        let next = if preflight_was_run {
            logs
        } else {
            format!("hpc-compose debug{target}{service_arg} --preflight")
        };
        let recommendation = if preflight_was_run {
            format!(
                "The tracked job failed. Inspect the batch log above and use `{next}` for service logs."
            )
        } else {
            format!(
                "The tracked job failed. Run `{next}` to check prerequisites, then inspect the batch log above."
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
        } else {
            logs
        };
        let recommendation = if export_configured {
            format!("The tracked job is terminal. Use `{next}` to export its configured artifacts.")
        } else {
            format!(
                "The tracked job is terminal. Use `{next}` to review its service logs; no artifact export directory was configured."
            )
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
        ] {
            assert!(
                line_looks_like_failure_cause(real_failure),
                "failure line must match: {real_failure:?}"
            );
        }
    }
}
