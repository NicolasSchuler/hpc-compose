use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::{
    BinaryOverrides, ResolveRequest, ResolvedContext, resolve_with_compose_files,
};
use hpc_compose::job::{
    observations::{SchedulerOptions, build_status_snapshot_from_record, ps_snapshot_from_status},
    repository::load_submission_record_from_archive_root,
};
use hpc_compose::preflight::Options as PreflightOptions;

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
        let report = load::run_preflight_checks(
            &runtime_plan,
            &PreflightOptions {
                enroot_bin: preflight_context.binaries.enroot.value.clone(),
                apptainer_bin: preflight_context.binaries.apptainer.value.clone(),
                singularity_bin: preflight_context.binaries.singularity.value.clone(),
                sbatch_bin: preflight_context.binaries.sbatch.value.clone(),
                scancel_bin: preflight_context.binaries.scancel.value.clone(),
                srun_bin: preflight_context.binaries.srun.value.clone(),
                scontrol_bin: preflight_context.binaries.scontrol.value.clone(),
                require_submit_tools: true,
                skip_prepare: false,
                fs_probes: false,
                fs_probe_timeout: PreflightOptions::default().fs_probe_timeout,
                cluster_profile,
            },
        );
        preflight_failed = report.has_errors();
        if output_format == OutputFormat::Text && (!quiet || report.has_errors()) {
            output::print_report("Preflight", &report, true);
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
        emit_debug_report(&report, output_format)?;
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
    let batch_log = DebugLogTail {
        service_name: None,
        path: status_snapshot.batch_log.path.clone(),
        present: status_snapshot.batch_log.present,
        lines: tail_file_lines(&status_snapshot.batch_log.path, lines)?,
        note: (!status_snapshot.batch_log.present).then_some(
            "batch log is missing; the job may not have started or the scheduler wrote elsewhere"
                .to_string(),
        ),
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
            note: (!service.present).then_some(
                "service log is missing; check the batch log for launch-time failures".to_string(),
            ),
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
    emit_debug_report(&report, output_format)?;
    if preflight_failed {
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new("preflight failed"),
        ));
    }
    Ok(())
}

pub(super) fn resolve_context_for_tracked_compose(
    context: &ResolvedContext,
    compose_files: Vec<PathBuf>,
) -> Result<ResolvedContext> {
    if context.compose_input.is_some() && context.effective_compose_files() == compose_files {
        return Ok(context.clone());
    }
    resolve_with_compose_files(
        &ResolveRequest {
            cwd: context.cwd.clone(),
            profile: context.selected_profile.clone(),
            settings_file: context.settings_path.clone(),
            compose_file_override: None,
            binary_overrides: resolved_binary_overrides(context),
            huggingface_cli_bin: Some(context.huggingface_cli_bin.clone()),
        },
        &compose_files,
    )
}

fn resolved_binary_overrides(context: &ResolvedContext) -> BinaryOverrides {
    BinaryOverrides {
        enroot: Some(context.binaries.enroot.value.clone()),
        apptainer: Some(context.binaries.apptainer.value.clone()),
        singularity: Some(context.binaries.singularity.value.clone()),
        salloc: Some(context.binaries.salloc.value.clone()),
        sbatch: Some(context.binaries.sbatch.value.clone()),
        srun: Some(context.binaries.srun.value.clone()),
        scontrol: Some(context.binaries.scontrol.value.clone()),
        sinfo: Some(context.binaries.sinfo.value.clone()),
        squeue: Some(context.binaries.squeue.value.clone()),
        sacct: Some(context.binaries.sacct.value.clone()),
        sstat: Some(context.binaries.sstat.value.clone()),
        scancel: Some(context.binaries.scancel.value.clone()),
        ssh: Some(context.binaries.ssh.value.clone()),
        rsync: Some(context.binaries.rsync.value.clone()),
        ssh_keygen: Some(context.binaries.ssh_keygen.value.clone()),
        cosign: Some(context.binaries.cosign.value.clone()),
    }
}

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

fn emit_debug_report(report: &DebugReport, output_format: OutputFormat) -> Result<()> {
    match output_format {
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(report)
                    .context("failed to serialize debug output")?
            );
        }
        OutputFormat::Text => {
            println!(
                "{}",
                hpc_compose::term::styled_label(
                    "compose file",
                    &report.compose_file.display().to_string()
                )
            );
            if !report.tracked {
                println!("tracked job: none");
                print_debug_summary(&report.summary);
                for note in &report.notes {
                    println!("note: {note}");
                }
                println!("recommendation: {}", report.recommendation);
                return Ok(());
            }
            print_debug_summary(&report.summary);
            if let Some(status) = report.status.as_ref() {
                // The diagnosis already leads the debug summary above.
                output::print_status_snapshot(status, None)
                    .context("failed to write debug status output")?;
            }
            if let Some(ps) = report.ps.as_ref() {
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
            let step = diagnosis.map_or(crate::terminal_state::NextStep::Logs, |d| d.next_step);
            let next = output::diagnosis_next_command_for_context(
                step,
                diagnosis_context,
                &snapshot.record.job_id,
                failed_service,
            )
            .unwrap_or_else(|| {
                let archive =
                    crate::shell_quote::quote_if_needed_for_display(&root.display().to_string());
                let id = crate::shell_quote::quote_if_needed_for_display(&snapshot.record.job_id);
                format!("hpc-compose events --archive-root {archive} --job-id {id}")
            });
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
}
