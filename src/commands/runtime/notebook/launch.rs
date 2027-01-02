use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    lifecycle::pid_is_running,
    observations::{
        SchedulerOptions, SchedulerStatus, ServiceRuntimeStateFile, build_status_snapshot,
        load_runtime_state, probe_scheduler_status, runtime_state_is_terminal, wait_for_job_start,
    },
    repository::{SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions},
};
use hpc_compose::render::RenderTarget;
use hpc_compose::spec::{ReadinessSpec, RuntimeBackend, RuntimeConfig};

use super::super::common::{
    PrepareFlags, ensure_batch_submission_supported, ensure_not_interrupted, requested_walltime,
    tracked_cached_artifacts, watch_with_fallback,
};
use super::super::local::{
    PreparedLocalLaunch, ensure_local_submit_supported, generate_local_job_id,
    print_tracked_submission, start_prepared_local_launch, warn_local_ignored_scheduler_settings,
};
use super::super::pipeline::{
    PreflightStageOptions, PrepareStageOptions, RenderScriptStageOptions, ScriptRenderMode,
    collect_and_attach_submit_provenance, render_submission_script, run_preflight_stage,
    run_prepare_stage,
};
use super::super::resources::{ResourceCliOptions, build_synthetic_service_plan_with_runtime};
use super::super::submission;
use super::presets::{
    NotebookArgs, NotebookConnection, NotebookManageCommands, build_connection,
    build_connection_output, build_notebook_service_spec_with_token, build_server_command,
    connection_lines, generate_token, notebook_followup_commands, preset_for,
    readiness_spec_for_args, resolve_image_for_backend, strip_terminal_controls,
};
use crate::commands::load::load_discovered_cluster_profile;
use crate::interrupt::InterruptGuard;
use crate::output;
use crate::output::runtime::NotebookDryRunOutput;
use crate::progress::{ProgressReporter, QueueWaitProgress};
use crate::{term, watch_ui};

fn default_notebook_script_path(cwd: &Path, local: bool) -> PathBuf {
    if local {
        cwd.join("hpc-compose-notebook.local.sh")
    } else {
        cwd.join("hpc-compose-notebook.sbatch")
    }
}

/// How often the readiness wait re-checks scheduler state, so a notebook job
/// that crashes before printing its URL fails fast instead of waiting for the
/// full readiness timeout.
const NOTEBOOK_SCHEDULER_CHECK_INTERVAL: Duration = Duration::from_secs(2);

/// Number of trailing log lines included when a notebook job ends early.
const NOTEBOOK_FAILURE_LOG_TAIL_LINES: usize = 20;

/// Most bytes read from the end of each log for a notebook failure report,
/// which also bounds how much of that log the error message can carry.
const NOTEBOOK_FAILURE_LOG_TAIL_BYTES: u64 = 8 * 1024;

/// Scheduler handle for the notebook readiness wait; `None` for `--local`,
/// whose supervisor is not visible to squeue/sacct.
struct NotebookSchedulerWatch<'a> {
    record: &'a SubmissionRecord,
    options: &'a SchedulerOptions,
    /// Quoted ` -f FILE [--settings-file ..] [--profile ..]` for follow-up hints.
    context_args: &'a str,
    /// Values redacted from log excerpts in a failure report.
    redacted_values: &'a BTreeSet<String>,
}

fn wait_for_notebook_log(
    log_path: &Path,
    pattern: &str,
    timeout: Duration,
    scheduler: Option<NotebookSchedulerWatch<'_>>,
) -> Result<String> {
    let regex = regex::Regex::new(pattern)
        .with_context(|| format!("notebook readiness pattern '{pattern}' is not a valid regex"))?;
    let started = Instant::now();
    let mut last_scheduler_check = Instant::now();
    loop {
        match fs::read_to_string(log_path) {
            Ok(content) if regex.is_match(&content) => return Ok(content),
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => bail!("failed to read notebook log {}: {err}", log_path.display()),
        }
        if let Some(watch) = scheduler.as_ref()
            && last_scheduler_check.elapsed() >= NOTEBOOK_SCHEDULER_CHECK_INTERVAL
        {
            last_scheduler_check = Instant::now();
            let status = probe_scheduler_status(&watch.record.job_id, watch.options);
            if status.terminal {
                return Err(notebook_job_ended_error(
                    watch.record,
                    &status,
                    log_path,
                    watch.redacted_values,
                ));
            }
        }
        if started.elapsed() >= timeout {
            let job_hint = scheduler
                .as_ref()
                .map(|watch| {
                    format!(
                        "; job {id} may still be running — stop it with `hpc-compose cancel{args} --job-id {id}`",
                        id = watch.record.job_id,
                        args = watch.context_args,
                    )
                })
                .unwrap_or_default();
            bail!(
                "notebook did not become ready within {}s; inspect the log at {} and the tracked job with `hpc-compose status`{job_hint}",
                timeout.as_secs(),
                log_path.display()
            );
        }
        thread::sleep(Duration::from_millis(500));
    }
}

/// The last [`NOTEBOOK_FAILURE_LOG_TAIL_LINES`] lines within the final
/// [`NOTEBOOK_FAILURE_LOG_TAIL_BYTES`] of a log, made safe to print: terminal
/// control sequences are stripped and `redacted_values` (the notebook token
/// and resolved secrets) are replaced. A line cut by the byte window is
/// dropped rather than shown partially, so a cut secret cannot leak a
/// fragment that no longer matches its redaction. Best effort: a missing or
/// unreadable log yields nothing.
fn notebook_failure_log_tail(path: &Path, redacted_values: &BTreeSet<String>) -> Vec<String> {
    let Ok(mut file) = fs::File::open(path) else {
        return Vec::new();
    };
    let Ok(len) = file.metadata().map(|metadata| metadata.len()) else {
        return Vec::new();
    };
    let start = len.saturating_sub(NOTEBOOK_FAILURE_LOG_TAIL_BYTES);
    let mut bytes = Vec::new();
    if file.seek(SeekFrom::Start(start)).is_err()
        || file
            .take(NOTEBOOK_FAILURE_LOG_TAIL_BYTES)
            .read_to_end(&mut bytes)
            .is_err()
    {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&bytes);
    let text = if start > 0 {
        text.split_once('\n').map_or("", |(_, rest)| rest)
    } else {
        &text
    };
    let lines = text.lines().collect::<Vec<_>>();
    lines[lines.len().saturating_sub(NOTEBOOK_FAILURE_LOG_TAIL_LINES)..]
        .iter()
        .map(|line| {
            crate::redaction::redact_freeform_string(
                &strip_terminal_controls(line),
                redacted_values,
                false,
            )
        })
        .collect()
}

/// Values a notebook failure report must never print: every resolved secret
/// plus the notebook's own access token.
fn notebook_redacted_values(context: &ResolvedContext, token: &str) -> BTreeSet<String> {
    let mut values = context.diagnostic_secret_values();
    if !token.is_empty() {
        values.insert(token.to_string());
    }
    values
}

/// Builds the error for a notebook job that reached a terminal scheduler state
/// (FAILED, CANCELLED, TIMEOUT, OUT_OF_MEMORY, or even COMPLETED) before its
/// server became ready, including the (bounded, sanitized, and redacted) tail
/// of the service and batch logs.
fn notebook_job_ended_error(
    record: &SubmissionRecord,
    status: &SchedulerStatus,
    log_path: &Path,
    redacted_values: &BTreeSet<String>,
) -> anyhow::Error {
    let mut message = format!(
        "notebook job {} ended with scheduler state {} before the server became ready",
        record.job_id, status.state
    );
    if let Some(detail) = status.detail.as_deref() {
        message.push_str(&format!(" ({detail})"));
    }
    for (label, path) in [
        ("notebook log", log_path),
        ("batch log", record.batch_log.as_path()),
    ] {
        // Best effort: an unreadable log must not mask the job failure itself.
        let tail = notebook_failure_log_tail(path, redacted_values);
        if !tail.is_empty() {
            message.push_str(&format!("\n{label} ({}):\n", path.display()));
            for line in tail {
                message.push_str(&format!("  {line}\n"));
            }
        }
    }
    message.push_str(&format!(
        "\ninspect with `hpc-compose logs -f {file} --job-id {id}` or `hpc-compose debug -f {file} --job-id {id}`",
        file = record.compose_file.display(),
        id = record.job_id,
    ));
    anyhow::anyhow!(message)
}

/// The `--format json` error for Ctrl-C during the notebook queue wait. It
/// replaces the human detach summary on stderr, so it names the job that
/// keeps its place in the queue and the exact reattach and cancel commands.
fn notebook_queue_wait_interrupted(
    job_id: &str,
    command_context: &str,
) -> crate::interrupt::InterruptedError {
    let target = format!(
        "{command_context} --job-id {}",
        crate::shell_quote::quote_if_needed_for_display(job_id)
    );
    crate::interrupt::InterruptedError::new(
        "queue wait",
        format!(
            "notebook job {job_id} keeps its place in the queue; reattach with `hpc-compose watch{target}` or stop it with `hpc-compose cancel{target}`"
        ),
    )
}

fn print_notebook_connection(connection: &NotebookConnection, context_args: &str, job_id: &str) {
    let [status, stop] = notebook_followup_commands(context_args, job_id);
    println!();
    for line in connection_lines(
        connection,
        &NotebookManageCommands {
            status: &status,
            stop: &stop,
        },
        &term::StyleContext::stdout(),
    ) {
        println!("{line}");
    }
}

fn first_nodelist_host(nodelist: &str) -> Option<String> {
    nodelist
        .split(|ch: char| ch == ',' || ch.is_ascii_whitespace())
        .find(|token| !token.is_empty())
        .map(str::to_string)
}

fn local_notebook_is_alive(state: Option<&ServiceRuntimeStateFile>) -> bool {
    let Some(state) = state else {
        return false;
    };
    if runtime_state_is_terminal(state) {
        return false;
    }
    let supervisor_alive = state
        .supervisor_pid
        .filter(|pid| *pid > 0)
        .is_some_and(pid_is_running);
    let service_alive = state.services.iter().any(|svc| {
        svc.service_name == "notebook"
            && svc
                .launcher_pid
                .filter(|pid| *pid > 0)
                .is_some_and(pid_is_running)
    });
    supervisor_alive || service_alive
}

fn local_notebook_has_ended(state: Option<&ServiceRuntimeStateFile>) -> bool {
    let Some(state) = state else {
        return false;
    };
    if runtime_state_is_terminal(state) {
        return true;
    }
    if let Some(pid) = state.supervisor_pid.filter(|pid| *pid > 0)
        && !pid_is_running(pid)
    {
        return true;
    }
    state.services.iter().any(|svc| {
        svc.service_name == "notebook"
            && svc.last_exit_code.is_some()
            && !svc
                .launcher_pid
                .filter(|pid| *pid > 0)
                .is_some_and(pid_is_running)
    })
}

fn notebook_runtime_ended_error(
    record: &SubmissionRecord,
    state: Option<&ServiceRuntimeStateFile>,
    log_path: &Path,
    redacted_values: &BTreeSet<String>,
) -> anyhow::Error {
    let detail = state
        .and_then(|s| s.job_status.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("EXITED");
    let mut message = format!(
        "notebook job {} ended ({detail}) before the server became ready",
        record.job_id
    );
    for (label, path) in [
        ("notebook log", log_path),
        ("batch log", record.batch_log.as_path()),
    ] {
        let tail = notebook_failure_log_tail(path, redacted_values);
        if !tail.is_empty() {
            message.push_str(&format!("\n{label} ({}):\n", path.display()));
            for line in tail {
                message.push_str(&format!("  {line}\n"));
            }
        }
    }
    message.push_str(&format!(
        "\ninspect with `hpc-compose logs -f {file} --job-id {id}` or `hpc-compose debug -f {file} --job-id {id}`",
        file = record.compose_file.display(),
        id = record.job_id,
    ));
    anyhow::anyhow!(message)
}

/// Waits for a TCP-probed notebook service (such as RStudio Server) to become
/// ready. Checks scheduler/process liveness before state or TCP probes, never
/// falls back to log-pattern matching (so errors like `rserver: command not
/// found` cannot spoof readiness), and requires a live tracked supervisor or
/// service before accepting a local `127.0.0.1:<port>` TCP connect.
fn wait_for_notebook_tcp_ready(
    record: &SubmissionRecord,
    log_path: &Path,
    port: u16,
    timeout: Duration,
    local: bool,
    redacted_values: &BTreeSet<String>,
    scheduler: Option<NotebookSchedulerWatch<'_>>,
) -> Result<String> {
    let started = Instant::now();
    let mut last_scheduler_check: Option<Instant> = None;
    loop {
        if let Some(watch) = scheduler.as_ref()
            && last_scheduler_check
                .is_none_or(|checked| checked.elapsed() >= NOTEBOOK_SCHEDULER_CHECK_INTERVAL)
        {
            last_scheduler_check = Some(Instant::now());
            let status = probe_scheduler_status(&watch.record.job_id, watch.options);
            if status.terminal {
                return Err(notebook_job_ended_error(
                    watch.record,
                    &status,
                    log_path,
                    watch.redacted_values,
                ));
            }
        }

        let state = load_runtime_state(record);
        if local {
            if local_notebook_has_ended(state.as_ref()) {
                return Err(notebook_runtime_ended_error(
                    record,
                    state.as_ref(),
                    log_path,
                    redacted_values,
                ));
            }
            if local_notebook_is_alive(state.as_ref()) {
                if state.as_ref().is_some_and(|s| {
                    s.services.iter().any(|svc| {
                        svc.service_name == "notebook"
                            && (svc.healthy == Some(true) || svc.ready_at.is_some())
                    })
                }) {
                    return Ok(fs::read_to_string(log_path).unwrap_or_default());
                }
                if port > 0 {
                    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
                    if TcpStream::connect_timeout(&addr, Duration::from_millis(250)).is_ok() {
                        let latest_state = load_runtime_state(record);
                        if local_notebook_is_alive(latest_state.as_ref()) {
                            return Ok(fs::read_to_string(log_path).unwrap_or_default());
                        }
                    }
                }
            }
        } else if let Some(state) = state.as_ref() {
            if runtime_state_is_terminal(state) {
                return Err(notebook_runtime_ended_error(
                    record,
                    Some(state),
                    log_path,
                    redacted_values,
                ));
            }
            if state.services.iter().any(|svc| {
                svc.service_name == "notebook"
                    && (svc.healthy == Some(true) || svc.ready_at.is_some())
            }) {
                return Ok(fs::read_to_string(log_path).unwrap_or_default());
            }
        }

        if started.elapsed() >= timeout {
            let job_hint = scheduler
                .as_ref()
                .map(|watch| {
                    format!(
                        "; job {id} may still be running — stop it with `hpc-compose cancel{args} --job-id {id}`",
                        id = watch.record.job_id,
                        args = watch.context_args,
                    )
                })
                .unwrap_or_default();
            bail!(
                "notebook did not become ready within {}s; inspect the log at {} and the tracked job with `hpc-compose status`{job_hint}",
                timeout.as_secs(),
                log_path.display()
            );
        }
        thread::sleep(Duration::from_millis(500));
    }
}

/// Options for `hpc-compose notebook`.
#[derive(Debug, Clone)]
pub(crate) struct NotebookLaunchOptions {
    pub(crate) nb_args: NotebookArgs,
    pub(crate) backend: RuntimeBackend,
    pub(crate) resource_options: ResourceCliOptions,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) ready_timeout: Duration,
    pub(crate) follow: bool,
    pub(crate) dry_run: bool,
    pub(crate) flags: PrepareFlags,
    pub(crate) local: bool,
    pub(crate) quiet: bool,
    pub(crate) format: Option<OutputFormat>,
}

pub(crate) fn notebook(context: ResolvedContext, options: NotebookLaunchOptions) -> Result<()> {
    let NotebookLaunchOptions {
        nb_args,
        backend,
        resource_options,
        script_out,
        ready_timeout,
        follow,
        dry_run,
        flags,
        local,
        quiet,
        format,
    } = options;
    // JSON output emits a single document on stdout, so every human-readable
    // print on the submit path is gated on `!json_mode`. `--follow` streams a
    // live log view that cannot coexist with a single JSON document.
    let _interrupt_guard = (!dry_run).then(InterruptGuard::install);
    let json_mode = matches!(output::resolve_output_format(format), OutputFormat::Json);
    if json_mode && follow {
        return Err(crate::exit::UsageError::new(
            "--format json is incompatible with --follow (which streams a live log view)",
        )
        .into());
    }
    let preset = preset_for(nb_args.kind);
    let image = resolve_image_for_backend(&nb_args, &preset, backend)?;
    let token = nb_args.token.clone().unwrap_or_else(generate_token);
    let redacted_values = notebook_redacted_values(&context, &token);
    let command = build_server_command(&nb_args, &token);
    let readiness = readiness_spec_for_args(&nb_args, &preset);
    let service = build_notebook_service_spec_with_token(
        &nb_args,
        image.as_deref(),
        command,
        readiness.clone(),
        Some(&token),
    );
    let job_name = format!("hpc-compose-notebook-{}", preset.kind.as_str());
    let runtime_plan = build_synthetic_service_plan_with_runtime(
        &context,
        &job_name,
        "notebook",
        service,
        &resource_options,
        None,
        RuntimeConfig {
            backend,
            ..RuntimeConfig::default()
        },
    )?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let file = context.cwd.join(format!("{job_name}.yaml"));

    if local {
        ensure_local_submit_supported(&runtime_plan)?;
        warn_local_ignored_scheduler_settings(&runtime_plan);
    } else {
        ensure_batch_submission_supported(&runtime_plan, false, local)?;
    }
    let cluster_profile = if local {
        None
    } else {
        load_discovered_cluster_profile(&context)?
    };

    let progress = ProgressReporter::new(!quiet && !json_mode);
    // --dry-run is a static preview: skip host probes and image preparation so
    // it works without a runtime backend or network access.
    run_preflight_stage(
        &context,
        &runtime_plan,
        PreflightStageOptions {
            require_slurm: !local,
            skip_prepare: flags.skip_prepare,
            run_host_checks: !dry_run && !flags.no_preflight,
            check_sbatch: !local,
            sbatch_bin_override: None,
            cluster_profile: cluster_profile.as_ref(),
            text_output: !json_mode,
            quiet,
            progress,
            failure_action: "before launching the notebook",
            check_interrupt: !dry_run,
        },
    )?;

    let prepare_summary = run_prepare_stage(
        &context,
        &runtime_plan,
        PrepareStageOptions {
            flags,
            enabled: !dry_run,
            text_output: !json_mode,
            quiet,
            step: None,
            check_interrupt: !dry_run,
        },
    )?;

    let local_job_id = local.then(generate_local_job_id);
    let script_path =
        script_out.unwrap_or_else(|| default_notebook_script_path(&context.cwd, local));
    let rendered = render_submission_script(
        &context,
        &runtime_plan,
        RenderScriptStageOptions {
            mode: match local_job_id.as_deref() {
                Some(job_id) => ScriptRenderMode::Local {
                    job_id,
                    dev_reload: false,
                },
                None => ScriptRenderMode::Slurm {
                    target: RenderTarget::Sbatch,
                    cluster_profile: cluster_profile.as_ref(),
                },
            },
            script_path,
            step_label: "Rendering notebook script",
            progress,
        },
    )?;
    let script_path = rendered.script_path;
    let script_bytes = rendered.script_bytes;

    if dry_run {
        if json_mode {
            println!(
                "{}",
                crate::output::to_pretty_json(&NotebookDryRunOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    dry_run: true,
                    submitted: false,
                    kind: nb_args.kind.as_str().to_string(),
                    script_path,
                    cache_dir: runtime_plan.cache_dir,
                })
                .context("failed to serialize notebook dry-run output")?
            );
        } else {
            println!(
                "{}",
                term::styled_success(&format!(
                    "rendered notebook launcher: {}",
                    script_path.display()
                ))
            );
        }
        return Ok(());
    }

    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Notebook,
        service_name: Some("notebook".to_string()),
        // The notebook launcher contains the access token. Keep it confined
        // to the private script and the explicit connection handoff.
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: None,
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_and_attach_submit_provenance(
            None,
            &context.cwd,
            &runtime_plan,
            &script_path,
            prepare_summary.as_ref(),
        ),
        script_sha256: Some(rendered.script_sha256),
        ..SubmissionRecordBuildOptions::default()
    };
    ensure_not_interrupted("render")?;

    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };

    // Submit -----------------------------------------------------------------
    let record = if local {
        let prepared = PreparedLocalLaunch {
            file: file.clone(),
            submit_dir,
            script_path: script_path.clone(),
            script_bytes,
            runtime_plan: runtime_plan.clone(),
            record_options,
            output_format: if json_mode {
                OutputFormat::Json
            } else {
                OutputFormat::Text
            },
            local_job_id: local_job_id.context("missing synthetic local job id")?,
        };
        start_prepared_local_launch(&prepared)?.record
    } else {
        let record = submission::submit(
            &context,
            submission::Request {
                file: &file,
                submit_dir: &submit_dir,
                script_path: &script_path,
                script_bytes: &script_bytes,
                runtime_plan: &runtime_plan,
                record_options: &record_options,
            },
            &progress,
        )?
        .into_tracked(quiet || json_mode)?;
        // Wait until the allocation is RUNNING before polling the log. Queue
        // progress goes to stderr and is silenced for --quiet/--format json so
        // stdout carries only the final JSON document.
        let start_status = {
            let _interrupt_guard = crate::interrupt::InterruptGuard::install();
            let queue_progress = QueueWaitProgress::new(!json_mode && !quiet, None);
            wait_for_job_start(&record, &scheduler_options, None, &queue_progress).map_err(
                |err| {
                    if err
                        .downcast_ref::<crate::interrupt::InterruptedError>()
                        .is_none()
                    {
                        return err;
                    }
                    let command_context =
                        output::command_context_args(&context, &record.compose_file);
                    if json_mode {
                        // stderr carries only NDJSON under --format json, so the
                        // reattach/cancel guidance rides in the final error
                        // object instead of a human detach summary.
                        notebook_queue_wait_interrupted(&record.job_id, &command_context).into()
                    } else {
                        output::print_detach_summary(
                            &record,
                            &queue_progress.last_state(),
                            &command_context,
                        );
                        crate::interrupt::InterruptedError::new("queue wait", "").into()
                    }
                },
            )?
        };
        if start_status.terminal {
            let log_path = record
                .service_logs
                .get("notebook")
                .cloned()
                .unwrap_or_else(|| record.batch_log.clone());
            return Err(notebook_job_ended_error(
                &record,
                &start_status,
                &log_path,
                &redacted_values,
            ));
        }
        record
    };

    if !json_mode {
        // The connection details printed below are the notebook's real result,
        // so the submission block stays visible even under --quiet.
        print_tracked_submission(
            &context,
            &runtime_plan,
            &script_path,
            &record,
            if local {
                "launched locally"
            } else {
                "submitted"
            },
            false,
        )?;
    }

    // Readiness gate --------------------------------------------------------
    let log_path = record
        .service_logs
        .get("notebook")
        .with_context(|| "tracked notebook service log path was not recorded")?;
    if !json_mode {
        println!(
            "{}",
            term::styled_dim(&format!(
                "waiting for notebook to become ready (timeout {}s)...",
                ready_timeout.as_secs()
            ))
        );
    }
    let context_args = output::command_context_args(&context, &file);
    let scheduler_watch = (!local).then_some(NotebookSchedulerWatch {
        record: &record,
        options: &scheduler_options,
        context_args: &context_args,
        redacted_values: &redacted_values,
    });
    let log_text = match &readiness {
        ReadinessSpec::Tcp { port, .. } => wait_for_notebook_tcp_ready(
            &record,
            log_path,
            *port,
            ready_timeout,
            local,
            &redacted_values,
            scheduler_watch,
        )?,
        _ => wait_for_notebook_log(
            log_path,
            preset.readiness_log_pattern,
            ready_timeout,
            scheduler_watch,
        )?,
    };

    let (compute_node, login_node) = if local {
        (None, None)
    } else {
        let snapshot = build_status_snapshot(&file, Some(&record.job_id), &scheduler_options)?;
        let compute = snapshot
            .services
            .iter()
            .find(|row| row.service_name == "notebook")
            .and_then(|row| row.nodelist.as_deref())
            .and_then(first_nodelist_host);
        // Configured login_host wins over the hostname guess; both may be None,
        // in which case the hint degrades to a <login-node> placeholder.
        (
            compute,
            context
                .login_host
                .clone()
                .or_else(crate::platform::current_fqdn_hostname),
        )
    };
    let connection = build_connection(
        &nb_args,
        &preset,
        &token,
        &log_text,
        compute_node.as_deref(),
        login_node.as_deref(),
        local,
    )?;
    if json_mode {
        let out = build_connection_output(
            &connection,
            compute_node.as_deref(),
            login_node.as_deref(),
            &record.job_id,
            &file,
        );
        println!("{}", crate::output::to_pretty_json(&out)?);
    } else {
        print_notebook_connection(&connection, &context_args, &record.job_id);
    }

    if follow {
        // Line mode keeps the connection steps above in the scrollback; the
        // alternate-screen TUI would hide them while the notebook runs.
        println!(
            "{} {}",
            term::StyleContext::stdout().muted("notebook:"),
            connection.url
        );
        return output::finish_watch(
            &record,
            watch_with_fallback(
                &record,
                &scheduler_options,
                Some("notebook"),
                100,
                WatchMode::Line,
                HoldOnExit::Failure,
                watch_ui::WatchPrefs::from_context(&context),
            )?,
            &output::command_context_args(&context, &record.compose_file),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::net::Ipv4Addr;
    use std::path::PathBuf;
    use std::time::Duration;

    use hpc_compose::job::{
        observations::{SchedulerOptions, SchedulerStatus},
        repository::{SchedulerSource, SubmissionBackend},
    };

    use super::{
        NOTEBOOK_FAILURE_LOG_TAIL_BYTES, NOTEBOOK_FAILURE_LOG_TAIL_LINES, NotebookDryRunOutput,
        NotebookSchedulerWatch, ServiceRuntimeStateFile, SubmissionRecord,
        default_notebook_script_path, first_nodelist_host, local_notebook_has_ended,
        local_notebook_is_alive, notebook_failure_log_tail, notebook_job_ended_error,
        notebook_queue_wait_interrupted, wait_for_notebook_log, wait_for_notebook_tcp_ready,
    };

    #[test]
    fn notebook_job_ended_error_redacts_sanitizes_and_bounds_log_tails() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path();
        let image = root.join("local.sqsh");
        fs::write(&image, "sqsh").expect("image");
        let compose = root.join("nb.yaml");
        fs::write(
            &compose,
            format!(
                "name: nb\nservices:\n  notebook:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                image.display(),
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb.sbatch"),
            &plan,
            "4242",
            SubmissionBackend::Slurm,
        )
        .expect("record");

        let token = "0123456789abcdef0123456789abcdef";
        let secret = "hf-secret-value-123";
        let notebook_log = root.join("notebook.log");
        let mut log = (0..2_000)
            .map(|index| format!("filler line {index}\n"))
            .collect::<String>();
        log.push_str(&format!(
            "[I] Jupyter Server is running at http://node07:8888/lab?token={token}\n"
        ));
        log.push_str("\x1b]0;retitled\x07\x1b[2J\x1b[31mcleared screen\x1b[0m\n");
        log.push_str(&format!("HF_TOKEN={secret}\n"));
        log.push_str("Traceback: boom\n");
        fs::write(&notebook_log, log).expect("notebook log");
        // A huge line right before the last one: the byte window cuts it, so
        // it is dropped instead of shown partially.
        fs::create_dir_all(record.batch_log.parent().expect("batch dir")).expect("batch dir");
        fs::write(
            &record.batch_log,
            format!("{}\nlast batch line {token}\n", "z".repeat(100 * 1024)),
        )
        .expect("batch log");

        let status = SchedulerStatus {
            state: "FAILED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        };
        let redacted = BTreeSet::from([token.to_string(), secret.to_string()]);
        let message =
            notebook_job_ended_error(&record, &status, &notebook_log, &redacted).to_string();

        assert!(
            message.starts_with(
                "notebook job 4242 ended with scheduler state FAILED before the server became ready"
            ),
            "{message}"
        );
        assert!(!message.contains(token), "{message}");
        assert!(!message.contains(secret), "{message}");
        assert!(message.contains("lab?token=<redacted>"), "{message}");
        assert!(message.contains("HF_TOKEN=<redacted>"), "{message}");
        assert!(message.contains("last batch line <redacted>"), "{message}");
        assert!(
            !message.chars().any(|ch| ch.is_control() && ch != '\n'),
            "terminal controls must be stripped: {message:?}"
        );
        assert!(message.contains("  cleared screen\n"), "{message}");
        assert!(message.contains("  Traceback: boom\n"), "{message}");
        assert!(!message.contains("zzzz"), "a cut line is never shown");
        let notebook_section = message.split("batch log").next().expect("notebook section");
        assert_eq!(
            notebook_section.matches("\n  ").count(),
            NOTEBOOK_FAILURE_LOG_TAIL_LINES
        );
        assert!(
            message.len() < 2 * NOTEBOOK_FAILURE_LOG_TAIL_BYTES as usize,
            "log excerpts are bounded: {} bytes",
            message.len()
        );
        assert!(message.contains("hpc-compose logs -f "), "{message}");
        assert!(message.contains("--job-id 4242"), "{message}");
    }

    #[test]
    fn notebook_queue_wait_interrupt_names_the_job_and_follow_ups() {
        let err = notebook_queue_wait_interrupted("4242", " -f 'nb.yaml'");
        assert_eq!(err.phase, "queue wait");
        assert_eq!(
            err.to_string(),
            "interrupted during queue wait; notebook job 4242 keeps its place in the queue; reattach with `hpc-compose watch -f 'nb.yaml' --job-id 4242` or stop it with `hpc-compose cancel -f 'nb.yaml' --job-id 4242`"
        );
    }

    #[test]
    fn notebook_dry_run_output_preserves_exact_pretty_json_bytes() {
        let output = NotebookDryRunOutput {
            schema_version: 1,
            dry_run: true,
            submitted: false,
            kind: "jupyter".to_string(),
            script_path: PathBuf::from("scripts/notebook.sbatch"),
            cache_dir: PathBuf::from("cache"),
        };

        let actual =
            crate::output::to_pretty_json(&output).expect("serialize notebook dry-run fixture");
        let expected = r#"{
  "schema_version": 1,
  "dry_run": true,
  "submitted": false,
  "kind": "jupyter",
  "script_path": "scripts/notebook.sbatch",
  "cache_dir": "cache"
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));
    }

    #[test]
    fn first_nodelist_host_splits_commas_and_whitespace() {
        assert_eq!(first_nodelist_host("n1 n2"), Some("n1".to_string()));
        assert_eq!(first_nodelist_host("n1,n2"), Some("n1".to_string()));
        assert_eq!(
            first_nodelist_host("  gpu01\tgpu02 "),
            Some("gpu01".to_string())
        );
        assert_eq!(first_nodelist_host("   "), None);
    }

    #[cfg(unix)]
    #[test]
    fn wait_for_notebook_tcp_ready_rejects_log_errors_and_dead_local_supervisors() {
        use std::net::TcpListener;
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: nb-tcp\nslurm:\n  cache_dir: {}\nservices:\n  notebook:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // Case 1 (Slurm): log says `rserver: command not found` and Slurm reports FAILED.
        // Readiness must fail immediately instead of matching the log text.
        let slurm_record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb.sbatch"),
            &plan,
            "91001",
            SubmissionBackend::Slurm,
        )
        .expect("slurm record");
        let slurm_log = root.join("notebook-slurm.log");
        fs::write(&slurm_log, "sh: 1: rserver: command not found\n").expect("write log");
        let squeue_bin = root.join("fake-squeue");
        let sacct_bin = root.join("fake-sacct");
        fs::write(&squeue_bin, "#!/bin/sh\nexit 0\n").expect("squeue");
        fs::write(&sacct_bin, "#!/bin/sh\necho 'FAILED|0|0|None'\n").expect("sacct");
        for bin in [&squeue_bin, &sacct_bin] {
            fs::set_permissions(bin, PermissionsExt::from_mode(0o755)).expect("chmod");
        }
        let sched_opts = SchedulerOptions {
            squeue_bin: squeue_bin.display().to_string(),
            sacct_bin: sacct_bin.display().to_string(),
        };
        let redacted = BTreeSet::new();
        let err = wait_for_notebook_tcp_ready(
            &slurm_record,
            &slurm_log,
            8787,
            Duration::from_secs(5),
            false,
            &redacted,
            Some(NotebookSchedulerWatch {
                record: &slurm_record,
                options: &sched_opts,
                context_args: "",
                redacted_values: &redacted,
            }),
        )
        .expect_err("failed job with rserver error must not report ready");
        assert!(
            err.to_string()
                .contains("ended with scheduler state FAILED"),
            "{err:#}"
        );

        // Case 2 (--local): an unrelated listener occupies 127.0.0.1:<port>,
        // while the tracked local supervisor PID is already dead.
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind loopback");
        let port = listener.local_addr().expect("local addr").port();
        let local_record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb-local.sh"),
            &plan,
            "local-91002",
            SubmissionBackend::Local,
        )
        .expect("local record");
        let state_path = hpc_compose::job::repository::state_path_for_record(&local_record);
        fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir");
        fs::write(
            &state_path,
            serde_json::json!({
                "job_status": "RUNNING",
                "supervisor_pid": u32::MAX,
                "services": []
            })
            .to_string(),
        )
        .expect("write local state");
        let local_log = root.join("notebook-local.log");
        fs::write(&local_log, "rserver: command not found\n").expect("write local log");

        let local_err = wait_for_notebook_tcp_ready(
            &local_record,
            &local_log,
            port,
            Duration::from_secs(5),
            true,
            &redacted,
            None,
        )
        .expect_err("dead local supervisor must not accept an unrelated TCP listener");
        assert!(local_err.to_string().contains("ended"), "{local_err:#}");
        drop(listener);
    }

    #[test]
    fn notebook_failure_log_tail_handles_missing_redaction_and_truncation() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let missing = tmp.path().join("does-not-exist.log");
        assert!(notebook_failure_log_tail(&missing, &BTreeSet::new()).is_empty());

        let log_path = tmp.path().join("nb.log");
        let secret = "tok-super-secret-999";
        let mut content = String::new();
        // Exceed the 8 KiB tail window so the first cut line is dropped.
        content.push_str(&"X".repeat(NOTEBOOK_FAILURE_LOG_TAIL_BYTES as usize + 128));
        content.push('\n');
        content.push_str(&format!(
            "\x1b[31murl=http://node:8888/?token={secret}\x1b[0m\n"
        ));
        content.push_str("plain trailing line\n");
        fs::write(&log_path, content).expect("write log");

        let redacted = BTreeSet::from([secret.to_string()]);
        let tail = notebook_failure_log_tail(&log_path, &redacted);
        assert_eq!(
            tail,
            vec![
                "url=http://node:8888/?token=<redacted>".to_string(),
                "plain trailing line".to_string(),
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn wait_for_notebook_tcp_ready_succeeds_on_loopback_listener_and_times_out_immediately() {
        use std::net::TcpListener;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: nb-tcp-ok\nslurm:\n  cache_dir: {}\nservices:\n  notebook:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // Local success via ephemeral loopback TcpListener while current PID is live supervisor.
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind loopback");
        let port = listener.local_addr().expect("local addr").port();
        let local_record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb-local.sh"),
            &plan,
            "local-91100",
            SubmissionBackend::Local,
        )
        .expect("local record");
        let state_path = hpc_compose::job::repository::state_path_for_record(&local_record);
        fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir");
        fs::write(
            &state_path,
            serde_json::json!({
                "job_status": "RUNNING",
                "supervisor_pid": std::process::id(),
                "services": []
            })
            .to_string(),
        )
        .expect("write local state");
        let local_log = root.join("local-nb.log");
        fs::write(&local_log, "rstudio listening\n").expect("write log");
        let redacted = BTreeSet::new();

        let body = wait_for_notebook_tcp_ready(
            &local_record,
            &local_log,
            port,
            Duration::from_secs(2),
            true,
            &redacted,
            None,
        )
        .expect("live supervisor + loopback listener should report ready");
        assert!(body.contains("rstudio listening"), "{body}");
        drop(listener);

        // Local immediate timeout when port is not listening (port = 0 skips TCP connect).
        let timeout_err = wait_for_notebook_tcp_ready(
            &local_record,
            &local_log,
            0,
            Duration::ZERO,
            true,
            &redacted,
            None,
        )
        .expect_err("zero timeout should fail immediately");
        assert!(
            timeout_err
                .to_string()
                .contains("notebook did not become ready within 0s"),
            "{timeout_err:#}"
        );

        // Slurm mode: healthy service in runtime state returns Ok; terminal state fails; zero timeout includes cancel hint.
        let slurm_record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb-slurm.sbatch"),
            &plan,
            "91101",
            SubmissionBackend::Slurm,
        )
        .expect("slurm record");
        let squeue_bin = root.join("fake-squeue");
        let sacct_bin = root.join("fake-sacct");
        crate::platform::write_test_script(&squeue_bin, "#!/bin/sh\necho '91101|RUNNING|None'\n");
        crate::platform::write_test_script(&sacct_bin, "#!/bin/sh\nexit 0\n");
        let sched_opts = SchedulerOptions {
            squeue_bin: squeue_bin.display().to_string(),
            sacct_bin: sacct_bin.display().to_string(),
        };
        let slurm_state_path = hpc_compose::job::repository::state_path_for_record(&slurm_record);
        fs::create_dir_all(slurm_state_path.parent().expect("state dir")).expect("mkdir");
        fs::write(
            &slurm_state_path,
            serde_json::json!({
                "job_status": "RUNNING",
                "services": [{ "service_name": "notebook", "healthy": true }]
            })
            .to_string(),
        )
        .expect("write slurm state");
        let slurm_ready = wait_for_notebook_tcp_ready(
            &slurm_record,
            &local_log,
            8787,
            Duration::from_secs(2),
            false,
            &redacted,
            Some(NotebookSchedulerWatch {
                record: &slurm_record,
                options: &sched_opts,
                context_args: " -f nb.yaml",
                redacted_values: &redacted,
            }),
        )
        .expect("healthy runtime state should report ready");
        assert!(slurm_ready.contains("rstudio listening"), "{slurm_ready}");

        // Slurm terminal runtime state fails cleanly even if squeue hasn't caught up.
        fs::write(
            &slurm_state_path,
            serde_json::json!({
                "job_status": "FAILED",
                "services": []
            })
            .to_string(),
        )
        .expect("write terminal slurm state");
        let slurm_term_err = wait_for_notebook_tcp_ready(
            &slurm_record,
            &local_log,
            8787,
            Duration::from_secs(2),
            false,
            &redacted,
            Some(NotebookSchedulerWatch {
                record: &slurm_record,
                options: &sched_opts,
                context_args: " -f nb.yaml",
                redacted_values: &redacted,
            }),
        )
        .expect_err("terminal runtime state must fail");
        assert!(
            slurm_term_err.to_string().contains("ended (FAILED)"),
            "{slurm_term_err:#}"
        );

        // Slurm zero timeout includes cancel hint.
        let _ = fs::remove_file(&slurm_state_path);
        let slurm_timeout_err = wait_for_notebook_tcp_ready(
            &slurm_record,
            &local_log,
            8787,
            Duration::ZERO,
            false,
            &redacted,
            Some(NotebookSchedulerWatch {
                record: &slurm_record,
                options: &sched_opts,
                context_args: " -f nb.yaml",
                redacted_values: &redacted,
            }),
        )
        .expect_err("zero timeout in slurm mode should fail");
        assert!(
            slurm_timeout_err
                .to_string()
                .contains("hpc-compose cancel -f nb.yaml --job-id 91101"),
            "{slurm_timeout_err:#}"
        );
    }

    #[test]
    fn wait_for_notebook_log_and_local_state_helpers_cover_match_timeout_and_liveness() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let log_path = tmp.path().join("jupyter.log");

        // Invalid regex returns context error.
        let bad_re = wait_for_notebook_log(&log_path, "[unclosed", Duration::ZERO, None)
            .expect_err("invalid regex");
        assert!(
            bad_re.to_string().contains("not a valid regex"),
            "{bad_re:#}"
        );

        // Immediate timeout on missing log.
        let timeout_err = wait_for_notebook_log(&log_path, "http://", Duration::ZERO, None)
            .expect_err("missing log zero timeout");
        assert!(
            timeout_err
                .to_string()
                .contains("notebook did not become ready within 0s"),
            "{timeout_err:#}"
        );

        // Immediate match returns full log content.
        fs::write(
            &log_path,
            "Jupyter Server is running at http://node01:8888/lab\n",
        )
        .expect("write log");
        let matched = wait_for_notebook_log(&log_path, "http://", Duration::from_secs(1), None)
            .expect("pattern match");
        assert!(matched.contains("http://node01:8888/lab"), "{matched}");

        // Default script paths and local liveness helpers.
        assert_eq!(
            default_notebook_script_path(tmp.path(), true),
            tmp.path().join("hpc-compose-notebook.local.sh")
        );
        assert_eq!(
            default_notebook_script_path(tmp.path(), false),
            tmp.path().join("hpc-compose-notebook.sbatch")
        );
        assert!(!local_notebook_is_alive(None));
        assert!(!local_notebook_has_ended(None));

        let exited_service_state: hpc_compose::job::observations::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "job_status": "RUNNING",
                "services": [{
                    "service_name": "notebook",
                    "launcher_pid": u32::MAX,
                    "last_exit_code": 1
                }]
            }))
            .expect("state json");
        assert!(!local_notebook_is_alive(Some(&exited_service_state)));
        assert!(local_notebook_has_ended(Some(&exited_service_state)));
    }

    #[test]
    fn notebook_wait_and_failure_helpers_cover_error_detail_and_healthy_branches() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();

        // Directory path fails read_to_string (non-NotFound error).
        let dir_as_log = root.join("log-dir");
        fs::create_dir_all(&dir_as_log).unwrap();
        assert!(
            wait_for_notebook_log(&dir_as_log, "ready", Duration::ZERO, None)
                .expect_err("dir log error")
                .to_string()
                .contains("failed to read notebook log")
        );

        // notebook_failure_log_tail: missing file and directory (unreadable bytes) both return empty.
        let redacted = BTreeSet::new();
        assert!(notebook_failure_log_tail(&root.join("missing.log"), &redacted).is_empty());
        assert!(notebook_failure_log_tail(&dir_as_log, &redacted).is_empty());

        // Existing non-matching log + scheduler watch zero timeout includes cancel hint.
        let non_matching_log = root.join("notebook.log");
        fs::write(&non_matching_log, "starting server...\n").unwrap();
        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "notebook",
            "job_id": "92001",
            "submitted_at": 1,
            "compose_file": root.join("nb.yaml").display().to_string(),
            "submit_dir": root.display().to_string(),
            "script_path": root.join("nb.sbatch").display().to_string(),
            "cache_dir": root.join("cache").display().to_string(),
            "batch_log": root.join("slurm-92001.out").display().to_string(),
            "batch_log_managed": false,
            "service_logs": {
                "notebook": non_matching_log.display().to_string()
            }
        }))
        .unwrap();
        let sched_opts = SchedulerOptions {
            squeue_bin: "/definitely/missing-squeue".to_string(),
            sacct_bin: "/definitely/missing-sacct".to_string(),
        };
        let timeout_err = wait_for_notebook_log(
            &non_matching_log,
            "READY_TOKEN",
            Duration::ZERO,
            Some(NotebookSchedulerWatch {
                record: &record,
                options: &sched_opts,
                context_args: " -f nb.yaml",
                redacted_values: &redacted,
            }),
        )
        .expect_err("non-matching zero timeout");
        assert!(
            timeout_err
                .to_string()
                .contains("hpc-compose cancel -f nb.yaml --job-id 92001"),
            "{timeout_err:#}"
        );

        // notebook_job_ended_error includes optional scheduler detail.
        let status = SchedulerStatus {
            state: "OUT_OF_MEMORY".to_string(),
            source: hpc_compose::job::repository::SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: Some("oom-kill event".to_string()),
        };
        let ended_err = notebook_job_ended_error(&record, &status, &non_matching_log, &redacted);
        assert!(ended_err.to_string().contains("(oom-kill event)"));

        // Terminal runtime state marks local notebook not alive and ended.
        let terminal_state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
            "job_status": "FAILED",
            "services": []
        }))
        .unwrap();
        assert!(!local_notebook_is_alive(Some(&terminal_state)));
        assert!(local_notebook_has_ended(Some(&terminal_state)));

        // Local TCP wait succeeds immediately when live supervisor + healthy service in state.json.
        let state_dir = root.join(".hpc-compose/92001");
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(
            state_dir.join("state.json"),
            serde_json::json!({
                "job_status": "RUNNING",
                "supervisor_pid": std::process::id(),
                "services": [{
                    "service_name": "notebook",
                    "healthy": true
                }]
            })
            .to_string(),
        )
        .unwrap();
        let local_ready = wait_for_notebook_tcp_ready(
            &record,
            &non_matching_log,
            8787,
            Duration::from_secs(1),
            true,
            &redacted,
            None,
        )
        .expect("local healthy state");
        assert!(local_ready.contains("starting server"));

        // Slurm TCP wait succeeds when healthy service in state.json.
        let slurm_ready = wait_for_notebook_tcp_ready(
            &record,
            &non_matching_log,
            8787,
            Duration::from_secs(1),
            false,
            &redacted,
            None,
        )
        .expect("slurm healthy state");
        assert!(slurm_ready.contains("starting server"));
    }
}
