use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::{ResolvedContext, ValueSource};
use hpc_compose::job::{
    ArtifactExportOptions, CleanupMode, CleanupReport, JobInventoryEntry, JobState,
    RunBundleExportOptions, SchedulerOptions, SubmissionBackend, SubmissionRecord,
    build_cleanup_report, build_deep_cleanup_report, export_run_bundle, jobs_dir_for,
    load_submission_record_from_archive_root, probe_scheduler_status, remove_submission_record,
    run_cleanup_report, run_deep_cleanup_report, runtime_job_root_for_record, scan_job_inventory,
    state_path_for_record, verify_run_bundle,
};

use super::local::stop_local_supervisor;
use super::{
    cached_artifacts_for_teardown, cancel_job_with_text_output, latest_record_path,
    purge_cached_artifacts, resolve_tracked_record,
};
use crate::commands::load;
use crate::output;

/// Exports tracked artifacts to the configured `export_dir` before teardown reaps
/// the runtime payload, returning the export directory when an export ran. No-ops
/// when `--no-export` is set, no record was found, export is not configured, or
/// the teardown manifest is absent (nothing collected yet). Failing to export is
/// an error so the destructive reap does not silently discard results — the user
/// can retry or pass `--no-export`.
fn maybe_auto_export_artifacts(
    record: Option<&SubmissionRecord>,
    no_export: bool,
    show_progress: bool,
) -> Result<Option<std::path::PathBuf>> {
    if no_export {
        return Ok(None);
    }
    let Some(record) = record else {
        return Ok(None);
    };
    if record.artifact_export_dir.is_none()
        || !crate::job::artifact_manifest_path_for_record(record).exists()
    {
        return Ok(None);
    }
    let report = super::export_artifacts_with_progress(
        show_progress,
        &record.compose_file,
        Some(&record.job_id),
        &ArtifactExportOptions::default(),
    )
    .with_context(|| {
        format!(
            "failed to auto-export artifacts for job {} before teardown; re-run `hpc-compose artifacts` or pass --no-export to tear down without exporting",
            record.job_id
        )
    })?;
    Ok(Some(report.export_dir))
}

/// What `cancel`/`down` do after stopping the scheduler job or local supervisor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CancelMode {
    /// `cancel`: stop the job and keep tracked metadata, logs, and runtime state
    /// so follow-up commands (`logs`, `status`, `debug`, `artifacts`) still work.
    StopOnly,
    /// `down`: stop the job, auto-export artifacts unless `--no-export`, remove
    /// tracked metadata/logs/runtime state, and optionally purge cached images.
    Teardown,
}

/// Teardown knobs that only apply to [`CancelMode::Teardown`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct TeardownOptions {
    pub purge_cache: bool,
    pub no_export: bool,
    pub graceful: bool,
}

const DEFAULT_GRACEFUL_STOP_TIMEOUT_SECONDS: u64 = 30;
const GRACEFUL_STOP_POLL_INTERVAL: Duration = Duration::from_millis(200);

fn graceful_stop_timeout() -> Duration {
    let secs = env::var("HPC_COMPOSE_GRACEFUL_TIMEOUT_SECONDS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|&secs| secs > 0)
        .unwrap_or(DEFAULT_GRACEFUL_STOP_TIMEOUT_SECONDS);
    Duration::from_secs(secs)
}

fn runtime_state_is_terminal(record: &SubmissionRecord) -> bool {
    let path = state_path_for_record(record);
    let Ok(raw) = fs::read_to_string(path) else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return false;
    };
    if value
        .get("job_exit_code")
        .and_then(|v| v.as_i64())
        .is_some()
    {
        return true;
    }
    value
        .get("job_status")
        .and_then(|v| v.as_str())
        .is_some_and(|status| JobState::parse(status).is_terminal())
}

fn stopped_marker_completed(
    control_dir: &Path,
    request_id: &str,
    had_stopped_before: bool,
) -> bool {
    let Ok(raw) = fs::read_to_string(control_dir.join("stopped")) else {
        return false;
    };
    if raw
        .lines()
        .any(|line| line.trim() == format!("request_id={request_id}"))
    {
        return true;
    }
    // If no marker existed before our request and the supervisor finished its
    // own `cleanup()` (which writes `exit_code=` as its very last step after
    // `collect_artifacts` and `stage_out_paths`), teardown is complete.
    !had_stopped_before
        && raw
            .lines()
            .any(|line| line.trim().starts_with("exit_code="))
}

fn graceful_cleanup_already_finished(record: &SubmissionRecord, control_dir: &Path) -> bool {
    control_dir.join("stopped").is_file() && runtime_state_is_terminal(record)
}

fn wait_for_graceful_cleanup(
    control_dir: &Path,
    request_id: &str,
    had_stopped_before: bool,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if stopped_marker_completed(control_dir, request_id, had_stopped_before) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(GRACEFUL_STOP_POLL_INTERVAL);
    }
}

/// The job `cancel`/`down` act on, resolved exactly once. Resolving before the
/// confirmation prompt and passing the same target into [`cancel`] pins the
/// approved job: a concurrent submission that becomes the newest tracked
/// record while the prompt is open can never redirect the cancel.
#[derive(Debug, Clone)]
pub(crate) struct CancelTarget {
    /// Tracked metadata, or `None` for an explicit `--job-id` that has none.
    pub(crate) record: Option<SubmissionRecord>,
    /// The scheduler job id (or local job id) to stop.
    pub(crate) job_id: String,
}

impl CancelTarget {
    /// Resolves the tracked submission targeted by `cancel`/`down`. An explicit
    /// `--job-id` without tracked metadata yields `record: None`; with no job id
    /// the newest tracked submission for the compose file is used, and having
    /// none is an error.
    pub(crate) fn resolve(context: &ResolvedContext, job_id: Option<&str>) -> Result<Self> {
        let record = resolve_tracked_record(context, job_id)?;
        let job_id = record
            .as_ref()
            .map(|record| record.job_id.clone())
            .or_else(|| job_id.map(ToOwned::to_owned))
            .context("missing job id for cancel")?;
        Ok(Self { record, job_id })
    }
}

pub(crate) fn cancel(
    context: ResolvedContext,
    target: CancelTarget,
    mode: CancelMode,
    teardown: TeardownOptions,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
    let teardown = match mode {
        CancelMode::StopOnly => TeardownOptions {
            graceful: teardown.graceful,
            ..TeardownOptions::default()
        },
        CancelMode::Teardown => teardown,
    };
    let CancelTarget {
        record,
        job_id: resolved_job_id,
    } = target;
    let cache_paths = if teardown.purge_cache {
        cached_artifacts_for_teardown(record.as_ref())?
    } else {
        Vec::new()
    };

    let json = matches!(output::resolve_output_format(format), OutputFormat::Json);

    let (cancelled, command_stdout) = if teardown.graceful {
        let Some(record) = record.as_ref() else {
            bail!(
                "--graceful requires tracked job metadata for job {resolved_job_id}; omit --graceful to run scancel directly"
            );
        };
        let job_root = runtime_job_root_for_record(record);
        let control_dir = crate::runtime_control::control_dir_for_job_root(
            &job_root,
            record.backend == SubmissionBackend::Local,
        );
        let already_done = graceful_cleanup_already_finished(record, &control_dir);
        let (finished, req_path) = if already_done {
            (true, None)
        } else {
            let had_stopped_before = control_dir.join("stopped").is_file();
            let (req_path, request_id) =
                crate::runtime_control::write_graceful_stop_request_with_id(&control_dir)?;
            let timeout = graceful_stop_timeout();
            if !json && !quiet {
                hpc_compose::diagnostics::notice(format!(
                    "requested graceful stop for job {resolved_job_id} via {} (waiting up to {}s for supervisor teardown)",
                    req_path.display(),
                    timeout.as_secs()
                ));
            }
            let finished =
                wait_for_graceful_cleanup(&control_dir, &request_id, had_stopped_before, timeout);
            (finished, Some(req_path))
        };
        if !finished {
            let req_display = req_path
                .as_deref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| control_dir.display().to_string());
            if mode == CancelMode::Teardown {
                bail!(
                    "graceful stop was requested at {req_display}, but job {resolved_job_id} did not finish teardown within {}s; wait for it to complete and re-run `hpc-compose down --job-id {resolved_job_id}`, or omit --graceful to force scancel",
                    graceful_stop_timeout().as_secs()
                );
            }
            if !json {
                println!(
                    "graceful stop requested for job {resolved_job_id} ({req_display}); still shutting down — inspect with `hpc-compose status --job-id {resolved_job_id}` or omit --graceful to force scancel"
                );
            }
        } else if !json {
            if already_done {
                println!("job already finished: {resolved_job_id}");
            } else {
                println!("gracefully stopped job: {resolved_job_id}");
            }
        }
        // Auto-export AFTER graceful teardown completes so freshly collected
        // artifacts from supervisor `cleanup()` are rescued before reaping.
        if mode == CancelMode::Teardown
            && let Some(export_dir) =
                maybe_auto_export_artifacts(Some(record), teardown.no_export, !json && !quiet)?
        {
            hpc_compose::diagnostics::notice(format!(
                "exported tracked artifacts to {} before teardown (pass --no-export to skip)",
                export_dir.display()
            ));
        }
        (finished && !already_done, None)
    } else {
        // Export tracked artifacts before remove_submission_record (below) reaps the
        // runtime root and its collected payload. Without this, a job with
        // x-slurm.artifacts.export_dir configured silently loses its results if the
        // user forgets to run `hpc-compose artifacts` first. --no-export opts out.
        // `cancel` (StopOnly) keeps the runtime root, so there is nothing to rescue.
        if mode == CancelMode::Teardown
            && let Some(export_dir) =
                maybe_auto_export_artifacts(record.as_ref(), teardown.no_export, !json && !quiet)?
        {
            hpc_compose::diagnostics::notice(format!(
                "exported tracked artifacts to {} before teardown (pass --no-export to skip)",
                export_dir.display()
            ));
        }

        let local_record = record
            .as_ref()
            .filter(|record| record.backend == SubmissionBackend::Local);
        if let Some(local_record) = local_record {
            let cancelled = stop_local_supervisor(local_record, json)?;
            if !json {
                if cancelled {
                    println!("cancelled job: {resolved_job_id}");
                } else {
                    println!("local job is not running: {resolved_job_id}");
                }
            }
            (cancelled, None)
        } else {
            let scancel = &context.binaries.scancel.value;
            let result = if json {
                crate::job::cancel_job(&resolved_job_id, scancel)
                    .map(|stdout| (true, (!stdout.is_empty()).then_some(stdout)))
            } else {
                cancel_job_with_text_output(&resolved_job_id, scancel).map(|()| (true, None))
            };
            match result {
                Ok(outcome) => outcome,
                // `down` on a tracked job that Slurm already finished or purged must
                // not strand its metadata: there is nothing left to cancel, so
                // continue with teardown. Permission, auth, and transport errors
                // still fail and keep the record.
                Err(err)
                    if mode == CancelMode::Teardown
                        && record.is_some()
                        && err
                            .downcast_ref::<crate::job::ScancelFailure>()
                            .is_some_and(crate::job::ScancelFailure::job_already_gone) =>
                {
                    hpc_compose::diagnostics::notice(format!(
                        "{err}; Slurm no longer tracks job {resolved_job_id}, so teardown continues and removes its tracked metadata"
                    ));
                    (false, None)
                }
                Err(err) => return Err(err),
            }
        }
    };

    let tracking_removed = match (mode, record.as_ref()) {
        (CancelMode::Teardown, Some(record)) => {
            remove_submission_record(record)?;
            if !json {
                println!(
                    "removed tracked metadata: {}",
                    latest_record_path(record).display()
                );
            }
            true
        }
        _ => false,
    };
    let purged_cache_paths = if teardown.purge_cache {
        purge_cached_artifacts(&cache_paths)?
    } else {
        Vec::new()
    };

    if json {
        println!(
            "{}",
            crate::output::to_pretty_json(&output::CancelOutput {
                schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                job_id: resolved_job_id,
                cancelled,
                command_stdout,
                tracking_removed: Some(tracking_removed),
                purged_cache_paths,
            })
            .context("failed to serialize cancel output")?
        );
        return Ok(());
    }
    for path in &purged_cache_paths {
        println!("purged cache artifact: {}", path.display());
    }
    match (mode, record.as_ref()) {
        (_, None) => {
            println!("note: no tracked metadata was found for job {resolved_job_id}");
        }
        (CancelMode::StopOnly, Some(record)) => {
            let context_args = output::command_context_args(&context, &record.compose_file);
            println!(
                "note: tracked metadata and logs were kept; inspect with `hpc-compose logs{context_args} --job-id {resolved_job_id}` or `hpc-compose debug{context_args} --job-id {resolved_job_id}`, and remove them with `hpc-compose down{context_args} --job-id {resolved_job_id}`"
            );
        }
        (CancelMode::Teardown, Some(_)) => {}
    }
    Ok(())
}

/// The prompt text for `cancel`/`down`, naming whether the target is the
/// implicit latest job, a tracked job, or an id with no tracked metadata.
pub(crate) fn cancel_confirmation_action(
    mode: CancelMode,
    job_id: Option<&str>,
    tracked: bool,
    purge_cache: bool,
) -> String {
    let verb = match mode {
        CancelMode::StopOnly => "cancel",
        CancelMode::Teardown => "tear down",
    };
    let target = match job_id {
        None => "the latest tracked job".to_string(),
        Some(id) if tracked => format!("tracked job {id}"),
        Some(id) => format!("untracked job {id}"),
    };
    if mode == CancelMode::Teardown && purge_cache {
        format!("{verb} {target} and purge tracked cache artifacts")
    } else {
        format!("{verb} {target}")
    }
}

/// Builds the confirmation preview for `cancel`/`down`. Context lines (job id,
/// compose file, submit dir) are kept separate from the destructive lines, which
/// are prefixed `will delete:`/`will purge:` and carry human-readable sizes.
pub(crate) fn cancel_confirmation_details(
    record: Option<&SubmissionRecord>,
    job_id: Option<&str>,
    mode: CancelMode,
    teardown: TeardownOptions,
) -> Result<Vec<String>> {
    let resolved_job_id = record
        .map(|record| record.job_id.clone())
        .or_else(|| job_id.map(ToOwned::to_owned))
        .context("missing job id for cancel")?;
    let scheduler_action = if teardown.graceful {
        format!("graceful stop via shared control file for job {resolved_job_id}")
    } else {
        match record.map(|record| record.backend) {
            Some(SubmissionBackend::Local) => "stop the local supervisor".to_string(),
            _ => format!("scancel {resolved_job_id}"),
        }
    };
    let mut details = vec![
        format!("job id: {resolved_job_id}"),
        format!("scheduler action: {scheduler_action}"),
    ];
    let Some(record) = record else {
        details.push(
            "tracked metadata: not found; no tracked submission in this project has this job id, so double-check it before cancelling"
                .to_string(),
        );
        return Ok(details);
    };
    details.push(format!("compose file: {}", record.compose_file.display()));
    details.push(format!("submit dir: {}", record.submit_dir.display()));
    match mode {
        CancelMode::StopOnly => {
            details.push(format!(
                "kept: tracked metadata {}",
                latest_record_path(record).display()
            ));
            details.push(format!(
                "kept: runtime root and logs {}",
                runtime_job_root_for_record(record).display()
            ));
        }
        CancelMode::Teardown => {
            if teardown.no_export {
                details.push("artifact export: skipped by --no-export".to_string());
            } else if let Some(export_dir) = record.artifact_export_dir.as_deref() {
                details.push(format!(
                    "artifact export: auto-export collected artifacts to {export_dir} first"
                ));
            } else {
                details.push("artifact export: not configured".to_string());
            }
            let runtime_root = runtime_job_root_for_record(record);
            details.push(format!(
                "will delete: runtime root and logs {} ({})",
                runtime_root.display(),
                crate::memory::format_binary_bytes(crate::commands::confirm::estimate_paths_bytes(
                    std::slice::from_ref(&runtime_root)
                ))
            ));
            if record.batch_log_managed {
                details.push(format!(
                    "will delete: batch log {}",
                    record.batch_log.display()
                ));
            }
            details.push(format!(
                "will delete: tracked metadata {}",
                jobs_dir_for(&record.compose_file)
                    .join(format!("{}.json", record.job_id))
                    .display()
            ));
            if teardown.purge_cache {
                let cache_paths = cached_artifacts_for_teardown(Some(record))?;
                details.push(format!(
                    "will purge: {} cached artifact(s), {}",
                    cache_paths.len(),
                    crate::memory::format_binary_bytes(
                        crate::commands::confirm::estimate_paths_bytes(&cache_paths)
                    )
                ));
                for path in cache_paths {
                    details.push(format!("will purge: {}", path.display()));
                }
            }
        }
    }
    Ok(details)
}

pub(crate) struct JobsExportCliOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) jobs: Vec<String>,
    pub(crate) out: Option<PathBuf>,
    pub(crate) tarball: bool,
    pub(crate) include_logs: bool,
    pub(crate) include_artifacts: bool,
    pub(crate) ro_crate: bool,
    pub(crate) verify: Option<PathBuf>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) format: Option<OutputFormat>,
}

pub(crate) fn jobs_export(
    context: Option<ResolvedContext>,
    options: JobsExportCliOptions,
) -> Result<()> {
    if let Some(verify_dir) = options.verify {
        if options.out.is_some()
            || options.job_id.is_some()
            || !options.jobs.is_empty()
            || options.tarball
            || options.include_logs
            || options.include_artifacts
            || options.ro_crate
            || options.archive_root.is_some()
        {
            return crate::commands::usage_error(
                "jobs export --verify cannot be combined with export flags (--out, --job-id, --jobs, --tarball, --include-logs, --include-artifacts, --ro-crate, --archive-root)",
            );
        }
        let report = verify_run_bundle(&verify_dir)?;
        match output::resolve_output_format(options.format) {
            OutputFormat::Text => {
                println!(
                    "Verified bundle {} ({} files, {} job(s) replayed: {})",
                    report.bundle_dir.display(),
                    report.files_verified,
                    report.jobs_replayed.len(),
                    report.jobs_replayed.join(", ")
                );
            }
            OutputFormat::Json => {
                println!(
                    "{}",
                    crate::output::to_pretty_json(&output::contract::JobsExportOutput::verified(
                        report
                    ))
                    .context("failed to serialize jobs export verification output")?
                );
            }
        }
        return Ok(());
    }

    let Some(out_dir) = options.out else {
        return crate::commands::usage_error(
            "jobs export requires --out <DIR> (or pass --verify <DIR> to verify an existing bundle)",
        );
    };

    let records: Vec<SubmissionRecord> = if let Some(archive_root) = options.archive_root.as_deref()
    {
        if !options.jobs.is_empty() {
            options
                .jobs
                .iter()
                .map(|id| load_submission_record_from_archive_root(archive_root, Some(id)))
                .collect::<Result<Vec<_>>>()?
        } else {
            vec![load_submission_record_from_archive_root(
                archive_root,
                options.job_id.as_deref(),
            )?]
        }
    } else {
        let context = context
            .as_ref()
            .context("internal error: missing context for local jobs export")?;
        if !options.jobs.is_empty() {
            let mut resolved = Vec::with_capacity(options.jobs.len());
            for id in &options.jobs {
                let rec = resolve_tracked_record(context, Some(id))?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "tracked job '{id}' was not found for compose file {}",
                        context.compose_file.value.display()
                    )
                })?;
                resolved.push(rec);
            }
            resolved
        } else {
            let rec =
                resolve_tracked_record(context, options.job_id.as_deref())?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "no tracked submission found for compose file {}",
                        context.compose_file.value.display()
                    )
                })?;
            vec![rec]
        }
    };

    let collect_context_secrets =
        |ctx: &ResolvedContext, out: &mut std::collections::BTreeSet<String>| {
            out.extend(ctx.secret_values());
            for (k, v) in &ctx.interpolation_vars {
                if hpc_compose::redaction::is_sensitive_name(k) && !v.trim().is_empty() {
                    out.insert(v.clone());
                }
            }
        };
    let mut known_secrets = std::collections::BTreeSet::new();
    if let Some(ctx) = context.as_ref() {
        collect_context_secrets(ctx, &mut known_secrets);
        if options.archive_root.is_none() {
            for record in &records {
                let tracked_files = record.compose_files();
                if tracked_files != ctx.effective_compose_files()
                    && let Ok(tracked_ctx) =
                        super::debug::resolve_context_for_tracked_compose(ctx, tracked_files)
                {
                    collect_context_secrets(&tracked_ctx, &mut known_secrets);
                }
            }
        }
    }

    let report = export_run_bundle(
        &records,
        &RunBundleExportOptions {
            out_dir,
            include_logs: options.include_logs,
            include_artifacts: options.include_artifacts,
            tarball: options.tarball,
            ro_crate: options.ro_crate,
            known_secrets,
            archive_boundary: options.archive_root,
        },
    )?;

    match output::resolve_output_format(options.format) {
        OutputFormat::Text => {
            println!(
                "Exported publish-safe bundle to {} ({} files, {} job(s), replay verified)",
                report.out_dir.display(),
                report.file_count,
                report.receipt.jobs.len()
            );
            println!("  receipt:    {}", report.receipt_path.display());
            println!("  redaction:  {}", report.redaction_report_path.display());
            println!("  checksums:  {}", report.checksums_path.display());
            if let Some(ro_crate) = &report.ro_crate_path {
                println!("  ro-crate:   {}", ro_crate.display());
            }
            if let Some(tarball) = &report.tarball_path {
                println!(
                    "  tarball:    {} (sha256: {})",
                    tarball.display(),
                    report.tarball_sha256.as_deref().unwrap_or("")
                );
            }
            println!(
                "  replay:     hpc-compose status --offline --archive-root {}",
                report.out_dir.display()
            );
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::JobsExportOutput::exported(
                    report
                ))
                .context("failed to serialize jobs export output")?
            );
        }
    }
    Ok(())
}

pub(crate) struct RestartCliOptions {
    pub(crate) services: Vec<String>,
    pub(crate) all: bool,
    pub(crate) job_id: Option<String>,
    pub(crate) wait: bool,
    pub(crate) timeout: String,
    pub(crate) format: Option<OutputFormat>,
}

pub(crate) fn restart(context: ResolvedContext, options: RestartCliOptions) -> Result<()> {
    if options.all && !options.services.is_empty() {
        return crate::commands::usage_error(
            "restart cannot combine --all with explicit service names",
        );
    }
    if !options.all && options.services.is_empty() {
        return crate::commands::usage_error("restart requires one or more SERVICE names or --all");
    }
    let timeout = if options.wait {
        Duration::from_secs(crate::job::parse_compact_duration_for_flag(
            &options.timeout,
            "--timeout",
        )?)
    } else {
        Duration::from_secs(30)
    };

    let record = resolve_tracked_record(&context, options.job_id.as_deref())?.ok_or_else(|| {
        anyhow::anyhow!(
            "no tracked submission found for compose file {}",
            context.compose_file.value.display()
        )
    })?;

    // Verify job is live and running before writing a control request.
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    if let Some(state) = restart_job_non_runnable_state(&record, &scheduler_options) {
        if state.eq_ignore_ascii_case("PENDING") {
            bail!(
                "cannot restart services for job {}: job is still PENDING and has not started running yet",
                record.job_id
            );
        }
        bail!(
            "cannot restart services for job {}: job is already in terminal state {}",
            record.job_id,
            state
        );
    }

    let known_services: Vec<String> = record.service_logs.keys().cloned().collect();
    let target_services: Vec<String> = if options.all {
        if known_services.is_empty() {
            bail!(
                "tracked job {} has no recorded services to restart",
                record.job_id
            );
        }
        known_services.clone()
    } else {
        let mut selected = Vec::with_capacity(options.services.len());
        let candidates: Vec<&str> = known_services.iter().map(String::as_str).collect();
        for svc in &options.services {
            if !known_services.is_empty() && !known_services.iter().any(|k| k == svc) {
                return crate::commands::usage_error(crate::suggest::unknown_name_in(
                    "service",
                    svc,
                    &format!("tracked job {}", record.job_id),
                    &candidates,
                ));
            }
            if !selected.iter().any(|existing| existing == svc) {
                selected.push(svc.clone());
            }
        }
        selected
    };

    let is_local = record.backend == SubmissionBackend::Local;
    // The supervisor always watches `$JOB_ROOT/control` (even for resume-enabled
    // jobs whose per-attempt state lives under `$JOB_ROOT/attempts/<N>`).
    let job_root = runtime_job_root_for_record(&record);
    let control_dir = crate::runtime_control::control_dir_for_job_root(&job_root, is_local);
    let (request_id, request_path) =
        crate::runtime_control::write_restart_request_with_id(&control_dir, &target_services)?;
    let ack_path = crate::runtime_control::restart_ack_path(&control_dir, &request_id);

    let mut acknowledged = false;
    let mut restarted_at = None;
    if options.wait {
        const SCHEDULER_POLL_INTERVAL: Duration = Duration::from_secs(2);
        let deadline = Instant::now() + timeout;
        let mut last_scheduler_check = Instant::now();
        loop {
            if ack_path.is_file() {
                acknowledged = true;
                let mut skipped_services: Vec<String> = Vec::new();
                if let Ok(raw) = fs::read_to_string(&ack_path) {
                    for line in raw.lines() {
                        if let Some(val) = line.strip_prefix("restarted_at=") {
                            restarted_at = val.trim().parse::<u64>().ok();
                        } else if let Some(val) = line.strip_prefix("skipped=") {
                            skipped_services.extend(
                                val.split(',')
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string),
                            );
                        }
                    }
                }
                if !skipped_services.is_empty() {
                    bail!(
                        "supervisor acknowledged restart request {} for job {} but could not restart service(s) {} (not yet launched or unregistered)",
                        request_id,
                        record.job_id,
                        skipped_services.join(", ")
                    );
                }
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                bail!(
                    "timed out after {} waiting for supervisor restart acknowledgement for job {} (request_id={}); check `hpc-compose status --job-id {}`",
                    options.timeout,
                    record.job_id,
                    request_id,
                    record.job_id
                );
            }
            let remaining = deadline.saturating_duration_since(now);
            if now.saturating_duration_since(last_scheduler_check) >= SCHEDULER_POLL_INTERVAL
                && remaining >= Duration::from_secs(1)
            {
                last_scheduler_check = now;
                if let Some(terminal_state) =
                    restart_job_terminal_state(&record, &scheduler_options)
                {
                    bail!(
                        "job {} entered terminal state {} before acknowledging restart request {}",
                        record.job_id,
                        terminal_state,
                        request_id
                    );
                }
            }
            thread::sleep(Duration::from_millis(100).min(remaining));
        }
    }

    match output::resolve_output_format(options.format) {
        OutputFormat::Text => {
            if options.wait {
                println!(
                    "Restarted service(s) {} in job {} (request_id={}, acknowledged)",
                    target_services.join(", "),
                    record.job_id,
                    request_id
                );
            } else {
                println!(
                    "Queued restart for service(s) {} in job {} (request_id={})",
                    target_services.join(", "),
                    record.job_id,
                    request_id
                );
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::RestartOutput {
                    schema_version: output::contract::RestartOutput::SCHEMA_VERSION,
                    job_id: record.job_id,
                    request_id,
                    services: target_services,
                    request_path,
                    waited: options.wait,
                    acknowledged,
                    ack_path: acknowledged.then_some(ack_path),
                    restarted_at,
                })
                .context("failed to serialize restart output")?
            );
        }
    }
    Ok(())
}

fn restart_job_non_runnable_state(
    record: &SubmissionRecord,
    scheduler_options: &SchedulerOptions,
) -> Option<String> {
    if record.backend == SubmissionBackend::Local {
        return restart_job_terminal_state(record, scheduler_options);
    }
    let status = probe_scheduler_status(&record.job_id, scheduler_options);
    if status.terminal
        || JobState::parse(&status.state).is_terminal()
        || status.state.eq_ignore_ascii_case("PENDING")
    {
        Some(status.state)
    } else {
        None
    }
}

fn restart_job_terminal_state(
    record: &SubmissionRecord,
    scheduler_options: &SchedulerOptions,
) -> Option<String> {
    if record.backend == SubmissionBackend::Local {
        let state_path = state_path_for_record(record);
        if let Ok(raw) = fs::read_to_string(&state_path)
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
        {
            if let Some(st) = val.get("job_status").and_then(serde_json::Value::as_str)
                && JobState::parse(st).is_terminal()
            {
                return Some(st.to_string());
            }
            if let Some(pid) = val
                .get("supervisor_pid")
                .and_then(serde_json::Value::as_u64)
                && !crate::job::pid_is_running(pid as u32)
            {
                return Some("STOPPED".to_string());
            }
        }
        return None;
    }
    let status = probe_scheduler_status(&record.job_id, scheduler_options);
    if status.terminal || JobState::parse(&status.state).is_terminal() {
        Some(status.state)
    } else {
        None
    }
}

#[derive(serde::Deserialize)]
struct RemoteJobsListEnvelope {
    #[serde(default)]
    jobs: Vec<JobInventoryEntry>,
}

pub(crate) fn jobs_list_all_profiles(
    settings_file_override: Option<PathBuf>,
    disk_usage: bool,
    lineage: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let cwd = env::current_dir().context("failed to determine current working directory")?;
    let local_report = scan_job_inventory(&cwd, disk_usage)?;

    let settings_path =
        settings_file_override.or_else(|| hpc_compose::context::discover_settings_path(&cwd));
    let mut profile_results = Vec::new();
    if let Some(settings_path) = settings_path
        && let Some(settings) = hpc_compose::context::load_settings_if_exists(&settings_path)?
    {
        let abs_settings_path = crate::path_util::absolute_path(&settings_path, &cwd);
        let settings_base = hpc_compose::context::settings_base_dir(&abs_settings_path);
        let env_user = env::var("HPC_COMPOSE_REMOTE_USER").ok();
        let ssh_bin = settings.defaults.binaries.ssh.as_deref().unwrap_or("ssh");
        for (profile_name, profile) in &settings.profiles {
            let Some(raw_host) = profile
                .login_host
                .as_deref()
                .or(settings.defaults.login_host.as_deref())
                .filter(|h| !h.trim().is_empty())
            else {
                continue;
            };
            let login_user = profile
                .login_user
                .as_deref()
                .or(settings.defaults.login_user.as_deref());
            let host = super::remote::apply_login_user(raw_host, login_user, env_user.as_deref());
            let profile_ssh_bin = profile.binaries.ssh.as_deref().unwrap_or(ssh_bin);
            let ssh_opts = if !profile.ssh_opts.is_empty() {
                profile.ssh_opts.as_slice()
            } else {
                settings.defaults.ssh_opts.as_slice()
            };
            let remote_dir = profile
                .remote_dir
                .as_deref()
                .or(settings.defaults.remote_dir.as_deref());
            let stage = super::remote::remote_stage_path_with_base(&settings_base, remote_dir);
            let mut remote_args = vec![
                "jobs".to_string(),
                "list".to_string(),
                "--format".to_string(),
                "json".to_string(),
            ];
            if disk_usage {
                remote_args.push("--disk-usage".to_string());
            }
            match super::remote::run_remote_host_command_capture(
                profile_ssh_bin,
                &host,
                Some(&stage),
                ssh_opts,
                &remote_args,
            ) {
                super::remote::RemoteHostCaptureOutcome::Ok(stdout) => {
                    match serde_json::from_str::<RemoteJobsListEnvelope>(&stdout) {
                        Ok(parsed) => {
                            profile_results.push(output::contract::RemoteProfileJobsEntry {
                                profile: profile_name.clone(),
                                login_host: host,
                                status: "ok".to_string(),
                                error: None,
                                jobs: parsed.jobs,
                            });
                        }
                        Err(err) => {
                            profile_results.push(output::contract::RemoteProfileJobsEntry {
                                profile: profile_name.clone(),
                                login_host: host,
                                status: "unreachable".to_string(),
                                error: Some(format!(
                                    "failed to parse remote jobs list JSON: {err}"
                                )),
                                jobs: Vec::new(),
                            });
                        }
                    }
                }
                super::remote::RemoteHostCaptureOutcome::VersionSkew(msg) => {
                    profile_results.push(output::contract::RemoteProfileJobsEntry {
                        profile: profile_name.clone(),
                        login_host: host,
                        status: "version_skew".to_string(),
                        error: Some(msg),
                        jobs: Vec::new(),
                    });
                }
                super::remote::RemoteHostCaptureOutcome::Unreachable(msg) => {
                    profile_results.push(output::contract::RemoteProfileJobsEntry {
                        profile: profile_name.clone(),
                        login_host: host,
                        status: "unreachable".to_string(),
                        error: Some(msg),
                        jobs: Vec::new(),
                    });
                }
            }
        }
    }

    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            output::print_job_inventory_scan(&local_report, disk_usage, lineage)
                .context("failed to write local jobs list output")?;
            for entry in &profile_results {
                println!();
                println!(
                    "Profile '{}' ({}) [{}]:",
                    entry.profile, entry.login_host, entry.status
                );
                if let Some(err) = entry.error.as_deref() {
                    println!("  warning: {err}");
                } else if entry.jobs.is_empty() {
                    println!("  (no tracked jobs)");
                } else {
                    for job in &entry.jobs {
                        println!(
                            "  {}  {}  {}",
                            job.job_id,
                            job.compose_file.display(),
                            job.submitted_at
                        );
                    }
                }
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::JobListOutput::with_profiles(
                    local_report,
                    profile_results
                ))
                .context("failed to serialize multi-profile jobs list output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn jobs_list(
    disk_usage: bool,
    lineage: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let cwd = env::current_dir().context("failed to determine current working directory")?;
    let report = scan_job_inventory(&cwd, disk_usage)?;
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            output::print_job_inventory_scan(&report, disk_usage, lineage)
                .context("failed to write jobs list output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::JobListOutput::new(report))
                    .context("failed to serialize jobs list output")?
            );
        }
    }
    Ok(())
}
#[cfg(test)]
pub(crate) fn clean(
    context: ResolvedContext,
    age: Option<u64>,
    all: bool,
    dry_run: bool,
    deep: bool,
    disk_usage: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let report = build_clean_report(&context, age, all, deep, disk_usage, dry_run)?;
    finish_clean(report, dry_run, deep, disk_usage, format)
}

pub(crate) fn build_clean_report(
    context: &ResolvedContext,
    age: Option<u64>,
    all: bool,
    deep: bool,
    disk_usage: bool,
    dry_run: bool,
) -> Result<CleanupReport> {
    let mode = if let Some(days) = age {
        CleanupMode::Age { age_days: days }
    } else {
        debug_assert!(all);
        CleanupMode::AllExceptLatest
    };
    let report = if deep {
        let cache_dir = active_cleanup_cache_dir(context)?;
        build_deep_cleanup_report(
            &context.compose_file.value,
            &cache_dir,
            mode,
            disk_usage,
            dry_run,
        )?
    } else {
        build_cleanup_report(&context.compose_file.value, mode, disk_usage, dry_run)?
    };
    Ok(report)
}

pub(crate) fn clean_confirmation_details(
    report: &CleanupReport,
    deep: bool,
    disk_usage: bool,
) -> Vec<String> {
    let mut details = vec![
        format!("compose file: {}", report.compose_file.display()),
        format!("mode: {}", report.mode),
        format!("selected jobs: {}", report.removed_job_ids.len()),
        format!(
            "kept latest job: {}",
            report
                .latest_job_id_after
                .as_deref()
                .or(report.latest_job_id_before.as_deref())
                .unwrap_or("<none>")
        ),
    ];
    if !report.removed_job_ids.is_empty() {
        details.push(format!(
            "selected job ids: {}",
            report.removed_job_ids.join(",")
        ));
    }
    if !report.kept_job_ids.is_empty() {
        details.push(format!("kept job ids: {}", report.kept_job_ids.join(",")));
    }
    if disk_usage {
        details.push(format!(
            "estimated bytes: {}",
            report.total_bytes_reclaimed.unwrap_or(0)
        ));
    }
    let selected_path_count = report
        .jobs
        .iter()
        .filter(|job| job.selected)
        .map(|job| job.removable_paths.len())
        .sum::<usize>();
    details.push(format!("selected tracked paths: {selected_path_count}"));
    if deep && let Some(deep) = &report.deep {
        details.push(format!(
            "orphan runtime dirs: {}",
            deep.orphan_runtime_dirs
                .iter()
                .filter(|entry| entry.selected)
                .count()
        ));
    }
    details
}

pub(crate) fn finish_clean(
    report: CleanupReport,
    dry_run: bool,
    deep: bool,
    disk_usage: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    if !dry_run {
        if deep {
            run_deep_cleanup_report(&report)?;
        } else {
            run_cleanup_report(&report)?;
        }
    }
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            output::print_cleanup_report(&report, disk_usage)
                .context("failed to write clean output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::CleanOutput::new(report))
                    .context("failed to serialize clean output")?
            );
        }
    }
    Ok(())
}

fn active_cleanup_cache_dir(context: &ResolvedContext) -> Result<PathBuf> {
    if context.compose_file.source == ValueSource::Builtin && !context.compose_file.value.exists() {
        return Ok(context.cache_dir.value.clone());
    }
    let runtime_plan = load::load_runtime_plan(load::LoadRequest::from_context(context))?;
    Ok(runtime_plan.cache_dir)
}
