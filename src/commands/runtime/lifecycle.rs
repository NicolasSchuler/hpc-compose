use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::{ResolvedContext, ValueSource};
use hpc_compose::job::{
    archives::{ArtifactExportOptions, RunBundleExportOptions},
    lifecycle::{
        CleanupMode, CleanupReport, build_cleanup_report, build_deep_cleanup_report,
        run_cleanup_report, run_deep_cleanup_report,
    },
    observations::{
        JobState, SchedulerOptions, load_runtime_state, probe_scheduler_status,
        runtime_state_is_terminal as state_file_is_terminal,
    },
    repository::{
        JobInventoryEntry, SubmissionBackend, SubmissionRecord, jobs_dir_for,
        load_submission_record_from_archive_root, remove_submission_record,
        runtime_job_root_for_record, scan_job_inventory, scan_job_inventory_from_archive_root,
    },
};

use super::local::stop_local_supervisor;
use super::{
    cancel_job_with_text_output, latest_record_path, purge_record, resolve_tracked_record,
};
use crate::commands::load;
use crate::insight::run_telemetry::{PatternBriefInputs, TelemetryBriefInputs, telemetry_brief};
use crate::job::observations::{FleetMetrics, JobObservation};
#[cfg(test)]
use crate::job::observations::{
    MetricsTail, STATUS_GPU_HISTORY_LEN, STATUS_METRICS_TAIL_INITIAL_BYTES,
    STATUS_METRICS_TAIL_MAX_BYTES, history_slot_seconds, metrics_latest_tick_window_seconds,
    metrics_line_timestamp, metrics_tail_window_seconds, read_metrics_tail,
};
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
        || !crate::job::archives::artifact_manifest_path_for_record(record).exists()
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
    pub graceful_timeout: Option<Duration>,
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
    load_runtime_state(record)
        .as_ref()
        .is_some_and(state_file_is_terminal)
}

fn slurm_job_already_terminal(context: &ResolvedContext, record: &SubmissionRecord) -> bool {
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    let status = probe_scheduler_status(&record.job_id, &scheduler_options);
    status.source != hpc_compose::job::SchedulerSource::LocalOnly
        && (status.terminal || JobState::parse(&status.state).is_terminal())
}

fn snapshot_enables_requeue(record: &SubmissionRecord) -> bool {
    let Some(raw) = record.config_snapshot_yaml.as_deref() else {
        return false;
    };
    let Ok(doc) = serde_norway::from_str::<serde_norway::Value>(raw) else {
        return false;
    };
    for key in ["slurm", "x-slurm"] {
        if doc
            .get(key)
            .and_then(serde_norway::Value::as_mapping)
            .and_then(|map| map.get(serde_norway::Value::String("requeue".to_string())))
            .and_then(serde_norway::Value::as_bool)
            == Some(true)
        {
            return true;
        }
    }
    false
}

fn record_may_reenter_scheduler(record: &SubmissionRecord) -> bool {
    record.backend == SubmissionBackend::Slurm
        && (record.resume_dir.is_some()
            || record.slurm_array.is_some()
            || snapshot_enables_requeue(record))
}

fn scheduler_state_may_requeue(state: &str) -> bool {
    matches!(
        JobState::parse(state),
        JobState::Cancelled | JobState::Preempted
    )
}

fn load_record_from_entry(entry: &JobInventoryEntry) -> Option<SubmissionRecord> {
    let raw = fs::read_to_string(&entry.record_path).ok()?;
    serde_json::from_str(&raw).ok()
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
    crate::runtime_control::graceful_cleanup_already_finished(
        control_dir,
        runtime_state_is_terminal(record),
    )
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
    purge: Option<crate::cache::TrackedImagePurge>,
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
        Ok(Self {
            record,
            job_id,
            purge: None,
        })
    }

    pub(crate) fn plan_purge(&mut self) -> Result<()> {
        let record = purge_record(self.record.as_ref())?;
        self.purge = Some(crate::cache::TrackedImagePurge::plan(
            &record.cache_dir,
            &record.cached_artifacts,
            &crate::job::repository::protected_image_paths(record)?,
        )?);
        Ok(())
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
            graceful_timeout: teardown.graceful_timeout,
            ..TeardownOptions::default()
        },
        CancelMode::Teardown => teardown,
    };
    let CancelTarget {
        record,
        job_id: resolved_job_id,
        purge,
    } = target;
    anyhow::ensure!(
        purge.is_some() == teardown.purge_cache,
        "cache purge must match the confirmed plan"
    );

    let json = matches!(output::resolve_output_format(format), OutputFormat::Json);

    let (cancelled, command_stdout) = if teardown.graceful {
        let Some(record) = record.as_ref() else {
            bail!(
                "--graceful requires tracked job metadata for job {resolved_job_id}; omit --graceful to run scancel directly"
            );
        };
        // A graceful stop is handled by the job's supervisor, which only
        // starts once the allocation runs. A queued job has none, so a stop
        // request would wait out the timeout and leave the job in the queue.
        if record.backend == SubmissionBackend::Slurm {
            let scheduler_options = SchedulerOptions {
                squeue_bin: context.binaries.squeue.value.clone(),
                sacct_bin: context.binaries.sacct.value.clone(),
            };
            let status = probe_scheduler_status(&record.job_id, &scheduler_options);
            if JobState::parse(&status.state).is_queued() {
                let verb = match mode {
                    CancelMode::StopOnly => "cancel",
                    CancelMode::Teardown => "down",
                };
                let context_args = output::command_context_args(&context, &record.compose_file);
                bail!(
                    "job {resolved_job_id} is still queued ({}): no supervisor runs yet to stop it gracefully; withdraw it from the queue with `hpc-compose {verb}{context_args} --job-id {resolved_job_id}` (without --graceful)",
                    status.state
                );
            }
        }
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
            let timeout = teardown
                .graceful_timeout
                .unwrap_or_else(graceful_stop_timeout);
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
            let timeout = teardown
                .graceful_timeout
                .unwrap_or_else(graceful_stop_timeout);
            if mode == CancelMode::Teardown {
                bail!(
                    "graceful stop was requested at {req_display}, but job {resolved_job_id} did not finish teardown within {}s; wait for it to complete and re-run `hpc-compose down --job-id {resolved_job_id}`, or omit --graceful to force scancel",
                    timeout.as_secs()
                );
            }
            if !json {
                println!(
                    "graceful stop requested for job {resolved_job_id} ({req_display}); still shutting down — inspect with `hpc-compose status --job-id {resolved_job_id}` or omit --graceful to force scancel"
                );
            }
        } else if !json {
            if already_done {
                println!("job {resolved_job_id} already finished; nothing to cancel");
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
        // slurm.artifacts.export_dir configured silently loses its results if the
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
            if mode == CancelMode::Teardown && runtime_state_is_terminal(local_record) {
                if !json {
                    println!("job {resolved_job_id} already finished; nothing to cancel");
                }
                (false, None)
            } else {
                let cancelled = stop_local_supervisor(local_record, json)?;
                if !json {
                    if cancelled {
                        println!("cancelled job: {resolved_job_id}");
                    } else {
                        println!("local job is not running: {resolved_job_id}");
                    }
                }
                (cancelled, None)
            }
        } else if mode == CancelMode::Teardown
            && record
                .as_ref()
                .is_some_and(|rec| slurm_job_already_terminal(&context, rec))
        {
            if !json {
                println!("job {resolved_job_id} already finished; nothing to cancel");
            }
            (false, None)
        } else {
            let scancel = &context.binaries.scancel.value;
            let result = if json {
                crate::job::lifecycle::cancel_job(&resolved_job_id, scancel)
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
                            .downcast_ref::<crate::job::lifecycle::ScancelFailure>()
                            .is_some_and(
                                crate::job::lifecycle::ScancelFailure::job_already_gone,
                            ) =>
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

    // Keep the canonical record until all requested removals have succeeded.
    let purged_cache_paths = if let (Some(plan), Some(record)) = (purge, record.as_ref()) {
        let removed = plan.execute(&crate::job::repository::protected_image_paths(record)?)?;
        if removed.len() < record.cached_artifacts.len() && !quiet {
            crate::diagnostics::notice(format!(
                "kept or skipped {} shared, changed, missing or unverified cache artifact(s)",
                record.cached_artifacts.len() - removed.len()
            ));
        }
        removed
    } else {
        Vec::new()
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
    target: &CancelTarget,
    mode: CancelMode,
    teardown: TeardownOptions,
) -> Vec<String> {
    let record = target.record.as_ref();
    let resolved_job_id = &target.job_id;
    let scheduler_action = if teardown.graceful {
        format!("graceful stop via shared control file for job {resolved_job_id}")
    } else if mode == CancelMode::Teardown
        && record.is_some_and(|rec| {
            rec.backend == SubmissionBackend::Local && runtime_state_is_terminal(rec)
        })
    {
        format!("none (job {resolved_job_id} already finished)")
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
        return details;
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
            if let Some(purge) = &target.purge {
                let cache_paths = purge.paths();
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
    details
}

#[cfg(test)]
pub(super) use super::secrets::collect_publish_secrets;

pub(crate) struct JobsExportCliOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) jobs: Vec<String>,
    pub(crate) out: Option<PathBuf>,
    pub(crate) tarball: bool,
    pub(crate) include_logs: bool,
    pub(crate) include_artifacts: bool,
    pub(crate) include_annotations: bool,
    pub(crate) ro_crate: bool,
    pub(crate) report: bool,
    pub(crate) badge: bool,
    pub(crate) sign: bool,
    pub(crate) sign_key: Option<PathBuf>,
    pub(crate) verify: Option<PathBuf>,
    pub(crate) verify_key: Option<String>,
    pub(crate) allowed_signers: Option<PathBuf>,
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
            || options.include_annotations
            || options.ro_crate
            || options.report
            || options.badge
            || options.sign
            || options.sign_key.is_some()
            || options.archive_root.is_some()
        {
            return crate::commands::usage_error(
                "jobs export --verify cannot be combined with export flags (--out, --job-id, --jobs, --tarball, --include-logs, --include-artifacts, --include-annotations, --ro-crate, --report, --badge, --sign, --sign-key, --archive-root)",
            );
        }
        let (verify_key, allowed_signers) = resolve_verify_trust_inputs(
            options.verify_key,
            options.allowed_signers,
            context.as_ref(),
        );
        let report = hpc_compose::job::archives::verify_run_bundle_with_trust(
            &verify_dir,
            verify_key.as_deref(),
            allowed_signers.as_deref(),
        )?;
        match output::resolve_output_format(options.format) {
            OutputFormat::Text => {
                for line in output::logs::format_run_bundle_verify_lines(&report) {
                    println!("{line}");
                }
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
                    anyhow::anyhow!(crate::job::repository::no_tracked_job_message(
                        &context.compose_file.value
                    ))
                })?;
            vec![rec]
        }
    };

    let known_secrets = super::secrets::collect_publish_secrets(
        context.as_ref(),
        &records,
        options.archive_root.is_some(),
    );

    let want_sign = options.sign
        || options.sign_key.is_some()
        || context.as_ref().is_some_and(|ctx| ctx.trust.sign);
    let resolved_signing = if want_sign {
        let cwd = context
            .as_ref()
            .map(|ctx| ctx.cwd.clone())
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let configured_key = context
            .as_ref()
            .and_then(|ctx| ctx.trust.signing_key.as_deref());
        let ssh_keygen_bin = context
            .as_ref()
            .map(|ctx| ctx.binaries.ssh_keygen.value.clone())
            .unwrap_or_else(|| "ssh-keygen".to_string());
        let key_source = crate::signing::discover_signing_key(
            options.sign_key.as_deref(),
            configured_key,
            &cwd,
        )?;
        Some((key_source, ssh_keygen_bin))
    } else {
        None
    };

    let report = crate::job::archives::export_run_bundle_with_signing(
        &records,
        &RunBundleExportOptions {
            out_dir,
            include_logs: options.include_logs,
            include_artifacts: options.include_artifacts,
            include_annotations: options.include_annotations,
            tarball: options.tarball,
            ro_crate: options.ro_crate,
            known_secrets,
            archive_boundary: options.archive_root,
            report_generator: options
                .report
                .then_some(crate::report::render_bundle_report_html),
            badge_generator: options
                .badge
                .then_some(crate::report::render_bundle_badge_svg),
        },
        resolved_signing
            .as_ref()
            .map(|(key, bin)| (key, bin.as_str())),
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
            if let Some(provenance) = &report.provenance_statement_path {
                println!("  provenance: {}", provenance.display());
            }
            println!("  checksums:  {}", report.checksums_path.display());
            if let Some(ro_crate) = &report.ro_crate_path {
                println!("  ro-crate:   {}", ro_crate.display());
            }
            if let Some(html_report) = &report.report_path {
                println!("  report:     {}", html_report.display());
            }
            if let Some(badge) = &report.badge_path {
                println!("  badge:      {}", badge.display());
            }
            if let Some(tarball) = &report.tarball_path {
                println!(
                    "  tarball:    {} (sha256: {})",
                    tarball.display(),
                    report.tarball_sha256.as_deref().unwrap_or("")
                );
            }
            if let Some(sig) = &report.signature_path {
                println!(
                    "  signature:  {} ({})",
                    sig.display(),
                    report.signer_fingerprint.as_deref().unwrap_or("")
                );
            }
            if let Some(tar_sig) = &report.tarball_signature_path {
                println!("  tar-sig:    {}", tar_sig.display());
            }
            println!(
                "  replay:     hpc-compose status --offline --archive-root {}",
                report.out_dir.display()
            );
            if report.signature_path.is_some() {
                println!(
                    "  verify:     hpc-compose jobs export --verify {} --verify-key <AUTHOR_PUBKEY>",
                    report.out_dir.display()
                );
            }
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

pub(super) fn resolve_verify_trust_inputs(
    cli_verify_key: Option<String>,
    cli_allowed_signers: Option<PathBuf>,
    context: Option<&ResolvedContext>,
) -> (Option<String>, Option<PathBuf>) {
    if cli_verify_key.is_some() || cli_allowed_signers.is_some() {
        return (cli_verify_key, cli_allowed_signers);
    }
    let Some(ctx) = context else {
        let env_signers = std::env::var(hpc_compose::context::ALLOWED_SIGNERS_ENV)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        return (None, env_signers);
    };
    if let Some(key) = ctx.trust.verify_key.clone() {
        return (Some(key), None);
    }
    (None, ctx.trust.allowed_signers.clone())
}

pub(crate) struct JobsTrendsCliOptions {
    pub(crate) limit: usize,
    pub(crate) metrics: Vec<String>,
    pub(crate) include_all_kinds: bool,
    pub(crate) since: Option<String>,
    pub(crate) totals: bool,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) format: Option<hpc_compose::cli::CsvOutputFormat>,
}

pub(crate) fn jobs_trends(
    context: Option<ResolvedContext>,
    options: JobsTrendsCliOptions,
) -> Result<()> {
    let since_unix = options
        .since
        .as_deref()
        .map(|raw| {
            hpc_compose::job::diagnosis::parse_since_cutoff(
                raw,
                crate::time_util::unix_timestamp_now(),
            )
            .map_err(|err| anyhow::Error::from(crate::exit::UsageError::new(err.to_string())))
        })
        .transpose()?;
    let (records, archive_boundary) = if let Some(root) = options.archive_root.as_deref() {
        let canonical = std::fs::canonicalize(root)
            .with_context(|| format!("failed to canonicalize archive root {}", root.display()))?;
        let records =
            hpc_compose::job::repository::scan_submission_records_from_archive_root(&canonical)?;
        (records, Some(canonical))
    } else {
        let ctx = context
            .as_ref()
            .context("internal error: missing context for local jobs trends")?;
        let records = hpc_compose::job::repository::scan_job_records(&ctx.compose_file.value)?;
        (records, None)
    };
    let report = hpc_compose::job::diagnosis::build_job_trends_report_with_period(
        &records,
        &hpc_compose::job::diagnosis::JobTrendsOptions {
            limit: options.limit,
            metrics: options.metrics,
            include_all_kinds: options.include_all_kinds,
            archive_boundary,
        },
        &hpc_compose::job::diagnosis::JobTrendsPeriodOptions {
            since_unix,
            since_label: options.since,
            include_totals: options.totals,
        },
    );
    match output::resolve_diff_matrix_format(options.format) {
        hpc_compose::cli::CsvOutputFormat::Text => {
            output::print_job_trends_report(&report).context("failed to write jobs trends")?;
        }
        hpc_compose::cli::CsvOutputFormat::Csv => {
            print!("{}", output::job_trends_csv(&report));
        }
        hpc_compose::cli::CsvOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::JobTrendsOutput::new(report))
                    .context("failed to serialize jobs trends output")?
            );
        }
        hpc_compose::cli::CsvOutputFormat::Markdown => {
            output::print_job_trends_markdown(&report)
                .context("failed to write jobs trends markdown")?;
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
        Duration::from_secs(crate::job::observations::parse_compact_duration_for_flag(
            &options.timeout,
            "--timeout",
        )?)
    } else {
        Duration::from_secs(30)
    };

    let record = resolve_tracked_record(&context, options.job_id.as_deref())?.ok_or_else(|| {
        anyhow::anyhow!(crate::job::repository::no_tracked_job_message(
            &context.compose_file.value
        ))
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
        if let Some(state) = load_runtime_state(record) {
            if let Some(st) = state.job_status.as_deref()
                && JobState::parse(st).is_terminal()
            {
                return Some(st.to_string());
            }
            if let Some(pid) = state.supervisor_pid
                && !crate::job::lifecycle::pid_is_running(pid)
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

/// Immutable cached `--with-status` brief written once a job reaches a
/// confirmed terminal state (`.hpc-compose/<job_id>/brief.json`), letting later
/// `jobs list --with-status` polls skip `squeue`/`sacct` and snapshot re-parses
/// for finished jobs (`PERF-04`).
const BRIEF_CACHE_FILE_NAME: &str = "brief.json";
const BRIEF_CACHE_SCHEMA_VERSION: u32 = 1;
const MAX_BRIEF_CACHE_BYTES: u64 = 512 * 1024;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct CachedInventoryBrief {
    schema_version: u32,
    job_id: String,
    scheduler_state: String,
    scheduler_terminal: bool,
    attention: hpc_compose::job::diagnosis::AttentionSummary,
    freshness: hpc_compose::job::diagnosis::FreshnessSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    active_phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wall_elapsed_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wall_limit_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    services: Vec<hpc_compose::job::repository::InventoryServiceBrief>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    telemetry: Option<hpc_compose::job::repository::InventoryTelemetryBrief>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<hpc_compose::job::repository::InventoryFailureBrief>,
}

fn brief_cache_path(entry: &JobInventoryEntry) -> PathBuf {
    entry.runtime_job_root.join(BRIEF_CACHE_FILE_NAME)
}

fn try_load_cached_terminal_brief(entry: &JobInventoryEntry) -> Option<CachedInventoryBrief> {
    if !entry.runtime_job_root_present {
        return None;
    }
    if load_record_from_entry(entry).is_some_and(|rec| record_may_reenter_scheduler(&rec)) {
        return None;
    }
    let path = brief_cache_path(entry);
    let meta = fs::symlink_metadata(&path).ok()?;
    if !meta.file_type().is_file() || meta.len() > MAX_BRIEF_CACHE_BYTES {
        return None;
    }
    let brief_mtime = meta.modified().ok()?;
    // Invalidate if the canonical record or local runtime state was updated
    // after the brief was cached.
    for dependency in [
        entry.record_path.as_path(),
        entry
            .runtime_job_root
            .join(crate::tracked_paths::STATE_FILE_NAME)
            .as_path(),
    ] {
        if let Ok(dep_meta) = fs::metadata(dependency)
            && let Ok(dep_mtime) = dep_meta.modified()
            && dep_mtime > brief_mtime
        {
            return None;
        }
    }
    let raw = fs::read_to_string(&path).ok()?;
    let brief: CachedInventoryBrief = serde_json::from_str(&raw).ok()?;
    if brief.schema_version != BRIEF_CACHE_SCHEMA_VERSION
        || brief.job_id != entry.job_id
        || !brief.scheduler_terminal
        || scheduler_state_may_requeue(&brief.scheduler_state)
    {
        return None;
    }
    Some(brief)
}

fn apply_cached_brief(entry: &mut JobInventoryEntry, brief: CachedInventoryBrief) {
    entry.scheduler_state = Some(brief.scheduler_state);
    entry.scheduler_terminal = Some(brief.scheduler_terminal);
    entry.attention = Some(brief.attention);
    entry.freshness = Some(brief.freshness);
    entry.display_name = brief.display_name;
    entry.active_phase = brief.active_phase;
    entry.wall_elapsed_seconds = brief.wall_elapsed_seconds;
    entry.wall_limit_seconds = brief.wall_limit_seconds;
    entry.services = brief.services;
    entry.telemetry = brief.telemetry;
    entry.failure = brief.failure;
}

fn try_write_cached_terminal_brief(
    entry: &JobInventoryEntry,
    record: &SubmissionRecord,
    source: hpc_compose::job::SchedulerSource,
) {
    if entry.scheduler_terminal != Some(true)
        || !entry.runtime_job_root_present
        || record_may_reenter_scheduler(record)
    {
        return;
    }
    // Only freeze a Slurm job's brief once the scheduler (squeue/sacct) has
    // confirmed the terminal state; local jobs confirm directly via state.json.
    if record.backend == SubmissionBackend::Slurm
        && source == hpc_compose::job::SchedulerSource::LocalOnly
    {
        return;
    }
    let (Some(scheduler_state), Some(attention), Some(freshness)) = (
        entry.scheduler_state.clone(),
        entry.attention.clone(),
        entry.freshness.clone(),
    ) else {
        return;
    };
    if scheduler_state_may_requeue(&scheduler_state) {
        return;
    }
    if !entry.runtime_job_root.is_dir() {
        return;
    }
    let brief = CachedInventoryBrief {
        schema_version: BRIEF_CACHE_SCHEMA_VERSION,
        job_id: entry.job_id.clone(),
        scheduler_state,
        scheduler_terminal: true,
        attention,
        freshness,
        display_name: entry.display_name.clone(),
        active_phase: entry.active_phase.clone(),
        wall_elapsed_seconds: entry.wall_elapsed_seconds,
        wall_limit_seconds: entry.wall_limit_seconds,
        services: entry.services.clone(),
        telemetry: entry.telemetry.clone(),
        failure: entry.failure.clone(),
    };
    if let Ok(bytes) = serde_json::to_vec(&brief) {
        let _ = crate::secure_io::write_atomic(brief_cache_path(entry), &bytes, false);
    }
}

fn entry_is_locally_known_terminal(entry: &JobInventoryEntry) -> bool {
    if load_record_from_entry(entry).is_some_and(|rec| record_may_reenter_scheduler(&rec)) {
        return false;
    }
    if try_load_cached_terminal_brief(entry).is_some() {
        return true;
    }
    if !entry.runtime_job_root_present {
        return false;
    }
    let state_path = entry
        .runtime_job_root
        .join(crate::tracked_paths::STATE_FILE_NAME);
    let Ok(raw) = fs::read_to_string(&state_path) else {
        return false;
    };
    serde_json::from_str::<hpc_compose::job::observations::ServiceRuntimeStateFile>(&raw)
        .ok()
        .is_some_and(|state| {
            !state
                .job_status
                .as_deref()
                .is_some_and(scheduler_state_may_requeue)
                && hpc_compose::job::observations::runtime_state_is_terminal(&state)
        })
}

fn entry_is_terminal_after_enrichment(entry: &JobInventoryEntry) -> bool {
    if entry.scheduler_terminal == Some(true) {
        return true;
    }
    entry
        .scheduler_state
        .as_deref()
        .is_some_and(|state| JobState::parse(state).is_terminal())
}

fn enrich_inventory_with_status(
    report: &mut hpc_compose::job::repository::JobInventoryScan,
    scheduler_options: &SchedulerOptions,
) {
    if report.jobs.is_empty() {
        return;
    }
    let mut loaded: Vec<(usize, SubmissionRecord)> = Vec::with_capacity(report.jobs.len());
    let mut slurm_ids: Vec<String> = Vec::new();
    for (idx, entry) in report.jobs.iter_mut().enumerate() {
        if let Some(cached) = try_load_cached_terminal_brief(entry) {
            apply_cached_brief(entry, cached);
            continue;
        }
        if let Ok(record) = hpc_compose::job::repository::load_submission_record(
            &entry.compose_file,
            Some(&entry.job_id),
        ) {
            if record.backend == SubmissionBackend::Slurm {
                slurm_ids.push(record.job_id.clone());
            }
            loaded.push((idx, record));
        }
    }
    if loaded.is_empty() {
        return;
    }
    slurm_ids.sort();
    slurm_ids.dedup();
    let slurm_id_refs: Vec<&str> = slurm_ids.iter().map(String::as_str).collect();
    let batched = if slurm_id_refs.is_empty() {
        std::collections::BTreeMap::new()
    } else {
        hpc_compose::job::observations::probe_scheduler_status_many(
            &slurm_id_refs,
            scheduler_options,
        )
    };
    let now = crate::time_util::unix_timestamp_now();
    for (idx, record) in loaded {
        let backend = record.backend;
        let prefetched = (backend == SubmissionBackend::Slurm)
            .then(|| batched.get(&record.job_id).cloned())
            .flatten();
        let observation = JobObservation::for_polling(&record, now);
        if let Ok((snapshot, metrics)) = crate::job::observations::build_inventory_snapshot(
            record,
            scheduler_options,
            prefetched,
            &observation,
        ) {
            let source = snapshot.scheduler.source;
            let entry = &mut report.jobs[idx];
            apply_status_briefs(entry, &snapshot, &observation, &metrics, now);
            entry.scheduler_state = Some(snapshot.scheduler.state);
            entry.scheduler_terminal = Some(snapshot.scheduler.terminal);
            entry.attention = Some(snapshot.attention);
            entry.freshness = Some(snapshot.freshness);
            try_write_cached_terminal_brief(entry, &snapshot.record, source);
        }
    }
}

/// Bytes read from the end of a failing service log for its last error line.
const STATUS_ERROR_LOG_TAIL_BYTES: u64 = 64 * 1024;
/// Supervisor events kept in a failure's event chain.
const STATUS_EVENT_CHAIN_LEN: usize = 8;

/// Characters kept from a failing service's last error line.
const STATUS_ERROR_LINE_CHARS: usize = 200;

/// Fills the `--with-status` briefs (services, telemetry, failure, wall time,
/// phase) from an already-built status snapshot plus bounded tails of local
/// files. Never contacts the scheduler.
fn apply_status_briefs(
    entry: &mut JobInventoryEntry,
    snapshot: &hpc_compose::job::observations::StatusSnapshot,
    observation: &JobObservation,
    metrics: &FleetMetrics,
    now: u64,
) {
    use hpc_compose::job::measurements::LivePhaseStripItemState as PhaseState;

    let record = &snapshot.record;
    let names: Vec<String> = snapshot
        .services
        .iter()
        .map(|row| row.service_name.clone())
        .collect();
    let graph = crate::insight::service_graph::build_service_graph(record, &names);
    let runtime = observation.runtime_state();
    let main_phases = snapshot
        .phase_strip
        .as_ref()
        .map(|strip| strip.main_phases.as_slice())
        .unwrap_or_default();

    entry.display_name = graph.job_name.clone();
    entry.active_phase = main_phases
        .iter()
        .find(|phase| matches!(phase.state, PhaseState::Active | PhaseState::Overrun))
        .map(|phase| phase.name.clone());
    entry.wall_limit_seconds = record.requested_walltime.as_ref().map(|w| w.seconds);
    entry.wall_elapsed_seconds = wall_elapsed_seconds(snapshot, runtime, now);
    let gpu_attribution = runtime
        .map(|state| {
            crate::job::measurements::latest_service_gpu_attribution_from_rows(
                record,
                state,
                &metrics.data.gpu_rows,
            )
        })
        .unwrap_or_default();
    // What a job is doing now (which dependency a service waits for, which
    // telemetry patterns show) is only stated while it runs.
    let job_running = matches!(
        JobState::parse(&snapshot.scheduler.state),
        JobState::Running
    );
    entry.services = service_briefs(&snapshot.services, &graph, &gpu_attribution, job_running);

    let parsed_snapshot = record.config_snapshot_yaml.as_deref().and_then(|yaml| {
        hpc_compose::job::repository::TypedConfigSnapshot::from_yaml_str(yaml).ok()
    });
    let expected_nodes = parsed_snapshot
        .as_ref()
        .and_then(|snap| snap.effective_slurm().and_then(|s| s.nodes))
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| {
            hpc_compose::job::measurements::expected_nodes_for_record(&record.compose_file, record)
                as usize
        });
    let interval_seconds = metrics.interval_seconds;
    let declared_idle_gpu = |t_end_unix: u64| {
        crate::insight::run_telemetry::declared_idle_gpu_intervals_from_events(
            record,
            t_end_unix,
            observation.event_rows(),
        )
    };
    let patterns = job_running.then_some(PatternBriefInputs {
        coverage_already_reported: snapshot.attention.reasons.iter().any(|reason| {
            matches!(
                reason.kind.as_str(),
                "coverage_degraded" | "coverage_interrupted_earlier"
            )
        }),
        declared_idle_gpu: &declared_idle_gpu,
    });
    entry.telemetry = telemetry_brief(
        &metrics.gpu,
        &metrics.cpu,
        &metrics.coverage,
        &TelemetryBriefInputs {
            expected_nodes,
            interval_seconds,
            window: None,
            known_wall_seconds: None,
            patterns,
        },
    );

    let failed = snapshot.scheduler.terminal
        && (snapshot.scheduler.failed
            || snapshot.attention.level == hpc_compose::job::diagnosis::AttentionLevel::Failed);
    if !failed {
        return;
    }
    let events = observation.event_rows();
    let events = &events[events.len().saturating_sub(STATUS_EVENT_CHAIN_LEN)..];
    let first = snapshot.attention.first_failure.as_ref();
    let service = first.map(|f| f.service.clone());
    let exit_code = first
        .and_then(|f| f.exit_code)
        .or_else(|| runtime.and_then(|state| state.job_exit_code));
    let signal = events.iter().rev().find_map(|event| event.signal.clone());
    let error_log_line = service
        .as_deref()
        .and_then(|name| record.service_logs.get(name))
        .map(PathBuf::as_path)
        .or(Some(record.batch_log.as_path()))
        .and_then(last_error_line);
    let job_started_at = runtime.and_then(|state| state.job_started_at);
    entry.failure = Some(hpc_compose::job::repository::InventoryFailureBrief {
        scheduler_state: snapshot.scheduler.state.clone(),
        exit_code,
        likely_cause: likely_failure_cause(
            &snapshot.scheduler.state,
            exit_code,
            signal.as_deref(),
            error_log_line.as_deref(),
            service.as_deref(),
        ),
        signal,
        first_failure_node: first.and_then(|f| f.node.clone()),
        first_failure_service: service,
        phase_at_failure: main_phases
            .iter()
            .rev()
            .find(|phase| phase.state != PhaseState::Pending)
            .map(|phase| phase.name.clone()),
        error_log_line,
        next_command: Some(
            snapshot
                .attention
                .reasons
                .iter()
                .filter(|reason| {
                    reason.authorization_tier.as_deref() == Some("automatic-read-only")
                })
                .find_map(|reason| reason.next_command.clone())
                .unwrap_or_else(|| format!("hpc-compose debug --job-id {}", record.job_id)),
        ),
        event_chain: events
            .iter()
            .map(|event| format_event_link(event, job_started_at))
            .collect(),
    });
}

/// Seconds the job has been (or was) running. Counts from the snapshot's
/// resolved job start ([`hpc_compose::job::observations::StatusSnapshot::job_started_at_unix`]:
/// the scheduler start while running, otherwise the supervisor's recorded
/// start), falling back to the earliest service start. Ends at the
/// supervisor's recorded finish, falling back to the latest service finish, or
/// at `now` while the job is still active. `None` while the job is queued
/// (state left over from an attempt before a requeue is not counted) or when
/// no start is known.
fn wall_elapsed_seconds(
    snapshot: &hpc_compose::job::observations::StatusSnapshot,
    runtime: Option<&hpc_compose::job::observations::ServiceRuntimeStateFile>,
    now: u64,
) -> Option<u64> {
    if JobState::parse(&snapshot.scheduler.state).is_queued() {
        return None;
    }
    let started = snapshot.job_started_at_unix.or_else(|| {
        snapshot
            .services
            .iter()
            .filter_map(|row| row.started_at)
            .min()
    })?;
    let end = if snapshot.scheduler.terminal {
        runtime
            .and_then(|state| state.job_finished_at)
            .or_else(|| {
                snapshot
                    .services
                    .iter()
                    .filter_map(|row| row.finished_at)
                    .max()
            })?
    } else {
        now
    };
    Some(end.saturating_sub(started))
}

/// Service rows in dependency (topological) order with graph metadata.
///
/// `gpu_attribution` is the measured per-service GPU use
/// ([`hpc_compose::job::measurements::latest_service_gpu_attribution`]); a service absent
/// from it gets no GPU fields. `job_running` says the scheduler reports the
/// job as running: the services of a queued job wait for the scheduler and
/// those of a finished job for nothing, so `waiting_on` is only filled for a
/// service that has not been launched in a running job.
fn service_briefs(
    rows: &[hpc_compose::job::observations::PsServiceRow],
    graph: &crate::insight::service_graph::ServiceGraph,
    gpu_attribution: &std::collections::BTreeMap<
        String,
        hpc_compose::job::measurements::ServiceGpuAttribution,
    >,
    job_running: bool,
) -> Vec<hpc_compose::job::repository::InventoryServiceBrief> {
    use crate::insight::service_graph::{service_was_launched, unmet_dependencies};

    let position = |name: &str| {
        graph
            .nodes
            .iter()
            .position(|node| node.name == name)
            .unwrap_or(usize::MAX)
    };
    let mut ordered: Vec<&hpc_compose::job::observations::PsServiceRow> = rows.iter().collect();
    ordered.sort_by_key(|row| position(&row.service_name));
    ordered
        .into_iter()
        .map(|row| {
            let node = graph.node(&row.service_name);
            let gpu = gpu_attribution.get(&row.service_name);
            let waiting_on = if job_running && !service_was_launched(row) {
                unmet_dependencies(graph, &row.service_name, rows)
                    .into_iter()
                    .map(|edge| edge.from.clone())
                    .collect()
            } else {
                Vec::new()
            };
            hpc_compose::job::repository::InventoryServiceBrief {
                name: row.service_name.clone(),
                status: row.status.clone().unwrap_or_else(|| "unknown".to_string()),
                healthy: row.healthy,
                node: row.nodelist.clone(),
                readiness_label: node.and_then(|n| n.readiness_label.clone()),
                depends_on: graph
                    .upstream_of(&row.service_name)
                    .map(|edge| edge.from.clone())
                    .collect(),
                restarts: row.restart_count.unwrap_or(0),
                exit_code: row.last_exit_code,
                completes_job: node.is_some_and(|n| n.completes_job),
                gpu_util_pct: gpu
                    .and_then(|gpu| gpu.gpu_util_pct)
                    .map(|pct| pct.clamp(0.0, 100.0)),
                gpu_count: gpu.map(|gpu| gpu.gpu_count).filter(|count| *count > 0),
                waiting_on,
            }
        })
        .collect()
}

/// Reads the complete lines inside the last `max_bytes` of `path`. A missing
/// or unreadable file yields no lines.
fn read_tail_lines(path: &Path, max_bytes: u64) -> Vec<String> {
    use std::io::{Read, Seek, SeekFrom};

    if !fs::metadata(path).ok().is_some_and(|meta| meta.is_file()) {
        return Vec::new();
    }
    let Ok(mut file) = fs::File::open(path) else {
        return Vec::new();
    };
    let Ok(meta) = file.metadata() else {
        return Vec::new();
    };
    if !meta.is_file() {
        return Vec::new();
    }
    let len = meta.len();
    let start = len.saturating_sub(max_bytes);
    let mut bytes = Vec::new();
    if file.seek(SeekFrom::Start(start)).is_err()
        || file.take(max_bytes).read_to_end(&mut bytes).is_err()
    {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&bytes);
    let mut lines = text.lines();
    if start > 0 {
        // The first line of a mid-file window is usually cut.
        lines.next();
    }
    lines.map(str::to_string).collect()
}

/// Last error-looking line in the tail of a log, ANSI-stripped, scrubbed for
/// credentials/tokens/DSNs/sensitive-env values, and trimmed.
fn last_error_line(path: &Path) -> Option<String> {
    use std::collections::BTreeMap;

    use crate::insight::files::{LogSeverity, log_severity, strip_ansi_sequences};

    let raw_line = read_tail_lines(path, STATUS_ERROR_LOG_TAIL_BYTES)
        .iter()
        .rev()
        .map(|line| strip_ansi_sequences(line))
        .find(|line| log_severity(line) == Some(LogSeverity::Error))?;
    let env_vars: BTreeMap<String, String> = env::vars().collect();
    let known_secrets = crate::redaction::name_matched_secret_values(&env_vars);
    let mut redactor = crate::redaction::PublishRedactor::new();
    let (scrubbed, _) = redactor.scrub_text(&raw_line, &known_secrets);
    Some(
        scrubbed
            .trim()
            .chars()
            .take(STATUS_ERROR_LINE_CHARS)
            .collect(),
    )
}

/// Best-effort cause of a failed job, most specific evidence first.
fn likely_failure_cause(
    scheduler_state: &str,
    exit_code: Option<i32>,
    signal: Option<&str>,
    error_line: Option<&str>,
    service: Option<&str>,
) -> Option<String> {
    let state = scheduler_state.to_ascii_uppercase();
    let line = error_line.unwrap_or_default().to_ascii_lowercase();
    let signal = signal.unwrap_or_default().to_ascii_uppercase();
    let cause = if crate::terminal_state::reports_gpu_out_of_memory(&line) {
        "GPU out of memory".to_string()
    } else if state.contains("OUT_OF_MEMORY") {
        "host out of memory (Slurm OUT_OF_MEMORY)".to_string()
    } else if state.contains("TIMEOUT") {
        "walltime limit reached".to_string()
    } else if state.contains("NODE_FAIL") {
        "node failure".to_string()
    } else if state.contains("PREEMPTED") {
        "preempted by the scheduler".to_string()
    } else if exit_code == Some(137) || signal.contains("KILL") {
        "killed by SIGKILL (often out of memory)".to_string()
    } else if exit_code == Some(139) || signal.contains("SEGV") {
        "segmentation fault (SIGSEGV)".to_string()
    } else if exit_code == Some(143) || signal.contains("TERM") {
        "terminated by SIGTERM".to_string()
    } else if state.contains("CANCELLED") {
        "cancelled".to_string()
    } else if line.contains("traceback") {
        format!("Python exception in {}", service.unwrap_or("a service"))
    } else {
        let code = exit_code.filter(|code| *code != 0)?;
        format!("{} exited with code {code}", service.unwrap_or("a service"))
    };
    Some(cause)
}

/// One event-chain link such as `+6m 12s service.exited api exit=137 on node02`;
/// the offset from the job start uses
/// [`hpc_compose::job::format_duration_human`] (`+0s`, `+6m 12s`, `+1h 38m`).
fn format_event_link(
    event: &hpc_compose::job::observations::JobEvent,
    job_started_at: Option<u64>,
) -> String {
    let mut parts = Vec::new();
    if let Some(start) = job_started_at {
        parts.push(format!(
            "+{}",
            hpc_compose::job::format_duration_human(event.ts_unix.saturating_sub(start))
        ));
    }
    parts.push(event.kind.clone());
    parts.extend(event.service.clone());
    parts.extend(event.phase.clone());
    parts.extend(event.exit_code.map(|code| format!("exit={code}")));
    parts.extend(event.signal.clone());
    parts.extend(
        event
            .stop_reason
            .as_ref()
            .map(|reason| format!("reason={reason}")),
    );
    parts.extend(event.node.as_ref().map(|node| format!("on {node}")));
    parts.join(" ")
}

pub(crate) const DEFAULT_JOBS_LIST_TEXT_LIMIT: usize = 20;

#[derive(Debug, Default)]
pub(crate) struct JobsListOptions {
    pub(crate) disk_usage: bool,
    pub(crate) lineage: bool,
    pub(crate) with_status: bool,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) limit: Option<usize>,
    pub(crate) all: bool,
    pub(crate) active: bool,
    pub(crate) format: Option<OutputFormat>,
}

pub(crate) fn jobs_list_all_profiles(
    settings_file_override: Option<PathBuf>,
    options: JobsListOptions,
    mux_only: bool,
    scheduler_options: &SchedulerOptions,
) -> Result<()> {
    let JobsListOptions {
        disk_usage,
        lineage,
        with_status,
        archive_root: _,
        limit,
        all,
        active,
        format,
    } = options;
    let cwd = env::current_dir().context("failed to determine current working directory")?;
    let mut local_report = scan_job_inventory(&cwd, disk_usage)?;
    let resolved_format = output::resolve_output_format(format);
    let effective_limit = match resolved_format {
        OutputFormat::Text => (!all).then_some(limit.unwrap_or(DEFAULT_JOBS_LIST_TEXT_LIMIT)),
        OutputFormat::Json => (!all).then_some(limit).flatten(),
    };
    let local_total = apply_inventory_filters_and_status(
        &mut local_report,
        with_status,
        active,
        effective_limit,
        false,
        scheduler_options,
    );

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
            if with_status {
                remote_args.push("--with-status".to_string());
            }
            if active {
                remote_args.push("--active".to_string());
            }
            if all {
                remote_args.push("--all".to_string());
            } else if let Some(limit) = limit {
                remote_args.push("--limit".to_string());
                remote_args.push(limit.to_string());
            }
            match super::remote::run_remote_host_command_capture_with_options(
                profile_ssh_bin,
                &host,
                Some(&stage),
                ssh_opts,
                &remote_args,
                mux_only,
            ) {
                super::remote::RemoteHostCaptureOutcome::Ok(stdout) => {
                    match serde_json::from_str::<RemoteJobsListEnvelope>(&stdout) {
                        Ok(parsed) => {
                            profile_results.push(output::contract::RemoteProfileJobsEntry {
                                profile: profile_name.clone(),
                                login_host: host,
                                status: "ok".to_string(),
                                reason_kind: None,
                                freshness: Some(hpc_compose::job::diagnosis::FreshnessLevel::Live),
                                error: None,
                                jobs: parsed.jobs,
                            });
                        }
                        Err(err) => {
                            profile_results.push(output::contract::RemoteProfileJobsEntry {
                                profile: profile_name.clone(),
                                login_host: host,
                                status: "unreachable".to_string(),
                                reason_kind: Some("parse_error".to_string()),
                                freshness: Some(hpc_compose::job::diagnosis::FreshnessLevel::Stale),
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
                        reason_kind: Some("version_skew".to_string()),
                        freshness: Some(hpc_compose::job::diagnosis::FreshnessLevel::Stale),
                        error: Some(msg),
                        jobs: Vec::new(),
                    });
                }
                super::remote::RemoteHostCaptureOutcome::Unreachable {
                    detail,
                    reason_kind,
                } => {
                    let freshness = match reason_kind.as_deref() {
                        Some("auth_required") => {
                            Some(hpc_compose::job::diagnosis::FreshnessLevel::AuthRequired)
                        }
                        Some("network" | "timeout") => {
                            Some(hpc_compose::job::diagnosis::FreshnessLevel::Offline)
                        }
                        _ => Some(hpc_compose::job::diagnosis::FreshnessLevel::Offline),
                    };
                    profile_results.push(output::contract::RemoteProfileJobsEntry {
                        profile: profile_name.clone(),
                        login_host: host,
                        status: "unreachable".to_string(),
                        reason_kind,
                        freshness,
                        error: Some(detail),
                        jobs: Vec::new(),
                    });
                }
            }
        }
    }

    match resolved_format {
        OutputFormat::Text => {
            output::print_job_inventory_scan_with_total(
                &local_report,
                disk_usage,
                lineage,
                local_total,
            )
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

fn apply_inventory_filters_and_status(
    report: &mut hpc_compose::job::repository::JobInventoryScan,
    with_status: bool,
    active: bool,
    effective_limit: Option<usize>,
    archive_mode: bool,
    scheduler_options: &SchedulerOptions,
) -> usize {
    if active {
        if with_status && !archive_mode {
            enrich_inventory_with_status(report, scheduler_options);
            report
                .jobs
                .retain(|entry| !entry_is_terminal_after_enrichment(entry));
        } else {
            report
                .jobs
                .retain(|entry| !entry_is_locally_known_terminal(entry));
        }
        let total = report.jobs.len();
        if let Some(max_jobs) = effective_limit
            && report.jobs.len() > max_jobs
        {
            report.jobs.truncate(max_jobs);
        }
        return total;
    }
    let total = report.jobs.len();
    if let Some(max_jobs) = effective_limit
        && report.jobs.len() > max_jobs
    {
        report.jobs.truncate(max_jobs);
    }
    if with_status && !archive_mode {
        enrich_inventory_with_status(report, scheduler_options);
    }
    total
}

pub(crate) fn jobs_list_with_options(
    options: JobsListOptions,
    scheduler_options: &SchedulerOptions,
) -> Result<()> {
    let mut report = if let Some(archive_root) = options.archive_root.as_deref() {
        scan_job_inventory_from_archive_root(archive_root, options.disk_usage)?
    } else {
        let cwd = env::current_dir().context("failed to determine current working directory")?;
        scan_job_inventory(&cwd, options.disk_usage)?
    };
    let resolved_format = output::resolve_output_format(options.format);
    let effective_limit = match resolved_format {
        OutputFormat::Text => {
            (!options.all).then_some(options.limit.unwrap_or(DEFAULT_JOBS_LIST_TEXT_LIMIT))
        }
        OutputFormat::Json => (!options.all).then_some(options.limit).flatten(),
    };
    let total_jobs = apply_inventory_filters_and_status(
        &mut report,
        options.with_status,
        options.active,
        effective_limit,
        options.archive_root.is_some(),
        scheduler_options,
    );
    match resolved_format {
        OutputFormat::Text => {
            output::print_job_inventory_scan_with_total(
                &report,
                options.disk_usage,
                options.lineage,
                total_jobs,
            )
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
pub(crate) fn jobs_list(
    disk_usage: bool,
    lineage: bool,
    with_status: bool,
    scheduler_options: &SchedulerOptions,
    format: Option<OutputFormat>,
) -> Result<()> {
    jobs_list_with_options(
        JobsListOptions {
            disk_usage,
            lineage,
            with_status,
            archive_root: None,
            limit: None,
            all: false,
            active: false,
            format,
        },
        scheduler_options,
    )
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

#[cfg(test)]
mod tests {
    use super::*;

    fn gpu_row(ts: &str, node: &str, util: serde_json::Value) -> String {
        serde_json::json!({
            "sampled_at": ts,
            "node": node,
            "device_kind": "physical",
            "utilization_gpu": util,
            "memory_used_mib": "1000",
            "memory_total_mib": 40000,
            "power_draw_w": "150.5",
            "power_limit_w": 400.0,
        })
        .to_string()
    }

    #[test]
    fn telemetry_brief_reads_float_utilization_gaps_nodes_and_coverage() {
        let gpu = vec![
            gpu_row("2026-12-01T10:00:00Z", "node01", serde_json::json!("50")),
            gpu_row("2026-12-01T10:00:05Z", "node01", serde_json::json!(60)),
            // 10:00:10 and 10:00:15 were never written: two missed ticks.
            gpu_row("2026-12-01T10:00:20Z", "node01", serde_json::json!("88.0")),
            gpu_row(
                "2026-12-01T10:00:20Z",
                "node02",
                serde_json::json!("88.5 %"),
            ),
            "not json".to_string(),
        ];
        let cpu = vec![
            serde_json::json!({"sampled_at": "2026-12-01T10:00:20Z", "node": "node01", "cpu_util_pct": 30.0}).to_string(),
            serde_json::json!({"sampled_at": "2026-12-01T10:00:20Z", "node": "node02", "cpu_util_pct": "50"}).to_string(),
        ];
        let coverage = vec![
            serde_json::json!({"ts": 1, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": false}).to_string(),
            serde_json::json!({"ts": 2, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 1, "degraded": false}).to_string(),
            serde_json::json!({"ts": 3, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": true}).to_string(),
            serde_json::json!({"ts": 4, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": false}).to_string(),
            serde_json::json!({"ts": 4, "collector": "cpu", "expected_nodes": 2, "observed_nodes": 0, "degraded": true}).to_string(),
        ];
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &coverage, 2, Some(5)).expect("brief");
        assert_eq!(brief.gpu_util_pct, Some(88.25));
        // All four ticks lie within one 30 s slot: (50 + 60 + 88.25) / 3.
        assert_eq!(brief.gpu_util_history, vec![Some(66)]);
        assert_eq!(brief.cpu_util_history, vec![Some(40)]);
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(
            brief.history_end_unix,
            hpc_compose::job::observations::parse_scheduler_timestamp("2026-12-01T10:00:20Z")
        );
        // Without meta.json the spacing's lower median (5 s) gives the same slots.
        let inferred = telemetry_brief_from_lines(&gpu, &cpu, &coverage, 2, None).expect("brief");
        assert_eq!(inferred.gpu_util_history, brief.gpu_util_history);
        assert_eq!(inferred.history_interval_seconds, Some(30));
        assert_eq!(brief.vram_used_mib, Some(2000));
        assert_eq!(brief.vram_total_mib, Some(80000));
        assert_eq!(brief.power_w, Some(301.0));
        assert_eq!(brief.power_limit_w, Some(800.0));
        assert_eq!(brief.cpu_util_pct, Some(40.0));
        assert_eq!((brief.observed_nodes, brief.expected_nodes), (2, 2));
        assert_eq!(brief.telemetry_uptime_pct, Some(50.0));
        // Two rows without a UUID or index on two nodes: one GPU per node.
        assert_eq!(brief.gpu_count, Some(2));

        // Without coverage records the uptime is the share of expected
        // ticks that were sampled: 10:00:10 and 10:00:15 never were.
        let sampled = telemetry_brief_from_lines(&gpu, &cpu, &[], 2, Some(5)).expect("brief");
        assert_eq!(sampled.telemetry_uptime_pct, Some(60.0));

        assert!(telemetry_brief_from_lines(&[], &[], &coverage, 1, Some(5)).is_none());
    }

    #[test]
    fn telemetry_brief_dates_gpu_and_cpu_samples_separately() {
        // The GPU collector stopped two hours before the newest CPU sample.
        let gpu: Vec<String> = [0, 5, 10]
            .into_iter()
            .map(|offset| sampler_gpu_row(offset, "node01", 0, 95))
            .collect();
        let mut cpu: Vec<String> = (0..=7_210)
            .step_by(5)
            .map(|offset| sampler_cpu_row(offset, "node01", 12.5))
            .collect();
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
        assert_eq!(brief.gpu_sampled_at_unix, Some(t0() + 10));
        assert_eq!(brief.cpu_sampled_at_unix, Some(t0() + 7_210));
        // The last GPU readings stay, dated by their own sample time rather
        // than by the newest tick of either file.
        assert_eq!(brief.gpu_util_pct, Some(95.0));
        assert_eq!(brief.history_end_unix, Some(t0() + 7_210));

        // A newest CPU tick without a utilization reading dates nothing, just
        // as it yields no `cpu_util_pct`.
        cpu.push(
            serde_json::json!({"sampled_at": stamp(7_215), "node": "node01", "cpu_util_pct": null})
                .to_string(),
        );
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
        assert_eq!(brief.cpu_util_pct, None);
        assert_eq!(brief.cpu_sampled_at_unix, None);
        assert_eq!(brief.gpu_sampled_at_unix, Some(t0() + 10));

        // Without any GPU sample there is no GPU sample time.
        let cpu_only = telemetry_brief_from_lines(&[], &cpu[..3], &[], 1, Some(5)).expect("brief");
        assert_eq!(cpu_only.gpu_sampled_at_unix, None);
        assert_eq!(cpu_only.cpu_sampled_at_unix, Some(t0() + 10));
    }

    /// RFC 3339 time `offset` seconds after 2026-12-01T10:00:00Z.
    fn stamp(offset: u64) -> String {
        format!(
            "2026-12-01T{:02}:{:02}:{:02}Z",
            10 + offset / 3600,
            offset / 60 % 60,
            offset % 60
        )
    }

    /// Unix time of `stamp(0)`.
    fn t0() -> u64 {
        hpc_compose::job::observations::parse_scheduler_timestamp(&stamp(0)).expect("t0")
    }

    /// A physical GPU row as the `nvidia-smi` sampler writes it: every
    /// reading a string.
    fn sampler_gpu_row_with_memory(
        offset: u64,
        node: &str,
        index: u32,
        util: u64,
        memory_used_mib: u64,
    ) -> String {
        serde_json::json!({
            "sampled_at": stamp(offset),
            "node": node,
            "collector": "nvidia-smi",
            "vendor": "nvidia",
            "device_kind": "gpu",
            "index": index.to_string(),
            "uuid": format!("GPU-{node}-{index}"),
            "name": "NVIDIA A100-SXM4-80GB",
            "utilization_gpu": util.to_string(),
            "utilization_memory": "40",
            "memory_used_mib": memory_used_mib.to_string(),
            "memory_total_mib": "81920",
            "temperature_c": "60",
            "power_draw_w": "250.0",
            "power_limit_w": "400.0",
        })
        .to_string()
    }

    fn sampler_gpu_row(offset: u64, node: &str, index: u32, util: u64) -> String {
        sampler_gpu_row_with_memory(offset, node, index, util, 40_000)
    }

    /// A CPU row as the sampler writes it.
    fn sampler_cpu_row(offset: u64, node: &str, util: f64) -> String {
        serde_json::json!({
            "sampled_at": stamp(offset),
            "node": node,
            "cpu_util_pct": util,
            "core_count": 76,
            "loadavg_1m": 12.5,
        })
        .to_string()
    }

    /// A coverage record as the sampler writes it.
    fn sampler_coverage_row(offset: u64, collector: &str, expected: u32, observed: u32) -> String {
        serde_json::json!({
            "sampled_at": stamp(offset),
            "ts": t0() + offset,
            "collector": collector,
            "scope": "allocation",
            "expected_nodes": expected,
            "observed_nodes": observed,
            "degraded": observed < expected,
        })
        .to_string()
    }

    fn whole_file(lines: &[String]) -> MetricsTail {
        MetricsTail {
            lines: lines.to_vec(),
            reaches_file_start: true,
        }
    }

    /// The brief of a job that is not running, from tails that hold their
    /// whole file.
    fn telemetry_brief_from_lines(
        gpu: &[String],
        cpu: &[String],
        coverage: &[String],
        expected_nodes: usize,
        interval_seconds: Option<u64>,
    ) -> Option<hpc_compose::job::repository::InventoryTelemetryBrief> {
        telemetry_brief(
            &whole_file(gpu),
            &whole_file(cpu),
            &whole_file(coverage),
            &TelemetryBriefInputs {
                expected_nodes,
                interval_seconds,
                window: None,
                known_wall_seconds: None,
                patterns: None,
            },
        )
    }

    /// The brief of a running one-node job with a 5 s sampler and no
    /// declared phases.
    fn running_brief(
        gpu: &MetricsTail,
        cpu: &[String],
        coverage_already_reported: bool,
    ) -> hpc_compose::job::repository::InventoryTelemetryBrief {
        telemetry_brief(
            gpu,
            &whole_file(cpu),
            &whole_file(&[]),
            &TelemetryBriefInputs {
                expected_nodes: 1,
                interval_seconds: Some(5),
                window: None,
                known_wall_seconds: None,
                patterns: Some(PatternBriefInputs {
                    coverage_already_reported,
                    declared_idle_gpu: &|_| Vec::new(),
                }),
            },
        )
        .expect("brief")
    }

    fn finding_ids(brief: &hpc_compose::job::repository::InventoryTelemetryBrief) -> Vec<&str> {
        brief
            .pattern_findings
            .iter()
            .map(|finding| finding.id.as_str())
            .collect()
    }

    #[test]
    fn history_slot_width_is_the_smallest_interval_multiple_of_at_least_thirty_seconds() {
        for (interval, slot) in [
            (1, 30),
            (5, 30),
            (10, 30),
            (15, 30),
            (7, 35),
            (20, 40),
            (30, 30),
            (45, 45),
            (60, 60),
            (0, 30),
        ] {
            assert_eq!(history_slot_seconds(interval), slot, "interval {interval}");
        }
        // 30 slots plus two sampler ticks of slack.
        assert_eq!(metrics_tail_window_seconds(Some(5)), 910);
        assert_eq!(metrics_tail_window_seconds(Some(60)), 1920);
        assert_eq!(metrics_tail_window_seconds(None), 910);
    }

    #[test]
    fn a_five_second_sampler_yields_thirty_slots_of_thirty_seconds_holding_slot_means() {
        // 200 ticks, 5 s apart. The newest 180 (ticks 21..=200) fill the 15
        // minute window; slot `s` (0 is the oldest) holds six of them.
        let (mut gpu, mut cpu) = (Vec::new(), Vec::new());
        for tick in 1..=200_u64 {
            let (gpu_util, cpu_util) = match tick.checked_sub(21) {
                Some(in_window) => {
                    let slot = in_window / 6;
                    (slot + 2 * (in_window % 2), 2.0 * (slot + 1) as f64)
                }
                None => (100, 100.0),
            };
            gpu.push(sampler_gpu_row(tick * 5, "node01", 0, gpu_util));
            cpu.push(sampler_cpu_row(tick * 5, "node01", cpu_util));
        }
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
        // Slot `s` holds the utilizations s, s+2, s, s+2, s, s+2: mean s+1.
        assert_eq!(
            brief.gpu_util_history,
            (1..=30).map(Some).collect::<Vec<Option<u8>>>()
        );
        assert_eq!(
            brief.cpu_util_history,
            (1..=30)
                .map(|slot| Some(2 * slot))
                .collect::<Vec<Option<u8>>>()
        );
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(brief.history_end_unix, Some(t0() + 1_000));
        // The latest-sample fields still describe the newest tick alone.
        assert_eq!(brief.gpu_util_pct, Some(31.0));
        assert_eq!(brief.cpu_util_pct, Some(60.0));
        assert_eq!(brief.gpu_count, Some(1));
        // Without coverage records: every expected tick of the window was sampled.
        assert_eq!(brief.telemetry_uptime_pct, Some(100.0));
    }

    #[test]
    fn a_sixty_second_sampler_gets_sixty_second_slots() {
        let gpu: Vec<String> = (1..=40_u64)
            .map(|tick| sampler_gpu_row(tick * 60, "node01", 0, tick))
            .collect();
        let brief = telemetry_brief_from_lines(&gpu, &[], &[], 1, Some(60)).expect("brief");
        assert_eq!(brief.history_interval_seconds, Some(60));
        assert_eq!(brief.history_end_unix, Some(t0() + 2_400));
        assert_eq!(
            brief.gpu_util_history,
            (11..=40).map(Some).collect::<Vec<Option<u8>>>()
        );
        // Without meta.json the observed spacing gives the same slots.
        let inferred = telemetry_brief_from_lines(&gpu, &[], &[], 1, None).expect("brief");
        assert_eq!(inferred.history_interval_seconds, Some(60));
        assert_eq!(inferred.gpu_util_history, brief.gpu_util_history);
    }

    #[test]
    fn a_young_job_sends_fewer_slots_and_a_gap_longer_than_a_slot_sends_null_slots() {
        // Three minutes of 5 s ticks: 36 ticks, the newest at 180 s.
        let ticks = |keep: &dyn Fn(u64) -> bool| -> Vec<String> {
            (1..=36_u64)
                .map(|tick| tick * 5)
                .filter(|offset| keep(*offset))
                .map(|offset| sampler_gpu_row(offset, "node01", 0, 80))
                .collect()
        };
        let young =
            telemetry_brief_from_lines(&ticks(&|_| true), &[], &[], 1, Some(5)).expect("brief");
        assert_eq!(young.gpu_util_history, vec![Some(80); 6]);
        assert_eq!(young.history_interval_seconds, Some(30));

        // Nothing was sampled from 65 s to 150 s: the slots (60, 90],
        // (90, 120] and (120, 150] hold no tick. They are gaps, never 0 %.
        let gapped = telemetry_brief_from_lines(
            &ticks(&|offset| !(65..=150).contains(&offset)),
            &[],
            &[],
            1,
            Some(5),
        )
        .expect("brief");
        assert_eq!(
            gapped.gpu_util_history,
            vec![Some(80), Some(80), None, None, None, Some(80)]
        );
        // 18 of the 36 expected ticks were sampled.
        assert_eq!(gapped.telemetry_uptime_pct, Some(50.0));
    }

    #[test]
    fn gpu_and_cpu_histories_share_slots_and_each_marks_only_its_own_gaps() {
        // CPU samples for four minutes, except from 125 s to 150 s. GPU rows
        // only start after the first minute.
        let cpu: Vec<String> = (1..=48_u64)
            .map(|tick| tick * 5)
            .filter(|offset| !(125..=150).contains(offset))
            .map(|offset| sampler_cpu_row(offset, "node01", 40.0))
            .collect();
        let gpu: Vec<String> = (13..=48_u64)
            .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, 90))
            .collect();
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
        // Eight slots back from 240 s; both histories have all of them.
        assert_eq!(
            brief.gpu_util_history,
            vec![
                None,
                None,
                Some(90),
                Some(90),
                Some(90),
                Some(90),
                Some(90),
                Some(90)
            ]
        );
        assert_eq!(
            brief.cpu_util_history,
            vec![
                Some(40),
                Some(40),
                Some(40),
                Some(40),
                None,
                Some(40),
                Some(40),
                Some(40)
            ]
        );
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(brief.history_end_unix, Some(t0() + 240));
    }

    #[test]
    fn metrics_tail_covers_the_history_window_for_eight_gpu_and_one_gpu_jobs() {
        use std::collections::BTreeMap;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let window = metrics_tail_window_seconds(Some(5));
        // One hour at 5 s: two nodes with four GPUs each, and one GPU.
        for (nodes, gpus_per_node) in [(vec!["node01", "node02"], 4_u32), (vec!["node01"], 1)] {
            let rows_per_tick = nodes.len() * gpus_per_node as usize;
            let mut content = String::new();
            for tick in 1..=720_u64 {
                for node in &nodes {
                    for index in 0..gpus_per_node {
                        content.push_str(&sampler_gpu_row(tick * 5, node, index, 90));
                        content.push('\n');
                    }
                }
            }
            let path = tmp.path().join(format!("gpu-{rows_per_tick}.jsonl"));
            fs::write(&path, &content).expect("write gpu");

            let tail = read_metrics_tail(&path, window);
            assert!(!tail.reaches_file_start);
            let mut rows_by_tick: BTreeMap<u64, usize> = BTreeMap::new();
            for line in &tail.lines {
                *rows_by_tick
                    .entry(metrics_line_timestamp(line).expect("a complete row"))
                    .or_default() += 1;
            }
            let (oldest, newest) = (
                *rows_by_tick.keys().next().expect("oldest tick"),
                *rows_by_tick.keys().next_back().expect("newest tick"),
            );
            assert_eq!(newest, t0() + 3_600);
            assert!(
                newest - oldest >= 900,
                "{rows_per_tick} rows per tick: the tail spans {} s",
                newest - oldest
            );
            assert!(
                rows_by_tick.values().all(|rows| *rows == rows_per_tick),
                "every tick of the tail is complete"
            );
            // A bounded read: well under the file and under the cap.
            let bytes: usize = tail.lines.iter().map(|line| line.len() + 1).sum();
            assert!(bytes as u64 <= STATUS_METRICS_TAIL_MAX_BYTES);
            assert!(bytes < content.len() / 2, "{bytes} of {}", content.len());

            // The brief built from it has the full 30 slots of 30 s.
            let brief = telemetry_brief(
                &tail,
                &whole_file(&[]),
                &whole_file(&[]),
                &TelemetryBriefInputs {
                    expected_nodes: nodes.len(),
                    interval_seconds: Some(5),
                    window: None,
                    known_wall_seconds: None,
                    patterns: None,
                },
            )
            .expect("brief");
            assert_eq!(brief.gpu_util_history, vec![Some(90); 30]);
            assert_eq!(brief.gpu_count, Some(rows_per_tick as u32));
        }
    }

    #[test]
    fn metrics_tail_stops_at_the_byte_cap_with_complete_ticks_only() {
        use std::collections::BTreeMap;

        // Thirty-two nodes with eight GPUs each: 256 rows per tick.
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("gpu.jsonl");
        let mut content = String::new();
        for tick in 1..=120_u64 {
            for node in 0..32 {
                for index in 0..8 {
                    let row = sampler_gpu_row(tick * 5, &format!("node{node:02}"), index, 90);
                    content.push_str(&row);
                    content.push('\n');
                }
            }
        }
        assert!(content.len() as u64 > 2 * STATUS_METRICS_TAIL_MAX_BYTES);
        fs::write(&path, &content).expect("write gpu");

        let tail = read_metrics_tail(&path, metrics_tail_window_seconds(Some(5)));
        assert!(!tail.reaches_file_start);
        let bytes: usize = tail.lines.iter().map(|line| line.len() + 1).sum();
        assert!(bytes as u64 <= STATUS_METRICS_TAIL_MAX_BYTES);
        let mut rows_by_tick: BTreeMap<u64, usize> = BTreeMap::new();
        for line in &tail.lines {
            *rows_by_tick
                .entry(metrics_line_timestamp(line).expect("a complete row"))
                .or_default() += 1;
        }
        assert!(rows_by_tick.values().all(|rows| *rows == 256));
        // The cap holds about 40 of these ticks, far less than 15 minutes.
        let ticks = rows_by_tick.len();
        assert!((30..60).contains(&ticks), "{ticks} ticks");

        // What a finished job gets: the newest tick complete, although one
        // tick of this fleet is larger than the first read, and little more.
        let latest = read_metrics_tail(&path, metrics_latest_tick_window_seconds(Some(5)));
        let mut latest_rows_by_tick: BTreeMap<u64, usize> = BTreeMap::new();
        for line in &latest.lines {
            *latest_rows_by_tick
                .entry(metrics_line_timestamp(line).expect("a complete row"))
                .or_default() += 1;
        }
        assert!((1..=4).contains(&latest_rows_by_tick.len()));
        assert!(latest_rows_by_tick.values().all(|rows| *rows == 256));
        assert_eq!(
            latest_rows_by_tick.keys().next_back(),
            rows_by_tick.keys().next_back()
        );

        let brief = telemetry_brief(
            &tail,
            &whole_file(&[]),
            &whole_file(&[]),
            &TelemetryBriefInputs {
                expected_nodes: 32,
                interval_seconds: Some(5),
                window: None,
                known_wall_seconds: None,
                patterns: None,
            },
        )
        .expect("brief");
        // The job ran before the oldest tick that was read: the slots the
        // read did not reach are gaps, neither invented nor left out.
        let read_slots = (ticks * 5).div_ceil(30);
        assert_eq!(brief.gpu_util_history.len(), STATUS_GPU_HISTORY_LEN);
        let (unread, read) = brief
            .gpu_util_history
            .split_at(STATUS_GPU_HISTORY_LEN - read_slots);
        assert!(unread.iter().all(Option::is_none));
        assert!(read.iter().all(|slot| *slot == Some(90)));
        assert_eq!(brief.gpu_count, Some(256));
        // Uptime is judged on what was read.
        assert_eq!(brief.telemetry_uptime_pct, Some(100.0));
    }

    #[test]
    fn metrics_tail_reads_short_empty_and_missing_files_and_never_a_cut_line() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let window = metrics_tail_window_seconds(Some(5));

        // Shorter than the window: the whole file.
        let short = tmp.path().join("short.jsonl");
        let rows: Vec<String> = (1..=10_u64)
            .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, 90))
            .collect();
        fs::write(&short, rows.join("\n") + "\n").expect("write short");
        let tail = read_metrics_tail(&short, window);
        assert!(tail.reaches_file_start);
        assert_eq!(tail.lines, rows);

        // Empty and missing files have no lines.
        let empty = tmp.path().join("empty.jsonl");
        fs::write(&empty, "").expect("write empty");
        assert!(read_metrics_tail(&empty, window).lines.is_empty());
        assert!(
            read_metrics_tail(&tmp.path().join("missing.jsonl"), window)
                .lines
                .is_empty()
        );

        // A read that starts in the middle of a row: with a 10 s window the
        // first read is enough, and it begins inside a row.
        let long = tmp.path().join("long.jsonl");
        let rows: Vec<String> = (1..=400_u64)
            .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, 90))
            .collect();
        let row_bytes = rows[0].len() as u64 + 1;
        assert!(rows.iter().all(|row| row.len() as u64 + 1 == row_bytes));
        assert_ne!(STATUS_METRICS_TAIL_INITIAL_BYTES % row_bytes, 0);
        fs::write(&long, rows.join("\n") + "\n").expect("write long");
        let tail = read_metrics_tail(&long, 10);
        assert!(!tail.reaches_file_start);
        // The cut row is dropped, and with it the oldest complete tick,
        // which a read may have cut too.
        let complete_rows = (STATUS_METRICS_TAIL_INITIAL_BYTES / row_bytes) as usize;
        assert_eq!(tail.lines.len(), complete_rows - 1);
        assert_eq!(tail.lines[..], rows[rows.len() - (complete_rows - 1)..]);

        // A last row the sampler is still writing is no sample.
        let mut torn = rows[..3].to_vec();
        torn.push(r#"{"sampled_at":"2026-12-01T10:00:20Z","node":"node01","utiliz"#.to_string());
        let brief = telemetry_brief_from_lines(&torn, &[], &[], 1, Some(5)).expect("brief");
        assert_eq!(brief.history_end_unix, Some(t0() + 15));
    }

    /// Two nodes, 5 s sampler, 200 ticks. node02 has a MIG-enabled board with
    /// two slices next to a plain GPU; node01 has two plain GPUs. Every GPU
    /// follows the same 30 s sawtooth (four busy ticks, two starved ones).
    fn rich_running_job_tails() -> (Vec<String>, Vec<String>, Vec<String>) {
        let (mut gpu, mut cpu, mut coverage) = (Vec::new(), Vec::new(), Vec::new());
        for tick in 1..=200_u64 {
            let offset = tick * 5;
            let util = if tick % 6 < 4 { 95 } else { 30 };
            gpu.push(sampler_gpu_row(offset, "node01", 0, util));
            gpu.push(sampler_gpu_row(offset, "node01", 1, util));
            gpu.push(sampler_gpu_row(offset, "node02", 0, util));
            gpu.push(sampler_gpu_row(offset, "node02", 1, util));
            for slice in 0..2 {
                gpu.push(
                    serde_json::json!({
                        "sampled_at": stamp(offset),
                        "node": "node02",
                        "collector": "nvidia-smi",
                        "vendor": "nvidia",
                        "device_kind": "mig",
                        "parent_uuid": "GPU-node02-1",
                        "mig_profile": "3g.40gb",
                        "index": format!("1:{slice}"),
                        "uuid": format!("MIG-node02-1-{slice}"),
                        "name": "NVIDIA A100-SXM4-80GB (MIG 3g.40gb)",
                        "utilization_gpu": null,
                        "memory_used_mib": null,
                        "memory_total_mib": null,
                        "power_draw_w": null,
                        "power_limit_w": null,
                    })
                    .to_string(),
                );
            }
            for node in ["node01", "node02"] {
                cpu.push(sampler_cpu_row(offset, node, 40.0));
            }
            coverage.push(sampler_coverage_row(offset, "gpu", 2, 2));
            coverage.push(sampler_coverage_row(offset, "cpu", 2, 2));
        }
        (gpu, cpu, coverage)
    }

    #[test]
    fn telemetry_brief_of_a_rich_running_job_carries_every_new_field() {
        let (gpu, cpu, coverage) = rich_running_job_tails();
        let inputs = TelemetryBriefInputs {
            expected_nodes: 2,
            interval_seconds: Some(5),
            window: None,
            known_wall_seconds: None,
            patterns: Some(PatternBriefInputs {
                coverage_already_reported: false,
                declared_idle_gpu: &|_| Vec::new(),
            }),
        };
        let brief = telemetry_brief(
            &whole_file(&gpu),
            &whole_file(&cpu),
            &whole_file(&coverage),
            &inputs,
        )
        .expect("brief");

        // Four physical GPUs: the MIG board counts once, not once per slice.
        assert_eq!(brief.gpu_count, Some(4));
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(brief.history_end_unix, Some(t0() + 1_000));
        // Each 30 s slot holds one period: (4 × 95 + 2 × 30) / 6.
        assert_eq!(brief.gpu_util_history, vec![Some(73); 30]);
        assert_eq!(brief.cpu_util_history, vec![Some(40); 30]);
        assert_eq!(brief.telemetry_uptime_pct, Some(100.0));
        assert_eq!(brief.pattern_window_seconds, Some(900));
        assert_eq!(finding_ids(&brief), ["periodic_dips"]);
        let dips = &brief.pattern_findings[0];
        assert_eq!(dips.severity, "warn");
        assert_eq!(dips.title, "Periodic GPU utilization dips");
        assert_eq!(dips.short_summary, "dips to 30% about every 30s");
        assert!(
            dips.summary
                .starts_with("GPU utilization swings between 30% and 95%")
        );

        let json = serde_json::to_value(&brief).expect("json");
        let object = json.as_object().expect("object");
        for key in [
            "gpu_count",
            "history_interval_seconds",
            "history_end_unix",
            "cpu_util_history",
            "pattern_findings",
            "pattern_window_seconds",
        ] {
            assert!(object.contains_key(key), "missing {key}");
        }
        let mut finding_keys: Vec<&str> = json["pattern_findings"][0]
            .as_object()
            .expect("finding")
            .keys()
            .map(String::as_str)
            .collect();
        finding_keys.sort_unstable();
        assert_eq!(
            finding_keys,
            ["id", "severity", "short_summary", "summary", "title"]
        );
        for finding in &brief.pattern_findings {
            assert!(finding.short_summary.chars().count() <= 40);
            assert!(
                !finding.id.is_empty()
                    && finding
                        .id
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            );
        }
        assert!(
            brief.pattern_findings.len()
                <= crate::insight::run_telemetry::STATUS_PATTERN_FINDINGS_MAX
        );

        // The same job once it is no longer running: no findings, no window.
        let finished =
            telemetry_brief_from_lines(&gpu, &cpu, &coverage, 2, Some(5)).expect("brief");
        assert!(finished.pattern_findings.is_empty());
        assert_eq!(finished.pattern_window_seconds, None);
        assert_eq!(finished.gpu_util_history, brief.gpu_util_history);
        let json = serde_json::to_value(&finished).expect("json");
        assert!(json.get("pattern_findings").is_none());
        assert!(json.get("pattern_window_seconds").is_none());
    }

    #[test]
    fn telemetry_brief_of_a_cpu_only_job_has_a_cpu_history_and_no_gpu_fields() {
        let cpu: Vec<String> = (1..=36_u64)
            .map(|tick| sampler_cpu_row(tick * 5, "node01", 55.0))
            .collect();
        let brief = running_brief(&whole_file(&[]), &cpu, false);
        assert_eq!(brief.cpu_util_history, vec![Some(55); 6]);
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(brief.history_end_unix, Some(t0() + 180));
        assert_eq!(brief.pattern_window_seconds, Some(180));
        assert!(brief.pattern_findings.is_empty());
        assert_eq!(brief.cpu_sampled_at_unix, Some(t0() + 180));
        assert_eq!(brief.gpu_sampled_at_unix, None);

        // What is unknown is absent: not null, not zero, not an empty list.
        let json = serde_json::to_value(&brief).expect("json");
        let mut keys: Vec<&str> = json
            .as_object()
            .expect("object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "cpu_sampled_at_unix",
                "cpu_util_history",
                "cpu_util_pct",
                "expected_nodes",
                "history_end_unix",
                "history_interval_seconds",
                "observed_nodes",
                "pattern_window_seconds",
            ]
        );
    }

    #[test]
    fn start_dependent_findings_need_a_tail_that_reaches_the_first_sample() {
        // A young job: one idle minute, then four busy ones, with GPU memory
        // growing by 50 MiB per tick throughout.
        let young: Vec<String> = (1..=60_u64)
            .map(|tick| {
                let util = if tick <= 12 { 1 } else { 90 };
                sampler_gpu_row_with_memory(tick * 5, "node01", 0, util, 20_000 + 50 * tick)
            })
            .collect();
        let brief = running_brief(&whole_file(&young), &[], false);
        assert_eq!(finding_ids(&brief), ["startup_idle", "vram_growth"]);
        assert_eq!(
            brief.pattern_findings[0].short_summary,
            "GPUs idle for the first 1m"
        );
        assert_eq!(
            brief.pattern_findings[1].short_summary,
            "GPU memory +600 MiB/min"
        );
        assert_eq!(brief.pattern_window_seconds, Some(300));

        // The same rows as the tail of a longer file: what looks like the
        // start of the run is only the start of the read.
        let mid_file = MetricsTail {
            lines: young.clone(),
            reaches_file_start: false,
        };
        assert!(
            running_brief(&mid_file, &[], false)
                .pattern_findings
                .is_empty()
        );

        // A file read from its first line whose oldest rows lie before the
        // 15 minute window: the window does not start with the run either.
        let old: Vec<String> = (1..=200_u64)
            .map(|tick| {
                let util = if (21..=80).contains(&tick) { 1 } else { 90 };
                sampler_gpu_row_with_memory(tick * 5, "node01", 0, util, 20_000 + 50 * tick)
            })
            .collect();
        assert!(
            running_brief(&whole_file(&old), &[], false)
                .pattern_findings
                .is_empty()
        );
        // Exactly the rows of that window, as a whole file, do show both.
        assert_eq!(
            finding_ids(&running_brief(&whole_file(&old[20..]), &[], false)),
            ["startup_idle", "vram_growth"]
        );
    }

    #[test]
    fn telemetry_gaps_finding_is_left_to_the_attention_summary_when_it_reports_coverage() {
        // One minute without samples in an otherwise steady run.
        let gpu: Vec<String> = (1..=180_u64)
            .map(|tick| tick * 5)
            .filter(|offset| !(300..=355).contains(offset))
            .map(|offset| sampler_gpu_row(offset, "node01", 0, 90))
            .collect();
        let brief = running_brief(&whole_file(&gpu), &[], false);
        assert_eq!(finding_ids(&brief), ["telemetry_gaps"]);
        assert_eq!(
            brief.pattern_findings[0].short_summary,
            "1 gap, 1m unobserved"
        );
        assert_eq!(brief.pattern_findings[0].severity, "info");

        // The attention summary already states the coverage problem with the
        // uptime: the card must not say it twice in different numbers.
        let reported = running_brief(&whole_file(&gpu), &[], true);
        assert!(reported.pattern_findings.is_empty());
        assert_eq!(
            reported.pattern_window_seconds,
            brief.pattern_window_seconds
        );
    }

    #[test]
    fn declared_idle_gpu_phases_do_not_count_as_startup_idle() {
        let gpu: Vec<String> = (1..=60_u64)
            .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, if tick <= 12 { 1 } else { 90 }))
            .collect();
        let brief_with = |declared_idle_gpu: &dyn Fn(
            u64,
        ) -> Vec<
            crate::insight::run_telemetry::PhaseInterval,
        >| {
            telemetry_brief(
                &whole_file(&gpu),
                &whole_file(&[]),
                &whole_file(&[]),
                &TelemetryBriefInputs {
                    expected_nodes: 1,
                    interval_seconds: Some(5),
                    window: None,
                    known_wall_seconds: None,
                    patterns: Some(PatternBriefInputs {
                        coverage_already_reported: false,
                        declared_idle_gpu,
                    }),
                },
            )
            .expect("brief")
        };
        assert_eq!(finding_ids(&brief_with(&|_| Vec::new())), ["startup_idle"]);

        // A `stage_weights` phase that expects an idle GPU covers the first
        // minute; it started before the first sample.
        let staged = brief_with(&|newest_tick_unix| {
            assert_eq!(newest_tick_unix, t0() + 300);
            vec![crate::insight::run_telemetry::PhaseInterval {
                name: "stage_weights".to_string(),
                track: "main".to_string(),
                start_unix: t0() - 20,
                end_unix: t0() + 60,
                expect_idle_gpu: true,
                expect_idle_cpu: false,
            }]
        });
        assert!(staged.pattern_findings.is_empty());

        // A phase that ended before the first sample excuses nothing.
        let earlier = brief_with(&|_| {
            vec![crate::insight::run_telemetry::PhaseInterval {
                name: "stage_weights".to_string(),
                track: "main".to_string(),
                start_unix: t0() - 120,
                end_unix: t0() - 60,
                expect_idle_gpu: true,
                expect_idle_cpu: false,
            }]
        });
        assert_eq!(finding_ids(&earlier), ["startup_idle"]);
    }

    #[test]
    fn likely_failure_cause_prefers_specific_evidence() {
        assert_eq!(
            likely_failure_cause(
                "FAILED",
                Some(1),
                None,
                Some("torch.OutOfMemoryError: CUDA out of memory"),
                Some("train")
            )
            .as_deref(),
            Some("GPU out of memory")
        );
        assert_eq!(
            likely_failure_cause("OUT_OF_MEMORY", Some(137), None, None, None).as_deref(),
            Some("host out of memory (Slurm OUT_OF_MEMORY)")
        );
        assert_eq!(
            likely_failure_cause("TIMEOUT", None, None, None, None).as_deref(),
            Some("walltime limit reached")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(137), None, None, None).as_deref(),
            Some("killed by SIGKILL (often out of memory)")
        );
        assert_eq!(
            likely_failure_cause("FAILED", None, Some("SIGSEGV"), None, None).as_deref(),
            Some("segmentation fault (SIGSEGV)")
        );
        assert_eq!(
            likely_failure_cause(
                "FAILED",
                Some(1),
                None,
                Some("Traceback (most recent call last):"),
                Some("api")
            )
            .as_deref(),
            Some("Python exception in api")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(2), None, None, Some("api")).as_deref(),
            Some("api exited with code 2")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(0), None, None, None),
            None
        );
    }

    /// A `ps` row with the given status; `launched` adds the supervisor's
    /// start time, which only a launched service has.
    fn service_row(
        name: &str,
        status: &str,
        launched: bool,
    ) -> hpc_compose::job::observations::PsServiceRow {
        serde_json::from_value(serde_json::json!({
            "service_name": name,
            "path": format!("/tmp/{name}.log"),
            "present": true,
            "updated_at": null,
            "updated_age_seconds": null,
            "status": status,
            "healthy": status == "ready",
            "restart_count": 2,
            "last_exit_code": null,
            "nodelist": "node01",
            "started_at": launched.then_some(1_000),
        }))
        .expect("service row")
    }

    /// `client` completes the job and waits for `api` to be healthy.
    fn client_after_healthy_api_graph() -> crate::insight::service_graph::ServiceGraph {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let mut record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "5",
            "submitted_at": 1,
            "compose_file": tmp.path().join("compose.yaml"),
            "submit_dir": tmp.path(),
            "script_path": tmp.path().join("job.sbatch"),
            "cache_dir": tmp.path().join("cache"),
            "batch_log": tmp.path().join("batch.out"),
            "service_logs": {}
        }))
        .expect("record");
        record.config_snapshot_yaml = Some(
            "x-slurm: { complete_on: [client] }\nservices:\n  client:\n    depends_on: { api: { condition: service_healthy } }\n  api:\n    readiness: { type: http, url: \"http://localhost:8000/health\" }\n".to_string(),
        );
        crate::insight::service_graph::build_service_graph(
            &record,
            &["client".to_string(), "api".to_string()],
        )
    }

    #[test]
    fn service_briefs_follow_dependency_order_with_graph_metadata() {
        let graph = client_after_healthy_api_graph();
        let briefs = service_briefs(
            &[
                service_row("client", "running", true),
                service_row("api", "ready", true),
            ],
            &graph,
            &Default::default(),
            true,
        );
        assert_eq!(briefs[0].name, "api");
        assert_eq!(briefs[0].readiness_label.as_deref(), Some("http:8000"));
        assert_eq!(briefs[0].healthy, Some(true));
        assert_eq!(briefs[1].name, "client");
        assert_eq!(briefs[1].depends_on, vec!["api".to_string()]);
        assert!(briefs[1].completes_job);
        assert_eq!(briefs[1].restarts, 2);
        assert_eq!(briefs[1].node.as_deref(), Some("node01"));
        // Nothing is waiting and nothing was measured: the keys are absent.
        for brief in &briefs {
            let json = serde_json::to_value(brief).expect("json");
            for key in ["waiting_on", "gpu_util_pct", "gpu_count"] {
                assert!(json.get(key).is_none(), "{}: {key}", brief.name);
            }
        }
    }

    #[test]
    fn service_brief_names_the_dependency_an_unlaunched_service_waits_for() {
        let graph = client_after_healthy_api_graph();
        let waiting_on = |rows: &[hpc_compose::job::observations::PsServiceRow],
                          job_running: bool| {
            let briefs = service_briefs(rows, &graph, &Default::default(), job_running);
            assert_eq!(briefs[1].name, "client");
            assert!(briefs[0].waiting_on.is_empty(), "api waits for nothing");
            briefs[1].waiting_on.clone()
        };

        // `api` was launched but its readiness probe has not passed yet.
        let blocked = [
            service_row("client", "unknown", false),
            service_row("api", "starting", true),
        ];
        assert_eq!(waiting_on(&blocked, true), ["api"]);
        let briefs = service_briefs(&blocked, &graph, &Default::default(), true);
        assert_eq!(
            serde_json::to_value(&briefs[1]).expect("json")["waiting_on"],
            serde_json::json!(["api"])
        );
        // The static dependency list is unchanged by it.
        assert_eq!(briefs[1].depends_on, ["api"]);

        // The dependency is healthy: the launch is imminent, nothing is unmet.
        let healthy = [
            service_row("client", "unknown", false),
            service_row("api", "ready", true),
        ];
        assert!(waiting_on(&healthy, true).is_empty());

        // A launched service is not waiting, whatever its dependency does now.
        let launched = [
            service_row("client", "running", true),
            service_row("api", "starting", true),
        ];
        assert!(waiting_on(&launched, true).is_empty());

        // A job that is queued or finished has no service waiting for another.
        assert!(waiting_on(&blocked, false).is_empty());
    }

    #[test]
    fn service_brief_carries_gpu_fields_only_for_measured_attribution() {
        use hpc_compose::job::measurements::ServiceGpuAttribution;

        let graph = client_after_healthy_api_graph();
        let rows = [
            service_row("client", "running", true),
            service_row("api", "ready", true),
        ];
        let attribution = std::collections::BTreeMap::from([(
            "api".to_string(),
            ServiceGpuAttribution {
                gpu_count: 2,
                gpu_util_pct: Some(87.5),
            },
        )]);
        let briefs = service_briefs(&rows, &graph, &attribution, true);
        assert_eq!(briefs[0].name, "api");
        assert_eq!(briefs[0].gpu_count, Some(2));
        assert_eq!(briefs[0].gpu_util_pct, Some(87.5));
        // `client` has no measured attribution: absent, not zero.
        assert_eq!(briefs[1].gpu_count, None);
        assert_eq!(briefs[1].gpu_util_pct, None);
        let client = serde_json::to_value(&briefs[1]).expect("json");
        assert!(client.get("gpu_count").is_none());
        assert!(client.get("gpu_util_pct").is_none());

        // Devices attributed without a utilization reading (MIG slices), a
        // reading out of range, and a count of zero.
        let odd = std::collections::BTreeMap::from([
            (
                "api".to_string(),
                ServiceGpuAttribution {
                    gpu_count: 1,
                    gpu_util_pct: None,
                },
            ),
            (
                "client".to_string(),
                ServiceGpuAttribution {
                    gpu_count: 0,
                    gpu_util_pct: Some(104.0),
                },
            ),
        ]);
        let briefs = service_briefs(&rows, &graph, &odd, true);
        assert_eq!(
            (briefs[0].gpu_count, briefs[0].gpu_util_pct),
            (Some(1), None)
        );
        assert_eq!(
            (briefs[1].gpu_count, briefs[1].gpu_util_pct),
            (None, Some(100.0))
        );
    }

    /// The service brief as it was before `gpu_util_pct`, `gpu_count` and
    /// `waiting_on` existed, as an earlier CLI release reads it.
    #[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq)]
    struct ServiceBriefBeforeInsightFields {
        name: String,
        status: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        healthy: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        readiness_label: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        depends_on: Vec<String>,
        #[serde(default)]
        restarts: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default)]
        completes_job: bool,
    }

    /// The telemetry brief as it was before the history metadata, the CPU
    /// history, the GPU count and the pattern findings existed.
    #[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq)]
    struct TelemetryBriefBeforeInsightFields {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gpu_util_pct: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        vram_used_mib: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        vram_total_mib: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        power_w: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        power_limit_w: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_util_pct: Option<f64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        gpu_util_history: Vec<Option<u8>>,
        #[serde(default)]
        observed_nodes: usize,
        #[serde(default)]
        expected_nodes: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        telemetry_uptime_pct: Option<f64>,
    }

    /// `jobs list --with-status --format json` of one running two-node GPU
    /// job, recorded from the release before the insight fields existed.
    const PAYLOAD_WITHOUT_INSIGHT_FIELDS: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jobs_list_with_status/without_insight_fields.json"
    ));
    /// Recordings with the insight fields: the same job as
    /// [`PAYLOAD_WITHOUT_INSIGHT_FIELDS`] a few minutes later, and the jobs of
    /// the `cli_runtime` end-to-end test (measured per-service GPU use, a
    /// waiting service, a CPU-only job, a sampling gap).
    const PAYLOADS_WITH_INSIGHT_FIELDS: [&str; 2] = [
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/jobs_list_with_status/with_insight_fields.json"
        )),
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/jobs_list_with_status/with_service_insight_fields.json"
        )),
    ];
    const SERVICE_INSIGHT_KEYS: [&str; 3] = ["gpu_util_pct", "gpu_count", "waiting_on"];
    const TELEMETRY_INSIGHT_KEYS: [&str; 6] = [
        "gpu_count",
        "history_interval_seconds",
        "history_end_unix",
        "cpu_util_history",
        "pattern_findings",
        "pattern_window_seconds",
    ];
    /// Per-collector measurement times, added after the insight fields; the
    /// recordings above predate them.
    const TELEMETRY_SAMPLE_TIME_KEYS: [&str; 2] = ["gpu_sampled_at_unix", "cpu_sampled_at_unix"];

    fn recorded_jobs(payload: &str) -> Vec<serde_json::Value> {
        serde_json::from_str::<serde_json::Value>(payload).expect("payload")["jobs"]
            .as_array()
            .expect("jobs")
            .clone()
    }

    #[test]
    fn a_payload_recorded_before_the_insight_fields_reads_and_writes_as_before() {
        let recorded = recorded_jobs(PAYLOAD_WITHOUT_INSIGHT_FIELDS);
        let envelope: RemoteJobsListEnvelope =
            serde_json::from_str(PAYLOAD_WITHOUT_INSIGHT_FIELDS).expect("envelope");
        assert_eq!(envelope.jobs.len(), recorded.len());
        assert!(!recorded.is_empty());
        let mut briefs = 0;
        for (entry, recorded) in envelope.jobs.iter().zip(&recorded) {
            // Nothing the earlier release wrote is lost or reinterpreted, and
            // no key it did not write appears.
            assert_eq!(&serde_json::to_value(entry).expect("json"), recorded);
            if let Some(telemetry) = &entry.telemetry {
                briefs += 1;
                assert_eq!(telemetry.gpu_count, None);
                assert_eq!(telemetry.history_interval_seconds, None);
                assert_eq!(telemetry.history_end_unix, None);
                assert!(telemetry.cpu_util_history.is_empty());
                assert!(telemetry.pattern_findings.is_empty());
                assert_eq!(telemetry.pattern_window_seconds, None);
                assert!(!telemetry.gpu_util_history.is_empty());
            }
            for service in &entry.services {
                briefs += 1;
                assert_eq!(service.gpu_util_pct, None);
                assert_eq!(service.gpu_count, None);
                assert!(service.waiting_on.is_empty());
            }
        }
        assert!(
            briefs >= 4,
            "the recording holds a telemetry and service briefs"
        );
    }

    #[test]
    fn a_payload_with_the_insight_fields_reads_unchanged_through_the_earlier_field_set() {
        let (mut telemetry_keys, mut service_keys) = (
            std::collections::BTreeSet::new(),
            std::collections::BTreeSet::new(),
        );
        let mut recorded = Vec::new();
        let mut entries = Vec::new();
        for payload in PAYLOADS_WITH_INSIGHT_FIELDS {
            recorded.extend(recorded_jobs(payload));
            let envelope: RemoteJobsListEnvelope = serde_json::from_str(payload).expect("envelope");
            entries.extend(envelope.jobs);
        }
        assert_eq!(entries.len(), recorded.len());
        for (entry, recorded) in entries.iter().zip(&recorded) {
            // The current reader round-trips it.
            assert_eq!(&serde_json::to_value(entry).expect("json"), recorded);

            // A reader that knows only the earlier fields gets every one of
            // them with the value it had, and loses nothing but the new keys.
            if let Some(telemetry) = recorded.get("telemetry") {
                let earlier: TelemetryBriefBeforeInsightFields =
                    serde_json::from_value(telemetry.clone()).expect("earlier telemetry brief");
                let mut expected = telemetry.clone();
                let object = expected.as_object_mut().expect("telemetry object");
                for key in TELEMETRY_INSIGHT_KEYS {
                    if object.remove(key).is_some() {
                        telemetry_keys.insert(key);
                    }
                }
                assert_eq!(serde_json::to_value(&earlier).expect("json"), expected);
            }
            for service in recorded
                .get("services")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
            {
                let earlier: ServiceBriefBeforeInsightFields =
                    serde_json::from_value(service.clone()).expect("earlier service brief");
                let mut expected = service.clone();
                let object = expected.as_object_mut().expect("service object");
                for key in SERVICE_INSIGHT_KEYS {
                    if object.remove(key).is_some() {
                        service_keys.insert(key);
                    }
                }
                assert_eq!(serde_json::to_value(&earlier).expect("json"), expected);
            }
        }
        // The recording exercises every new key.
        assert_eq!(telemetry_keys.into_iter().collect::<Vec<_>>(), {
            let mut keys = TELEMETRY_INSIGHT_KEYS.to_vec();
            keys.sort_unstable();
            keys
        });
        assert_eq!(service_keys.into_iter().collect::<Vec<_>>(), {
            let mut keys = SERVICE_INSIGHT_KEYS.to_vec();
            keys.sort_unstable();
            keys
        });
    }

    #[test]
    fn the_earlier_field_sets_match_the_briefs_minus_the_insight_fields() {
        // Guards the two frozen structs above: serialising a fully filled
        // current brief and dropping the new keys leaves exactly their fields.
        let service = hpc_compose::job::repository::InventoryServiceBrief {
            name: "api".into(),
            status: "ready".into(),
            healthy: Some(true),
            node: Some("node01".into()),
            readiness_label: Some("http:8000".into()),
            depends_on: vec!["db".into()],
            restarts: 1,
            exit_code: Some(0),
            completes_job: true,
            gpu_util_pct: Some(50.0),
            gpu_count: Some(1),
            waiting_on: vec!["db".into()],
        };
        let mut json = serde_json::to_value(&service).expect("json");
        for key in SERVICE_INSIGHT_KEYS {
            assert!(json.as_object_mut().expect("object").remove(key).is_some());
        }
        let earlier: ServiceBriefBeforeInsightFields =
            serde_json::from_value(json.clone()).expect("earlier");
        assert_eq!(serde_json::to_value(&earlier).expect("json"), json);

        let telemetry = hpc_compose::job::repository::InventoryTelemetryBrief {
            gpu_util_pct: Some(90.0),
            vram_used_mib: Some(1),
            vram_total_mib: Some(2),
            power_w: Some(3.0),
            power_limit_w: Some(4.0),
            cpu_util_pct: Some(5.0),
            gpu_util_history: vec![Some(90), None],
            observed_nodes: 1,
            expected_nodes: 2,
            telemetry_uptime_pct: Some(99.0),
            gpu_count: Some(8),
            history_interval_seconds: Some(30),
            history_end_unix: Some(1_800_000_000),
            cpu_util_history: vec![None, Some(5)],
            pattern_findings: vec![hpc_compose::job::repository::InventoryPatternFindingBrief {
                id: "periodic_dips".into(),
                severity: "warn".into(),
                title: "Periodic GPU utilization dips".into(),
                short_summary: "dips to 45% about every 1m".into(),
                summary: "GPU utilization swings.".into(),
            }],
            pattern_window_seconds: Some(900),
            gpu_sampled_at_unix: Some(1_799_992_800),
            cpu_sampled_at_unix: Some(1_800_000_000),
        };
        let mut json = serde_json::to_value(&telemetry).expect("json");
        for key in TELEMETRY_INSIGHT_KEYS
            .into_iter()
            .chain(TELEMETRY_SAMPLE_TIME_KEYS)
        {
            assert!(json.as_object_mut().expect("object").remove(key).is_some());
        }
        let earlier: TelemetryBriefBeforeInsightFields =
            serde_json::from_value(json.clone()).expect("earlier");
        assert_eq!(serde_json::to_value(&earlier).expect("json"), json);
    }

    #[test]
    fn tail_reader_drops_the_cut_first_line_and_event_links_are_compact() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("log");
        fs::write(&path, "first line\nsecond\nthird\n").expect("write");
        assert_eq!(
            read_tail_lines(&path, 1024),
            vec!["first line", "second", "third"]
        );
        assert_eq!(read_tail_lines(&path, 10), vec!["third"]);
        assert!(read_tail_lines(&tmp.path().join("missing"), 1024).is_empty());

        fs::write(
            &path,
            "ok\n\u{1b}[31mERROR\u{1b}[0m disk full\nwarning: retry\n",
        )
        .expect("write");
        assert_eq!(last_error_line(&path).as_deref(), Some("ERROR disk full"));

        let event: hpc_compose::job::observations::JobEvent =
            serde_json::from_value(serde_json::json!({
                "seq": 4,
                "ts_unix": 1_372,
                "kind": "service.exited",
                "service": "api",
                "exit_code": 137,
                "node": "node02",
            }))
            .expect("event");
        assert_eq!(
            format_event_link(&event, Some(1_000)),
            "+6m 12s service.exited api exit=137 on node02"
        );
        assert_eq!(
            format_event_link(&event, Some(1_372)),
            "+0s service.exited api exit=137 on node02"
        );
        let later = hpc_compose::job::observations::JobEvent {
            ts_unix: 1_000 + 5_916,
            ..event.clone()
        };
        assert_eq!(
            format_event_link(&later, Some(1_000)),
            "+1h 38m service.exited api exit=137 on node02"
        );
        assert_eq!(
            format_event_link(&event, None),
            "service.exited api exit=137 on node02"
        );
    }

    /// A status snapshot with one service, for [`wall_elapsed_seconds`].
    fn wall_time_snapshot(
        state: &str,
        terminal: bool,
        job_started_at_unix: Option<u64>,
        service_started_at: Option<u64>,
        service_finished_at: Option<u64>,
    ) -> hpc_compose::job::observations::StatusSnapshot {
        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "5",
            "submitted_at": 400,
            "compose_file": "/tmp/compose.yaml",
            "submit_dir": "/tmp",
            "script_path": "/tmp/job.sbatch",
            "cache_dir": "/tmp/cache",
            "batch_log": "/tmp/batch.out",
            "service_logs": {}
        }))
        .expect("record");
        let service: hpc_compose::job::observations::PsServiceRow =
            serde_json::from_value(serde_json::json!({
                "service_name": "api",
                "path": "/tmp/api.log",
                "present": true,
                "updated_at": null,
                "updated_age_seconds": null,
                "started_at": service_started_at,
                "finished_at": service_finished_at,
            }))
            .expect("service row");
        hpc_compose::job::observations::StatusSnapshot {
            scheduler: hpc_compose::job::observations::SchedulerStatus {
                state: state.into(),
                source: hpc_compose::job::repository::SchedulerSource::Squeue,
                terminal,
                failed: false,
                detail: None,
            },
            queue_diagnostics: None,
            array: None,
            verification: None,
            log_dir: PathBuf::from("/tmp/logs"),
            batch_log: hpc_compose::job::observations::BatchLogStatus {
                path: record.batch_log.clone(),
                present: false,
                updated_at: None,
                updated_age_seconds: None,
            },
            record,
            services: vec![service],
            telemetry_coverage: Vec::new(),
            watchdog: None,
            attempt: None,
            is_resume: None,
            resume_dir: None,
            attention: Default::default(),
            freshness: Default::default(),
            phase_strip: None,
            job_started_at_unix,
        }
    }

    #[test]
    fn wall_elapsed_counts_from_the_resolved_job_start_and_never_while_queued() {
        use hpc_compose::job::observations::ServiceRuntimeStateFile;

        // Running: the snapshot's resolved start wins over the supervisor's
        // own start and over service starts; submission time is never used.
        let running = wall_time_snapshot("RUNNING", false, Some(1_000), Some(1_040), None);
        let supervisor = ServiceRuntimeStateFile {
            job_started_at: Some(1_030),
            ..Default::default()
        };
        assert_eq!(wall_elapsed_seconds(&running, None, 1_600), Some(600));
        assert_eq!(
            wall_elapsed_seconds(&running, Some(&supervisor), 1_600),
            Some(600)
        );

        // No resolved start: the earliest service start.
        let from_service = wall_time_snapshot("RUNNING", false, None, Some(1_040), None);
        assert_eq!(wall_elapsed_seconds(&from_service, None, 1_600), Some(560));

        // Queued again after a requeue: starts left over from the earlier
        // attempt are not counted.
        for state in ["PENDING", "CONFIGURING"] {
            let queued = wall_time_snapshot(state, false, None, Some(1_040), None);
            assert_eq!(
                wall_elapsed_seconds(&queued, Some(&supervisor), 1_600),
                None
            );
        }

        // Finished: ends at the supervisor's finish, else the latest service
        // finish, never at `now`.
        let finished = wall_time_snapshot("COMPLETED", true, Some(1_000), Some(1_040), Some(1_300));
        let finished_supervisor = ServiceRuntimeStateFile {
            job_finished_at: Some(1_320),
            ..Default::default()
        };
        assert_eq!(
            wall_elapsed_seconds(&finished, Some(&finished_supervisor), 9_999),
            Some(320)
        );
        assert_eq!(wall_elapsed_seconds(&finished, None, 9_999), Some(300));

        // Nothing recorded at all.
        let unknown = wall_time_snapshot("RUNNING", false, None, None, None);
        assert_eq!(wall_elapsed_seconds(&unknown, None, 1_600), None);
    }

    #[test]
    fn last_error_line_scrubs_credentials_tokens_dsns_and_sensitive_env_values() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("trainer.log");
        fs::write(
            &path,
            "INFO started\n\
             ERROR auth failed with Authorization: Bearer super_secret_token_98765 \
             dsn=postgres://admin:s3cr3tpass@db.example.org:5432/app \
             API_KEY=my_live_api_key_value_12345\n",
        )
        .expect("write log");
        let line = last_error_line(&path).expect("error line");
        assert!(line.starts_with("ERROR auth failed"), "{line}");
        assert!(!line.contains("super_secret_token_98765"), "{line}");
        assert!(!line.contains("s3cr3tpass"), "{line}");
        assert!(!line.contains("my_live_api_key_value_12345"), "{line}");
        assert!(line.contains("<redacted>"), "{line}");
    }

    #[test]
    fn read_tail_lines_skips_directories_and_fifos_without_blocking() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        assert!(read_tail_lines(tmp.path(), 1024).is_empty());

        #[cfg(unix)]
        {
            use std::ffi::CString;
            let fifo = tmp.path().join("hang.fifo");
            let c_path = CString::new(fifo.to_str().expect("utf8 fifo path")).expect("cstr");
            let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
            assert_eq!(rc, 0, "mkfifo should succeed");
            // Opening a FIFO with no writer would block indefinitely unless
            // `read_tail_lines` verifies `meta.is_file()` first.
            assert!(read_tail_lines(&fifo, 1024).is_empty());
            assert!(last_error_line(&fifo).is_none());
        }
    }

    #[test]
    fn coverage_uptime_penalizes_sampler_stalls_using_credited_seconds() {
        let gpu = vec![
            sampler_gpu_row(5, "node01", 0, 80),
            sampler_gpu_row(10, "node01", 0, 80),
            sampler_gpu_row(610, "node01", 0, 80),
            sampler_gpu_row(615, "node01", 0, 80),
        ];
        // Four "complete" coverage ticks spanning a 10-minute (600 s) stall
        // with a 5 s sampler interval: only 5 s may be credited to the tick
        // before the stall, never the entire 600 s unobserved stretch.
        let coverage = vec![
            serde_json::json!({"ts": 1005, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
            serde_json::json!({"ts": 1010, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
            serde_json::json!({"ts": 1610, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
            serde_json::json!({"ts": 1615, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
        ];
        let brief = telemetry_brief_from_lines(&gpu, &[], &coverage, 1, Some(5)).expect("brief");
        let uptime = brief.telemetry_uptime_pct.expect("uptime");
        // Credited observed = 5 + 5 + 5 + 5 = 20 s out of 5 + 600 + 5 + 5 = 615 s (~3.25%).
        assert!(
            uptime < 5.0 && uptime > 2.0,
            "10-minute stall must not be counted as 100% uptime; got {uptime}%"
        );
    }

    #[test]
    fn enrich_inventory_caches_terminal_brief_and_skips_scheduler_on_repeat_poll() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: brief-demo\nslurm:\n  nodes: 2\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                tmp.path().join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let snapshot_yaml = Some(
            "name: brief-demo\nslurm:\n  nodes: 2\nservices:\n  app:\n    image: alpine:3.20\n"
                .to_string(),
        );
        let mut finished = hpc_compose::job::repository::build_submission_record_with_options(
            &compose,
            tmp.path(),
            &tmp.path().join("hpc-compose.sbatch"),
            &plan,
            "77001",
            &hpc_compose::job::repository::SubmissionRecordBuildOptions {
                config_snapshot_yaml: snapshot_yaml.clone(),
                ..Default::default()
            },
        )
        .expect("build finished");
        finished.submitted_at = 1_700_000_000;
        let mut active = hpc_compose::job::repository::build_submission_record_with_options(
            &compose,
            tmp.path(),
            &tmp.path().join("hpc-compose.sbatch"),
            &plan,
            "77002",
            &hpc_compose::job::repository::SubmissionRecordBuildOptions {
                config_snapshot_yaml: snapshot_yaml,
                ..Default::default()
            },
        )
        .expect("build active");
        active.submitted_at = 1_700_000_100;

        fs::create_dir_all(runtime_job_root_for_record(&finished)).expect("finished runtime dir");
        fs::create_dir_all(runtime_job_root_for_record(&active)).expect("active runtime dir");
        hpc_compose::job::repository::write_submission_record(&finished).expect("write finished");
        hpc_compose::job::repository::write_submission_record(&active).expect("write active");

        let squeue_log = tmp.path().join("squeue.log");
        let sacct_log = tmp.path().join("sacct.log");
        let squeue_bin = tmp.path().join("fake-squeue");
        let sacct_bin = tmp.path().join("fake-sacct");
        fs::write(
            &squeue_bin,
            format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\necho '77002|RUNNING|None|N/A'\n",
                squeue_log.display()
            ),
        )
        .expect("write squeue");
        fs::write(
            &sacct_bin,
            format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\necho '77001|COMPLETED|0:0'\n",
                sacct_log.display()
            ),
        )
        .expect("write sacct");
        for bin in [&squeue_bin, &sacct_bin] {
            let mut perms = fs::metadata(bin).expect("meta").permissions();
            perms.set_mode(0o755);
            fs::set_permissions(bin, perms).expect("chmod");
        }
        let scheduler_opts = SchedulerOptions {
            squeue_bin: squeue_bin.display().to_string(),
            sacct_bin: sacct_bin.display().to_string(),
        };

        // First poll queries both IDs and caches `.hpc-compose/77001/brief.json`.
        let mut scan1 =
            hpc_compose::job::repository::scan_job_inventory(tmp.path(), false).expect("scan 1");
        enrich_inventory_with_status(&mut scan1, &scheduler_opts);
        let brief_path = tmp.path().join(".hpc-compose/77001/brief.json");
        assert!(
            brief_path.is_file(),
            "expected terminal brief cache at {}",
            brief_path.display()
        );
        assert!(
            !tmp.path().join(".hpc-compose/77002/brief.json").exists(),
            "running job must not be frozen"
        );

        // Second poll reuses cached brief for 77001 and only asks Slurm about 77002.
        fs::write(&squeue_log, "").expect("clear squeue log");
        fs::write(&sacct_log, "").expect("clear sacct log");
        let mut scan2 =
            hpc_compose::job::repository::scan_job_inventory(tmp.path(), false).expect("scan 2");
        let active_total = apply_inventory_filters_and_status(
            &mut scan2,
            true,
            true,
            Some(20),
            false,
            &scheduler_opts,
        );
        let squeue_args = fs::read_to_string(&squeue_log).expect("read squeue log");
        assert!(
            !squeue_args.contains("77001"),
            "terminal cached job must be omitted from squeue: {squeue_args}"
        );
        assert!(
            squeue_args.contains("77002"),
            "active job must still be queried: {squeue_args}"
        );
        assert_eq!(active_total, 1);
        assert_eq!(scan2.jobs.len(), 1);
        assert_eq!(scan2.jobs[0].job_id, "77002");

        // Without `--with-status`, `--active` still filters out jobs with cached terminal briefs.
        let mut scan3 =
            hpc_compose::job::repository::scan_job_inventory(tmp.path(), false).expect("scan 3");
        let local_active = apply_inventory_filters_and_status(
            &mut scan3,
            false,
            true,
            Some(20),
            false,
            &scheduler_opts,
        );
        assert_eq!(local_active, 1);
        assert_eq!(scan3.jobs[0].job_id, "77002");
    }

    #[cfg(unix)]
    #[test]
    fn down_runs_scancel_when_local_state_is_terminal_but_slurm_reports_pending() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: requeue-down\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let record = hpc_compose::job::repository::build_submission_record(
            &compose,
            root,
            &root.join("hpc-compose.sbatch"),
            &plan,
            "88001",
        )
        .expect("record");
        hpc_compose::job::repository::write_submission_record(&record).expect("write record");
        let state_path = hpc_compose::job::repository::state_path_for_record(&record);
        fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir state");
        fs::write(&state_path, r#"{"job_status":"COMPLETED"}"#).expect("write terminal state");

        let scancel_log = root.join("scancel.log");
        let scancel_bin = root.join("fake-scancel");
        let squeue_bin = root.join("fake-squeue");
        let sacct_bin = root.join("fake-sacct");
        fs::write(
            &scancel_bin,
            format!("#!/bin/sh\necho \"$*\" >> '{}'\n", scancel_log.display()),
        )
        .expect("write scancel");
        fs::write(&squeue_bin, "#!/bin/sh\necho 'PENDING'\n").expect("write squeue");
        fs::write(&sacct_bin, "#!/bin/sh\nexit 0\n").expect("write sacct");
        for bin in [&scancel_bin, &squeue_bin, &sacct_bin] {
            let mut perms = fs::metadata(bin).expect("meta").permissions();
            perms.set_mode(0o755);
            fs::set_permissions(bin, perms).expect("chmod");
        }

        let context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: root.to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: Some(compose.clone()),
            binary_overrides: hpc_compose::context::BinaryOverrides {
                scancel: Some(scancel_bin.display().to_string()),
                squeue: Some(squeue_bin.display().to_string()),
                sacct: Some(sacct_bin.display().to_string()),
                ..Default::default()
            },
            huggingface_cli_bin: None,
        })
        .expect("resolve");

        let target = CancelTarget::resolve(&context, Some("88001")).expect("target");
        let details =
            cancel_confirmation_details(&target, CancelMode::Teardown, TeardownOptions::default());
        assert!(
            details.iter().any(|line| line.contains("scancel 88001")),
            "Slurm teardown preview must not skip scancel based solely on local state.json: {details:?}"
        );

        cancel(
            context,
            target,
            CancelMode::Teardown,
            TeardownOptions::default(),
            Some(OutputFormat::Json),
            true,
        )
        .expect("down succeeds");
        assert_eq!(
            fs::read_to_string(&scancel_log)
                .expect("scancel invoked")
                .trim(),
            "88001",
            "down must invoke scancel when Slurm still reports PENDING despite terminal state.json"
        );
    }

    #[test]
    fn requeueable_and_cancelled_records_do_not_bypass_scheduler_via_local_terminal_shortcuts() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: requeue-cache\nslurm:\n  requeue: true\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        let write_brief = |dir: &Path, job_id: &str, state: &str| {
            let brief = CachedInventoryBrief {
                schema_version: BRIEF_CACHE_SCHEMA_VERSION,
                job_id: job_id.to_string(),
                scheduler_state: state.to_string(),
                scheduler_terminal: true,
                attention: hpc_compose::job::AttentionSummary::default(),
                freshness: hpc_compose::job::FreshnessSummary::default(),
                display_name: None,
                active_phase: None,
                wall_elapsed_seconds: None,
                wall_limit_seconds: None,
                services: Vec::new(),
                telemetry: None,
                failure: None,
            };
            fs::write(
                dir.join(BRIEF_CACHE_FILE_NAME),
                serde_json::to_vec(&brief).expect("serialize brief"),
            )
            .expect("write brief");
        };

        // Control record: ordinary COMPLETED Slurm job DOES use cached brief.
        let control_rec = hpc_compose::job::repository::build_submission_record_with_options(
            &compose,
            root,
            &root.join("control.sbatch"),
            &plan,
            "88009",
            &hpc_compose::job::repository::SubmissionRecordBuildOptions {
                config_snapshot_yaml: Some("slurm:\n  nodes: 1\n".to_string()),
                ..Default::default()
            },
        )
        .expect("control record");
        hpc_compose::job::repository::write_submission_record(&control_rec).expect("write control");
        let control_root = runtime_job_root_for_record(&control_rec);
        fs::create_dir_all(&control_root).expect("control root");
        fs::write(
            control_root.join("state.json"),
            r#"{"job_status":"COMPLETED"}"#,
        )
        .expect("control state");
        write_brief(&control_root, "88009", "COMPLETED");

        // Record 1: slurm.requeue: true with terminal state.json and pre-planted brief.json.
        let requeue_rec = hpc_compose::job::repository::build_submission_record_with_options(
            &compose,
            root,
            &root.join("requeue.sbatch"),
            &plan,
            "88010",
            &hpc_compose::job::repository::SubmissionRecordBuildOptions {
                config_snapshot_yaml: Some("slurm:\n  requeue: true\n".to_string()),
                ..Default::default()
            },
        )
        .expect("requeue record");
        hpc_compose::job::repository::write_submission_record(&requeue_rec).expect("write rec 1");
        let rec1_root = runtime_job_root_for_record(&requeue_rec);
        fs::create_dir_all(&rec1_root).expect("rec1 root");
        fs::write(
            rec1_root.join("state.json"),
            r#"{"job_status":"COMPLETED"}"#,
        )
        .expect("rec1 state");
        write_brief(&rec1_root, "88010", "COMPLETED");

        // Record 2: non-requeue record whose local state.json says CANCELLED and brief says PREEMPTED.
        let cancelled_rec = hpc_compose::job::repository::build_submission_record_with_options(
            &compose,
            root,
            &root.join("cancelled.sbatch"),
            &plan,
            "88011",
            &hpc_compose::job::repository::SubmissionRecordBuildOptions {
                config_snapshot_yaml: Some("slurm:\n  nodes: 1\n".to_string()),
                ..Default::default()
            },
        )
        .expect("cancelled record");
        hpc_compose::job::repository::write_submission_record(&cancelled_rec).expect("write rec 2");
        let rec2_root = runtime_job_root_for_record(&cancelled_rec);
        fs::create_dir_all(&rec2_root).expect("rec2 root");
        fs::write(
            rec2_root.join("state.json"),
            r#"{"job_status":"CANCELLED"}"#,
        )
        .expect("rec2 state");
        write_brief(&rec2_root, "88011", "PREEMPTED");

        let scan =
            hpc_compose::job::repository::scan_job_inventory(root, false).expect("scan inventory");
        let control = scan
            .jobs
            .iter()
            .find(|e| e.job_id == "88009")
            .expect("entry 88009");
        let entry1 = scan
            .jobs
            .iter()
            .find(|e| e.job_id == "88010")
            .expect("entry 88010");
        let entry2 = scan
            .jobs
            .iter()
            .find(|e| e.job_id == "88011")
            .expect("entry 88011");

        assert!(
            try_load_cached_terminal_brief(control).is_some(),
            "control COMPLETED record must load valid cached brief"
        );
        assert!(
            entry_is_locally_known_terminal(control),
            "control COMPLETED record is locally known terminal"
        );
        assert!(
            try_load_cached_terminal_brief(entry1).is_none(),
            "requeue-enabled record must not trust cached terminal brief"
        );
        assert!(
            !entry_is_locally_known_terminal(entry1),
            "requeue-enabled record must not be marked locally terminal without probing Slurm"
        );
        assert!(
            try_load_cached_terminal_brief(entry2).is_none(),
            "PREEMPTED cached brief must not bypass scheduler probe"
        );
        assert!(
            !entry_is_locally_known_terminal(entry2),
            "CANCELLED local state must not bypass scheduler probe"
        );
    }

    #[test]
    fn last_error_line_handles_missing_non_error_and_truncation() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        assert!(last_error_line(&tmp.path().join("missing.log")).is_none());

        let info_log = tmp.path().join("info.log");
        fs::write(&info_log, "INFO startup ok\nINFO steady state\n").expect("write info");
        assert!(last_error_line(&info_log).is_none());

        let err_log = tmp.path().join("err.log");
        let long_tail = "x".repeat(STATUS_ERROR_LINE_CHARS + 40);
        fs::write(
            &err_log,
            format!(
                "ERROR first failure\nINFO middle\n\x1b[31mERROR {long_tail}\x1b[0m\nINFO trailing\n"
            ),
        )
        .expect("write err");
        let picked = last_error_line(&err_log).expect("picked error line");
        assert!(picked.starts_with("ERROR xxx"), "{picked}");
        assert_eq!(picked.chars().count(), STATUS_ERROR_LINE_CHARS);
        assert!(!picked.contains('\x1b'));
    }

    #[test]
    fn likely_failure_cause_covers_scheduler_signals_tracebacks_and_exit_codes() {
        assert_eq!(
            likely_failure_cause("NODE_FAIL", None, None, None, None).as_deref(),
            Some("node failure")
        );
        assert_eq!(
            likely_failure_cause("PREEMPTED", None, None, None, None).as_deref(),
            Some("preempted by the scheduler")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(137), None, None, Some("trainer")).as_deref(),
            Some("killed by SIGKILL (often out of memory)")
        );
        assert_eq!(
            likely_failure_cause("FAILED", None, Some("SIGSEGV"), None, None).as_deref(),
            Some("segmentation fault (SIGSEGV)")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(143), None, None, None).as_deref(),
            Some("terminated by SIGTERM")
        );
        assert_eq!(
            likely_failure_cause("CANCELLED", None, None, None, None).as_deref(),
            Some("cancelled")
        );
        assert_eq!(
            likely_failure_cause(
                "FAILED",
                Some(1),
                None,
                Some("Traceback (most recent call last):"),
                Some("trainer")
            )
            .as_deref(),
            Some("Python exception in trainer")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(2), None, None, None).as_deref(),
            Some("a service exited with code 2")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(0), None, None, Some("trainer")),
            None
        );
    }

    #[test]
    fn format_event_link_renders_relative_offset_and_optional_fields() {
        let full: hpc_compose::job::observations::JobEvent =
            serde_json::from_value(serde_json::json!({
                "seq": 1,
                "ts_unix": 1_700_000_372u64,
                "kind": "service.exited",
                "service": "api",
                "phase": "shutdown",
                "exit_code": 137,
                "signal": "SIGKILL",
                "stop_reason": "oom",
                "node": "node02"
            }))
            .expect("full event");
        assert_eq!(
            format_event_link(&full, Some(1_700_000_000)),
            "+6m 12s service.exited api shutdown exit=137 SIGKILL reason=oom on node02"
        );

        let minimal: hpc_compose::job::observations::JobEvent =
            serde_json::from_value(serde_json::json!({
                "seq": 2,
                "ts_unix": 1_700_000_000u64,
                "kind": "job.started"
            }))
            .expect("minimal event");
        assert_eq!(format_event_link(&minimal, None), "job.started");
    }

    #[test]
    fn cancel_and_clean_confirmation_details_describe_untracked_stop_teardown_and_deep_clean() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: confirm-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '10']\n",
                root.join("cache").display(),
                img.display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // Untracked cancel target.
        assert_eq!(
            cancel_confirmation_action(CancelMode::StopOnly, Some("999"), false, false),
            "cancel untracked job 999"
        );
        assert_eq!(
            cancel_confirmation_action(CancelMode::Teardown, None, true, true),
            "tear down the latest tracked job and purge tracked cache artifacts"
        );
        let untracked = CancelTarget {
            record: None,
            job_id: "999".to_string(),
            purge: None,
        };
        let untracked_details = cancel_confirmation_details(
            &untracked,
            CancelMode::StopOnly,
            TeardownOptions::default(),
        );
        assert!(
            untracked_details
                .iter()
                .any(|l| l.contains("tracked metadata: not found")),
            "{untracked_details:?}"
        );

        // Tracked Slurm StopOnly + graceful + Teardown (with/without export).
        let mut slurm_rec = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("job.sbatch"),
            &plan,
            "91234",
            SubmissionBackend::Slurm,
        )
        .expect("slurm rec");
        slurm_rec.artifact_export_dir = Some(root.join("exports").display().to_string());
        slurm_rec.batch_log_managed = true;

        let target = CancelTarget {
            record: Some(slurm_rec.clone()),
            job_id: "91234".to_string(),
            purge: None,
        };
        let stop_details = cancel_confirmation_details(
            &target,
            CancelMode::StopOnly,
            TeardownOptions {
                graceful: true,
                ..TeardownOptions::default()
            },
        );
        assert!(
            stop_details
                .iter()
                .any(|l| l.contains("graceful stop via shared control file for job 91234")),
            "{stop_details:?}"
        );
        assert!(
            stop_details
                .iter()
                .any(|l| l.starts_with("kept: tracked metadata")),
            "{stop_details:?}"
        );

        let teardown_auto =
            cancel_confirmation_details(&target, CancelMode::Teardown, TeardownOptions::default());
        assert!(
            teardown_auto
                .iter()
                .any(|l| l.contains("auto-export collected artifacts")),
            "{teardown_auto:?}"
        );
        assert!(
            teardown_auto
                .iter()
                .any(|l| l.starts_with("will delete: batch log")),
            "{teardown_auto:?}"
        );

        let teardown_no_export = cancel_confirmation_details(
            &target,
            CancelMode::Teardown,
            TeardownOptions {
                no_export: true,
                ..TeardownOptions::default()
            },
        );
        assert!(
            teardown_no_export
                .iter()
                .any(|l| l.contains("skipped by --no-export")),
            "{teardown_no_export:?}"
        );

        // Local record already terminal in Teardown mode reports no scheduler action.
        let local_rec = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("local.sh"),
            &plan,
            "local-91235",
            SubmissionBackend::Local,
        )
        .expect("local rec");
        let local_state_path = hpc_compose::job::repository::state_path_for_record(&local_rec);
        fs::create_dir_all(local_state_path.parent().expect("state dir")).expect("mkdir");
        fs::write(&local_state_path, r#"{"job_status":"COMPLETED"}"#).expect("write state");
        let local_target = CancelTarget {
            record: Some(local_rec),
            job_id: "local-91235".to_string(),
            purge: None,
        };
        let local_details = cancel_confirmation_details(
            &local_target,
            CancelMode::Teardown,
            TeardownOptions::default(),
        );
        assert!(
            local_details
                .iter()
                .any(|l| l.contains("none (job local-91235 already finished)")),
            "{local_details:?}"
        );

        // clean_confirmation_details with kept/removed jobs, disk_usage, and deep orphan dirs.
        hpc_compose::job::repository::write_submission_record(&slurm_rec).expect("write slurm rec");
        let mut newer_rec = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("job2.sbatch"),
            &plan,
            "91236",
            SubmissionBackend::Slurm,
        )
        .expect("newer rec");
        newer_rec.submitted_at = slurm_rec.submitted_at + 100;
        hpc_compose::job::repository::write_submission_record(&newer_rec).expect("write newer rec");
        let mut report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, true, true)
            .expect("cleanup report");
        report.total_bytes_reclaimed = Some(4096);
        report.deep = Some(hpc_compose::job::lifecycle::DeepCleanupDetails {
            cache_dir: root.join("cache"),
            orphan_runtime_dirs: vec![hpc_compose::job::lifecycle::OrphanRuntimeDirReport {
                job_id: "orphan-1".to_string(),
                path: root.join("cache/runtime/orphan-1"),
                selected: true,
                reason: "orphan".to_string(),
                modified_at: Some(1_700_000_000),
                bytes_reclaimed: Some(512),
            }],
        });
        let clean_details = clean_confirmation_details(&report, true, true);
        assert!(
            clean_details.iter().any(|l| l == "selected job ids: 91234"),
            "{clean_details:?}"
        );
        assert!(
            clean_details.iter().any(|l| l == "kept job ids: 91236"),
            "{clean_details:?}"
        );
        assert!(
            clean_details.iter().any(|l| l == "estimated bytes: 4096"),
            "{clean_details:?}"
        );
        assert!(
            clean_details
                .iter()
                .any(|l| l.starts_with("selected tracked paths: ")),
            "{clean_details:?}"
        );
        assert!(
            clean_details.iter().any(|l| l == "orphan runtime dirs: 1"),
            "{clean_details:?}"
        );
    }

    #[test]
    fn restart_state_helpers_and_graceful_and_brief_cache_cover_remaining_branches() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "version: \"2\"\nname: lc-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
                root.join("cache").display(),
                img.display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // 1. restart_job_terminal_state / restart_job_non_runnable_state for Local backend
        let local_rec = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("local.sh"),
            &plan,
            "local-77701",
            SubmissionBackend::Local,
        )
        .expect("local rec");
        let state_path = hpc_compose::job::repository::state_path_for_record(&local_rec);
        fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir");
        let sched = SchedulerOptions {
            squeue_bin: root.join("missing-squeue").display().to_string(),
            sacct_bin: root.join("missing-sacct").display().to_string(),
        };

        // Missing state file -> None
        assert_eq!(restart_job_non_runnable_state(&local_rec, &sched), None);

        // Terminal job_status -> Some("COMPLETED")
        fs::write(&state_path, r#"{"job_status":"COMPLETED"}"#).expect("write terminal");
        assert_eq!(
            restart_job_non_runnable_state(&local_rec, &sched).as_deref(),
            Some("COMPLETED")
        );

        // Non-terminal status with dead supervisor PID -> Some("STOPPED")
        fs::write(
            &state_path,
            r#"{"job_status":"RUNNING","supervisor_pid":999999}"#,
        )
        .expect("write dead pid");
        assert_eq!(
            restart_job_terminal_state(&local_rec, &sched).as_deref(),
            Some("STOPPED")
        );

        // Non-terminal status with live supervisor PID (current process) -> None
        fs::write(
            &state_path,
            format!(
                r#"{{"job_status":"RUNNING","supervisor_pid":{}}}"#,
                std::process::id()
            ),
        )
        .expect("write live pid");
        assert_eq!(restart_job_terminal_state(&local_rec, &sched), None);

        // 2. restart_job_terminal_state / non_runnable for Slurm backend (PENDING vs FAILED)
        let slurm_rec = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("job.sbatch"),
            &plan,
            "77702",
            SubmissionBackend::Slurm,
        )
        .expect("slurm rec");
        let fake_squeue = root.join("fake-squeue");
        let fake_sacct = root.join("fake-sacct");
        crate::platform::write_test_script(&fake_squeue, "#!/bin/sh\necho 'PENDING|Resources'\n");
        crate::platform::write_test_script(&fake_sacct, "#!/bin/sh\necho 'FAILED|1:0|1|None'\n");
        let slurm_sched = SchedulerOptions {
            squeue_bin: fake_squeue.display().to_string(),
            sacct_bin: fake_sacct.display().to_string(),
        };
        assert_eq!(
            restart_job_non_runnable_state(&slurm_rec, &slurm_sched).as_deref(),
            Some("PENDING")
        );
        assert_eq!(restart_job_terminal_state(&slurm_rec, &slurm_sched), None);

        crate::platform::write_test_script(&fake_squeue, "#!/bin/sh\nexit 0\n");
        assert_eq!(
            restart_job_terminal_state(&slurm_rec, &slurm_sched).as_deref(),
            Some("FAILED")
        );

        // 3. maybe_auto_export_artifacts: None record + export failure context
        assert_eq!(
            maybe_auto_export_artifacts(None, false, false).expect("none ok"),
            None
        );
        let blocker = root.join("export-blocker");
        fs::write(&blocker, b"not-a-dir").expect("blocker");
        let mut export_rec = slurm_rec.clone();
        export_rec.artifact_export_dir = Some(blocker.join("sub").display().to_string());
        let manifest_path =
            hpc_compose::job::archives::artifact_manifest_path_for_record(&export_rec);
        fs::create_dir_all(manifest_path.parent().expect("manifest dir")).expect("mkdir");
        fs::write(&manifest_path, "{}").expect("dummy manifest");
        let err = maybe_auto_export_artifacts(Some(&export_rec), false, false)
            .expect_err("export under file blocker must fail");
        assert!(
            err.to_string().contains("failed to auto-export artifacts"),
            "{err:#}"
        );

        // 4. snapshot_enables_requeue invalid YAML + stopped_marker_completed exit_code fallback
        let mut bad_yaml_rec = slurm_rec.clone();
        bad_yaml_rec.config_snapshot_yaml = Some(":::not: [valid yaml".into());
        assert!(!snapshot_enables_requeue(&bad_yaml_rec));

        let ctrl_dir = root.join("ctrl");
        fs::create_dir_all(&ctrl_dir).expect("ctrl");
        fs::write(ctrl_dir.join("stopped"), "exit_code=0\n").expect("stopped");
        assert!(stopped_marker_completed(&ctrl_dir, "req-unmatched", false));
        assert!(!stopped_marker_completed(&ctrl_dir, "req-unmatched", true));

        // 5. resolve_verify_trust_inputs with context = None + env var, and ctx.trust.verify_key
        {
            let _lock = crate::test_support::env_lock().lock().expect("env lock");
            let prev = std::env::var_os(hpc_compose::context::ALLOWED_SIGNERS_ENV);
            unsafe {
                std::env::set_var(hpc_compose::context::ALLOWED_SIGNERS_ENV, "/tmp/signers");
            }
            let (k, s) = resolve_verify_trust_inputs(None, None, None);
            match prev {
                Some(v) => unsafe {
                    std::env::set_var(hpc_compose::context::ALLOWED_SIGNERS_ENV, v)
                },
                None => unsafe { std::env::remove_var(hpc_compose::context::ALLOWED_SIGNERS_ENV) },
            }
            assert_eq!(k, None);
            assert_eq!(s, Some(PathBuf::from("/tmp/signers")));
        }
        let mut ctx = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: root.to_path_buf(),
            compose_file_override: Some(compose.clone()),
            ..Default::default()
        })
        .expect("ctx");
        ctx.trust.verify_key = Some("cosign.pub".into());
        assert_eq!(
            resolve_verify_trust_inputs(None, None, Some(&ctx)),
            (Some("cosign.pub".into()), None)
        );

        // 6. active_cleanup_cache_dir falls back to context.cache_dir when builtin compose missing
        let empty_dir = root.join("empty-no-compose");
        fs::create_dir_all(&empty_dir).expect("empty");
        let empty_ctx = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: empty_dir,
            ..Default::default()
        })
        .expect("empty ctx");
        assert_eq!(
            active_cleanup_cache_dir(&empty_ctx).expect("cleanup cache dir"),
            empty_ctx.cache_dir.value
        );

        // 7. read_tail_lines on missing file & directory
        assert!(read_tail_lines(&root.join("missing.log"), 1024).is_empty());
        assert!(read_tail_lines(root, 1024).is_empty());

        // 8. Brief cache & skip probe edge cases using a real scanned inventory entry
        hpc_compose::job::repository::write_submission_record(&slurm_rec).expect("write slurm_rec");
        let scan = hpc_compose::job::repository::scan_job_inventory(root, false).expect("scan");
        let mut entry = scan
            .jobs
            .into_iter()
            .find(|j| j.job_id == "77702")
            .expect("entry 77702");
        let job_root = entry.runtime_job_root.clone();
        if job_root.exists() {
            fs::remove_dir_all(&job_root).expect("rm job_root");
        }
        entry.runtime_job_root_present = false;
        assert!(!entry_is_locally_known_terminal(&entry));
        // try_write_cached_terminal_brief early exits: LocalOnly on Slurm, missing fields, missing dir
        try_write_cached_terminal_brief(
            &entry,
            &slurm_rec,
            hpc_compose::job::SchedulerSource::LocalOnly,
        );
        try_write_cached_terminal_brief(
            &entry,
            &local_rec,
            hpc_compose::job::SchedulerSource::LocalOnly,
        );
        entry.scheduler_state = Some("COMPLETED".into());
        entry.attention = Some(hpc_compose::job::diagnosis::AttentionSummary {
            level: hpc_compose::job::diagnosis::AttentionLevel::Ok,
            headline: "COMPLETED".into(),
            reasons: Vec::new(),
            first_failure: None,
        });
        entry.freshness = Some(hpc_compose::job::diagnosis::FreshnessSummary {
            state: hpc_compose::job::diagnosis::FreshnessLevel::Live,
            observed_at_unix: 1_700_000_000,
            state_age_seconds: Some(0),
            cursor: None,
        });
        try_write_cached_terminal_brief(
            &entry,
            &local_rec,
            hpc_compose::job::SchedulerSource::LocalOnly,
        );
        // Directory at brief cache path is rejected by try_load_cached_terminal_brief
        fs::create_dir_all(brief_cache_path(&entry)).expect("dir at cache path");
        assert!(try_load_cached_terminal_brief(&entry).is_none());
        fs::remove_dir_all(brief_cache_path(&entry)).expect("rm dir");

        // Terminal state.json lets entry_is_locally_known_terminal return true
        entry.runtime_job_root_present = true;
        fs::create_dir_all(&job_root).expect("job_root");
        fs::write(
            job_root.join("state.json"),
            r#"{"job_status":"COMPLETED","lifecycle":"terminal"}"#,
        )
        .expect("state");
        assert!(entry_is_locally_known_terminal(&entry));
    }
}
