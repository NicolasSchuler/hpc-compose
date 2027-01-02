//! Job cancellation and teardown handlers (`cancel`, `down`) with confirmation
//! details and local/Slurm state reconciliation.

use std::env;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;
use crate::job::{
    archives::ArtifactExportOptions,
    observations::{
        JobState, SchedulerOptions, load_runtime_state, probe_scheduler_status,
        runtime_state_is_terminal as state_file_is_terminal,
    },
    repository::{
        SubmissionBackend, SubmissionRecord, jobs_dir_for, remove_submission_record,
        runtime_job_root_for_record,
    },
};
use anyhow::{Context, Result, bail};

use super::common::{
    cancel_job_with_text_output, export_artifacts_with_progress, latest_record_path, purge_record,
    resolve_tracked_record,
};
use super::local::stop_local_supervisor;
#[cfg(test)]
use crate::job::observations::{
    BRIEF_CACHE_FILE_NAME, BRIEF_CACHE_SCHEMA_VERSION, CachedInventoryBrief,
    entry_is_locally_known_terminal, snapshot_enables_requeue, try_load_cached_terminal_brief,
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
    let report = export_artifacts_with_progress(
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
    status.source != crate::job::SchedulerSource::LocalOnly
        && (status.terminal || JobState::parse(&status.state).is_terminal())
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
        if crate::runtime_control::stopped_marker_completed(
            control_dir,
            request_id,
            had_stopped_before,
        ) {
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
    pub(super) purge: Option<crate::cache::TrackedImagePurge>,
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
                crate::diagnostics::notice(format!(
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
            crate::diagnostics::notice(format!(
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
            crate::diagnostics::notice(format!(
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
                    crate::diagnostics::notice(format!(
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
#[path = "cancel_tests.rs"]
mod tests;
