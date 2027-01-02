//! Live job status, process listing, and interactive watch dashboard handlers
//! (`status`, `ps`, `watch`).

use std::path::PathBuf;

use crate::cli::{HoldOnExit, OutputFormat, WatchMode};
use crate::context::ResolvedContext;
use crate::job::{
    diagnosis::build_status_snapshot_with_verification,
    measurements::{StatsOptions, build_stats_snapshot_from_record_bounded},
    observations::{SchedulerOptions, build_array_status_snapshot, build_ps_snapshot_from_record},
    repository::load_submission_record_from_archive_root,
};
use anyhow::{Context, Result};

use super::common::{
    observation_record, resolve_tracked_record, tracked_job_hint, watch_with_fallback,
};
use crate::{output, watch_ui};

/// Options for `hpc-compose status`.
#[derive(Debug, Clone, Default)]
pub(crate) struct StatusOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) array: bool,
    pub(crate) verify: bool,
    pub(crate) quiet: bool,
    pub(crate) offline: bool,
    pub(crate) details: bool,
}

pub(crate) fn status_with_offline(context: ResolvedContext, options: StatusOptions) -> Result<()> {
    let StatusOptions {
        job_id,
        archive_root,
        format,
        array,
        verify,
        quiet,
        offline,
        details,
    } = options;
    let lookup_job_id = if array {
        job_id
            .as_deref()
            .and_then(|value| value.split_once('_').map(|(parent, _)| parent.to_string()))
            .or_else(|| job_id.clone())
    } else {
        job_id.clone()
    };
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    let record = if let Some(archive_root) = archive_root.as_deref() {
        load_submission_record_from_archive_root(archive_root, lookup_job_id.as_deref())?
    } else {
        observation_record(&context, lookup_job_id.as_deref())?
            .with_context(|| tracked_job_hint(lookup_job_id.as_deref()))?
    };
    let local_only = archive_root.is_some() || offline;
    let task_requested = array && job_id != lookup_job_id;
    let mut snapshot = build_status_snapshot_with_verification(
        record,
        &scheduler_options,
        array && !task_requested,
        local_only,
        verify,
    )?;
    if offline && archive_root.is_none() {
        let offline_note = "scheduler not queried (--offline)";
        snapshot.scheduler.detail = match snapshot.scheduler.detail.take() {
            Some(existing) if !existing.contains(offline_note) => {
                Some(format!("{existing}; {offline_note}"))
            }
            Some(existing) => Some(existing),
            None => Some(offline_note.to_string()),
        };
    }
    if task_requested && !local_only {
        snapshot.array = Some(build_array_status_snapshot(
            &snapshot.record,
            job_id.as_deref(),
            &scheduler_options,
        )?);
    }
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            let live_command_context = archive_root
                .is_none()
                .then(|| output::command_context_args(&context, &snapshot.record.compose_file));
            let diagnosis_context = match archive_root.as_deref() {
                Some(archive) => output::DiagnosisContext::Archive(archive),
                None => {
                    output::DiagnosisContext::Live(live_command_context.as_deref().unwrap_or(""))
                }
            };
            output::print_status_view(
                &snapshot,
                Some(diagnosis_context),
                output::StatusView {
                    archive: archive_root.is_some(),
                    details,
                    logs: true,
                    cwd: (!details).then_some(context.cwd.as_path()),
                },
            )
            .context("failed to write status output")?;
            if quiet {
                return Ok(());
            }
            let job_id = snapshot.record.job_id.as_str();
            let job_id_opt = (!job_id.is_empty()).then_some(job_id);
            if let Some(archive_root) = archive_root.as_deref() {
                let logs_present =
                    snapshot.batch_log.present || snapshot.services.iter().any(|svc| svc.present);
                let completed = snapshot.scheduler.terminal && !snapshot.scheduler.failed;
                output::print_next_steps(&output::archive_inspect_next_commands_for_snapshot(
                    job_id_opt,
                    archive_root,
                    logs_present,
                    completed,
                ));
            } else {
                let export_dir_configured = snapshot
                    .record
                    .artifact_export_dir
                    .as_deref()
                    .is_some_and(|export_dir| !export_dir.trim().is_empty());
                let hinted_job_id = output::job_id_hint_for_record(&snapshot.record);
                output::print_next_steps(&output::inspect_next_commands_for_state(
                    hinted_job_id,
                    export_dir_configured,
                    live_command_context.as_deref().unwrap_or(""),
                    output::JobStage::for_snapshot(&snapshot),
                ));
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::StatusOutput::new(snapshot))
                    .context("failed to serialize status output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn ps(
    context: ResolvedContext,
    job_id: Option<String>,
    archive_root: Option<PathBuf>,
    format: Option<OutputFormat>,
    verbose: bool,
) -> Result<()> {
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    let record = if let Some(archive_root) = archive_root.as_deref() {
        load_submission_record_from_archive_root(archive_root, job_id.as_deref())?
    } else {
        observation_record(&context, job_id.as_deref())?
            .with_context(|| tracked_job_hint(job_id.as_deref()))?
    };
    let snapshot =
        build_ps_snapshot_from_record(record, &scheduler_options, archive_root.is_some())?;
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            let live_command_context = archive_root
                .is_none()
                .then(|| output::command_context_args(&context, &snapshot.record.compose_file));
            let diagnosis_context = match archive_root.as_deref() {
                Some(archive) => output::DiagnosisContext::Archive(archive),
                None => {
                    output::DiagnosisContext::Live(live_command_context.as_deref().unwrap_or(""))
                }
            };
            output::print_ps_snapshot(&snapshot, verbose, Some(diagnosis_context))
                .context("failed to write ps output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::PsOutput::new(snapshot))
                    .context("failed to serialize ps output")?
            );
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub(crate) struct WatchCommandOptions {
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) readonly: bool,
    pub(crate) glyphs: crate::cli::WatchGlyphMode,
    pub(crate) replay: bool,
    pub(crate) export_cast: Option<PathBuf>,
    pub(crate) cast: watch_ui::CastExportOptions,
    pub(crate) notify: crate::cli::TerminalNotificationMode,
    /// Whether the watch ends with the run receipt.
    pub(crate) receipt: super::run_receipt::EndOfRunReceipt,
    pub(crate) hint_remote: Option<String>,
    pub(crate) hint_files: Vec<String>,
    pub(crate) hint_profile: Option<String>,
}

pub(crate) fn watch(
    context: ResolvedContext,
    job_id: Option<String>,
    service: Option<String>,
    lines: usize,
    watch_mode: WatchMode,
    hold_on_exit: HoldOnExit,
    options: WatchCommandOptions,
) -> Result<()> {
    let mut watch_prefs = watch_ui::WatchPrefs::from_context(&context);
    watch_prefs.readonly = options.readonly || options.archive_root.is_some();
    watch_prefs.archive_mode = options.archive_root.is_some();
    watch_prefs.archive_replay = options.replay && options.archive_root.is_some();
    watch_prefs.notify = options.notify;
    watch_prefs.glyphs = options.glyphs;
    let receipt = super::run_receipt::EndOfRunReceiptOptions::for_watch(
        options.receipt,
        options.glyphs,
        options.hint_remote.clone(),
        options.hint_files.clone(),
        options.hint_profile.clone(),
    );
    watch_prefs.hint_remote = options.hint_remote;
    watch_prefs.hint_files = options.hint_files;
    watch_prefs.hint_profile = options.hint_profile;
    watch_prefs.archive_root = options.archive_root.clone();

    if let Some(archive_root) = options.archive_root.as_deref() {
        if options.export_cast.is_some() {
            options.cast.validate()?;
        }
        let canonical = std::fs::canonicalize(archive_root).with_context(|| {
            format!(
                "failed to canonicalize archive root {}",
                archive_root.display()
            )
        })?;
        watch_prefs.archive_root = Some(canonical.clone());
        let scheduler_options = SchedulerOptions::default();
        let record = load_submission_record_from_archive_root(&canonical, job_id.as_deref())?;
        if let Some(out_path) = options.export_cast.as_deref() {
            let summary = watch_ui::export_watch_archive_cast(
                record,
                service.as_deref(),
                lines,
                watch_prefs,
                options.cast,
                out_path,
            )?;
            println!(
                "Wrote asciinema v2 cast to {} ({} frames, {:.1}s at {}x, {}x{}, {} bytes)",
                out_path.display(),
                summary.frames,
                summary.duration_seconds,
                summary.speed_label(),
                summary.cols,
                summary.rows,
                summary.bytes,
            );
            return Ok(());
        }
        let use_tui = match watch_mode {
            WatchMode::Line => false,
            WatchMode::Tui => true,
            WatchMode::Auto => !watch_ui::watch_ui_disabled() && watch_ui::can_use_watch_ui(),
        };
        if use_tui {
            match watch_ui::run_watch_archive_ui(record, service.as_deref(), lines, watch_prefs) {
                Ok(_outcome) => return Ok(()),
                Err(err) => {
                    if let Some(sig) = err
                        .chain()
                        .find_map(|cause| cause.downcast_ref::<watch_ui::WatchTerminatedBySignal>())
                    {
                        watch_ui::exit_for_terminal_signal(sig.signum);
                    }
                    return Err(err);
                }
            }
        }
        let ps_snapshot = build_ps_snapshot_from_record(record.clone(), &scheduler_options, true)?;
        let stats_snapshot = build_stats_snapshot_from_record_bounded(
            record.clone(),
            &StatsOptions {
                scheduler: scheduler_options,
                sstat_bin: context.binaries.sstat.value.clone(),
                accounting: false,
                summary: true,
                by_phase: false,
                window: None,
            },
            true,
            Some(&canonical),
        )
        .ok();
        output::print_ps_snapshot(
            &ps_snapshot,
            false,
            Some(output::DiagnosisContext::Archive(archive_root)),
        )
        .context("failed to write archived watch summary")?;
        if let Some(stats) = stats_snapshot.as_ref() {
            output::print_stats_snapshot(stats).context("failed to write archived watch stats")?;
        }
        output::print_next_steps(&output::archive_inspect_next_commands(
            Some(record.job_id.as_str()),
            archive_root,
        ));
        return Ok(());
    }

    let record = resolve_tracked_record(&context, job_id.as_deref())?
        .with_context(|| tracked_job_hint(job_id.as_deref()))?;
    super::run_receipt::finish_watch_with_receipt(
        &context,
        &record,
        watch_with_fallback(
            &record,
            &SchedulerOptions {
                squeue_bin: context.binaries.squeue.value.clone(),
                sacct_bin: context.binaries.sacct.value.clone(),
            },
            service.as_deref(),
            lines,
            watch_mode,
            hold_on_exit,
            watch_prefs,
        )?,
        &receipt,
    )
}
