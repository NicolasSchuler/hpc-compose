//! Log streaming and structured lifecycle event inspection (`logs`, `events`).

use std::path::PathBuf;

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;
use crate::job::{
    observations::{JobEventsQuery, load_job_events_bounded, parse_log_since_duration},
    repository::load_submission_record_from_archive_root,
};
use anyhow::{Context, Result};

use super::common::{resolve_tracked_record, tracked_job_hint};
use crate::output;

#[derive(Debug, Clone)]
pub(crate) struct LogsTmuxOptions {
    pub(crate) session: Option<String>,
    pub(crate) no_attach: bool,
    pub(crate) tmux_bin: Option<String>,
    pub(crate) quiet: bool,
}

/// Options for `hpc-compose logs`.
#[derive(Debug, Clone, Default)]
pub(crate) struct LogsOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) service: Option<String>,
    pub(crate) follow: bool,
    pub(crate) lines: usize,
    pub(crate) grep: Option<String>,
    pub(crate) since: Option<String>,
    pub(crate) tmux: Option<LogsTmuxOptions>,
}

pub(crate) fn logs(context: ResolvedContext, options: LogsOptions) -> Result<()> {
    let LogsOptions {
        job_id,
        archive_root,
        service,
        follow,
        lines,
        grep,
        since,
        tmux,
    } = options;
    let record = if let Some(archive_root) = archive_root.as_deref() {
        load_submission_record_from_archive_root(archive_root, job_id.as_deref())?
    } else {
        resolve_tracked_record(&context, job_id.as_deref())?
            .with_context(|| tracked_job_hint(job_id.as_deref()))?
    };
    if let Some(tmux_opts) = tmux {
        let tmux_bin = tmux_opts.tmux_bin.as_deref().unwrap_or("tmux");
        let session_name = super::tmux::open_tmux_dashboard(
            &record,
            service.as_deref(),
            tmux_bin,
            tmux_opts.session,
            tmux_opts.no_attach,
            lines,
        )?;
        if tmux_opts.no_attach && !tmux_opts.quiet {
            super::tmux::print_detached_dashboard_hints(tmux_bin, &session_name);
        }
        return Ok(());
    }
    let since_seconds = since.as_deref().map(parse_log_since_duration).transpose()?;
    output::logs::print_logs_with_archive_mode(
        &record,
        &crate::job::observations::LogPrintOptions {
            service,
            lines,
            follow,
            grep,
            since_seconds,
        },
        archive_root.is_some(),
    )
}

/// Options for `hpc-compose events`.
#[derive(Debug, Clone, Default)]
pub(crate) struct EventsOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) since: Option<u64>,
    pub(crate) service: Option<String>,
    pub(crate) kind: Option<String>,
    pub(crate) attempt: Option<u32>,
    pub(crate) limit: Option<usize>,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) verbose: bool,
}

pub(crate) fn events(context: ResolvedContext, options: EventsOptions) -> Result<()> {
    let EventsOptions {
        job_id,
        archive_root,
        since,
        service,
        kind,
        attempt,
        limit,
        format,
        verbose,
    } = options;
    let (record, boundary) = if let Some(archive_root) = archive_root.as_deref() {
        let canonical = std::fs::canonicalize(archive_root).with_context(|| {
            format!(
                "failed to canonicalize archive root {}",
                archive_root.display()
            )
        })?;
        let record = load_submission_record_from_archive_root(&canonical, job_id.as_deref())?;
        (record, Some(canonical))
    } else {
        let record = resolve_tracked_record(&context, job_id.as_deref())?
            .with_context(|| tracked_job_hint(job_id.as_deref()))?;
        (record, None)
    };
    let query = JobEventsQuery {
        since_seq: since,
        service,
        kind_prefix: kind,
        attempt,
        limit,
    };
    let report = load_job_events_bounded(&record, &query, boundary.as_deref())?;
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            output::print_events_report(&report, verbose)
                .context("failed to write events output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::EventsOutput::new(report))
                    .context("failed to serialize events output")?
            );
        }
    }
    Ok(())
}
