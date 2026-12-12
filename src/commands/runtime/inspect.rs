use std::io;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{CsvOutputFormat, HoldOnExit, OutputFormat, StatsOutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    archives::ArtifactExportOptions,
    diagnosis::{
        build_job_diff_report_with_archive_mode, build_job_matrix_report_with_options,
        build_spec_diff_report, build_status_snapshot_with_verification,
    },
    measurements::{
        MetricsProbeOptions, StatsOptions, build_metrics_probe_report,
        build_stats_snapshot_from_record, build_stats_snapshot_from_record_bounded,
        build_untracked_stats_snapshot, serialize_metrics_probe_report,
        validate_metrics_probe_options,
    },
    observations::{
        JobEventsQuery, SchedulerOptions, build_array_status_snapshot,
        build_ps_snapshot_from_record, load_job_events_bounded, parse_log_since_duration,
        print_logs_with_archive_mode,
    },
    repository::{
        SubmissionRecord, load_submission_record, load_submission_record_from_archive_root,
        load_submission_records_from_archive_root,
    },
};

use super::{resolve_tracked_record, watch_with_fallback};
use crate::commands::load;
use crate::{output, watch_ui};

/// Live status, ps and stats default to the primary file's latest main
/// submission. An explicit ID may select a one-off run or notebook too.
fn observation_record(
    context: &ResolvedContext,
    job_id: Option<&str>,
) -> Result<Option<SubmissionRecord>> {
    match job_id {
        Some(_) => resolve_tracked_record(context, job_id),
        None => load_submission_record(&context.compose_file.value, None).map(Some),
    }
}

pub(crate) fn status(
    context: ResolvedContext,
    job_id: Option<String>,
    archive_root: Option<PathBuf>,
    format: Option<OutputFormat>,
    array: bool,
    verify: bool,
    quiet: bool,
) -> Result<()> {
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
    let task_requested = array && job_id != lookup_job_id;
    let mut snapshot = build_status_snapshot_with_verification(
        record,
        &scheduler_options,
        array && !task_requested,
        archive_root.is_some(),
        verify,
    )?;
    if task_requested && archive_root.is_none() {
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
            output::print_status_snapshot(&snapshot, Some(diagnosis_context))
                .context("failed to write status output")?;
            if quiet {
                return Ok(());
            }
            let job_id = snapshot.record.job_id.as_str();
            let job_id_opt = (!job_id.is_empty()).then_some(job_id);
            if let Some(archive_root) = archive_root.as_deref() {
                output::print_next_steps(&output::archive_inspect_next_commands(
                    job_id_opt,
                    archive_root,
                ));
            } else {
                let export_dir_configured = snapshot
                    .record
                    .artifact_export_dir
                    .as_deref()
                    .is_some_and(|export_dir| !export_dir.trim().is_empty());
                output::print_next_steps(&output::inspect_next_commands(
                    job_id_opt,
                    export_dir_configured,
                    live_command_context.as_deref().unwrap_or(""),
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

fn parse_stats_window(raw: &str) -> Result<(u64, u64)> {
    let Some((left, right)) = raw.split_once("..") else {
        return Err(crate::exit::UsageError::new(format!(
            "invalid --window '{raw}'; expected '<start_unix>..<end_unix>'"
        ))
        .into());
    };
    let start: u64 = left.trim().parse().map_err(|_| {
        crate::exit::UsageError::new(format!(
            "invalid --window start '{left}'; expected Unix timestamp in seconds"
        ))
    })?;
    let end: u64 = right.trim().parse().map_err(|_| {
        crate::exit::UsageError::new(format!(
            "invalid --window end '{right}'; expected Unix timestamp in seconds"
        ))
    })?;
    if end <= start {
        return Err(crate::exit::UsageError::new(format!(
            "invalid --window '{raw}'; end timestamp ({end}) must be greater than start ({start})"
        ))
        .into());
    }
    Ok((start, end))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn stats(
    context: ResolvedContext,
    job_id: Option<String>,
    archive_root: Option<PathBuf>,
    format: Option<StatsOutputFormat>,
    accounting: bool,
    summary: bool,
    by_phase: bool,
    window: Option<String>,
    html_out: Option<PathBuf>,
    svg_out: Option<PathBuf>,
    include_annotations: bool,
) -> Result<()> {
    let parsed_window = window.as_deref().map(parse_stats_window).transpose()?;
    let record = if let Some(root) = archive_root.as_deref() {
        Some(load_submission_record_from_archive_root(
            root,
            job_id.as_deref(),
        )?)
    } else {
        observation_record(&context, job_id.as_deref())?
    };
    // Report rendering reads local evidence from the selected record. It does
    // not consume a live stats snapshot or require a reachable scheduler.
    if html_out.is_some() || svg_out.is_some() {
        let rec = record.as_ref().with_context(|| {
            format!(
                "job {} has no tracked submission record for offline HTML/SVG export",
                job_id.as_deref().unwrap_or_default()
            )
        })?;
        let known_secrets = super::lifecycle::collect_publish_secrets(
            Some(&context),
            std::slice::from_ref(rec),
            archive_root.is_some(),
        );
        let quoted_job_id = crate::shell_quote::quote_if_needed_for_display(&rec.job_id);
        let cli_base = format!("hpc-compose stats --job-id {quoted_job_id} --summary --by-phase");
        crate::report::write_single_run(
            rec,
            archive_root.as_deref(),
            known_secrets,
            include_annotations,
            parsed_window,
            crate::report::ReportOutputs {
                html: html_out.as_deref(),
                svg: svg_out.as_deref(),
                command: &cli_base,
            },
        )?;
        if let Some(path) = html_out.as_deref() {
            println!("Wrote offline HTML report to {}", path.display());
        }
        if let Some(path) = svg_out.as_deref() {
            println!("Wrote deterministic SVG figure to {}", path.display());
        }
        return Ok(());
    }
    let stats_options = StatsOptions {
        scheduler: SchedulerOptions {
            squeue_bin: context.binaries.squeue.value.clone(),
            sacct_bin: context.binaries.sacct.value.clone(),
        },
        sstat_bin: context.binaries.sstat.value.clone(),
        accounting,
        summary: summary || parsed_window.is_some(),
        by_phase,
        window: parsed_window,
    };
    let snapshot = match record {
        Some(record) => {
            build_stats_snapshot_from_record(record, &stats_options, archive_root.is_some())?
        }
        None => build_untracked_stats_snapshot(
            &context.compose_file.value,
            job_id.as_deref().context("missing scheduler job id")?,
            &stats_options,
        )?,
    };
    match output::resolve_stats_output_format(format) {
        StatsOutputFormat::Text => {
            output::print_stats_snapshot(&snapshot).context("failed to write stats output")?;
        }
        StatsOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::StatsOutput::new(snapshot))
                    .context("failed to serialize stats output")?
            );
        }
        StatsOutputFormat::Csv => output::write_stats_snapshot_csv(&mut io::stdout(), &snapshot)
            .context("failed to write csv stats output")?,
        StatsOutputFormat::Jsonl => {
            output::write_stats_snapshot_jsonl(&mut io::stdout(), &snapshot)
                .context("failed to write jsonl stats output")?;
        }
    }
    Ok(())
}

pub(crate) fn metrics_probe(
    duration_seconds: u64,
    format: OutputFormat,
    compare_nvidia_smi: bool,
) -> Result<()> {
    if format != OutputFormat::Json {
        bail!("metrics-probe currently supports only --format json");
    }
    let options = MetricsProbeOptions {
        duration_seconds,
        compare_nvidia_smi,
    };
    validate_metrics_probe_options(options)?;
    let report = build_metrics_probe_report(options)?;
    println!("{}", serialize_metrics_probe_report(&report)?);
    Ok(())
}

pub(crate) fn artifacts(
    context: ResolvedContext,
    job_id: Option<String>,
    format: Option<OutputFormat>,
    bundles: Vec<String>,
    tarball: bool,
    quiet: bool,
) -> Result<()> {
    let output_format = output::resolve_output_format(format);
    let report = super::export_artifacts_with_progress(
        !quiet && output_format == OutputFormat::Text,
        &context.compose_file.value,
        job_id.as_deref(),
        &ArtifactExportOptions {
            selected_bundles: bundles,
            tarball,
        },
    )?;
    match output_format {
        OutputFormat::Text => {
            output::print_artifact_export_report(&report)
                .context("failed to write artifacts output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::ArtifactsOutput::new(report))
                    .context("failed to serialize artifacts output")?
            );
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn diff(
    context: ResolvedContext,
    job_id_1: Option<String>,
    job_id_2: Option<String>,
    archive_root: Option<PathBuf>,
    factor: Option<String>,
    html_out: Option<PathBuf>,
    svg_out: Option<PathBuf>,
    format: Option<OutputFormat>,
) -> Result<()> {
    let (Some(job_id_1), Some(job_id_2)) = (job_id_1, job_id_2) else {
        return Err(crate::exit::UsageError::new(
            "pairwise diff requires two tracked job ids; pass both (e.g. 'hpc-compose diff 12345 12346'), or use --jobs a,b,c for an N-way matrix",
        )
        .into());
    };
    if html_out.is_some() || svg_out.is_some() {
        return diff_matrix(
            context,
            vec![job_id_1, job_id_2],
            archive_root,
            true,
            factor,
            html_out,
            svg_out,
            None,
        );
    }
    let archive_mode = archive_root.is_some();
    let (left, right) = if let Some(archive_root) = archive_root.as_deref() {
        (
            load_submission_record_from_archive_root(archive_root, Some(&job_id_1))?,
            load_submission_record_from_archive_root(archive_root, Some(&job_id_2))?,
        )
    } else {
        (
            resolve_tracked_record(&context, Some(&job_id_1))?
                .with_context(|| format!("tracked job '{job_id_1}' was not found"))?,
            resolve_tracked_record(&context, Some(&job_id_2))?
                .with_context(|| format!("tracked job '{job_id_2}' was not found"))?,
        )
    };
    let report = build_job_diff_report_with_archive_mode(
        &left,
        &right,
        &SchedulerOptions {
            squeue_bin: context.binaries.squeue.value,
            sacct_bin: context.binaries.sacct.value,
        },
        archive_mode,
    );
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            output::print_job_diff_report(&report).context("failed to write diff output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::DiffOutput::new(report))
                    .context("failed to serialize diff output")?
            );
        }
    }
    Ok(())
}

/// Compares the current compose file's effective config against the config
/// snapshot recorded on a tracked run (`diff --against-spec`): a pre-submit
/// "what changed since job X" check.
///
/// The current side is recomputed through the same pipeline that minted the
/// snapshot (interpolation, resource profiles, cache default, secret
/// redaction), so both sides are effective configs — an env-var change shows up
/// even when the file is untouched, and a changed secret is invisible because
/// both sides read `<redacted>`.
pub(crate) fn diff_against_spec(
    context: ResolvedContext,
    job_id: Option<String>,
    archive_root: Option<PathBuf>,
    fail_on_change: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let record = if let Some(archive_root) = archive_root.as_deref() {
        load_submission_record_from_archive_root(archive_root, job_id.as_deref())?
    } else {
        resolve_tracked_record(&context, job_id.as_deref())?
            .with_context(|| tracked_job_hint(job_id.as_deref()))?
    };
    let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref() else {
        bail!(
            "tracked job {} has no config snapshot to compare against; `run`-style submissions and records written before config snapshots existed do not carry one",
            record.job_id
        );
    };
    let effective_config = load::load_effective_config(load::LoadRequest::from_context(&context))?;
    let current_yaml = crate::job::repository::effective_config_snapshot_yaml(
        &effective_config,
        &crate::redaction::diagnostic_secret_values(&context),
    )?;
    let mut report = build_spec_diff_report(
        &record.job_id,
        record.submitted_at,
        &context.compose_file.value,
        snapshot_yaml,
        &current_yaml,
    )?;
    if record.compose_file != context.compose_file.value {
        report.notes.push(format!(
            "job {} was submitted from a different compose file: {}",
            record.job_id,
            record.compose_file.display()
        ));
    }
    let changed = report.has_changes();
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            output::print_spec_diff_report(&report).context("failed to write diff output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::DiffSpecOutput::new(report))
                    .context("failed to serialize diff output")?
            );
        }
    }
    if fail_on_change && changed {
        bail!(
            "config changed since job {}; review the diff above before resubmitting",
            record.job_id
        );
    }
    Ok(())
}

/// Builds an N-way comparison matrix over an explicit list of tracked job ids
/// (`--jobs`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn diff_matrix(
    context: ResolvedContext,
    jobs: Vec<String>,
    archive_root: Option<PathBuf>,
    by_phase: bool,
    factor: Option<String>,
    html_out: Option<PathBuf>,
    svg_out: Option<PathBuf>,
    format: Option<CsvOutputFormat>,
) -> Result<()> {
    let options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    let archive_mode = archive_root.is_some();
    let records = if let Some(archive_root) = archive_root.as_deref() {
        load_submission_records_from_archive_root(archive_root, &jobs)?
    } else {
        let mut records = Vec::new();
        for job_id in &jobs {
            let record = resolve_tracked_record(&context, Some(job_id))?
                .with_context(|| format!("tracked job '{job_id}' was not found"))?;
            records.push(record);
        }
        records
    };
    if records.len() < 2 {
        bail!(
            "an N-way diff needs at least two resolvable runs; found {}",
            records.len()
        );
    }
    if html_out.is_some() || svg_out.is_some() {
        let known_secrets = super::lifecycle::collect_publish_secrets(
            Some(&context),
            &records,
            archive_root.is_some(),
        );
        let joined_jobs = jobs.join(",");
        let cli_base = format!(
            "hpc-compose diff --jobs {} --by-phase",
            quote_job_list_for_display(&joined_jobs)
        );
        crate::report::write_comparison(
            &records,
            archive_root.as_deref(),
            known_secrets,
            factor.as_deref(),
            crate::report::ReportOutputs {
                html: html_out.as_deref(),
                svg: svg_out.as_deref(),
                command: &cli_base,
            },
        )?;
        if let Some(path) = html_out.as_deref() {
            println!("Wrote offline comparison HTML report to {}", path.display());
        }
        if let Some(path) = svg_out.as_deref() {
            println!(
                "Wrote deterministic comparison SVG figure to {}",
                path.display()
            );
        }
        return Ok(());
    }

    let report = build_job_matrix_report_with_options(&records, &options, archive_mode, by_phase);

    match output::resolve_diff_matrix_format(format) {
        CsvOutputFormat::Text => {
            output::print_job_matrix_report(&report).context("failed to write diff matrix")?;
        }
        CsvOutputFormat::Csv => println!("{}", output::job_matrix_csv(&report)),
        CsvOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::DiffMatrixOutput::new(report))
                    .context("failed to serialize diff matrix")?
            );
        }
    }
    Ok(())
}

pub(crate) struct LogsTmuxOptions {
    pub(crate) session: Option<String>,
    pub(crate) no_attach: bool,
    pub(crate) tmux_bin: Option<String>,
    pub(crate) quiet: bool,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn logs(
    context: ResolvedContext,
    job_id: Option<String>,
    archive_root: Option<PathBuf>,
    service: Option<String>,
    follow: bool,
    lines: usize,
    grep: Option<String>,
    since: Option<String>,
    tmux: Option<LogsTmuxOptions>,
) -> Result<()> {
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
    print_logs_with_archive_mode(
        &record,
        &hpc_compose::job::observations::LogPrintOptions {
            service,
            lines,
            follow,
            grep,
            since_seconds,
        },
        archive_root.is_some(),
    )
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
    pub(crate) glyphs: hpc_compose::cli::WatchGlyphMode,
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
    watch_prefs.glyphs = options.glyphs;
    watch_prefs.hint_remote = options.hint_remote;
    watch_prefs.hint_files = options.hint_files;
    watch_prefs.hint_profile = options.hint_profile;
    watch_prefs.archive_root = options.archive_root.clone();

    if let Some(archive_root) = options.archive_root.as_deref() {
        let canonical = std::fs::canonicalize(archive_root).with_context(|| {
            format!(
                "failed to canonicalize archive root {}",
                archive_root.display()
            )
        })?;
        let scheduler_options = SchedulerOptions::default();
        let record = load_submission_record_from_archive_root(&canonical, job_id.as_deref())?;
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
    output::finish_watch(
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
        &output::command_context_args(&context, &record.compose_file),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn events(
    context: ResolvedContext,
    job_id: Option<String>,
    archive_root: Option<PathBuf>,
    since: Option<u64>,
    service: Option<String>,
    kind: Option<String>,
    attempt: Option<u32>,
    limit: Option<usize>,
    format: Option<OutputFormat>,
) -> Result<()> {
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
            output::print_events_report(&report).context("failed to write events output")?;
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

pub(super) fn quote_job_list_for_display(joined: &str) -> String {
    if !joined.is_empty()
        && joined
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '/' | '.' | '_' | '-' | ':' | ','))
    {
        joined.to_string()
    } else {
        crate::shell_quote::quote_if_needed_for_display(joined)
    }
}

pub(crate) fn tracked_job_hint(job_id: Option<&str>) -> String {
    match job_id {
        Some(job_id) => format!(
            "tracked job '{job_id}' was not found from this repository; run `hpc-compose jobs list` to inspect known tracked jobs"
        ),
        None => "no tracked job was found for the active compose file; run `hpc-compose jobs list` to inspect known tracked jobs".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    use hpc_compose::context::{ResolveRequest, resolve};
    use hpc_compose::job::repository::{
        SubmissionRecordBuildOptions, build_submission_record_with_options,
        effective_config_snapshot_yaml, write_submission_record,
    };

    #[test]
    fn diff_against_spec_redacts_name_matched_env_secrets_consistently_with_snapshot() {
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("inspect-spec-diff-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmpdir.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                concat!(
                    "name: spec-diff-redact\n",
                    "x-slurm:\n",
                    "  cache_dir: {}\n",
                    "services:\n",
                    "  app:\n",
                    "    image: alpine:3.20\n",
                    "    command: [echo, ok]\n",
                    "    environment:\n",
                    "      BENIGN_NOTE: \"${{API_TOKEN}}\"\n",
                ),
                root.join("cache").display()
            ),
        )
        .expect("compose");
        fs::write(
            root.join(".env"),
            "API_TOKEN=super-secret-token-value-1234\n",
        )
        .expect("dotenv");

        let context = resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: Some(compose.clone()),
            binary_overrides: Default::default(),
            huggingface_cli_bin: None,
        })
        .expect("resolve");
        assert!(
            context.secret_values().is_empty(),
            "dotenv variable is not declared via secrets:"
        );
        let diagnostic_secrets = crate::redaction::diagnostic_secret_values(&context);
        assert!(diagnostic_secrets.contains("super-secret-token-value-1234"));

        let loaded =
            load::load_submission_inputs(load::LoadRequest::from_context(&context)).expect("load");
        let snapshot_yaml =
            effective_config_snapshot_yaml(&loaded.effective_config, &diagnostic_secrets)
                .expect("snapshot");
        assert!(
            !snapshot_yaml.contains("super-secret-token-value-1234"),
            "snapshot must redact name-matched env secret: {snapshot_yaml}"
        );
        let record = build_submission_record_with_options(
            &compose,
            root,
            &root.join("hpc-compose.sbatch"),
            &loaded.runtime_plan,
            "9001",
            &SubmissionRecordBuildOptions {
                config_snapshot_yaml: Some(snapshot_yaml),
                ..SubmissionRecordBuildOptions::default()
            },
        )
        .expect("record");
        write_submission_record(&record).expect("write record");

        // With `fail_on_change = true`, `diff_against_spec` must redact the
        // current effective config with `diagnostic_secret_values` so both sides
        // agree on `<redacted>` and report no spurious diff (and never leak the secret).
        diff_against_spec(
            context,
            Some("9001".to_string()),
            None,
            true,
            Some(OutputFormat::Json),
        )
        .expect("diff_against_spec should see no change after diagnostic secret redaction");
    }
}
