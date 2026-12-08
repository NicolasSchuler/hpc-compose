use std::io;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{CsvOutputFormat, HoldOnExit, OutputFormat, StatsOutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    ArtifactExportOptions, MetricsProbeOptions, SchedulerOptions, StatsOptions,
    build_array_status_snapshot, build_job_diff_report_with_archive_mode,
    build_job_matrix_report_with_archive_mode, build_metrics_probe_report, build_ps_snapshot,
    build_ps_snapshot_from_record, build_spec_diff_report, build_stats_snapshot,
    build_stats_snapshot_from_record, build_status_snapshot_from_record,
    build_status_snapshot_with_array, load_submission_record_from_archive_root,
    load_submission_records_from_archive_root, parse_log_since_duration, print_logs,
    serialize_metrics_probe_report, validate_metrics_probe_options,
};

use super::{resolve_tracked_record, watch_with_fallback};
use crate::commands::load;
use crate::{output, watch_ui};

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
    let mut snapshot = if let Some(archive_root) = archive_root.as_deref() {
        let record =
            load_submission_record_from_archive_root(archive_root, lookup_job_id.as_deref())?;
        build_status_snapshot_from_record(record, &scheduler_options, array, None, true, true)?
    } else {
        let record = match lookup_job_id.as_deref() {
            Some(_) => resolve_tracked_record(&context, lookup_job_id.as_deref())?,
            None => None,
        };
        if lookup_job_id.is_some() && record.is_none() {
            bail!("{}", tracked_job_hint(lookup_job_id.as_deref()));
        }
        let compose_file = record
            .as_ref()
            .map(|record| record.compose_file.as_path())
            .unwrap_or(context.compose_file.value.as_path());
        build_status_snapshot_with_array(
            compose_file,
            lookup_job_id.as_deref(),
            &scheduler_options,
            array,
        )?
    };
    if array && archive_root.is_none() && job_id.as_deref() != lookup_job_id.as_deref() {
        snapshot.array = Some(build_array_status_snapshot(
            &snapshot.record,
            job_id.as_deref(),
            &scheduler_options,
        )?);
    }
    if verify {
        snapshot.verification = Some(hpc_compose::job::build_status_verification_report(
            &snapshot.record,
            &snapshot,
        ));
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

pub(crate) fn stats(
    context: ResolvedContext,
    job_id: Option<String>,
    archive_root: Option<PathBuf>,
    format: Option<StatsOutputFormat>,
    accounting: bool,
    summary: bool,
) -> Result<()> {
    let stats_options = StatsOptions {
        scheduler: SchedulerOptions {
            squeue_bin: context.binaries.squeue.value.clone(),
            sacct_bin: context.binaries.sacct.value.clone(),
        },
        sstat_bin: context.binaries.sstat.value.clone(),
        accounting,
        summary,
    };
    let snapshot = if let Some(archive_root) = archive_root.as_deref() {
        let record = load_submission_record_from_archive_root(archive_root, job_id.as_deref())?;
        build_stats_snapshot_from_record(record, &stats_options, true)?
    } else {
        let record = match job_id.as_deref() {
            Some(_) => resolve_tracked_record(&context, job_id.as_deref())?,
            None => None,
        };
        let compose_file = record
            .as_ref()
            .map(|record| record.compose_file.as_path())
            .unwrap_or(context.compose_file.value.as_path());
        build_stats_snapshot(compose_file, job_id.as_deref(), &stats_options)?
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

pub(crate) fn diff(
    context: ResolvedContext,
    job_id_1: Option<String>,
    job_id_2: Option<String>,
    archive_root: Option<PathBuf>,
    format: Option<OutputFormat>,
) -> Result<()> {
    let (Some(job_id_1), Some(job_id_2)) = (job_id_1, job_id_2) else {
        return Err(crate::exit::UsageError::new(
            "pairwise diff requires two tracked job ids; pass both (e.g. 'hpc-compose diff 12345 12346'), or use --jobs a,b,c for an N-way matrix",
        )
        .into());
    };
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
    let current_yaml =
        crate::job::effective_config_snapshot_yaml(&effective_config, &context.secret_values())?;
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
pub(crate) fn diff_matrix(
    context: ResolvedContext,
    jobs: Vec<String>,
    archive_root: Option<PathBuf>,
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

    let report = build_job_matrix_report_with_archive_mode(&records, &options, archive_mode);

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
    print_logs(
        &record,
        &hpc_compose::job::LogPrintOptions {
            service,
            lines,
            follow,
            grep,
            since_seconds,
        },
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
    let snapshot = if let Some(archive_root) = archive_root.as_deref() {
        let record = load_submission_record_from_archive_root(archive_root, job_id.as_deref())?;
        build_ps_snapshot_from_record(record, &scheduler_options, true)?
    } else {
        let record = match job_id.as_deref() {
            Some(_) => resolve_tracked_record(&context, job_id.as_deref())?,
            None => None,
        };
        if job_id.is_some() && record.is_none() {
            bail!("{}", tracked_job_hint(job_id.as_deref()));
        }
        let compose_file = record
            .as_ref()
            .map(|record| record.compose_file.as_path())
            .unwrap_or(context.compose_file.value.as_path());
        build_ps_snapshot(compose_file, job_id.as_deref(), &scheduler_options)?
    };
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

pub(crate) fn watch(
    context: ResolvedContext,
    job_id: Option<String>,
    service: Option<String>,
    lines: usize,
    watch_mode: WatchMode,
    hold_on_exit: HoldOnExit,
) -> Result<()> {
    let record = resolve_tracked_record(&context, job_id.as_deref())?
        .with_context(|| tracked_job_hint(job_id.as_deref()))?;
    let watch_prefs = watch_ui::WatchPrefs::from_context(&context);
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

pub(crate) fn tracked_job_hint(job_id: Option<&str>) -> String {
    match job_id {
        Some(job_id) => format!(
            "tracked job '{job_id}' was not found from this repository; run `hpc-compose jobs list` to inspect known tracked jobs"
        ),
        None => "no tracked job was found for the active compose file; run `hpc-compose jobs list` to inspect known tracked jobs".to_string(),
    }
}
