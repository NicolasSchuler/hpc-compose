//! Resource utilization statistics and metrics probe orchestration (`stats`).

use std::io;
use std::path::PathBuf;

use crate::cli::{OutputFormat, StatsOutputFormat};
use crate::context::ResolvedContext;
use crate::job::{
    measurements::{
        MetricsProbeOptions, StatsOptions, build_metrics_probe_report,
        build_stats_snapshot_from_record, build_untracked_stats_snapshot,
        serialize_metrics_probe_report, validate_metrics_probe_options,
    },
    observations::SchedulerOptions,
    repository::load_submission_record_from_archive_root,
};
use anyhow::{Context, Result, bail};

#[cfg(test)]
use super::common::tracked_job_hint;
use super::common::{observation_record, open_html_in_browser, private_open_html_path};
use crate::output;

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

/// Options controlling offline artifact rendering and browser launch for `stats`.
#[derive(Debug, Clone, Default)]
pub(crate) struct StatsRenderOptions {
    pub(crate) html_out: Option<PathBuf>,
    pub(crate) svg_out: Option<PathBuf>,
    pub(crate) open: bool,
    pub(crate) receipt: bool,
    pub(crate) receipt_svg_out: Option<PathBuf>,
    /// Layout, backdrop and opt-in carbon intensity of `--receipt` / `--receipt-svg`.
    pub(crate) receipt_options: crate::report::ReceiptOptions,
    pub(crate) badge_out: Option<PathBuf>,
    pub(crate) include_annotations: bool,
    pub(crate) offline: bool,
    /// `-v`: see [`output::StatsTextContext::details`].
    pub(crate) details: bool,
}

impl StatsRenderOptions {
    fn wants_artifacts(&self) -> bool {
        self.html_out.is_some()
            || self.svg_out.is_some()
            || self.open
            || self.receipt
            || self.receipt_svg_out.is_some()
            || self.badge_out.is_some()
    }
}

fn validate_co2_intensity(co2: Option<f64>) -> Result<Option<f64>> {
    if let Some(value) = co2
        && (!value.is_finite() || value < 0.0)
    {
        return Err(crate::exit::UsageError::new(format!(
            "invalid --co2-g-per-kwh '{value}'; expected a non-negative finite number"
        ))
        .into());
    }
    Ok(co2)
}

/// Options for `hpc-compose stats`.
#[derive(Debug, Default)]
pub(crate) struct StatsCommandOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) format: Option<StatsOutputFormat>,
    pub(crate) accounting: bool,
    pub(crate) summary: bool,
    pub(crate) by_phase: bool,
    pub(crate) window: Option<String>,
    pub(crate) render: StatsRenderOptions,
}

pub(crate) fn stats(context: ResolvedContext, options: StatsCommandOptions) -> Result<()> {
    let StatsCommandOptions {
        job_id,
        archive_root,
        format,
        accounting,
        summary,
        by_phase,
        window,
        render,
    } = options;
    let resolved_format = output::resolve_stats_output_format(format);
    let wants_markdown_receipt = resolved_format == StatsOutputFormat::Markdown;
    if wants_markdown_receipt
        && (render.html_out.is_some()
            || render.svg_out.is_some()
            || render.open
            || render.receipt_svg_out.is_some()
            || render.badge_out.is_some())
    {
        return Err(crate::exit::UsageError::new(
            "stats --format markdown prints a Markdown run receipt to stdout and cannot be combined with --html, --svg, --open, --receipt-svg, or --badge",
        )
        .into());
    }
    let receipt_options = crate::report::ReceiptOptions {
        co2_g_per_kwh: validate_co2_intensity(render.receipt_options.co2_g_per_kwh)?,
        ..render.receipt_options
    };
    let parsed_window = window.as_deref().map(parse_stats_window).transpose()?;
    let record = if let Some(root) = archive_root.as_deref() {
        Some(load_submission_record_from_archive_root(
            root,
            job_id.as_deref(),
        )?)
    } else {
        observation_record(&context, job_id.as_deref())?
    };
    // Report/receipt/badge rendering reads local evidence from the selected
    // record. It does not consume a live stats snapshot or require a scheduler.
    if render.wants_artifacts() || wants_markdown_receipt {
        let rec = record.as_ref().with_context(|| {
            format!(
                "job {} has no tracked submission record for offline report/receipt/badge export",
                job_id.as_deref().unwrap_or_default()
            )
        })?;
        let effective_html_out = match (render.html_out.as_ref(), render.open) {
            (Some(path), _) => Some(path.clone()),
            (None, true) => Some(private_open_html_path("stats", &rec.job_id)?),
            (None, false) => None,
        };
        let known_secrets = super::secrets::collect_publish_secrets(
            Some(&context),
            std::slice::from_ref(rec),
            archive_root.is_some(),
        );
        let quoted_job_id = crate::shell_quote::quote_if_needed_for_display(&rec.job_id);
        let cli_base = format!("hpc-compose stats --job-id {quoted_job_id} --summary --by-phase");
        let receipt_stdout = if wants_markdown_receipt {
            Some(crate::report::ReceiptStdoutFormat::Markdown)
        } else if render.receipt {
            Some(crate::report::ReceiptStdoutFormat::Text(
                super::run_receipt::charset_for_stdout(),
            ))
        } else {
            None
        };
        let receipt_text = crate::report::write_single_run_artifacts(
            rec,
            archive_root.as_deref(),
            known_secrets,
            render.include_annotations,
            parsed_window,
            crate::report::SingleRunArtifactOutputs {
                html: effective_html_out.as_deref(),
                svg: render.svg_out.as_deref(),
                badge: render.badge_out.as_deref(),
                receipt_svg: render.receipt_svg_out.as_deref(),
                receipt_stdout,
                receipt: receipt_options,
                command: &cli_base,
            },
        )?;
        if let Some(text) = receipt_text {
            print!("{text}");
        }
        if let Some(path) = effective_html_out.as_deref() {
            if render.html_out.is_some() {
                println!("Wrote offline HTML report to {}", path.display());
            }
            if render.open {
                open_html_in_browser(path)?;
                println!("Opened offline HTML report: {}", path.display());
            }
        }
        if let Some(path) = render.svg_out.as_deref() {
            println!("Wrote deterministic SVG figure to {}", path.display());
        }
        if let Some(path) = render.receipt_svg_out.as_deref() {
            println!("Wrote thermal-printer SVG receipt to {}", path.display());
        }
        if let Some(path) = render.badge_out.as_deref() {
            println!("Wrote offline SVG summary badge to {}", path.display());
        }
        return Ok(());
    }
    let default_no_flags = !summary && !by_phase && !accounting && parsed_window.is_none();
    let offline_mode = archive_root.is_some() || render.offline;
    let local_state_terminal = record.as_ref().is_some_and(|rec| {
        crate::job::observations::load_runtime_state_bounded(rec, archive_root.as_deref())
            .is_some_and(|state| crate::job::observations::runtime_state_is_terminal(&state))
    });
    let auto_promote_summary =
        default_no_flags && resolved_format != StatsOutputFormat::Csv && local_state_terminal;
    let mut stats_options = StatsOptions {
        scheduler: SchedulerOptions {
            squeue_bin: context.binaries.squeue.value.clone(),
            sacct_bin: context.binaries.sacct.value.clone(),
        },
        sstat_bin: context.binaries.sstat.value.clone(),
        accounting,
        summary: summary || parsed_window.is_some() || auto_promote_summary,
        by_phase,
        window: parsed_window,
    };
    let record_for_insight = record.clone();
    let mut snapshot = match record {
        Some(record) => {
            let mut snap = build_stats_snapshot_from_record(
                record.clone(),
                &stats_options,
                archive_root.is_some(),
            )?;
            // If the live scheduler revealed a terminal job (even when
            // `state.json` was absent or stale), promote default `stats` to the
            // run summary so post-run 0% snapshots do not dominate the output.
            if default_no_flags
                && resolved_format != StatsOutputFormat::Csv
                && snap.scheduler.terminal
                && snap.summary.is_none()
            {
                stats_options.summary = true;
                let promoted = build_stats_snapshot_from_record(
                    record,
                    &stats_options,
                    archive_root.is_some(),
                )?;
                if promoted.summary.is_some() {
                    snap = promoted;
                }
            }
            snap
        }
        None => build_untracked_stats_snapshot(
            &context.compose_file.value,
            job_id.as_deref().context("missing scheduler job id")?,
            &stats_options,
        )?,
    };
    if accounting && offline_mode && snapshot.accounting.is_none() {
        snapshot
            .notes
            .push("accounting needs sacct (not available offline)".to_string());
    }
    match resolved_format {
        StatsOutputFormat::Text => {
            let authoritative_wall_seconds = snapshot.summary.as_ref().and_then(|s| s.wall_seconds);
            let loaded_insight = record_for_insight
                .as_ref()
                .filter(|_| snapshot.summary.is_some())
                .and_then(|rec| {
                    crate::insight::run_telemetry::load_run_telemetry_in_window(
                        rec,
                        archive_root.as_deref(),
                        parsed_window,
                    )
                    .ok()
                });
            let sampling_adequacy = loaded_insight.as_ref().map(|loaded| {
                loaded.sampling_adequacy_with_wall_seconds(authoritative_wall_seconds)
            });
            let cpu_only_job = loaded_insight
                .as_ref()
                .map(|loaded| loaded.cpu_only_job)
                .unwrap_or_else(|| {
                    record_for_insight.as_ref().is_some_and(|rec| {
                        crate::insight::run_telemetry::is_cpu_only_job(
                            rec,
                            snapshot.host_facts.as_ref(),
                            &[],
                        ) && snapshot
                            .sampler
                            .as_ref()
                            .and_then(|s| s.gpu.as_ref())
                            .is_none()
                    })
                });
            let text_ctx = output::StatsTextContext {
                cpu_breakdown: loaded_insight.as_ref().map(|l| &l.cpu_breakdown),
                sampling_adequacy: sampling_adequacy.as_ref(),
                cpu_only_job,
                windowed: parsed_window.is_some(),
                window: parsed_window,
                archive_boundary: archive_root.as_deref(),
                details: render.details,
            };
            output::print_stats_snapshot_with_context(&snapshot, &text_ctx)
                .context("failed to write stats output")?;
        }
        StatsOutputFormat::Json => {
            let authoritative_wall_seconds = snapshot.summary.as_ref().and_then(|s| s.wall_seconds);
            let sampling_adequacy = record_for_insight
                .as_ref()
                .filter(|_| snapshot.summary.is_some())
                .and_then(|rec| {
                    crate::insight::run_telemetry::load_run_telemetry_in_window(
                        rec,
                        archive_root.as_deref(),
                        parsed_window,
                    )
                    .ok()
                })
                .map(|loaded| {
                    let adequacy =
                        loaded.sampling_adequacy_with_wall_seconds(authoritative_wall_seconds);
                    output::contract::SamplingAdequacyOutput::from(&adequacy)
                });
            println!(
                "{}",
                crate::output::to_pretty_json(
                    &output::contract::StatsOutput::new(snapshot)
                        .with_sampling_adequacy(sampling_adequacy)
                )
                .context("failed to serialize stats output")?
            );
        }
        StatsOutputFormat::Csv => output::write_stats_snapshot_csv_with_window(
            &mut io::stdout(),
            &snapshot,
            parsed_window.is_some(),
        )
        .context("failed to write csv stats output")?,
        StatsOutputFormat::Jsonl => {
            output::write_stats_snapshot_jsonl(&mut io::stdout(), &snapshot)
                .context("failed to write jsonl stats output")?;
        }
        StatsOutputFormat::Markdown => {
            unreachable!("markdown stats format returns via the receipt rendering path above");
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_stats_window_and_helper_validators_cover_all_error_branches() {
        assert_eq!(parse_stats_window("100..200").unwrap(), (100, 200));
        for (raw, expected) in [
            ("100", "expected '<start_unix>..<end_unix>'"),
            ("abc..200", "invalid --window start"),
            ("100..xyz", "invalid --window end"),
            ("200..200", "must be greater than start"),
            ("300..100", "must be greater than start"),
        ] {
            let err = parse_stats_window(raw).expect_err(raw);
            assert_eq!(crate::exit::exit_code_for(&err), 2);
            assert!(err.to_string().contains(expected), "{raw}: {err}");
        }

        assert_eq!(validate_co2_intensity(Some(12.5)).unwrap(), Some(12.5));
        assert!(validate_co2_intensity(Some(-1.0)).is_err());
        assert!(validate_co2_intensity(Some(f64::NAN)).is_err());

        let mp_err = metrics_probe(1, OutputFormat::Text, false).expect_err("text metrics-probe");
        assert!(mp_err.to_string().contains("--format json"));

        assert!(tracked_job_hint(None).contains("no tracked job for this compose file"));
        assert!(tracked_job_hint(Some("42")).contains("no tracked job '42'"));
    }
}
