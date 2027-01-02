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
    },
    repository::{
        SubmissionRecord, load_submission_record, load_submission_record_from_archive_root,
        load_submission_records_from_archive_root,
    },
};

use super::common::{
    DiffOutputFormat, export_artifacts_with_progress, resolve_tracked_record, tracked_job_hint,
    watch_with_fallback,
};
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

/// Environment override for launching an offline HTML report in tests or custom
/// environments (`stats --open`, `diff --open`).
const BROWSER_BIN_ENV: &str = "HPC_COMPOSE_BROWSER_BIN";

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

fn private_open_html_path(kind: &str, tag: &str) -> Result<PathBuf> {
    // Unique owner-only (0o700 on Unix) directory avoids multi-user collisions
    // and pre-created symlink attacks in shared `/tmp`.
    let dir = crate::secure_io::create_private_temp_dir("hpc-compose-open-")
        .context("failed to create private browser preview directory")?;
    let safe_tag: String = tag
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                ch
            } else {
                '-'
            }
        })
        .take(48)
        .collect();
    let pid = std::process::id();
    let ts = crate::time_util::unix_timestamp_millis();
    Ok(dir.join(format!("hpc-compose-{kind}-{safe_tag}-{pid}-{ts}.html")))
}

fn open_html_in_browser(path: &std::path::Path) -> Result<()> {
    // Resolve to an absolute path so filenames starting with `-` can never be
    // parsed as options by `open`, `xdg-open`, or `HPC_COMPOSE_BROWSER_BIN`.
    let abs_path = hpc_compose::path_util::absolute_path_cwd(path)?;
    if let Some(bin) = std::env::var_os(BROWSER_BIN_ENV).filter(|v| !v.is_empty()) {
        let status = std::process::Command::new(&bin)
            .arg(&abs_path)
            .status()
            .with_context(|| {
                format!(
                    "failed to launch {BROWSER_BIN_ENV} ({}) for {}",
                    std::path::Path::new(&bin).display(),
                    abs_path.display()
                )
            })?;
        if !status.success() {
            bail!(
                "{BROWSER_BIN_ENV} exited with status {status} while opening {}",
                abs_path.display()
            );
        }
        return Ok(());
    }
    #[cfg(target_os = "macos")]
    let mut cmd = {
        let mut c = std::process::Command::new("open");
        c.arg(&abs_path);
        c
    };
    #[cfg(target_os = "windows")]
    let mut cmd = {
        let mut c = std::process::Command::new("rundll32");
        c.arg("url.dll,FileProtocolHandler").arg(&abs_path);
        c
    };
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    let mut cmd = {
        let mut c = std::process::Command::new("xdg-open");
        c.arg(&abs_path);
        c
    };
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .with_context(|| {
            format!(
                "failed to open {} in the default browser (open the file directly or set {BROWSER_BIN_ENV})",
                abs_path.display()
            )
        })?;
    Ok(())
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
        hpc_compose::job::observations::load_runtime_state_bounded(rec, archive_root.as_deref())
            .is_some_and(|state| hpc_compose::job::observations::runtime_state_is_terminal(&state))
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
            // ANA-09: if the live scheduler revealed a terminal job (even when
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

/// Options for `hpc-compose artifacts`.
#[derive(Debug, Clone, Default)]
pub(crate) struct ArtifactsOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) bundles: Vec<String>,
    pub(crate) tarball: bool,
    pub(crate) sign: bool,
    pub(crate) sign_key: Option<PathBuf>,
    pub(crate) quiet: bool,
}

pub(crate) fn artifacts(context: ResolvedContext, options: ArtifactsOptions) -> Result<()> {
    let ArtifactsOptions {
        job_id,
        format,
        bundles,
        tarball,
        sign,
        sign_key,
        quiet,
    } = options;
    let output_format = output::resolve_output_format(format);
    let mut report = match export_artifacts_with_progress(
        !quiet && output_format == OutputFormat::Text,
        &context.compose_file.value,
        job_id.as_deref(),
        &ArtifactExportOptions {
            selected_bundles: bundles,
            tarball,
        },
    ) {
        Ok(report) => report,
        Err(err) => {
            // Running `artifacts` inside an unpacked exported archive directory
            // hits portable relative runtime roots or a mismatched metadata
            // root; surface a clear archive-specific explanation instead of a
            // low-level path-safety error.
            let is_location_mismatch = err.chain().any(|cause| {
                cause
                    .downcast_ref::<hpc_compose::job::repository::SubmissionRecordLocationError>()
                    .is_some()
            });
            let looks_like_archive = context.cwd.join("manifest.json").is_file()
                || context.cwd.join("SHA256SUMS").is_file()
                || context
                    .compose_file
                    .value
                    .parent()
                    .is_some_and(|dir| dir.join("manifest.json").is_file());
            if looks_like_archive && is_location_mismatch {
                return Err(crate::exit::UsageError::new(
                    "artifacts export is only available for live tracked runs, not unpacked read-only archives (inspect exported runs with `hpc-compose status --archive-root .` or `hpc-compose stats --archive-root . --summary`)",
                )
                .into());
            }
            return Err(err);
        }
    };
    if sign || sign_key.is_some() || context.trust.sign {
        let key_source = crate::signing::discover_signing_key(
            sign_key.as_deref(),
            context.trust.signing_key.as_deref(),
            &context.cwd,
        )?;
        crate::job::archives::sign_exported_artifact_bundles(
            &mut report,
            &key_source,
            &context.binaries.ssh_keygen.value,
        )?;
    }
    match output_format {
        OutputFormat::Text => {
            output::print_artifact_export_report(&report)
                .context("failed to write artifacts output")?;
            if report.bundles.iter().any(|b| b.signature_path.is_some()) {
                for bundle in &report.bundles {
                    if let Some(sig) = &bundle.signature_path {
                        println!(
                            "  signature ({}): {} ({})",
                            bundle.name,
                            sig.display(),
                            bundle.signer_fingerprint.as_deref().unwrap_or("")
                        );
                    }
                }
                println!(
                    "  verify:     hpc-compose artifacts --verify {} --verify-key <AUTHOR_PUBKEY>",
                    report.export_dir.display()
                );
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::ArtifactsOutput::exported(report))
                    .context("failed to serialize artifacts output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn artifacts_verify(
    context: Option<&ResolvedContext>,
    export_dir: PathBuf,
    bundles: Vec<String>,
    verify_key: Option<String>,
    allowed_signers: Option<PathBuf>,
    format: Option<OutputFormat>,
) -> Result<()> {
    let (verify_key, allowed_signers) =
        super::lifecycle::resolve_verify_trust_inputs(verify_key, allowed_signers, context);
    let report = hpc_compose::job::archives::verify_exported_artifacts_with_trust(
        &export_dir,
        &bundles,
        verify_key.as_deref(),
        allowed_signers.as_deref(),
    )?;
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            for line in output::logs::format_artifact_verify_lines(&report) {
                println!("{line}");
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::ArtifactsOutput::verified(report))
                    .context("failed to serialize artifacts verify output")?
            );
        }
    }
    Ok(())
}

/// Options for pairwise `hpc-compose diff`.
#[derive(Debug, Clone, Default)]
pub(crate) struct DiffOptions {
    pub(crate) job_id_1: Option<String>,
    pub(crate) job_id_2: Option<String>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) factor: Option<String>,
    pub(crate) html_out: Option<PathBuf>,
    pub(crate) svg_out: Option<PathBuf>,
    pub(crate) open: bool,
    pub(crate) format: Option<DiffOutputFormat>,
}

pub(crate) fn diff(context: ResolvedContext, options: DiffOptions) -> Result<()> {
    let DiffOptions {
        job_id_1,
        job_id_2,
        archive_root,
        factor,
        html_out,
        svg_out,
        open,
        format,
    } = options;
    let (Some(job_id_1), Some(job_id_2)) = (job_id_1, job_id_2) else {
        return Err(crate::exit::UsageError::new(
            "pairwise diff requires two tracked job ids; pass both (e.g. 'hpc-compose diff 12345 12346'), or use --jobs a,b,c for an N-way matrix",
        )
        .into());
    };
    if html_out.is_some() || svg_out.is_some() || open {
        return diff_matrix(
            context,
            DiffMatrixOptions {
                jobs: vec![job_id_1, job_id_2],
                archive_root,
                by_phase: true,
                factor,
                html_out,
                svg_out,
                open,
                format: None,
            },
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
    match format.unwrap_or(DiffOutputFormat::Text) {
        DiffOutputFormat::Text => {
            output::print_job_diff_report(&report).context("failed to write diff output")?;
        }
        DiffOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::DiffOutput::new(report))
                    .context("failed to serialize diff output")?
            );
        }
        DiffOutputFormat::Markdown => {
            output::print_job_diff_markdown(&report)
                .context("failed to write diff markdown output")?;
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
    format: Option<DiffOutputFormat>,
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
        &context.diagnostic_secret_values(),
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
    match format.unwrap_or(DiffOutputFormat::Text) {
        DiffOutputFormat::Text => {
            output::print_spec_diff_report(&report).context("failed to write diff output")?;
        }
        DiffOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::DiffSpecOutput::new(report))
                    .context("failed to serialize diff output")?
            );
        }
        DiffOutputFormat::Markdown => {
            output::print_spec_diff_markdown(&report)
                .context("failed to write diff markdown output")?;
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

/// Options for N-way `hpc-compose diff --jobs`.
#[derive(Debug, Clone, Default)]
pub(crate) struct DiffMatrixOptions {
    pub(crate) jobs: Vec<String>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) by_phase: bool,
    pub(crate) factor: Option<String>,
    pub(crate) html_out: Option<PathBuf>,
    pub(crate) svg_out: Option<PathBuf>,
    pub(crate) open: bool,
    pub(crate) format: Option<CsvOutputFormat>,
}

/// Builds an N-way comparison matrix over an explicit list of tracked job ids
/// (`--jobs`).
pub(crate) fn diff_matrix(context: ResolvedContext, options: DiffMatrixOptions) -> Result<()> {
    let DiffMatrixOptions {
        mut jobs,
        archive_root,
        by_phase,
        factor,
        html_out,
        svg_out,
        open,
        format,
    } = options;
    for item in &mut jobs {
        let trimmed = item.trim();
        if trimmed.len() != item.len() {
            *item = trimmed.to_string();
        }
    }
    while jobs.last().is_some_and(String::is_empty) {
        jobs.pop();
    }
    if jobs.is_empty() || jobs.iter().any(String::is_empty) {
        return Err(crate::exit::UsageError::new("--jobs: empty job id after ','").into());
    }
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
    if html_out.is_some() || svg_out.is_some() || open {
        let joined_jobs = jobs.join(",");
        let effective_html_out = match (html_out.as_ref(), open) {
            (Some(path), _) => Some(path.clone()),
            (None, true) => Some(private_open_html_path("diff", &joined_jobs)?),
            (None, false) => None,
        };
        let known_secrets = super::secrets::collect_publish_secrets(
            Some(&context),
            &records,
            archive_root.is_some(),
        );
        let cli_base = if by_phase {
            format!(
                "hpc-compose diff --jobs {} --by-phase",
                quote_job_list_for_display(&joined_jobs)
            )
        } else {
            format!(
                "hpc-compose diff --jobs {}",
                quote_job_list_for_display(&joined_jobs)
            )
        };
        crate::report::write_comparison(
            &records,
            archive_root.as_deref(),
            known_secrets,
            factor.as_deref(),
            crate::report::ReportOutputs {
                html: effective_html_out.as_deref(),
                svg: svg_out.as_deref(),
                command: &cli_base,
            }
            .with_by_phase(by_phase),
        )?;
        if let Some(path) = effective_html_out.as_deref() {
            if html_out.is_some() {
                println!("Wrote offline comparison HTML report to {}", path.display());
            }
            if open {
                open_html_in_browser(path)?;
                println!("Opened offline comparison HTML report: {}", path.display());
            }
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
        CsvOutputFormat::Markdown => {
            output::print_job_matrix_markdown(&report)
                .context("failed to write diff matrix markdown")?;
        }
    }
    Ok(())
}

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
    pub(crate) replay: bool,
    pub(crate) export_cast: Option<PathBuf>,
    pub(crate) cast: watch_ui::CastExportOptions,
    pub(crate) notify: hpc_compose::cli::TerminalNotificationMode,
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
                    "slurm:\n",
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
        let diagnostic_secrets = context.diagnostic_secret_values();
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
            Some(DiffOutputFormat::Json),
        )
        .expect("diff_against_spec should see no change after diagnostic secret redaction");
    }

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

    #[test]
    fn open_html_in_browser_exercises_override_and_default_command_paths_without_gui() {
        let _lock = crate::test_support::env_lock().lock().expect("env lock");
        let prev_browser = std::env::var_os(BROWSER_BIN_ENV);
        let prev_path = std::env::var_os("PATH");
        struct Restore(Option<std::ffi::OsString>, Option<std::ffi::OsString>);
        impl Drop for Restore {
            fn drop(&mut self) {
                // SAFETY: caller holds `env_lock()`.
                unsafe {
                    match &self.0 {
                        Some(v) => std::env::set_var(BROWSER_BIN_ENV, v),
                        None => std::env::remove_var(BROWSER_BIN_ENV),
                    }
                    match &self.1 {
                        Some(v) => std::env::set_var("PATH", v),
                        None => std::env::remove_var("PATH"),
                    }
                }
            }
        }
        let _restore = Restore(prev_browser, prev_path);

        let tmp = tempfile::tempdir().unwrap();
        let html = tmp.path().join("report.html");
        fs::write(&html, "<html></html>").unwrap();

        // Missing BROWSER_BIN_ENV binary
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var(BROWSER_BIN_ENV, tmp.path().join("no-such-browser"));
        }
        assert!(
            open_html_in_browser(&html)
                .expect_err("missing browser")
                .to_string()
                .contains("failed to launch")
        );

        // Failing BROWSER_BIN_ENV binary
        let bad_browser = tmp.path().join("bad-browser");
        crate::platform::write_test_script(&bad_browser, "#!/bin/sh\nexit 7\n");
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var(BROWSER_BIN_ENV, &bad_browser);
        }
        assert!(
            open_html_in_browser(&html)
                .expect_err("failing browser")
                .to_string()
                .contains("exited with status")
        );

        // Default browser path with fake `open` / `xdg-open` on isolated PATH
        let fake_bin = tmp.path().join("bin");
        fs::create_dir_all(&fake_bin).unwrap();
        let open_name = if cfg!(target_os = "macos") {
            "open"
        } else {
            "xdg-open"
        };
        crate::platform::write_test_script(&fake_bin.join(open_name), "#!/bin/sh\nexit 0\n");
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::remove_var(BROWSER_BIN_ENV);
            std::env::set_var("PATH", &fake_bin);
        }
        open_html_in_browser(&html).expect("fake default browser succeeds");

        // Empty PATH triggers default browser spawn error with remediation message
        let empty_bin = tmp.path().join("empty-bin");
        fs::create_dir_all(&empty_bin).unwrap();
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("PATH", &empty_bin);
        }
        assert!(
            open_html_in_browser(&html)
                .expect_err("no browser on PATH")
                .to_string()
                .contains("failed to open")
        );
    }

    #[test]
    fn inspect_commands_cover_missing_records_diff_matrix_validation_archive_watch_and_artifacts() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let cache_dir = root.join("cache");
        fs::create_dir_all(&cache_dir).unwrap();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: inspect-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
                cache_dir.display()
            ),
        )
        .unwrap();

        let context = resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            compose_file_override: Some(compose.clone()),
            ..Default::default()
        })
        .unwrap();

        // Missing tracked jobs across diff, diff_matrix, diff_against_spec, ps, watch, events
        assert!(
            diff(
                context.clone(),
                DiffOptions {
                    job_id_1: Some("missing1".into()),
                    job_id_2: Some("missing2".into()),
                    ..Default::default()
                },
            )
            .expect_err("missing diff job")
            .to_string()
            .contains("was not found")
        );
        assert!(
            diff_matrix(
                context.clone(),
                DiffMatrixOptions {
                    jobs: vec![" 123 ".into(), "".into()],
                    ..Default::default()
                },
            )
            .expect_err("missing job after trimming trailing empty")
            .to_string()
            .contains("was not found")
        );
        assert!(
            diff_matrix(
                context.clone(),
                DiffMatrixOptions {
                    jobs: vec!["123".into(), "".into(), "456".into()],
                    ..Default::default()
                },
            )
            .expect_err("empty middle job")
            .to_string()
            .contains("empty job id")
        );
        assert!(
            diff_against_spec(context.clone(), Some("999".into()), None, false, None)
                .expect_err("missing job")
                .to_string()
                .contains("no tracked job '999'")
        );
        assert!(
            ps(context.clone(), Some("999".into()), None, None, false)
                .expect_err("missing ps job")
                .to_string()
                .contains("no tracked job '999'")
        );
        assert!(
            watch(
                context.clone(),
                Some("999".into()),
                None,
                20,
                WatchMode::Line,
                HoldOnExit::Never,
                WatchCommandOptions::default()
            )
            .expect_err("missing watch job")
            .to_string()
            .contains("no tracked job '999'")
        );
        assert!(
            events(
                context.clone(),
                EventsOptions {
                    job_id: Some("999".into()),
                    ..Default::default()
                },
            )
            .expect_err("missing events job")
            .to_string()
            .contains("no tracked job '999'")
        );

        // Non-existent archive_root for watch and events
        let missing_archive = root.join("no-such-archive");
        assert!(
            watch(
                context.clone(),
                None,
                None,
                20,
                WatchMode::Line,
                HoldOnExit::Never,
                WatchCommandOptions {
                    archive_root: Some(missing_archive.clone()),
                    ..Default::default()
                }
            )
            .expect_err("missing archive watch")
            .to_string()
            .contains("failed to canonicalize archive root")
        );
        assert!(
            events(
                context.clone(),
                EventsOptions {
                    archive_root: Some(missing_archive),
                    ..Default::default()
                },
            )
            .expect_err("missing archive events")
            .to_string()
            .contains("failed to canonicalize archive root")
        );

        // Seed a tracked record to test single-job diff_matrix error, archive watch TUI/Auto & ps, and offline status
        let loaded =
            load::load_submission_inputs(load::LoadRequest::from_context(&context)).unwrap();
        let mut record = build_submission_record_with_options(
            &compose,
            root,
            &root.join("job.sbatch"),
            &loaded.runtime_plan,
            "8101",
            &SubmissionRecordBuildOptions::default(),
        )
        .unwrap();
        record.artifact_export_dir = Some(root.join("exports").display().to_string());
        write_submission_record(&record).unwrap();

        // Offline status with artifact_export_dir configured
        status_with_offline(
            context.clone(),
            StatusOptions {
                job_id: Some("8101".into()),
                format: Some(OutputFormat::Text),
                offline: true,
                ..Default::default()
            },
        )
        .expect("offline status");

        // diff_matrix with only 1 resolvable run fails with >= 2 runs error
        assert!(
            diff_matrix(
                context.clone(),
                DiffMatrixOptions {
                    jobs: vec!["8101".into()],
                    ..Default::default()
                },
            )
            .expect_err("single run matrix")
            .to_string()
            .contains("at least two resolvable runs")
        );

        // diff with first job found and second job missing
        assert!(
            diff(
                context.clone(),
                DiffOptions {
                    job_id_1: Some("8101".into()),
                    job_id_2: Some("8999".into()),
                    ..Default::default()
                },
            )
            .expect_err("second job missing")
            .to_string()
            .contains("tracked job '8999' was not found")
        );

        // Create an unpacked archive directory and exercise archive ps + archive watch (Auto + Tui) + archive artifacts guard
        let archive_dir = root.join("archive");
        let archive_jobs = archive_dir.join(".hpc-compose/jobs");
        fs::create_dir_all(&archive_jobs).unwrap();
        fs::write(archive_dir.join("manifest.json"), "{}").unwrap();
        let mut archive_record = record.clone();
        archive_record.runtime_root = Some(PathBuf::from(".hpc-compose/8101"));
        let archive_rec_json = serde_json::to_string_pretty(&archive_record).unwrap();
        fs::write(archive_jobs.join("8101.json"), &archive_rec_json).unwrap();
        fs::write(
            archive_dir.join(".hpc-compose/latest.json"),
            &archive_rec_json,
        )
        .unwrap();

        ps(
            context.clone(),
            Some("8101".into()),
            Some(archive_dir.clone()),
            Some(OutputFormat::Text),
            false,
        )
        .expect("archive ps text");

        // Archive watch in Auto mode (non-TTY falls through to line summary)
        watch(
            context.clone(),
            Some("8101".into()),
            None,
            10,
            WatchMode::Auto,
            HoldOnExit::Never,
            WatchCommandOptions {
                archive_root: Some(archive_dir.clone()),
                ..Default::default()
            },
        )
        .expect("archive watch auto");

        // Archive watch forced to Tui when the watch UI is disabled returns an error cleanly
        // (under `#[cfg(test)]`, `TerminalGuard::enter` is stubbed, so without disabling the
        // watch UI the event loop reads EOF and exits the process with SIGHUP / 129).
        {
            struct DisableWatchUiGuard(Option<std::ffi::OsString>);
            impl Drop for DisableWatchUiGuard {
                fn drop(&mut self) {
                    // SAFETY: caller holds `env_lock()`.
                    unsafe {
                        match self.0.take() {
                            Some(val) => std::env::set_var("HPC_COMPOSE_DISABLE_WATCH_UI", val),
                            None => std::env::remove_var("HPC_COMPOSE_DISABLE_WATCH_UI"),
                        }
                    }
                }
            }
            let _lock = crate::test_support::env_lock().lock().expect("env lock");
            let _restore = DisableWatchUiGuard(std::env::var_os("HPC_COMPOSE_DISABLE_WATCH_UI"));
            // SAFETY: serialized via `env_lock()`.
            unsafe {
                std::env::set_var("HPC_COMPOSE_DISABLE_WATCH_UI", "1");
            }
            let tui_err = watch(
                context.clone(),
                Some("8101".into()),
                None,
                10,
                WatchMode::Tui,
                HoldOnExit::Never,
                WatchCommandOptions {
                    archive_root: Some(archive_dir.clone()),
                    ..Default::default()
                },
            )
            .expect_err("archive watch Tui when disabled must fail");
            assert!(
                tui_err
                    .to_string()
                    .contains("watch UI disabled by HPC_COMPOSE_DISABLE_WATCH_UI"),
                "{tui_err:#}"
            );
        }

        // Running `artifacts` inside an unpacked archive directory produces clear archive-specific UsageError
        let archive_ctx = resolve(&ResolveRequest {
            cwd: archive_dir.clone(),
            compose_file_override: Some(archive_dir.join("compose.yaml")),
            ..Default::default()
        })
        .unwrap();
        let art_err = artifacts(
            archive_ctx,
            ArtifactsOptions {
                job_id: Some("8101".into()),
                format: Some(OutputFormat::Text),
                quiet: true,
                ..Default::default()
            },
        )
        .expect_err("artifacts inside unpacked archive");
        assert_eq!(crate::exit::exit_code_for(&art_err), 2);
        assert!(
            art_err.to_string().contains("unpacked read-only archives"),
            "{art_err:#}"
        );
    }
}
