//! Deterministic offline HTML reports and shared publication-grade Rust SVG
//! figures (`stats --html/--svg`, `diff --html/--svg`, `jobs export --report`).

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};

use crate::job::{RunBundleExportOptions, SubmissionRecord, export_run_bundle};

pub(crate) mod badge;
pub(crate) mod comparison;
pub(crate) mod html;
#[cfg(test)]
mod reads_tests;
pub(crate) mod receipt;
pub(crate) mod series;
pub(crate) mod svg;
pub(crate) mod xml;

pub(crate) use badge::render_bundle_badge_svg;
pub(crate) use receipt::{ReceiptBackdrop, ReceiptCharset, ReceiptLayout, ReceiptOptions};

static EPHEMERAL_STAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Candidate names tried before giving up on creating a staging directory.
const STAGE_DIR_ATTEMPTS: usize = 32;

/// Owner-only scratch directory for staging a redacted bundle; removed on drop.
struct EphemeralStageDir(PathBuf);

impl EphemeralStageDir {
    fn create() -> Result<Self> {
        let pid = std::process::id();
        let names = std::iter::repeat_with(move || {
            let seq = EPHEMERAL_STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_nanos());
            format!("hpc-compose-report-{pid}-{seq}-{nanos}")
        });
        Self::create_in(&std::env::temp_dir(), names.take(STAGE_DIR_ATTEMPTS))
    }

    /// Creates the first candidate under `parent` that does not exist yet, as
    /// an owner-only (0700) directory. Creation is exclusive and never follows
    /// or deletes an existing entry, so a name another user planted in a shared
    /// temp dir (as a directory or a symlink) is skipped instead of reused.
    fn create_in(parent: &Path, names: impl IntoIterator<Item = String>) -> Result<Self> {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        for name in names {
            let dir = parent.join(name);
            match builder.create(&dir) {
                Ok(()) => return Ok(Self(dir)),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("failed to create staging dir {}", dir.display())
                    });
                }
            }
        }
        anyhow::bail!(
            "failed to create a private staging dir under {}: every candidate name already exists",
            parent.display()
        )
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for EphemeralStageDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Renders a sealed `report.html` for a staged publish-safe bundle (called via
/// `RunBundleExportOptions::report_generator` inside `jobs export --report`
/// before `SHA256SUMS` sealing).
pub(crate) fn render_bundle_report_html(bundle_dir: &Path, job_ids: &[String]) -> Result<Vec<u8>> {
    if job_ids.len() >= 2 {
        let model = comparison::load_comparison_model_from_archive(
            bundle_dir,
            job_ids,
            None,
            series::ReportSource::Archive("."),
        )?;
        let cli_cmd = format!(
            "hpc-compose diff --jobs {} --archive-root . --by-phase --html report.html",
            crate::shell_quote::quote_if_needed_for_display(&job_ids.join(","))
        );
        Ok(html::render_bundle_comparison_html(&model, &cli_cmd).into_bytes())
    } else {
        let jid = job_ids.first().map(String::as_str);
        // Annotations only exist inside the staged bundle when `--include-annotations` was passed.
        let include_annotations = jid.is_some_and(|id| {
            bundle_dir
                .join(crate::tracked_paths::METADATA_DIR_NAME)
                .join(id)
                .join(crate::tracked_paths::ANNOTATIONS_FILE_NAME)
                .is_file()
        });
        let mut model = series::load_single_run_model_from_archive_with_options(
            bundle_dir,
            jid,
            ".",
            include_annotations,
        )?;
        model.embedded_in_bundle = true;
        let cli_cmd = format!(
            "hpc-compose stats --archive-root . --job-id {} --summary --by-phase --html report.html",
            crate::shell_quote::quote_if_needed_for_display(&model.job_id)
        );
        Ok(html::render_single_run_html(&model, &cli_cmd).into_bytes())
    }
}

/// Render both formats from one immutable model, including the archive
/// identity and, for a live job, a single private staging directory.
pub(crate) struct ReportOutputs<'a> {
    pub(crate) html: Option<&'a Path>,
    pub(crate) svg: Option<&'a Path>,
    pub(crate) command: &'a str,
}

/// Comparison report output destinations paired with structured display flags.
pub(crate) struct ComparisonOutputs<'a> {
    pub(crate) html: Option<&'a Path>,
    pub(crate) svg: Option<&'a Path>,
    pub(crate) command: &'a str,
    pub(crate) by_phase: bool,
}

impl<'a> ReportOutputs<'a> {
    /// Attaches an explicit `--by-phase` flag for comparison HTML rendering.
    #[must_use]
    pub(crate) fn with_by_phase(self, by_phase: bool) -> ComparisonOutputs<'a> {
        ComparisonOutputs {
            html: self.html,
            svg: self.svg,
            command: self.command,
            by_phase,
        }
    }
}

impl<'a> From<ReportOutputs<'a>> for ComparisonOutputs<'a> {
    fn from(outputs: ReportOutputs<'a>) -> Self {
        let by_phase = outputs
            .command
            .split_whitespace()
            .any(|token| token == "--by-phase");
        outputs.with_by_phase(by_phase)
    }
}

/// Format for a run receipt printed to stdout (`--receipt` or `--format markdown`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReceiptStdoutFormat {
    /// Fixed-width terminal box in the selected character set.
    Text(ReceiptCharset),
    /// GitHub-Flavored Markdown receipt (`--format markdown`).
    Markdown,
}

/// Optional visual/summary artifacts produced from one redacted single-run model.
pub(crate) struct SingleRunArtifactOutputs<'a> {
    pub(crate) html: Option<&'a Path>,
    pub(crate) svg: Option<&'a Path>,
    pub(crate) badge: Option<&'a Path>,
    pub(crate) receipt_svg: Option<&'a Path>,
    /// Print the run receipt to stdout as terminal text or Markdown.
    pub(crate) receipt_stdout: Option<ReceiptStdoutFormat>,
    /// Layout, backdrop and opt-in carbon intensity shared by all receipts.
    pub(crate) receipt: ReceiptOptions,
    pub(crate) command: &'a str,
}

#[cfg(test)]
pub(crate) fn write_single_run(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
    known_secrets: BTreeSet<String>,
    include_annotations: bool,
    window: Option<(u64, u64)>,
    outputs: ReportOutputs<'_>,
) -> Result<()> {
    let _ = write_single_run_artifacts(
        record,
        archive_root,
        known_secrets,
        include_annotations,
        window,
        SingleRunArtifactOutputs {
            html: outputs.html,
            svg: outputs.svg,
            badge: None,
            receipt_svg: None,
            receipt_stdout: None,
            receipt: ReceiptOptions::default(),
            command: outputs.command,
        },
    )?;
    Ok(())
}

/// Loads one redacted single-run model and renders any requested offline
/// artifacts (`--html`, `--svg`, `--badge`, `--receipt-svg`, `--receipt`, `--format markdown`).
pub(crate) fn write_single_run_artifacts(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
    known_secrets: BTreeSet<String>,
    include_annotations: bool,
    window: Option<(u64, u64)>,
    outputs: SingleRunArtifactOutputs<'_>,
) -> Result<Option<String>> {
    let model = load_single_run_model_redacted_in_window(
        record,
        archive_root,
        known_secrets,
        include_annotations && outputs.html.is_some(),
        window,
    )?;
    let command = report_cli_command_in_window(outputs.command, archive_root, window);
    if let Some(path) = outputs.html {
        let html = html::render_single_run_html(&model, &format!("{command} --html <FILE>"));
        write_output_file(path, html.as_bytes())?;
    }
    if let Some(path) = outputs.svg {
        let svg = svg::render_single_run_svg(&model, &format!("{command} --svg <FILE>"));
        write_output_file(path, svg.as_bytes())?;
    }
    if let Some(path) = outputs.badge {
        let badge = badge::render_run_badge_svg(&model);
        write_output_file(path, badge.as_bytes())?;
    }
    if let Some(path) = outputs.receipt_svg {
        let receipt_svg = receipt::render_receipt_svg(&model, &outputs.receipt);
        write_output_file(path, receipt_svg.as_bytes())?;
    }
    Ok(outputs.receipt_stdout.map(|format| match format {
        ReceiptStdoutFormat::Text(charset) => {
            receipt::render_receipt_text_in(&model, &outputs.receipt, charset)
        }
        ReceiptStdoutFormat::Markdown => receipt::render_receipt_markdown(&model, outputs.receipt),
    }))
}

/// The text receipt of a tracked run whose own evidence records how it ended.
pub(crate) struct FinishedRunReceipt {
    /// The rendered receipt.
    pub(crate) text: String,
    /// The final state the tracked evidence records, as the receipt prints it.
    pub(crate) tracked_state: String,
    /// Whether the tracked evidence records a failed run.
    pub(crate) tracked_failed: bool,
}

/// Renders the text receipt of a tracked run from the same redacted dataset as
/// `stats --receipt`, once the run's own evidence records how it ended.
///
/// Returns `None` while that evidence shows no terminal state, so a caller
/// that already knows the job has finished does not print a receipt that says
/// it is still running. The returned state lets that caller compare the
/// evidence with what the scheduler reported before it prints anything.
pub(crate) fn render_finished_run_receipt_text(
    record: &SubmissionRecord,
    known_secrets: BTreeSet<String>,
    options: &ReceiptOptions,
    charset: ReceiptCharset,
) -> Result<Option<FinishedRunReceipt>> {
    let model = load_single_run_model_redacted_in_window(record, None, known_secrets, false, None)?;
    let scheduler = &model.stats_output.inner.scheduler;
    Ok(scheduler.terminal.then(|| FinishedRunReceipt {
        text: receipt::render_receipt_text_in(&model, options, charset),
        tracked_state: scheduler.state.trim().to_ascii_uppercase(),
        tracked_failed: scheduler.failed,
    }))
}

/// The command a single-run report states as the one that renders it. An
/// archive replay is only reproduced with `--archive-root`, so the option is
/// named right after the subcommand with the archive's
/// [`series::replay_archive_label`]: a relative directory as it was typed, and
/// the placeholder in place of an absolute one, so the report does not say
/// where on the rendering machine the archive sat.
fn report_cli_command(cli_command: &str, archive_root: Option<&Path>) -> String {
    report_cli_command_in_window(cli_command, archive_root, None)
}

fn report_cli_command_in_window(
    cli_command: &str,
    archive_root: Option<&Path>,
    window: Option<(u64, u64)>,
) -> String {
    let with_root = match archive_root {
        None => cli_command.to_string(),
        Some(_) if cli_command.contains("--archive-root") => cli_command.to_string(),
        Some(archive_root) => {
            let option = format!(
                "--archive-root {}",
                crate::shell_quote::quote_if_needed_for_display(series::replay_archive_label(
                    archive_root
                ))
            );
            let mut words = cli_command.splitn(3, ' ');
            match (words.next(), words.next(), words.next()) {
                (Some(program), Some(subcommand), Some(rest)) => {
                    format!("{program} {subcommand} {option} {rest}")
                }
                _ => format!("{cli_command} {option}"),
            }
        }
    };
    let Some((from, to)) = window.filter(|_| !with_root.contains("--window")) else {
        return with_root;
    };
    let option = format!("--window {from}..{to}");
    for output in [" --html ", " --svg "] {
        if let Some(at) = with_root.find(output) {
            return format!("{} {option}{}", &with_root[..at], &with_root[at..]);
        }
    }
    format!("{with_root} {option}")
}

/// Load and compare the selected jobs once regardless of output formats.
pub(crate) fn write_comparison<'a>(
    records: &[SubmissionRecord],
    archive_root: Option<&Path>,
    known_secrets: BTreeSet<String>,
    factor: Option<&str>,
    outputs: impl Into<ComparisonOutputs<'a>>,
) -> Result<()> {
    let outputs = outputs.into();
    let model = load_comparison_model_redacted(records, archive_root, known_secrets, factor)?;
    let command = comparison_cli_command(outputs.command, archive_root, factor);
    if let Some(path) = outputs.html {
        let html = html::render_comparison_html_with_options(
            &model,
            &format!("{command} --html <FILE>"),
            html::ComparisonHtmlOptions {
                embedded_in_bundle: false,
                by_phase_focus: outputs.by_phase,
            },
        );
        write_output_file(path, html.as_bytes())?;
    }
    if let Some(path) = outputs.svg {
        let svg = svg::render_comparison_svg(&model, &format!("{command} --svg <FILE>"));
        write_output_file(path, svg.as_bytes())?;
    }
    Ok(())
}

/// The command a comparison report states as the one that renders it. It
/// follows the single-run rule for the archive ([`report_cli_command`]: a
/// live report omits `--archive-root`, a replay names a relative directory
/// as typed and the placeholder in place of an absolute one) and names the
/// primary factor the report was asked for, before the output option that
/// closes the command, so that running it gives the same comparison.
fn comparison_cli_command(
    cli_command: &str,
    archive_root: Option<&Path>,
    factor: Option<&str>,
) -> String {
    let command = report_cli_command(cli_command, archive_root);
    let Some(factor) = factor.filter(|_| !command.contains("--factor")) else {
        return command;
    };
    let option = format!(
        "--factor {}",
        crate::shell_quote::quote_if_needed_for_display(factor)
    );
    for output in [" --html ", " --svg "] {
        if let Some(at) = command.find(output) {
            return format!("{} {option}{}", &command[..at], &command[at..]);
        }
    }
    format!("{command} {option}")
}

#[cfg(test)]
fn load_single_run_model_redacted(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
    known_secrets: BTreeSet<String>,
    include_annotations: bool,
) -> Result<series::SingleRunReportModel> {
    load_single_run_model_redacted_in_window(
        record,
        archive_root,
        known_secrets,
        include_annotations,
        None,
    )
}

fn load_single_run_model_redacted_in_window(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
    known_secrets: BTreeSet<String>,
    include_annotations: bool,
    window: Option<(u64, u64)>,
) -> Result<series::SingleRunReportModel> {
    if let Some(root) = archive_root {
        return series::load_single_run_model_for_record_with_options(
            root,
            record,
            series::ReportSource::Archive(series::replay_archive_label(root)),
            include_annotations,
            window,
        );
    }
    series::load_single_run_model_live_in_window(
        record,
        &known_secrets,
        include_annotations,
        window,
    )
}

fn load_comparison_model_redacted(
    records: &[SubmissionRecord],
    archive_root: Option<&Path>,
    known_secrets: BTreeSet<String>,
    factor: Option<&str>,
) -> Result<comparison::ComparisonReportModel> {
    let job_ids: Vec<String> = records.iter().map(|r| r.job_id.clone()).collect();
    comparison::reject_duplicate_job_ids(&job_ids)?;
    if let Some(root) = archive_root {
        // The same label a single-run replay gives the archive: the report
        // never says where on the rendering machine the archive sat.
        return comparison::comparison_from_records(
            root,
            records,
            factor,
            series::ReportSource::Archive(series::replay_archive_label(root)),
        );
    }
    let tmp = EphemeralStageDir::create()?;
    let bundle_dir = tmp.path().join("bundle");
    export_run_bundle(
        records,
        &RunBundleExportOptions {
            out_dir: bundle_dir.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            tarball: false,
            ro_crate: false,
            known_secrets,
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )?;
    comparison::load_comparison_model_from_archive(
        &bundle_dir,
        &job_ids,
        factor,
        series::ReportSource::Live,
    )
}

fn write_output_file(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    crate::secure_io::write_atomic(path, bytes, false)
        .with_context(|| format!("failed to write {}", path.display()))
}

/// Synthetic tracked-job archives for report unit tests.
#[cfg(test)]
pub(crate) mod test_fixtures {
    use std::fs;
    use std::path::Path;

    /// Unix time of the first sample (2025-12-07T09:33:20Z).
    pub(crate) const FIXTURE_T0: u64 = 1_765_100_000;

    /// Shape of one synthetic 60-second run: a `model_load` phase (GPUs at 2 %)
    /// followed by `eval` (GPU 0 at 85 %, any further GPU at 30 %), sampled
    /// every 5 s on `node-01`, with services `api` (TCP readiness) and `app`
    /// (depends on a healthy `api`, ends the job).
    #[derive(Clone)]
    pub(crate) struct FixtureRun {
        pub(crate) job_id: String,
        pub(crate) gpu_model: String,
        pub(crate) tp_size: String,
        pub(crate) failed: bool,
        /// GPU telemetry outage from +25 s through +40 s.
        pub(crate) with_outage: bool,
        pub(crate) power_w: f64,
        pub(crate) gpus: usize,
    }

    impl FixtureRun {
        pub(crate) fn new(job_id: &str) -> Self {
            Self {
                job_id: job_id.to_string(),
                gpu_model: "NVIDIA A100-80GB".to_string(),
                tp_size: "1".to_string(),
                failed: false,
                with_outage: false,
                power_w: 200.0,
                gpus: 1,
            }
        }
    }

    fn iso(offset: u64) -> String {
        let (date, clock) = crate::time_util::utc_date_and_clock(FIXTURE_T0 + offset);
        format!("{date}T{clock}Z")
    }

    /// Writes `run` as a tracked job under `root/.hpc-compose`, so `root`
    /// can be read as an archive root.
    pub(crate) fn write_tracked_job(root: &Path, run: &FixtureRun) {
        write_tracked_job_for_duration(root, run, 60);
    }

    pub(super) fn write_tracked_job_for_duration(root: &Path, run: &FixtureRun, duration: u64) {
        let meta = root.join(".hpc-compose");
        let jobs_dir = meta.join("jobs");
        let job_dir = meta.join(&run.job_id);
        let metrics_dir = job_dir.join("metrics");
        let logs_dir = job_dir.join("logs");
        for dir in [&jobs_dir, &metrics_dir, &logs_dir] {
            fs::create_dir_all(dir).expect("fixture dir");
        }
        let config_yaml = format!(
            "name: fixture-bench\nx-slurm:\n  complete_on: [app]\nservices:\n  api:\n    \
             image: busybox\n    readiness:\n      type: tcp\n      port: 8000\n  app:\n    \
             image: busybox\n    depends_on:\n      api:\n        condition: service_healthy\n    \
             environment:\n      TP_SIZE: \"{}\"\n",
            run.tp_size
        );
        let record = serde_json::json!({
            "schema_version": 1,
            "backend": "slurm",
            "kind": "main",
            "job_id": run.job_id,
            "submitted_at": FIXTURE_T0,
            "compose_file": root.join("compose.yaml"),
            "submit_dir": root,
            "script_path": root.join("job.sbatch"),
            "cache_dir": root.join("cache"),
            "batch_log": logs_dir.join("batch.out"),
            "service_logs": {
                "api": logs_dir.join("api.log"),
                "app": logs_dir.join("app.log")
            },
            "config_snapshot_yaml": config_yaml
        });
        let record_text = serde_json::to_string_pretty(&record).unwrap();
        fs::write(jobs_dir.join(format!("{}.json", run.job_id)), &record_text).unwrap();
        fs::write(meta.join("latest.json"), &record_text).unwrap();
        fs::write(logs_dir.join("api.log"), "INFO listening on 8000\n").unwrap();
        let app_log = if run.failed {
            "INFO loading model\nERROR CUDA out of memory\n"
        } else {
            "INFO loading model\nINFO done\n"
        };
        fs::write(logs_dir.join("app.log"), app_log).unwrap();

        let gpus: Vec<serde_json::Value> = (0..run.gpus)
            .map(|index| {
                serde_json::json!({
                    "index": index.to_string(),
                    "uuid": format!("gpu-{:02}", index + 1),
                    "name": run.gpu_model,
                    "memory_total_mib": 81920_u64
                })
            })
            .collect();
        let host = serde_json::json!({
            "schema_version": 1,
            "captured_at": iso(0),
            "hostname": "node-01",
            "kernel_release": "6.8.0",
            "slurm_version": "25.11.2",
            "gpu_driver_version": "560.35.03",
            "gpus": gpus
        });
        fs::write(job_dir.join("host.json"), host.to_string()).unwrap();

        let state = serde_json::json!({
            "state_schema_version": 1,
            "revision": 2,
            "updated_at_unix": FIXTURE_T0 + duration,
            "backend": "slurm",
            "job_status": if run.failed { "failed" } else { "completed" },
            "lifecycle_stage": "finished",
            "job_started_at": FIXTURE_T0,
            "job_finished_at": FIXTURE_T0 + duration,
            "services": [
                {
                    "service_name": "api",
                    "started_at": FIXTURE_T0,
                    "ready_at": FIXTURE_T0 + 5,
                    "finished_at": FIXTURE_T0 + duration,
                    "healthy": true,
                    "completed_successfully": true,
                    "last_exit_code": 0
                },
                {
                    "service_name": "app",
                    "started_at": FIXTURE_T0 + 5,
                    "ready_at": FIXTURE_T0 + 10,
                    "finished_at": FIXTURE_T0 + duration,
                    "healthy": !run.failed,
                    "completed_successfully": !run.failed,
                    "last_exit_code": if run.failed { 1 } else { 0 },
                    "restart_count": if run.failed { 1 } else { 0 }
                }
            ]
        });
        fs::write(job_dir.join("state.json"), state.to_string()).unwrap();

        let events = [
            (1, 0, "job.started", None),
            (2, 0, "phase.entered", Some("model_load")),
            (3, 15, "phase.exited", Some("model_load")),
            (4, 15, "phase.entered", Some("eval")),
            (5, duration, "phase.exited", Some("eval")),
        ]
        .iter()
        .map(|(seq, offset, kind, phase)| {
            let mut event = serde_json::json!({
                "seq": seq,
                "ts_unix": FIXTURE_T0 + offset,
                "attempt": 0,
                "kind": kind
            });
            if let Some(phase) = phase {
                event["phase"] = serde_json::json!(phase);
                event["track"] = serde_json::json!("main");
                event["phase_iteration"] = serde_json::json!(1);
            }
            format!("{event}\n")
        })
        .collect::<String>();
        fs::write(job_dir.join("events.jsonl"), events).unwrap();

        let coverage = |degraded: bool| {
            serde_json::json!({
                "scope": "allocation",
                "expected_nodes": 1,
                "observed_nodes": 1,
                "degraded": degraded,
                "notes": []
            })
        };
        let meta_json = serde_json::json!({
            "interval_seconds": 5,
            "collectors": [
                { "name": "gpu", "enabled": true, "available": true, "coverage": coverage(run.with_outage) },
                { "name": "cpu", "enabled": true, "available": true, "coverage": coverage(false) }
            ]
        });
        fs::write(metrics_dir.join("meta.json"), meta_json.to_string()).unwrap();

        let mut gpu_lines = String::new();
        let mut cpu_lines = String::new();
        let mut coverage_lines = String::new();
        for step in (0..=duration).step_by(5) {
            let ts = FIXTURE_T0 + step;
            let at = iso(step);
            let in_outage = run.with_outage && (25..=40).contains(&step);
            if in_outage {
                coverage_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{at}\",\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"unknown\",\
                     \"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true,\"reason\":\"sampler_timeout\"}}\n"
                ));
            } else {
                coverage_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{at}\",\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\
                     \"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n"
                ));
                for index in 0..run.gpus {
                    let util = match (step < 15, index) {
                        (true, _) => 2,
                        (false, 0) => 85,
                        (false, _) => 30,
                    };
                    let power = if step < 15 { 40.0 } else { run.power_w };
                    gpu_lines.push_str(&format!(
                        "{{\"sampled_at\":\"{at}\",\"node\":\"node-01\",\"index\":\"{index}\",\
                         \"uuid\":\"gpu-{:02}\",\"name\":\"{}\",\"utilization_gpu\":\"{util}\",\
                         \"utilization_memory\":\"40\",\"memory_used_mib\":\"4096\",\
                         \"memory_total_mib\":\"81920\",\"temperature_c\":\"55\",\
                         \"power_draw_w\":\"{power:.1}\",\"power_limit_w\":\"400.0\"}}\n",
                        index + 1,
                        run.gpu_model
                    ));
                }
            }
            cpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{at}\",\"node\":\"node-01\",\"cpu_util_pct\":45.0}}\n"
            ));
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
        fs::write(metrics_dir.join("cpu.jsonl"), cpu_lines).unwrap();
        fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).unwrap();
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
