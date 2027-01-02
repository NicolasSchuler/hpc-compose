//! Shared runtime-command options, tracked-record lookup, resume-diff
//! presentation, and line-mode/TUI watch dispatch.
//!
//! Kept as a sibling-free leaf under `commands::runtime` so command submodules
//! can depend on it directly without routing back through the `mod.rs` facade.

use std::env;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    observations::SchedulerOptions,
    repository::{
        SubmissionKind, SubmissionRecord, find_submission_record_by_id,
        latest_notebook_record_path_for, latest_record_path_for, latest_run_record_path_for,
        load_latest_submission_record, load_submission_record,
    },
};
use hpc_compose::runtime_plan::RuntimePlan;
use hpc_compose::spec::{MetricsCollector, MetricsConfig};

use crate::domain::service_token;
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::output;
use crate::progress::ProgressReporter;
use crate::watch_ui;

pub(crate) use crate::job::repository::{
    attach_resolved_artifact_provenance, collect_submit_provenance, resolve_submission_lineage,
};
#[cfg(test)]
pub(crate) use crate::job::repository::{
    attach_submit_source_snapshot, compare_submission_recency, diff_lines, image_refs_from_plan,
    legacy_snapshot_has_resume, previous_resume_main_submission,
};
pub(super) use crate::job::repository::{requested_walltime, tracked_cached_artifacts};

/// Bundle of the five preparation-related flags shared across the runtime
/// launch command family (`up`, `test`, `dev`, `alloc`, `run`, and the
/// internal `launch`/prepare helpers).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PrepareFlags {
    pub keep_failed_prep: bool,
    pub skip_prepare: bool,
    pub force_rebuild: bool,
    pub no_preflight: bool,
    pub verbose: bool,
}

/// Output formats accepted by pairwise `diff` and `diff --against-spec`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum DiffOutputFormat {
    Text,
    Json,
    Markdown,
}

/// CLI options for `hpc-compose jobs export`.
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

/// Validated options for verifying an exported run bundle (`jobs export --verify`).
pub(crate) struct JobsExportVerifyOptions {
    pub(crate) verify_dir: PathBuf,
    pub(crate) verify_key: Option<String>,
    pub(crate) allowed_signers: Option<PathBuf>,
    pub(crate) format: Option<OutputFormat>,
}

/// Validated options for creating an exported run bundle (`jobs export --out`).
pub(crate) struct JobsExportRunOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) jobs: Vec<String>,
    pub(crate) out_dir: PathBuf,
    pub(crate) tarball: bool,
    pub(crate) include_logs: bool,
    pub(crate) include_artifacts: bool,
    pub(crate) include_annotations: bool,
    pub(crate) ro_crate: bool,
    pub(crate) report: bool,
    pub(crate) badge: bool,
    pub(crate) sign: bool,
    pub(crate) sign_key: Option<PathBuf>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) format: Option<OutputFormat>,
}

/// Validated action for `hpc-compose jobs export`: either verifying an existing
/// bundle or exporting a fresh one.
pub(crate) enum JobsExportAction {
    Verify(JobsExportVerifyOptions),
    Export(JobsExportRunOptions),
}

impl JobsExportCliOptions {
    /// Validates CLI flag combinations once and produces a closed action enum.
    pub(crate) fn into_action(self, remote: bool) -> Result<JobsExportAction> {
        if let Some(verify_dir) = self.verify {
            if remote {
                return crate::commands::usage_error(
                    "jobs export --verify cannot be combined with --remote",
                );
            }
            if self.out.is_some()
                || self.job_id.is_some()
                || !self.jobs.is_empty()
                || self.tarball
                || self.include_logs
                || self.include_artifacts
                || self.include_annotations
                || self.ro_crate
                || self.report
                || self.badge
                || self.sign
                || self.sign_key.is_some()
                || self.archive_root.is_some()
            {
                return crate::commands::usage_error(
                    "jobs export --verify cannot be combined with export flags (--out, --job-id, --jobs, --tarball, --include-logs, --include-artifacts, --include-annotations, --ro-crate, --report, --badge, --sign, --sign-key, --archive-root)",
                );
            }
            return Ok(JobsExportAction::Verify(JobsExportVerifyOptions {
                verify_dir,
                verify_key: self.verify_key,
                allowed_signers: self.allowed_signers,
                format: self.format,
            }));
        }

        if remote && self.archive_root.is_some() {
            return crate::commands::usage_error(
                "jobs export --archive-root cannot be combined with --remote",
            );
        }

        let Some(out_dir) = self.out else {
            return crate::commands::usage_error(if remote {
                "jobs export --remote requires --out <DIR> (or use --verify <DIR> locally to verify an existing bundle)"
            } else {
                "jobs export requires --out <DIR> (or pass --verify <DIR> to verify an existing bundle)"
            });
        };

        Ok(JobsExportAction::Export(JobsExportRunOptions {
            job_id: self.job_id,
            jobs: self.jobs,
            out_dir,
            tarball: self.tarball,
            include_logs: self.include_logs,
            include_artifacts: self.include_artifacts,
            include_annotations: self.include_annotations,
            ro_crate: self.ro_crate,
            report: self.report,
            badge: self.badge,
            sign: self.sign,
            sign_key: self.sign_key,
            archive_root: self.archive_root,
            format: self.format,
        }))
    }
}

/// Per-run overrides for runtime metrics sampling, from `up --metrics-interval`
/// / `up --no-metrics`. They override the compose's `slurm.metrics` for this
/// invocation only (and, for `up --remote`, are forwarded to the login node).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct MetricsOverrides {
    /// Disable metrics sampling for this run (`--no-metrics`).
    pub disable: bool,
    /// Override the sampling interval and enable metrics (`--metrics-interval`).
    pub interval_seconds: Option<u64>,
}

impl MetricsOverrides {
    /// Validates the requested overrides (the CLI already rejects combining the
    /// two flags; this guards the interval bound).
    pub(crate) fn validate(&self) -> Result<()> {
        if self.interval_seconds == Some(0) {
            return Err(
                crate::exit::UsageError::new("up --metrics-interval must be at least 1").into(),
            );
        }
        Ok(())
    }

    /// Apply to the resolved Slurm settings shared by execution and tracking.
    pub(super) fn apply(&self, slurm: &mut crate::spec::SlurmConfig) {
        if self.disable {
            if let Some(metrics) = slurm.metrics.as_mut() {
                metrics.enabled = Some(false);
            }
            return;
        }
        if let Some(interval) = self.interval_seconds {
            let metrics = slurm.metrics.get_or_insert_with(MetricsConfig::default);
            metrics.enabled = Some(true);
            metrics.interval = Some(hpc_compose::spec::SpecDuration(interval));
            if metrics.collectors.is_empty() {
                metrics.collectors = vec![
                    MetricsCollector::Gpu,
                    MetricsCollector::Slurm,
                    MetricsCollector::Cpu,
                ];
            }
        }
    }
}

pub(crate) fn tracked_job_hint(job_id: Option<&str>) -> String {
    match job_id {
        Some(job_id) => format!(
            "no tracked job '{job_id}' in this project; `hpc-compose jobs list` shows the tracked jobs"
        ),
        None => {
            "no tracked job for this compose file; `hpc-compose jobs list` shows the tracked jobs"
                .to_string()
        }
    }
}

pub(super) fn watch_with_fallback(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    service: Option<&str>,
    lines: usize,
    mode: WatchMode,
    hold_on_exit: HoldOnExit,
    prefs: watch_ui::WatchPrefs,
) -> Result<hpc_compose::job::observations::WatchOutcome> {
    // Ctrl-C detaches from the job (exit 130 via `output::finish_watch`)
    // instead of killing the process mid-render; nested guards are fine.
    let _interrupt_guard = InterruptGuard::install();
    let notify = prefs.notify;
    let assume_new_submission = prefs.assume_new_submission;
    match mode {
        WatchMode::Line => {
            return output::logs::watch_submission_with_notify(
                record,
                service,
                options,
                lines,
                notify,
                assume_new_submission,
            );
        }
        WatchMode::Tui => {
            return match watch_ui::run_watch_ui(
                record,
                options,
                service,
                lines,
                hold_on_exit,
                prefs,
            ) {
                Ok(outcome) => Ok(outcome),
                Err(err) => {
                    if let Some(sig) = err
                        .chain()
                        .find_map(|cause| cause.downcast_ref::<watch_ui::WatchTerminatedBySignal>())
                    {
                        watch_ui::exit_for_terminal_signal(sig.signum);
                    }
                    if watch_ui::is_post_entry_watch_error(&err) {
                        Err(err)
                    } else {
                        Err(err).context(
                            "watch UI requested with --watch-mode tui but could not be started",
                        )
                    }
                }
            };
        }
        WatchMode::Auto => {}
    }
    if watch_ui::watch_ui_disabled() {
        hpc_compose::diagnostics::warn(
            "watch UI disabled by HPC_COMPOSE_DISABLE_WATCH_UI; falling back to line mode",
        );
        return output::logs::watch_submission_with_notify(
            record,
            service,
            options,
            lines,
            notify,
            assume_new_submission,
        );
    }
    if watch_ui::can_use_watch_ui() {
        match watch_ui::run_watch_ui(record, options, service, lines, hold_on_exit, prefs) {
            Ok(outcome) => return Ok(outcome),
            Err(err) => {
                if let Some(sig) = err
                    .chain()
                    .find_map(|cause| cause.downcast_ref::<watch_ui::WatchTerminatedBySignal>())
                {
                    watch_ui::exit_for_terminal_signal(sig.signum);
                }
                if watch_ui::is_post_entry_watch_error(&err) {
                    return Err(err);
                }
                hpc_compose::diagnostics::warn(format!(
                    "live watch UI unavailable ({err}); falling back to line mode"
                ));
            }
        }
    }
    output::logs::watch_submission_with_notify(
        record,
        service,
        options,
        lines,
        notify,
        assume_new_submission,
    )
}

pub(super) fn latest_record_path(record: &SubmissionRecord) -> PathBuf {
    match record.kind {
        SubmissionKind::Main => latest_record_path_for(&record.compose_file),
        SubmissionKind::Run => latest_run_record_path_for(&record.compose_file),
        SubmissionKind::Notebook => latest_notebook_record_path_for(&record.compose_file),
    }
}

pub(super) fn cancel_job_with_text_output(job_id: &str, scancel_bin: &str) -> Result<()> {
    let stdout = crate::job::lifecycle::cancel_job(job_id, scancel_bin)?;
    if !stdout.is_empty() {
        println!("{stdout}");
    }
    println!("cancelled job: {job_id}");
    Ok(())
}

pub(super) fn default_run_script_path(compose_file: &Path, service_name: &str) -> PathBuf {
    let parent = compose_file.parent().unwrap_or_else(|| Path::new("."));
    parent.join(format!(
        "hpc-compose-run-{}.sbatch",
        service_token(service_name)
    ))
}

pub(super) fn default_ephemeral_run_script_path(cwd: &Path, local: bool) -> PathBuf {
    if local {
        cwd.join("hpc-compose-run.local.sh")
    } else {
        cwd.join("hpc-compose-run.sbatch")
    }
}

pub(super) fn ensure_batch_submission_supported(
    plan: &RuntimePlan,
    watch: bool,
    local: bool,
) -> Result<()> {
    if local && plan.slurm.array.is_some() {
        bail!("--local does not support slurm.array");
    }
    if local && plan.slurm.has_scheduler_dependency() {
        bail!("--local does not support Slurm job dependencies");
    }
    if watch && plan.slurm.array.is_some() {
        bail!(
            "slurm.array requires --detach because live watch/log fan-out is not array-aware yet"
        );
    }
    Ok(())
}

pub(super) fn active_allocation_job_id() -> Option<String> {
    let allocation = env::var("HPC_COMPOSE_ALLOCATION").ok()?;
    if allocation != "1" {
        return None;
    }
    env::var("SLURM_JOB_ID")
        .ok()
        .filter(|value| !value.trim().is_empty())
}

pub(super) fn allocation_bootstrap_script(
    context: &ResolvedContext,
    runtime_plan: &RuntimePlan,
    submit_dir: &Path,
) -> String {
    let project_dir = context
        .compose_file
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."));
    crate::render::render_allocation_bootstrap_script(&crate::render::AllocationBootstrapOptions {
        submit_dir,
        scontrol_bin: context.binaries.scontrol.value.as_str(),
        compose_file: &context.compose_file.value,
        cache_dir: &runtime_plan.cache_dir,
        project_dir,
        runtime_backend: runtime_plan.runtime.backend.as_str(),
    })
}

pub(super) fn maybe_check_resume_diff(
    compose_file: &Path,
    resume_dir: Option<&Path>,
    effective_config_yaml: &str,
    allow_resume_changes: bool,
    resume_diff_only: bool,
    output_format: OutputFormat,
) -> Result<bool> {
    if resume_diff_only && output_format == OutputFormat::Json {
        bail!("--resume-diff-only does not support --format json");
    }

    let Some(resume_dir) = resume_dir else {
        if resume_diff_only {
            println!("resume diff: slurm.resume is not configured");
            return Ok(true);
        }
        return Ok(false);
    };

    let Some(previous) =
        crate::job::repository::previous_resume_main_submission(compose_file, resume_dir)
    else {
        if resume_diff_only {
            println!("resume diff: no prior tracked main submission exists");
            return Ok(true);
        }
        return Ok(false);
    };
    let Some(previous_yaml) = previous.config_snapshot_yaml.as_deref() else {
        let note = "resume diff unavailable because the previous tracked submission has no config snapshot";
        if resume_diff_only {
            println!("{note}");
            return Ok(true);
        }
        hpc_compose::diagnostics::warn(note);
        return Ok(false);
    };
    let Some(diff) = crate::job::repository::diff_lines(previous_yaml, effective_config_yaml)
    else {
        if resume_diff_only {
            println!("resume diff: no changes");
            return Ok(true);
        }
        return Ok(false);
    };

    if output_format == OutputFormat::Text {
        println!("{diff}");
    }
    if resume_diff_only {
        return Ok(true);
    }
    if !allow_resume_changes {
        bail!("resume config drift detected; rerun with --allow-resume-changes to run anyway");
    }
    Ok(false)
}

pub(super) fn resolve_tracked_record(
    context: &ResolvedContext,
    job_id: Option<&str>,
) -> Result<Option<SubmissionRecord>> {
    match job_id {
        Some(job_id) => {
            find_submission_record_by_id(&context.compose_file.value, &context.cwd, job_id)
        }
        None => load_latest_submission_record(&context.compose_file.value, None).map(Some),
    }
}

pub(super) fn purge_record(record: Option<&SubmissionRecord>) -> Result<&SubmissionRecord> {
    let record = record.context(
        "--purge-cache requires tracked submission metadata with cached artifact snapshots",
    )?;
    if record.cached_artifacts.is_empty() {
        bail!(
            "tracked submission metadata for job '{}' does not contain cached artifact snapshots; refusing --purge-cache",
            record.job_id
        );
    }
    Ok(record)
}

/// Exports a job's collected artifacts under a progress step, then reports what
/// was copied (`2 bundles, 14 files, 1.2 GiB`) so a large export is visibly
/// working and its result is summarized.
pub(super) fn export_artifacts_with_progress(
    show_progress: bool,
    compose_file: &Path,
    job_id: Option<&str>,
    options: &hpc_compose::job::archives::ArtifactExportOptions,
) -> Result<hpc_compose::job::archives::ArtifactExportReport> {
    let label = match job_id {
        Some(job_id) => format!("Exporting artifacts for job {job_id}"),
        None => "Exporting artifacts".to_string(),
    };
    let step = ProgressReporter::new(show_progress).start(label);
    match hpc_compose::job::archives::export_artifacts(compose_file, job_id, options) {
        Ok(report) => {
            step.println(
                &crate::term::StyleContext::stderr()
                    .muted(&format!("    {}", artifact_export_summary(&report))),
            );
            step.finish();
            Ok(report)
        }
        Err(err) => {
            step.fail();
            Err(err)
        }
    }
}

/// One-line count of what an artifact export copied.
fn artifact_export_summary(report: &hpc_compose::job::archives::ArtifactExportReport) -> String {
    let files = report
        .bundles
        .iter()
        .flat_map(|bundle| &bundle.files)
        .filter(|file| file.entry_type == "file")
        .collect::<Vec<_>>();
    let bytes = files.iter().filter_map(|file| file.size_bytes).sum::<u64>();
    let plural =
        |count: usize, noun: &str| format!("{count} {noun}{}", if count == 1 { "" } else { "s" });
    format!(
        "{}, {}, {} {} {}",
        plural(report.bundles.len(), "bundle"),
        plural(files.len(), "file"),
        crate::memory::format_binary_bytes(bytes),
        crate::term::StyleContext::stderr().glyph_arrow(),
        report.export_dir.display()
    )
}

/// Stops a submission pipeline at a phase boundary once Ctrl-C was pressed.
/// Used only before `sbatch` runs, so nothing is left on the cluster.
pub(super) fn ensure_not_interrupted(phase: &'static str) -> Result<()> {
    if crate::interrupt::is_interrupted() {
        return Err(InterruptedError::new(phase, "no job was submitted").into());
    }
    Ok(())
}

/// Collects submit provenance under a visible progress step: snapshotting the
/// working tree into the source store can take a while on large repositories.
pub(super) fn collect_submit_provenance_with_progress(
    progress: ProgressReporter,
    cwd: &Path,
    plan: &RuntimePlan,
    script_path: &Path,
) -> Option<hpc_compose::job::repository::JobProvenance> {
    let step = progress.start("Recording source provenance");
    let provenance = collect_submit_provenance(cwd, plan, script_path);
    step.finish();
    provenance
}

/// Live status, ps and stats default to the primary file's latest main
/// submission. An explicit ID may select a one-off run or notebook too.
pub(super) fn observation_record(
    context: &ResolvedContext,
    job_id: Option<&str>,
) -> Result<Option<SubmissionRecord>> {
    match job_id {
        Some(_) => resolve_tracked_record(context, job_id),
        None => load_submission_record(&context.compose_file.value, None).map(Some),
    }
}

/// Environment override for launching an offline HTML report in tests or custom
/// environments (`stats --open`, `diff --open`).
const BROWSER_BIN_ENV: &str = "HPC_COMPOSE_BROWSER_BIN";

pub(super) fn private_open_html_path(kind: &str, tag: &str) -> Result<PathBuf> {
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

pub(super) fn open_html_in_browser(path: &std::path::Path) -> Result<()> {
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

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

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
    fn verify_trust_inputs_respect_env_and_context_fallbacks() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let compose = root.join("compose.yaml");
        std::fs::write(
            &compose,
            "version: \"2\"\nname: demo\nservices:\n  app:\n    image: alpine:3.20\n",
        )
        .expect("compose");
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
            compose_file_override: Some(compose),
            ..Default::default()
        })
        .expect("ctx");
        ctx.trust.verify_key = Some("cosign.pub".into());
        assert_eq!(
            resolve_verify_trust_inputs(None, None, Some(&ctx)),
            (Some("cosign.pub".into()), None)
        );
    }
}
