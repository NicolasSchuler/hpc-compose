//! The run receipt an attached `up` or `watch` prints once the job it
//! followed has reached a terminal state.

use std::io::Write as _;

use anyhow::Result;
use hpc_compose::cli::WatchGlyphMode;
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::observations::WatchOutcome;
use hpc_compose::job::repository::SubmissionRecord;

use crate::output;
use crate::report::{ReceiptCharset, ReceiptLayout, ReceiptOptions};
use crate::shell_quote;
use crate::term::StyleContext;

/// Largest total size of the run's logs and metric samples the automatic
/// receipt reads. The receipt is rendered from the same redacted dataset as
/// `stats --receipt`, which reads both in full; past this size that is left to
/// the explicit command so the end of a watch stays prompt. A release build
/// reads about 16 MiB of logs or of one GPU's samples in roughly a second.
const AUTOMATIC_RECEIPT_EVIDENCE_BYTES_LIMIT: u64 = 16 * 1024 * 1024;

/// Env variables `up --remote` passes to the login node's `up` so the end-of-run
/// receipt's `Full receipt:` / `Run receipt:` hint names the laptop-local
/// `hpc-compose stats --remote=...` command instead of the login node's staging
/// path. Older remote binaries silently ignore unknown env vars.
pub(super) const DELEGATED_HINT_REMOTE_ENV: &str = "HPC_COMPOSE_HINT_REMOTE";
pub(super) const DELEGATED_HINT_FILES_ENV: &str = "HPC_COMPOSE_HINT_FILES";
pub(super) const DELEGATED_HINT_PROFILE_ENV: &str = "HPC_COMPOSE_HINT_PROFILE";

/// Whether a watched run ends with its receipt.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum EndOfRunReceipt {
    /// Print the summary receipt after the final watch summary, then the
    /// command for the full one.
    #[default]
    Print,
    /// Print nothing (`--quiet` or `--no-receipt`).
    Skip,
}

impl EndOfRunReceipt {
    /// `--quiet` and `--no-receipt` each suppress the receipt.
    pub(crate) fn from_flags(quiet: bool, no_receipt: bool) -> Self {
        if quiet || no_receipt {
            Self::Skip
        } else {
            Self::Print
        }
    }
}

/// Resolved presentation and hint options for the end-of-run receipt.
#[derive(Debug, Clone, Default)]
pub(super) struct EndOfRunReceiptOptions {
    pub(super) mode: EndOfRunReceipt,
    pub(super) charset: ReceiptCharset,
    pub(super) hint_remote: Option<String>,
    pub(super) hint_files: Vec<String>,
    pub(super) hint_profile: Option<String>,
}

impl EndOfRunReceiptOptions {
    /// Options for a watched `up` / `launch`, reading any delegated remote hint
    /// env vars set by `up --remote`.
    pub(super) fn for_up(quiet: bool, no_receipt: bool) -> Self {
        let (hint_remote, hint_files, hint_profile) = delegated_hints_from_env();
        Self {
            mode: EndOfRunReceipt::from_flags(quiet, no_receipt),
            charset: charset_for_stdout(),
            hint_remote,
            hint_files,
            hint_profile,
        }
    }

    /// Options for `watch`, honoring `--glyphs` and any `--hint-*` flags
    /// forwarded by `watch --remote`.
    pub(super) fn for_watch(
        mode: EndOfRunReceipt,
        glyphs: WatchGlyphMode,
        hint_remote: Option<String>,
        hint_files: Vec<String>,
        hint_profile: Option<String>,
    ) -> Self {
        Self {
            mode,
            charset: charset_for_watch_glyphs(glyphs),
            hint_remote,
            hint_files,
            hint_profile,
        }
    }
}

/// Resolves receipt character set from the current stdout terminal capability.
pub(super) fn charset_for_stdout() -> ReceiptCharset {
    if StyleContext::stdout().unicode() {
        ReceiptCharset::Unicode
    } else {
        ReceiptCharset::Ascii
    }
}

/// Resolves receipt character set honoring `watch --glyphs auto|utf8|ascii`.
pub(super) fn charset_for_watch_glyphs(glyphs: WatchGlyphMode) -> ReceiptCharset {
    match glyphs {
        WatchGlyphMode::Auto => charset_for_stdout(),
        WatchGlyphMode::Utf8 => ReceiptCharset::Unicode,
        WatchGlyphMode::Ascii => ReceiptCharset::Ascii,
    }
}

/// POSIX `KEY=VAL` tokens (without leading `env`) encoding laptop-local hint
/// context for `up --remote`.
pub(super) fn remote_hint_env_assignments(
    host: &str,
    compose_displays: &[String],
    profile: Option<&str>,
) -> Vec<String> {
    let mut assignments = vec![format!(
        "{DELEGATED_HINT_REMOTE_ENV}={}",
        shell_quote::quote(host)
    )];
    if !compose_displays.is_empty()
        && let Ok(encoded) = serde_json::to_string(compose_displays)
    {
        assignments.push(format!(
            "{DELEGATED_HINT_FILES_ENV}={}",
            shell_quote::quote(&encoded)
        ));
    }
    if let Some(profile) = profile.filter(|value| !value.trim().is_empty()) {
        assignments.push(format!(
            "{DELEGATED_HINT_PROFILE_ENV}={}",
            shell_quote::quote(profile)
        ));
    }
    assignments
}

fn delegated_hints_from_env() -> (Option<String>, Vec<String>, Option<String>) {
    let remote = std::env::var(DELEGATED_HINT_REMOTE_ENV)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    if remote.is_none() {
        return (None, Vec::new(), None);
    }
    let files = std::env::var(DELEGATED_HINT_FILES_ENV)
        .ok()
        .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
        .unwrap_or_default()
        .into_iter()
        .filter(|value| !value.trim().is_empty())
        .collect();
    let profile = std::env::var(DELEGATED_HINT_PROFILE_ENV)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    (remote, files, profile)
}

/// What the scheduler reported when the watch ended.
struct WatchedEnding {
    state: String,
    failed: bool,
}

/// Ends a watch like [`output::finish_watch`] and, when the job completed or
/// failed, prints its summary receipt and the command for the full one.
///
/// The receipt never changes the result: the returned value is exactly what
/// [`output::finish_watch`] returned, and a receipt that cannot be rendered,
/// or that would contradict the final state the watch just reported, is left
/// out.
pub(super) fn finish_watch_with_receipt(
    context: &ResolvedContext,
    record: &SubmissionRecord,
    outcome: WatchOutcome,
    options: &EndOfRunReceiptOptions,
) -> Result<()> {
    let command_context = output::command_context_args(context, &record.compose_file);
    let ending = match &outcome {
        WatchOutcome::Completed(status) => Some(WatchedEnding {
            state: status.state.trim().to_ascii_uppercase(),
            failed: false,
        }),
        WatchOutcome::Failed(status) => Some(WatchedEnding {
            state: status.state.trim().to_ascii_uppercase(),
            failed: true,
        }),
        WatchOutcome::Unknown(_) | WatchOutcome::Interrupted(_) => None,
    };
    let result = output::finish_watch(record, outcome, &command_context);
    if let Some(ending) = ending
        && options.mode != EndOfRunReceipt::Skip
    {
        print_end_of_run_receipt(context, record, &command_context, &ending, options);
    }
    result
}

fn format_full_receipt_command(
    record: &SubmissionRecord,
    command_context: &str,
    options: &EndOfRunReceiptOptions,
) -> String {
    if options
        .hint_remote
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty())
    {
        let mut hint = output::HintContext::from_record(record);
        hint.apply_overrides(
            options.hint_remote.clone(),
            &options.hint_files,
            options.hint_profile.clone(),
            None,
        );
        hint.format_command("stats", Some(&record.job_id), &["--receipt".to_string()])
    } else {
        format!(
            "hpc-compose stats{command_context} --job-id {} --receipt",
            shell_quote::quote_if_needed_for_display(&record.job_id)
        )
    }
}

fn print_end_of_run_receipt(
    context: &ResolvedContext,
    record: &SubmissionRecord,
    command_context: &str,
    ending: &WatchedEnding,
    options: &EndOfRunReceiptOptions,
) {
    let full_receipt_command = format_full_receipt_command(record, command_context, options);
    let evidence_bytes = tracked_evidence_bytes(record);
    if evidence_bytes > AUTOMATIC_RECEIPT_EVIDENCE_BYTES_LIMIT {
        tracing::debug!(
            job_id = %record.job_id,
            evidence_bytes,
            "run receipt not printed automatically: the run's logs and metrics exceed the automatic limit"
        );
        let mut stdout = std::io::stdout().lock();
        let _ = writeln!(stdout);
        let _ = writeln!(stdout, "Run receipt: {full_receipt_command}");
        return;
    }
    let known_secrets = super::lifecycle::collect_publish_secrets(
        Some(context),
        std::slice::from_ref(record),
        false,
    );
    let receipt_options = ReceiptOptions {
        layout: ReceiptLayout::Summary,
        ..ReceiptOptions::default()
    };
    match crate::report::render_finished_run_receipt_text(
        record,
        known_secrets,
        &receipt_options,
        options.charset,
    ) {
        Ok(Some(rendered)) if rendered.tracked_failed != ending.failed => {
            // The receipt states the tracked evidence. Printing it under a
            // watch summary that says otherwise would leave two verdicts.
            let mut stdout = std::io::stdout().lock();
            let _ = writeln!(stdout);
            let _ = writeln!(
                stdout,
                "Run receipt left out: the tracked state ({}) and the scheduler's final state ({}) differ.",
                rendered.tracked_state, ending.state
            );
            let _ = writeln!(stdout, "Run receipt: {full_receipt_command}");
        }
        Ok(Some(rendered)) => {
            let mut stdout = std::io::stdout().lock();
            let _ = writeln!(stdout);
            let _ = write!(stdout, "{}", rendered.text);
            let _ = writeln!(stdout, "Full receipt: {full_receipt_command}");
        }
        Ok(None) => {
            tracing::debug!(
                job_id = %record.job_id,
                "run receipt not printed: the run's tracked state records no terminal outcome"
            );
        }
        Err(err) => {
            tracing::debug!(
                job_id = %record.job_id,
                error = format!("{err:#}"),
                "run receipt not printed: the run's evidence could not be read"
            );
        }
    }
}

/// Bytes of the batch log, the service logs and the metric samples the run
/// has written so far.
fn tracked_evidence_bytes(record: &SubmissionRecord) -> u64 {
    let log_bytes: u64 = std::iter::once(&record.batch_log)
        .chain(record.service_logs.values())
        .filter_map(|path| std::fs::metadata(path).ok())
        .map(|metadata| metadata.len())
        .sum();
    let metric_bytes: u64 = std::fs::read_dir(hpc_compose::job::metrics_dir_for_record(record))
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "jsonl"))
        .filter_map(|entry| entry.metadata().ok())
        .map(|metadata| metadata.len())
        .sum();
    log_bytes.saturating_add(metric_bytes)
}
