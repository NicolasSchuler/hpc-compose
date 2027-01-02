//! Layer-4 terminal presentation for streamed service logs, line-mode watch
//! output, terminal transition notifications, and offline bundle/artifact
//! verification reports.

use std::io::{self, IsTerminal, Write};
use std::path::PathBuf;

use anyhow::{Context, Result};
use unicode_width::UnicodeWidthStr;

use crate::job::archives::{ArtifactVerifyReport, RunBundleVerifyReport};
use crate::job::observations::{
    LogPrintOptions, LogStreamSink, SchedulerOptions, WatchOutcome, WatchStreamSink,
    scheduler_source_label, selected_service_logs, stream_logs_with_archive_mode,
    watch_submission_with_sink,
};
use crate::job::repository::{SchedulerSource, SubmissionRecord};
use crate::term::{JobTransitionNotifier, StyleContext, TerminalNotificationMode};
use crate::trust::{BundleTrustReport, SignatureStatus};

/// Per-service log prefixes for streamed output. On a terminal every prefix is
/// padded to the widest selected service name so log bodies line up; piped or
/// redirected output keeps the compact `[name] line` form that scripts grep.
#[derive(Debug, Clone)]
struct LogPrefixer {
    style: StyleContext,
    width: usize,
    /// Every service of the job in its recorded order, so a service keeps its
    /// color when only some services are selected.
    services: Vec<String>,
}

impl LogPrefixer {
    fn for_stdout(record: &SubmissionRecord, selected: &[(String, PathBuf)]) -> Self {
        let width = if io::stdout().is_terminal() {
            selected
                .iter()
                .map(|(name, _)| name.width())
                .max()
                .unwrap_or(0)
        } else {
            0
        };
        Self {
            style: StyleContext::stdout(),
            width,
            services: record.service_logs.keys().cloned().collect(),
        }
    }

    fn prefix(&self, service: &str) -> String {
        let index = self.services.iter().position(|name| name == service);
        padded_service_prefix(&self.style, service, index, self.width)
    }
}

/// `[service]` (colored by its `index` in the job, or by its name when the
/// index is unknown) followed by enough spaces to align bodies when `width`
/// exceeds the service name's display width.
fn padded_service_prefix(
    style: &StyleContext,
    service: &str,
    index: Option<usize>,
    width: usize,
) -> String {
    let padding = width.saturating_sub(service.width());
    let prefix = match index {
        Some(index) => style.service_log_prefix_indexed(service, index),
        None => style.service_log_prefix(service),
    };
    format!("{prefix}{}", " ".repeat(padding))
}

/// A styled `scheduler state: STATE (source)` transition line for line-mode
/// watch output: the state keeps its semantic color and verdict glyph.
fn scheduler_state_line(style: &StyleContext, state: &str, source: SchedulerSource) -> String {
    let line = format!(
        "{} {} {}",
        style.muted("scheduler state:"),
        style.scheduler_state(state),
        style.muted(&format!("({})", scheduler_source_label(source)))
    );
    match style.scheduler_state_glyph(state) {
        Some(glyph) => format!("{glyph} {line}"),
        None => line,
    }
}

struct StyledLogSink<W: Write> {
    writer: W,
    prefixer: LogPrefixer,
}

impl<W: Write> StyledLogSink<W> {
    fn new(writer: W, prefixer: LogPrefixer) -> Self {
        Self { writer, prefixer }
    }
}

impl<W: Write> LogStreamSink for StyledLogSink<W> {
    fn write_notice_line(&mut self, line: &str) -> Result<()> {
        writeln!(self.writer, "{line}").context("failed to write log output")
    }

    fn write_service_section_header(
        &mut self,
        service: &str,
        line_count: usize,
        first_section: bool,
    ) -> Result<()> {
        if !first_section {
            writeln!(self.writer).context("failed to write log output")?;
        }
        let rule = if self.prefixer.style.unicode() {
            "──"
        } else {
            "--"
        };
        let noun = if line_count == 1 { "line" } else { "lines" };
        let header = format!("{rule} {service} ({line_count} {noun}) {rule}");
        writeln!(self.writer, "{}", self.prefixer.style.heading(&header))
            .context("failed to write log output")
    }

    fn write_section_line(&mut self, line: &str) -> Result<()> {
        writeln!(self.writer, "{line}").context("failed to write log output")
    }

    fn write_prefixed_line(&mut self, service: &str, line: &str) -> Result<()> {
        writeln!(self.writer, "{} {line}", self.prefixer.prefix(service))
            .context("failed to write log output")
    }

    fn flush(&mut self) -> Result<()> {
        self.writer.flush().context("failed to flush log output")
    }
}

struct StyledWatchSink<W: Write> {
    logs: StyledLogSink<W>,
    notify: TerminalNotificationMode,
    notifier: JobTransitionNotifier,
}

impl<W: Write> LogStreamSink for StyledWatchSink<W> {
    fn write_notice_line(&mut self, line: &str) -> Result<()> {
        self.logs.write_notice_line(line)
    }

    fn write_service_section_header(
        &mut self,
        service: &str,
        line_count: usize,
        first_section: bool,
    ) -> Result<()> {
        self.logs
            .write_service_section_header(service, line_count, first_section)
    }

    fn write_section_line(&mut self, line: &str) -> Result<()> {
        self.logs.write_section_line(line)
    }

    fn write_prefixed_line(&mut self, service: &str, line: &str) -> Result<()> {
        self.logs.write_prefixed_line(service, line)
    }

    fn flush(&mut self) -> Result<()> {
        self.logs.flush()
    }
}

impl<W: Write> WatchStreamSink for StyledWatchSink<W> {
    fn on_watch_start(&mut self, job_id: &str) {
        let _ = writeln!(self.logs.writer, "watching job {job_id}...");
    }

    fn on_scheduler_state(&mut self, state: &str, source: SchedulerSource, detail: Option<&str>) {
        let style = self.logs.prefixer.style;
        let _ = writeln!(
            self.logs.writer,
            "{}",
            scheduler_state_line(&style, state, source)
        );
        if let Some(detail) = detail {
            let _ = writeln!(
                self.logs.writer,
                "{}",
                style.muted(&format!("note: {detail}"))
            );
        }
        let _ = self.logs.writer.flush();
    }

    fn on_queue_diagnostics(&mut self, lines: &[String]) -> Result<()> {
        for line in lines {
            writeln!(self.logs.writer, "{line}").context("failed to write queue diagnostics")?;
        }
        self.logs
            .writer
            .flush()
            .context("failed to flush queue diagnostics")
    }

    fn on_walltime_progress(&mut self, percent: u64, summary: &str) {
        let _ = writeln!(self.logs.writer, "walltime: {percent}% {summary}");
        let _ = self.logs.writer.flush();
    }

    fn wants_transition_signals(&self) -> bool {
        self.notify.is_enabled()
    }

    fn on_transition_signal(
        &mut self,
        state: &str,
        terminal: bool,
        failed: bool,
        all_ready: bool,
        alert: Option<&str>,
    ) {
        self.notifier
            .notify_on_change(state, terminal, failed, all_ready, alert);
    }
}

/// Prints tracked service logs to stdout using terminal-aware prefixes and
/// grouped multi-service headers.
pub(crate) fn print_logs_with_archive_mode(
    record: &SubmissionRecord,
    options: &LogPrintOptions,
    archive_mode: bool,
) -> Result<()> {
    let selected = selected_service_logs(record, options.service.as_deref())?;
    let prefixer = LogPrefixer::for_stdout(record, &selected);
    let mut sink = StyledLogSink::new(io::stdout(), prefixer);
    stream_logs_with_archive_mode(record, options, archive_mode, &mut sink)
}

/// Streams tracked logs and scheduler state changes to stdout until the job
/// finishes, emitting sanitized OSC / BEL terminal notifications on transitions.
pub(crate) fn watch_submission_with_notify(
    record: &SubmissionRecord,
    service: Option<&str>,
    options: &SchedulerOptions,
    lines: usize,
    notify: TerminalNotificationMode,
    assume_new_submission: bool,
) -> Result<WatchOutcome> {
    let selected = selected_service_logs(record, service)?;
    let prefixer = LogPrefixer::for_stdout(record, &selected);
    let notifier = if assume_new_submission {
        JobTransitionNotifier::for_new_submission(notify, &record.job_id)
    } else {
        JobTransitionNotifier::new(notify, &record.job_id)
    };
    let mut sink = StyledWatchSink {
        logs: StyledLogSink::new(io::stdout(), prefixer),
        notify,
        notifier,
    };
    watch_submission_with_sink(record, service, options, lines, &mut sink)
}

/// Formats signature verification status lines shared across `artifacts --verify`
/// and `jobs export --verify`.
fn format_bundle_trust_lines(
    prefix: &str,
    trust: &BundleTrustReport,
    include_unverified_count: bool,
) -> Vec<String> {
    let mut lines = Vec::new();
    match trust.signature_status {
        SignatureStatus::Verified => {
            for sig in trust.author_signatures.iter().filter(|s| s.valid) {
                lines.push(format!(
                    "{prefix} VERIFIED ({}, {}, {})",
                    sig.principal, sig.key_fingerprint, sig.namespace
                ));
            }
        }
        SignatureStatus::PresentUnverified => {
            if include_unverified_count {
                let count = trust.author_signatures.len();
                lines.push(format!(
                    "{prefix} PRESENT BUT UNVERIFIED ({count} detached .sshsig file(s); pass --verify-key <PUB> or --allowed-signers <FILE> to verify)"
                ));
            } else {
                lines.push(format!(
                    "{prefix} PRESENT BUT UNVERIFIED (pass --verify-key <PUB> or --allowed-signers <FILE> to verify)"
                ));
            }
        }
        SignatureStatus::Failed => {
            lines.push(format!("{prefix} FAILED ({})", trust.failures.join("; ")));
        }
        SignatureStatus::Unsigned => {}
    }
    lines
}

/// Human-readable `artifacts --verify` summary lines.
#[must_use]
pub(crate) fn format_artifact_verify_lines(report: &ArtifactVerifyReport) -> Vec<String> {
    let total_files: usize = report.bundles.iter().map(|b| b.files_verified).sum();
    let mut lines = vec![format!(
        "Artifact export verified: {} ({} bundle(s), {} file(s) match SHA-256 checksums)",
        report.export_dir.display(),
        report.bundles.len(),
        total_files
    )];
    for bundle in &report.bundles {
        if let Some(trust) = bundle.trust.as_ref() {
            let prefix = format!("  bundle '{}': signature", bundle.name);
            lines.extend(format_bundle_trust_lines(&prefix, trust, false));
        }
    }
    lines
}

/// Human-readable `jobs export --verify` summary lines.
#[must_use]
pub(crate) fn format_run_bundle_verify_lines(report: &RunBundleVerifyReport) -> Vec<String> {
    let jobs = if report.jobs_replayed.is_empty() {
        String::new()
    } else {
        format!(": {}", report.jobs_replayed.join(", "))
    };
    let mut lines = vec![
        format!(
            "Bundle integrity verified: {} ({} files match SHA256SUMS; {} job(s) load offline{jobs})",
            report.bundle_dir.display(),
            report.files_verified,
            report.jobs_replayed.len(),
        ),
        "  checked: digests, receipt bindings, schemas, safe paths, event order".to_string(),
    ];
    if let Some(trust) = report.trust.as_ref() {
        lines.extend(format_bundle_trust_lines("  signature:", trust, true));
    }
    lines.push("  not checked: equivalence with the original run's results".to_string());
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_mode_prefixes_pad_to_a_shared_column() {
        let style = StyleContext::plain();
        assert_eq!(padded_service_prefix(&style, "api", None, 6), "[api]   ");
        assert_eq!(padded_service_prefix(&style, "worker", None, 6), "[worker]");
        // Unpadded (non-terminal stdout) output stays byte-identical to the
        // historical `[service]` prefix that scripts grep for.
        assert_eq!(padded_service_prefix(&style, "api", None, 0), "[api]");
        let state = scheduler_state_line(&style, "RUNNING", SchedulerSource::Squeue);
        assert_eq!(state, "* scheduler state: RUNNING (squeue)");
        let unknown = scheduler_state_line(&style, "local-only", SchedulerSource::LocalOnly);
        assert!(
            unknown.starts_with("scheduler state: local-only"),
            "{unknown}"
        );
    }

    #[test]
    fn line_mode_prefixes_color_services_by_their_index_in_the_job() {
        let prefixer = LogPrefixer {
            style: StyleContext::for_test(true, false),
            width: 0,
            services: vec!["client".into(), "server".into()],
        };
        let client = prefixer.prefix("client").replace("client", "");
        let server = prefixer.prefix("server").replace("server", "");
        assert_ne!(client, server);
        // A name the job does not record still gets a stable prefix.
        assert_eq!(
            prefixer.prefix("other"),
            prefixer.style.service_log_prefix("other")
        );
    }

    #[test]
    fn styled_log_sink_renders_unicode_and_ascii_section_headers() {
        let mut unicode = StyledLogSink::new(
            Vec::new(),
            LogPrefixer {
                style: StyleContext::for_test(false, true),
                width: 0,
                services: Vec::new(),
            },
        );
        unicode
            .write_service_section_header("api", 1, true)
            .expect("header");
        unicode.write_section_line("ready").expect("line");
        let text = String::from_utf8(unicode.writer).expect("utf8");
        assert_eq!(text, "── api (1 line) ──\nready\n");
    }
}
