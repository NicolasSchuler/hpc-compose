//! Layer-4 terminal presentation for diagnostic reports, stderr notices,
//! tracing initialization, and final CLI error rendering.

use std::cell::Cell;
use std::fmt::Display;
use std::io::{self, Write};

use serde::Serialize;
use tracing_subscriber::EnvFilter;

use crate::diagnostics::{
    self, Item, Level, Notice, NoticeFormat, NoticeLevel, Report, ReportSummary,
};
use crate::exit::{ExitCode, ExitCodeError};
use crate::findings::LintLevel;
use crate::spec_error::SpecError;
use crate::term::StyleContext;

/// Converts a CLI failure into a Miette report while preserving structured
/// spec diagnostics and assigning a stable code to generic failures.
#[cfg(test)]
pub(crate) fn cli_error_report(error: anyhow::Error) -> miette::Report {
    miette::Report::new(CliError {
        error,
        show_code: true,
    })
}

#[derive(Debug)]
struct CliError {
    error: anyhow::Error,
    /// Miette prints the code above the message. The terminal text turns this
    /// off and puts the code last, below what the reader needs first.
    show_code: bool,
}

impl Display for CliError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.error, formatter)
    }
}

impl std::error::Error for CliError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.error.source()
    }
}

impl CliError {
    fn spec_error(&self) -> Option<&SpecError> {
        self.error.downcast_ref::<SpecError>()
    }
}

impl miette::Diagnostic for CliError {
    fn code<'a>(&'a self) -> Option<Box<dyn Display + 'a>> {
        if !self.show_code {
            return None;
        }
        self.spec_error()
            .and_then(|error| error.code())
            .or_else(|| Some(Box::new("hpc_compose::error")))
    }

    fn severity(&self) -> Option<miette::Severity> {
        self.spec_error().and_then(|error| error.severity())
    }

    fn help<'a>(&'a self) -> Option<Box<dyn Display + 'a>> {
        self.spec_error().and_then(|error| error.help())
    }

    fn url<'a>(&'a self) -> Option<Box<dyn Display + 'a>> {
        self.spec_error().and_then(|error| error.url())
    }

    fn source_code(&self) -> Option<&dyn miette::SourceCode> {
        self.spec_error().and_then(|error| error.source_code())
    }

    fn labels(&self) -> Option<Box<dyn Iterator<Item = miette::LabeledSpan> + '_>> {
        self.spec_error().and_then(|error| error.labels())
    }

    fn related<'a>(&'a self) -> Option<Box<dyn Iterator<Item = &'a dyn miette::Diagnostic> + 'a>> {
        self.spec_error().and_then(|error| error.related())
    }

    fn diagnostic_source(&self) -> Option<&dyn miette::Diagnostic> {
        self.spec_error()
            .and_then(|error| error.diagnostic_source())
    }
}

thread_local! {
    static VERBOSE_OUTPUT: Cell<bool> = const { Cell::new(false) };
}

/// Renders a grouped report under `title`. Layout: a one-line verdict
/// (`Doctor: blocked (1 blocker, 2 passed)`), then blockers, warnings to
/// review, items expected on this node, and the passed-check count. Verbose
/// output lists passed checks and repeats the verdict at the bottom so it is
/// visible after a long list. Only the verdict word, marks, and headings are
/// colored; item sentences stay plain so they remain readable on every
/// terminal theme.
pub(crate) fn render_report_with_style(
    title: &str,
    report: &Report,
    verbose: bool,
    style: &StyleContext,
) -> String {
    if report.is_empty() {
        return String::new();
    }

    let grouped = report.grouped();
    let summary = &grouped.summary;
    let verdict = verdict_line(title, summary, style);
    let mut lines = vec![verdict.clone()];

    if crate::platform::is_macos() && summary.blockers > 0 {
        lines.push(format!(
            "{} macOS is an authoring-only platform; missing Slurm/Enroot runtime tools are expected here. Run from a Linux Slurm login node.",
            style.muted("note:")
        ));
    }

    render_section(
        &mut lines,
        style,
        "Blockers",
        &grouped.blockers,
        &style.danger(style.glyph_fail()),
    );
    render_section(
        &mut lines,
        style,
        "Warnings to review",
        &grouped.actionable_warnings,
        &style.warning(style.glyph_warn()),
    );
    render_section(
        &mut lines,
        style,
        "Expected on this node",
        &grouped.contextual_warnings,
        &style.muted("-"),
    );

    if verbose && summary.passed_checks > 0 {
        render_section(
            &mut lines,
            style,
            "Passed checks",
            &grouped.passed_checks,
            &style.success(style.glyph_ok()),
        );
    } else {
        lines.push(String::new());
        lines.push(format!(
            "{} {}",
            style.heading("Passed:"),
            count_noun(summary.passed_checks, "check", "checks")
        ));
    }

    if verbose && !grouped.limitations.is_empty() {
        let categories = grouped.limitations.len();
        lines.push(String::new());
        lines.push(format!(
            "{} {} of undetermined comparisons, not counted as passed.",
            style.heading("Limitations:"),
            count_noun(categories, "category", "categories"),
        ));
        lines.extend(
            grouped
                .limitations
                .iter()
                .map(|limitation| format!("- {limitation}")),
        );
        lines.extend(
            grouped
                .limitation_details
                .iter()
                .map(|detail| format!("- {}", detail.render())),
        );
    }

    if verbose && summary.passed_checks > 0 {
        lines.push(verdict);
    }
    lines.join("\n")
}

/// Emits static findings and host blockers on stderr without disturbing stdout.
pub(crate) fn emit_report_notices(report: &Report, show_limitations: bool) {
    for item in report
        .items
        .iter()
        .filter(|item| item.level == Level::Error)
    {
        diagnostics::emit(Notice {
            schema_version: Notice::SCHEMA_VERSION,
            level: NoticeLevel::Error,
            code: None,
            message: item.message.clone(),
            remediation: item.remediation.clone(),
        });
    }
    for finding in &report.static_findings {
        diagnostics::emit(Notice {
            schema_version: Notice::SCHEMA_VERSION,
            level: match finding.level {
                LintLevel::Warning => NoticeLevel::Warning,
                LintLevel::Error => NoticeLevel::Error,
            },
            code: Some(finding.code.clone()),
            message: diagnostics::finding_message(finding),
            remediation: finding.recommendation.clone(),
        });
    }
    if show_limitations && verbose() && !report.limitations.is_empty() {
        diagnostics::notice(format!(
            "Static analysis: {}; use lint --format json for affected services, fields and recommendations. Unknowns are not passed checks.",
            diagnostics::limitation_categories(report.limitations.len())
        ));
    }
}

/// `Preflight: blocked (1 blocker, 1 warning, 2 expected on this node, 9 passed)`.
fn verdict_line(title: &str, summary: &ReportSummary, style: &StyleContext) -> String {
    let verdict = if summary.blockers > 0 {
        style.danger("blocked")
    } else if summary.actionable_warnings > 0 {
        style.warning("warnings")
    } else {
        style.success("ready")
    };
    let mut counts = Vec::new();
    if summary.blockers > 0 {
        counts.push(count_noun(summary.blockers, "blocker", "blockers"));
    }
    if summary.actionable_warnings > 0 {
        counts.push(count_noun(
            summary.actionable_warnings,
            "warning",
            "warnings",
        ));
    }
    if summary.contextual_warnings > 0 {
        counts.push(format!(
            "{} expected on this node",
            summary.contextual_warnings
        ));
    }
    counts.push(format!("{} passed", summary.passed_checks));
    format!(
        "{} {verdict} ({})",
        style.heading(&format!("{title}:")),
        counts.join(", ")
    )
}

/// `1 check`, `2 checks`.
fn count_noun(count: usize, singular: &str, plural: &str) -> String {
    format!("{count} {}", if count == 1 { singular } else { plural })
}

fn render_section(
    lines: &mut Vec<String>,
    style: &StyleContext,
    title: &str,
    items: &[Item],
    mark: &str,
) {
    if items.is_empty() {
        return;
    }

    if !lines.is_empty() {
        lines.push(String::new());
    }
    lines.push(style.heading(&format!("{title}:")));
    for item in items {
        lines.push(format!("{mark} {}", item.message));
        if let Some(remediation) = &item.remediation {
            lines.push(format!("  {} {remediation}", style.muted("fix:")));
        }
    }
}

/// Writes a command's final error to stderr exactly once: one NDJSON object
/// when the active notice format is JSON (`--format json`), one summary line
/// for failures whose details were already shown, a Miette diagnostic for
/// spec errors, and plain `error:`/`caused by:` lines otherwise. Child exit
/// statuses passed through from `run`/`alloc`/`shell` stay silent.
pub(crate) fn report_cli_error(error: anyhow::Error, exit_code: i32) {
    let json_mode = diagnostics::current_notice_format() == NoticeFormat::Json;
    if let Some(text) = render_cli_error(error, json_mode, exit_code, &StyleContext::stderr()) {
        let mut stderr = io::stderr();
        let _ = stderr.write_all(text.as_bytes());
        let _ = stderr.flush();
    }
}

/// The final error line(s) for a failed command, or `None` when nothing should
/// be printed (a child process's exit status passed through verbatim).
fn render_cli_error(
    error: anyhow::Error,
    json_mode: bool,
    exit_code: i32,
    style: &StyleContext,
) -> Option<String> {
    if error.downcast_ref::<ExitCodeError>().is_some() {
        return None;
    }
    if json_mode {
        let line = serde_json::to_string(&CliErrorNotice::new(&error, exit_code))
            .unwrap_or_else(|_| format!("error: {error}"));
        return Some(format!("{line}\n"));
    }
    if let Some(interrupted) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<crate::interrupt::InterruptedError>())
    {
        return Some(format!(
            "{} {interrupted}\n",
            style.warning(style.glyph_warn())
        ));
    }
    let error_label = style.danger("error:");
    if crate::exit::is_already_reported(&error) {
        return Some(format!("{error_label} {error}\n"));
    }
    if let Some(spec_error) = error.downcast_ref::<SpecError>() {
        let code = miette::Diagnostic::code(spec_error)
            .map(|code| format!("  {}\n", style.muted(&format!("code: {code}"))))
            .unwrap_or_default();
        let report = miette::Report::new(CliError {
            error,
            show_code: false,
        });
        return Some(format!("{report:?}\n{code}"));
    }
    let mut text = format!("{error_label} {error}\n");
    for cause in distinct_causes(&error) {
        text.push_str(&format!("  {} {cause}\n", style.muted("caused by:")));
    }
    Some(text)
}

/// The error chain below the top-level message, skipping a cause that only
/// repeats the message above it (as [`crate::exit::already_reported`] does).
fn distinct_causes(error: &anyhow::Error) -> Vec<String> {
    let mut previous = error.to_string();
    let mut causes = Vec::new();
    for cause in error.chain().skip(1) {
        let message = cause.to_string();
        if message != previous {
            causes.push(message.clone());
        }
        previous = message;
    }
    causes
}

/// The `--format json` final error: one NDJSON object on stderr that shares
/// the notice stream's `schema_version`/`level`/`code`/`message`/`remediation`
/// fields and adds the process `exit_code`.
#[derive(Debug, Serialize)]
struct CliErrorNotice {
    schema_version: u32,
    level: NoticeLevel,
    code: String,
    message: String,
    remediation: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    causes: Vec<String>,
    exit_code: i32,
}

impl CliErrorNotice {
    fn new(error: &anyhow::Error, exit_code: i32) -> Self {
        let spec_error = error.downcast_ref::<SpecError>();
        let code = spec_error
            .and_then(miette::Diagnostic::code)
            .map(|code| code.to_string())
            .unwrap_or_else(|| {
                match crate::exit::classify(error) {
                    ExitCode::Usage => "hpc_compose::usage",
                    ExitCode::Environment => "hpc_compose::environment",
                    ExitCode::Lint => "hpc_compose::lint",
                    ExitCode::Interrupted => "hpc_compose::interrupted",
                    ExitCode::Success | ExitCode::General => "hpc_compose::error",
                }
                .to_string()
            });
        Self {
            schema_version: Notice::SCHEMA_VERSION,
            level: NoticeLevel::Error,
            code,
            message: error.to_string(),
            remediation: spec_error
                .and_then(miette::Diagnostic::help)
                .map(|help| help.to_string()),
            causes: distinct_causes(error),
            exit_code,
        }
    }
}

/// Initializes tracing and registers the styled stderr notice sink. `RUST_LOG`
/// wins; otherwise `--debug` and repeatable `--verbose` choose a conservative
/// default filter.
pub(crate) fn init_logging(verbose: u8, debug: bool) {
    diagnostics::register_notice_sink(emit_styled_notice);
    VERBOSE_OUTPUT.with(|cell| cell.set(verbose > 0 || debug));
    let default_filter = if debug || verbose > 1 {
        "hpc_compose=debug"
    } else if verbose > 0 {
        "hpc_compose=info"
    } else {
        "warn"
    };
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .without_time()
        .try_init();
}

/// Whether this run was started with `-v`, for text output whose command does
/// not otherwise handle verbosity.
pub(crate) fn verbose() -> bool {
    VERBOSE_OUTPUT.with(Cell::get)
}

#[cfg(test)]
impl Report {
    /// Renders the report as a `Preflight` report for stderr (tests).
    pub(crate) fn render(&self) -> String {
        render_report_with_style("Preflight", self, false, &StyleContext::stderr())
    }

    /// Renders the report as a `Preflight` report with passed checks listed
    /// (tests).
    pub(crate) fn render_verbose(&self) -> String {
        render_report_with_style("Preflight", self, true, &StyleContext::stderr())
    }
}

fn emit_styled_notice(notice: Notice) {
    match diagnostics::current_notice_format() {
        NoticeFormat::Text => {
            let _ = io::stderr()
                .write_all(render_text_notice(&notice, &StyleContext::stderr()).as_bytes());
        }
        NoticeFormat::Json => match serde_json::to_string(&notice) {
            Ok(line) => {
                let _ = writeln!(io::stderr(), "{line}");
            }
            Err(_) => {
                let _ = writeln!(io::stderr(), "{}: {}", notice.level, notice.message);
            }
        },
    }
}

/// Renders a text notice: only the `level:` prefix carries color.
fn render_text_notice(notice: &Notice, style: &StyleContext) -> String {
    let prefix = format!("{}:", notice.level);
    let prefix = match notice.level {
        NoticeLevel::Error => style.danger(&prefix),
        NoticeLevel::Warning => style.warning(&prefix),
        NoticeLevel::Notice => style.info(&prefix),
    };
    let mut text = format!("{prefix} {}\n", notice.message);
    if let Some(remediation) = &notice.remediation {
        text.push_str(&format!("  {} {remediation}\n", style.muted("help:")));
    }
    text
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::PathBuf;

    use miette::{GraphicalReportHandler, GraphicalTheme};

    use super::*;
    use crate::findings::LintFinding;
    use crate::spec_error::SpecError;

    fn render_cli_report(report: &miette::Report) -> String {
        let mut rendered = String::new();
        GraphicalReportHandler::new_themed(GraphicalTheme::unicode_nocolor())
            .with_width(200)
            .render_report(&mut rendered, report.as_ref())
            .expect("render diagnostic");
        rendered
    }

    fn source_chain(report: &miette::Report) -> Vec<String> {
        let mut sources = Vec::new();
        let mut source = report.source();
        while let Some(error) = source {
            sources.push(error.to_string());
            source = error.source();
        }
        sources
    }

    #[test]
    fn cli_error_report_preserves_spec_metadata_source_chain_and_rendered_bytes() {
        let report = cli_error_report(
            anyhow::Error::from(SpecError::LoadFailed {
                path: PathBuf::from("missing.yaml"),
                source: io::Error::new(io::ErrorKind::NotFound, "missing file").into(),
            })
            .context("while loading the compose file"),
        );

        assert_eq!(report.to_string(), "while loading the compose file");
        assert_eq!(
            source_chain(&report),
            vec![
                "failed to load compose spec from missing.yaml",
                "missing file",
            ]
        );
        assert_eq!(
            report.code().expect("diagnostic code").to_string(),
            "hpc_compose::spec::load_failed"
        );
        assert_eq!(
            report.help().expect("help text").to_string(),
            "Ensure the file exists and contains valid YAML. Run `hpc-compose schema` to see the expected structure."
        );
        assert!(report.source_code().is_none());
        assert!(report.labels().is_none());
        assert_eq!(
            render_cli_report(&report),
            concat!(
                "hpc_compose::spec::load_failed\n",
                "\n",
                "  × while loading the compose file\n",
                "  ├─▶ failed to load compose spec from missing.yaml\n",
                "  ╰─▶ missing file\n",
                "  help: Ensure the file exists and contains valid YAML. Run `hpc-compose schema` to see the expected structure.\n",
            )
        );
    }

    #[test]
    fn cli_error_report_preserves_generic_fallback_and_rendered_bytes() {
        let report = cli_error_report(anyhow::anyhow!("plain failure"));

        assert_eq!(report.to_string(), "plain failure");
        assert!(source_chain(&report).is_empty());
        assert_eq!(
            report.code().expect("generic code").to_string(),
            "hpc_compose::error"
        );
        assert!(report.help().is_none());
        assert!(report.source_code().is_none());
        assert!(report.labels().is_none());
        assert_eq!(
            render_cli_report(&report),
            "hpc_compose::error\n\n  × plain failure\n"
        );
    }

    fn sample_report() -> Report {
        Report {
            items: vec![
                Item::ok("fine"),
                Item::warn("warn", "fix"),
                Item::contextual(
                    "metrics collector 'gpu' requires nvidia-smi",
                    "Install nvidia-smi on compute nodes",
                ),
                Item::error("boom", "repair"),
            ],
            ..Report::default()
        }
    }

    #[test]
    fn report_rendering_leads_with_a_verdict_and_groups_by_severity() {
        let report = sample_report();
        let macos_note = if crate::platform::is_macos() {
            "\nnote: macOS is an authoring-only platform; missing Slurm/Enroot runtime tools are expected here. Run from a Linux Slurm login node."
        } else {
            ""
        };
        let ascii = StyleContext::plain();
        let verdict =
            "Preflight: blocked (1 blocker, 1 warning, 1 expected on this node, 1 passed)";
        let body = "Blockers:\nx boom\n  fix: repair\n\nWarnings to review:\n! warn\n  fix: fix\n\nExpected on this node:\n- metrics collector 'gpu' requires nvidia-smi\n  fix: Install nvidia-smi on compute nodes";
        assert_eq!(
            render_report_with_style("Preflight", &report, false, &ascii),
            format!("{verdict}{macos_note}\n\n{body}\n\nPassed: 1 check")
        );
        // Verbose lists passed checks and repeats the verdict at the bottom.
        assert_eq!(
            render_report_with_style("Preflight", &report, true, &ascii),
            format!("{verdict}{macos_note}\n\n{body}\n\nPassed checks:\n+ fine\n{verdict}")
        );
        assert!(!render_report_with_style("Preflight", &report, false, &ascii).ends_with('\n'));
        assert_eq!(
            render_report_with_style("Preflight", &Report::default(), false, &ascii),
            ""
        );

        // UTF-8 terminals swap in equal-width glyphs; nothing else changes.
        let unicode = render_report_with_style(
            "Preflight",
            &report,
            true,
            &StyleContext::for_test(false, true),
        );
        assert!(unicode.contains("\n\u{2717} boom\n"), "{unicode}");
        assert!(unicode.contains("\n\u{2713} fine\n"), "{unicode}");

        // With color, only the verdict word, headings, and marks are styled:
        // item sentences and fixes stay plain.
        let colored = render_report_with_style(
            "Doctor",
            &report,
            false,
            &StyleContext::for_test(true, false),
        );
        assert!(
            colored.starts_with("\u{1b}[1mDoctor:\u{1b}[0m \u{1b}[31mblocked\u{1b}[39m (1 blocker, 1 warning, 1 expected on this node, 1 passed)"),
            "{colored:?}"
        );
        assert!(
            colored.contains("\n\u{1b}[31mx\u{1b}[39m boom\n  \u{1b}[2mfix:\u{1b}[0m repair\n"),
            "{colored:?}"
        );
        assert!(
            colored.ends_with("\n\u{1b}[1mPassed:\u{1b}[0m 1 check"),
            "{colored:?}"
        );
    }

    #[test]
    fn report_verdicts_and_counts_use_proper_plurals_and_limitations() {
        let ascii = StyleContext::plain();
        let ready = Report {
            items: vec![Item::ok("a"), Item::ok("b")],
            ..Report::default()
        };
        assert_eq!(
            render_report_with_style("Doctor", &ready, false, &ascii),
            "Doctor: ready (2 passed)\n\nPassed: 2 checks"
        );
        let warnings = Report {
            items: vec![
                Item::warn("w1", "f1"),
                Item::warn("w2", "f2"),
                Item::contextual("c1", "expected"),
            ],
            limitations: vec!["one".into()],
            ..Report::default()
        };
        let rendered = render_report_with_style("Preflight", &warnings, false, &ascii);
        assert!(
            rendered.starts_with(
                "Preflight: warnings (2 warnings, 1 expected on this node, 0 passed)\n"
            ),
            "{rendered}"
        );
        assert!(rendered.ends_with("\nPassed: 0 checks"), "{rendered}");
        assert!(!rendered.contains("Limitations:"));
        // Verbose output lists limitations and does not repeat the verdict when passed == 0.
        let verbose_text = render_report_with_style("Preflight", &warnings, true, &ascii);
        assert!(
            verbose_text.contains(
                "Limitations: 1 category of undetermined comparisons, not counted as passed.\n- one"
            ),
            "{verbose_text}"
        );
        assert_eq!(
            verbose_text.matches("Preflight: warnings").count(),
            1,
            "{verbose_text}"
        );
    }

    #[test]
    fn generic_cli_errors_render_plain_error_and_caused_by_lines() {
        let error = anyhow::anyhow!("connection refused")
            .context("failed to query squeue")
            .context("status failed");
        assert_eq!(
            render_cli_error(error, false, 1, &StyleContext::plain()).as_deref(),
            Some(
                "error: status failed\n  caused by: failed to query squeue\n  caused by: connection refused\n"
            )
        );
        let colored = render_cli_error(
            anyhow::anyhow!("plain failure"),
            false,
            1,
            &StyleContext::for_test(true, false),
        );
        assert_eq!(
            colored.as_deref(),
            Some("\u{1b}[31merror:\u{1b}[39m plain failure\n")
        );
    }

    #[test]
    fn already_reported_errors_render_one_summary_line() {
        let lint = crate::exit::already_reported(crate::exit::LintFindingsError::new(2, 0));
        assert_eq!(
            render_cli_error(lint, false, 4, &StyleContext::plain()).as_deref(),
            Some("error: lint found 2 warnings; pass --allow-warnings to allow warnings\n")
        );
        let preflight = crate::exit::already_reported(crate::exit::EnvironmentError::new(
            "preflight failed; fix the reported errors before submission",
        ));
        let rendered = render_cli_error(preflight, false, 3, &StyleContext::plain())
            .expect("rendered preflight failure");
        assert_eq!(
            rendered,
            "error: preflight failed; fix the reported errors before submission\n"
        );
        assert!(!rendered.contains("hpc_compose::error"));
    }

    #[test]
    fn child_exit_status_is_silent_and_interruptions_get_one_line() {
        assert!(
            render_cli_error(
                crate::exit::ExitCodeError(7).into(),
                false,
                7,
                &StyleContext::plain()
            )
            .is_none()
        );
        assert!(
            render_cli_error(
                crate::exit::ExitCodeError(7).into(),
                true,
                7,
                &StyleContext::plain()
            )
            .is_none()
        );
        let interrupted = anyhow::Error::from(crate::interrupt::InterruptedError::new(
            "queue wait",
            "job keeps running",
        ));
        let rendered = render_cli_error(interrupted, false, 130, &StyleContext::plain())
            .expect("interrupt line");
        assert!(rendered.starts_with("! "), "{rendered}");
        assert_eq!(rendered.lines().count(), 1, "{rendered}");
    }

    #[test]
    fn spec_errors_keep_the_rich_miette_diagnostic() {
        let error = anyhow::Error::from(SpecError::MissingServices);
        let rendered =
            render_cli_error(error, false, 2, &StyleContext::plain()).expect("spec diagnostic");
        assert!(!rendered.starts_with("error:"), "{rendered}");
        // The message leads and the stable code closes the text.
        let lines: Vec<&str> = rendered.trim().lines().collect();
        assert!(lines[0].contains("services"), "{rendered}");
        assert!(
            lines[lines.len() - 1].contains("code: hpc_compose::spec::"),
            "{rendered}"
        );
    }

    #[test]
    fn json_mode_emits_one_ndjson_error_object_with_the_exit_code() {
        let usage = anyhow::Error::from(crate::exit::UsageError::new("bad flag combination"));
        let line = render_cli_error(usage, true, 2, &StyleContext::plain()).expect("json line");
        assert_eq!(
            line,
            "{\"schema_version\":1,\"level\":\"error\",\"code\":\"hpc_compose::usage\",\"message\":\"bad flag combination\",\"remediation\":null,\"exit_code\":2}\n"
        );

        let spec = anyhow::Error::from(SpecError::LoadFailed {
            path: PathBuf::from("missing.yaml"),
            source: io::Error::new(io::ErrorKind::NotFound, "missing file").into(),
        });
        let line = render_cli_error(spec, true, 2, &StyleContext::plain()).expect("json line");
        assert_eq!(line.lines().count(), 1, "{line}");
        let value: serde_json::Value = serde_json::from_str(&line).expect("valid JSON");
        assert_eq!(value["code"], "hpc_compose::spec::load_failed");
        assert_eq!(
            value["message"],
            "failed to load compose spec from missing.yaml"
        );
        assert_eq!(value["causes"][0], "missing file");
        assert!(
            value["remediation"]
                .as_str()
                .is_some_and(|help| help.contains("hpc-compose schema"))
        );
        assert_eq!(value["exit_code"], 2);

        // Already-reported summaries do not repeat their own message as a cause.
        let lint = crate::exit::already_reported(crate::exit::LintFindingsError::new(1, 0));
        let value: serde_json::Value = serde_json::from_str(
            &render_cli_error(lint, true, 4, &StyleContext::plain()).expect("json line"),
        )
        .expect("valid JSON");
        assert_eq!(value["code"], "hpc_compose::lint");
        assert!(value.get("causes").is_none(), "{value}");
        assert_eq!(value["exit_code"], 4);
    }

    #[test]
    fn text_notices_color_only_the_level_prefix_and_help_label() {
        let warning = Notice {
            schema_version: Notice::SCHEMA_VERSION,
            level: NoticeLevel::Warning,
            code: None,
            message: "cache dir is not shared".into(),
            remediation: Some("set slurm.cache_dir".into()),
        };
        assert_eq!(
            render_text_notice(&warning, &StyleContext::plain()),
            "warning: cache dir is not shared\n  help: set slurm.cache_dir\n"
        );
        assert_eq!(
            render_text_notice(&warning, &StyleContext::for_test(true, true)),
            "\u{1b}[33mwarning:\u{1b}[39m cache dir is not shared\n  \u{1b}[2mhelp:\u{1b}[0m set slurm.cache_dir\n"
        );
        let error = Notice {
            level: NoticeLevel::Error,
            remediation: None,
            ..warning.clone()
        };
        assert_eq!(
            render_text_notice(&error, &StyleContext::for_test(true, false)),
            "\u{1b}[31merror:\u{1b}[39m cache dir is not shared\n"
        );
        let notice = Notice {
            level: NoticeLevel::Notice,
            remediation: None,
            ..warning
        };
        assert_eq!(
            render_text_notice(&notice, &StyleContext::for_test(true, false)),
            "\u{1b}[36mnotice:\u{1b}[39m cache dir is not shared\n"
        );
    }

    #[test]
    fn emit_report_notices_handles_error_findings_and_verbose_limitations() {
        let report = Report {
            items: vec![],
            static_findings: vec![LintFinding {
                code: "HPC999".into(),
                level: LintLevel::Error,
                service: None,
                field: None,
                message: "fatal static issue".into(),
                recommendation: Some("fix it".into()),
                fix: None,
            }],
            limitations: vec!["external script".into()],
            limitation_details: vec![],
        };
        init_logging(1, false);
        assert!(verbose());
        emit_report_notices(&report, true);
        init_logging(0, false);
        assert!(!verbose());
    }
}
