//! Shared diagnostic findings model used by both [`crate::preflight`] and
//! [`crate::cluster`].
//!
//! These types are the common vocabulary for "a list of severity-tagged
//! findings with optional remediation". Hosting them here (rather than in
//! `preflight`) lets `cluster` build reports without depending on `preflight`,
//! breaking the former `cluster` <-> `preflight` import cycle. Grouping lives
//! with the model, while a private presentation child owns terminal rendering,
//! notice emission, and final CLI error rendering. `preflight` re-exports the
//! report types so existing paths keep working.

mod presentation;

use serde::Serialize;

use crate::findings::{AnalysisLimitation, LintFinding, LintLevel};

/// Severity level for one diagnostic finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Level {
    /// The check passed.
    Ok,
    /// The check found a non-fatal issue worth surfacing.
    Warn,
    /// The check found a blocking issue.
    Error,
}

/// One diagnostic finding.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct Item {
    pub level: Level,
    /// Marks a warning as expected where the command runs (for example a GPU
    /// tool missing on a login node). Contextual warnings are grouped apart
    /// from warnings the user should act on; the flag is set by the check
    /// that produced the item, never inferred from its message.
    #[serde(skip)]
    pub contextual: bool,
    pub message: String,
    pub remediation: Option<String>,
}

impl Item {
    /// A passed check.
    #[must_use]
    pub(crate) fn ok(message: impl Into<String>) -> Self {
        Self {
            level: Level::Ok,
            contextual: false,
            message: message.into(),
            remediation: None,
        }
    }

    /// A warning the user should review.
    #[must_use]
    pub(crate) fn warn(message: impl Into<String>, remediation: impl Into<String>) -> Self {
        Self {
            level: Level::Warn,
            contextual: false,
            message: message.into(),
            remediation: Some(remediation.into()),
        }
    }

    /// A warning that is expected where the command runs.
    #[must_use]
    pub(crate) fn contextual(message: impl Into<String>, remediation: impl Into<String>) -> Self {
        Self {
            contextual: true,
            ..Self::warn(message, remediation)
        }
    }

    /// A blocking failure.
    #[must_use]
    pub(crate) fn error(message: impl Into<String>, remediation: impl Into<String>) -> Self {
        Self {
            level: Level::Error,
            ..Self::warn(message, remediation)
        }
    }
}

/// A flat diagnostic report before items are grouped for display.
#[derive(Debug, Clone, Default, Serialize, schemars::JsonSchema)]
pub(crate) struct Report {
    pub items: Vec<Item>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub static_findings: Vec<LintFinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limitations: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limitation_details: Vec<AnalysisLimitation>,
}

/// Count summary for a grouped preflight report.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct ReportSummary {
    pub blockers: usize,
    pub actionable_warnings: usize,
    pub contextual_warnings: usize,
    pub passed_checks: usize,
}

/// Preflight report grouped into blockers, warnings, and passes.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct GroupedReport {
    pub summary: ReportSummary,
    pub blockers: Vec<Item>,
    pub actionable_warnings: Vec<Item>,
    pub contextual_warnings: Vec<Item>,
    pub passed_checks: Vec<Item>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub static_findings: Vec<LintFinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limitations: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limitation_details: Vec<AnalysisLimitation>,
}

impl Report {
    /// Returns `true` when the report contains at least one blocking error.
    pub(crate) fn has_errors(&self) -> bool {
        self.items.iter().any(|item| item.level == Level::Error)
            || self
                .static_findings
                .iter()
                .any(|finding| finding.level == LintLevel::Error)
    }

    /// Returns `true` when the report contains at least one warning.
    pub(crate) fn has_warnings(&self) -> bool {
        self.items.iter().any(|item| item.level == Level::Warn)
            || self
                .static_findings
                .iter()
                .any(|finding| finding.level == LintLevel::Warning)
    }

    /// Renders the report as a `Preflight` report for stderr (tests).
    #[cfg(test)]
    pub(crate) fn render(&self) -> String {
        self.render_with_style("Preflight", false, &crate::term::StyleContext::stderr())
    }

    /// Renders the report as a `Preflight` report with passed checks listed
    /// (tests).
    #[cfg(test)]
    pub(crate) fn render_verbose(&self) -> String {
        self.render_with_style("Preflight", true, &crate::term::StyleContext::stderr())
    }

    /// Renders the grouped report under `title` (`Preflight`, `Doctor`, ...):
    /// a one-line verdict, then blockers, warnings to review, items expected
    /// on this node, and the passed-check count. Returns an empty string for
    /// an empty report.
    pub(crate) fn render_with_style(
        &self,
        title: &str,
        verbose: bool,
        style: &crate::term::StyleContext,
    ) -> String {
        presentation::render_report_with_style(title, self, verbose, style)
    }

    /// Returns `true` when rendering would print nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.items.is_empty() && self.static_findings.is_empty() && self.limitations.is_empty()
    }

    /// Returns a grouped representation used by CLI and JSON output.
    pub(crate) fn grouped(&self) -> GroupedReport {
        let mut blockers = Vec::new();
        let mut actionable_warnings = Vec::new();
        let mut contextual_warnings = Vec::new();
        let mut passed_checks = Vec::new();

        for item in &self.items {
            match item.level {
                Level::Error => blockers.push(item.clone()),
                Level::Warn if item.contextual => contextual_warnings.push(item.clone()),
                Level::Warn => actionable_warnings.push(item.clone()),
                Level::Ok => passed_checks.push(item.clone()),
            }
        }

        for finding in &self.static_findings {
            let item = Item {
                level: match finding.level {
                    LintLevel::Warning => Level::Warn,
                    LintLevel::Error => Level::Error,
                },
                contextual: false,
                message: finding_message(finding),
                remediation: finding.recommendation.clone(),
            };
            match finding.level {
                LintLevel::Warning => actionable_warnings.push(item),
                LintLevel::Error => blockers.push(item),
            }
        }

        GroupedReport {
            summary: ReportSummary {
                blockers: blockers.len(),
                actionable_warnings: actionable_warnings.len(),
                contextual_warnings: contextual_warnings.len(),
                passed_checks: passed_checks.len(),
            },
            blockers,
            actionable_warnings,
            contextual_warnings,
            passed_checks,
            static_findings: self.static_findings.clone(),
            limitations: self.limitations.clone(),
            limitation_details: self.limitation_details.clone(),
        }
    }
}

fn finding_message(finding: &LintFinding) -> String {
    match &finding.field {
        Some(field) => format!("{}: {} (field: {field})", finding.code, finding.message),
        None => format!("{}: {}", finding.code, finding.message),
    }
}

/// Emits static findings and host blockers on stderr without disturbing stdout.
pub(crate) fn emit_report_notices(report: &Report, show_limitations: bool) {
    for item in report
        .items
        .iter()
        .filter(|item| item.level == Level::Error)
    {
        emit(Notice {
            schema_version: Notice::SCHEMA_VERSION,
            level: "error",
            code: None,
            message: item.message.clone(),
            remediation: item.remediation.clone(),
        });
    }
    for finding in &report.static_findings {
        emit(Notice {
            schema_version: Notice::SCHEMA_VERSION,
            level: match finding.level {
                LintLevel::Warning => "warning",
                LintLevel::Error => "error",
            },
            code: Some(finding.code.clone()),
            message: finding_message(finding),
            remediation: finding.recommendation.clone(),
        });
    }
    if show_limitations && presentation::is_verbose() && !report.limitations.is_empty() {
        notice(format!(
            "Static analysis: {}; use lint --format json for affected services, fields and recommendations. Unknowns are not passed checks.",
            limitation_categories(report.limitations.len())
        ));
    }
}

/// `1 limitation category`, `3 limitation categories`.
pub(crate) fn limitation_categories(count: usize) -> String {
    if count == 1 {
        "1 limitation category".to_string()
    } else {
        format!("{count} limitation categories")
    }
}

/// How user-facing notices should be written to stderr.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoticeFormat {
    /// Human-readable text such as `warning: ...`.
    Text,
    /// One JSON object per line for commands whose stdout is machine-readable.
    Json,
}

/// One user-facing notice emitted on stderr.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct Notice {
    pub schema_version: u32,
    pub level: &'static str,
    pub code: Option<String>,
    pub message: String,
    pub remediation: Option<String>,
}

impl Notice {
    /// Output contract version for JSON-line diagnostic notices.
    pub(crate) const SCHEMA_VERSION: u32 = 1;

    /// Builds a warning notice.
    #[must_use]
    pub(crate) fn warning(message: impl Into<String>) -> Self {
        Self {
            schema_version: Self::SCHEMA_VERSION,
            level: "warning",
            code: None,
            message: message.into(),
            remediation: None,
        }
    }

    /// Builds an informational notice.
    #[must_use]
    pub(crate) fn informational(message: impl Into<String>) -> Self {
        Self {
            schema_version: Self::SCHEMA_VERSION,
            level: "notice",
            code: None,
            message: message.into(),
            remediation: None,
        }
    }

    /// Adds a stable code to the notice.
    #[must_use]
    pub(crate) fn with_code(mut self, code: &'static str) -> Self {
        self.code = Some(code.to_string());
        self
    }
}

/// Initializes tracing. `RUST_LOG` wins; otherwise `--debug` and repeatable
/// `--verbose` choose a conservative default filter.
pub(crate) fn init_logging(verbose: u8, debug: bool) {
    presentation::init_logging(verbose, debug);
}

/// Installs the Miette renderer before any CLI error is captured so explicit
/// color and limited-Unicode policies also govern runtime diagnostics.
pub(crate) fn install_miette_handler() {
    presentation::install_miette_handler();
}

/// Converts a CLI failure into a Miette report while preserving structured
/// spec diagnostics and assigning a stable code to generic failures.
#[cfg(test)]
pub(crate) fn cli_error_report(error: anyhow::Error) -> miette::Report {
    presentation::cli_error_report(error)
}

/// Writes a command's final error to stderr exactly once: one NDJSON object
/// when the active notice format is JSON (`--format json`), one summary line
/// for failures whose details were already shown, a Miette diagnostic for
/// spec errors, and plain `error:`/`caused by:` lines otherwise. Child exit
/// statuses passed through from `run`/`alloc`/`shell` stay silent.
pub(crate) fn report_cli_error(error: anyhow::Error, exit_code: i32) {
    let json_mode = current_notice_format() == NoticeFormat::Json;
    if let Some(text) = presentation::render_cli_error(
        error,
        json_mode,
        exit_code,
        &crate::term::StyleContext::stderr(),
    ) {
        let mut stderr = std::io::stderr();
        let _ = std::io::Write::write_all(&mut stderr, text.as_bytes());
        let _ = std::io::Write::flush(&mut stderr);
    }
}

/// Returns the notice format active on this thread.
pub(crate) fn current_notice_format() -> NoticeFormat {
    presentation::current_notice_format()
}

/// Sets how subsequent user-facing notices are emitted by this thread.
pub(crate) fn set_notice_format(format: NoticeFormat) {
    presentation::set_notice_format(format);
}

/// Whether this run was started with `-v`, for text output whose command does
/// not otherwise handle verbosity.
pub(crate) fn verbose() -> bool {
    presentation::is_verbose()
}

/// Emits a warning notice to stderr using the active notice format.
pub(crate) fn warn(message: impl Into<String>) {
    emit(Notice::warning(message));
}

/// Emits a warning notice with a stable machine-readable code.
pub(crate) fn warn_with_code(code: &'static str, message: impl Into<String>) {
    emit(Notice::warning(message).with_code(code));
}

/// Emits an informational notice to stderr using the active notice format.
pub(crate) fn notice(message: impl Into<String>) {
    emit(Notice::informational(message));
}

/// Emits an informational notice with a stable machine-readable code.
pub(crate) fn notice_with_code(code: &'static str, message: impl Into<String>) {
    emit(Notice::informational(message).with_code(code));
}

/// Emits a full notice to stderr using the active notice format.
pub(crate) fn emit(notice: Notice) {
    presentation::emit_notice(notice);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_static_checks_are_non_failing_and_never_counted_as_passes() {
        let mut report = Report {
            limitations: vec![
                "CPU demand is undetermined because a task count is inherited.".into(),
            ],
            ..Report::default()
        };
        assert!(!report.has_errors());
        assert!(!report.has_warnings());
        assert_eq!(report.grouped().summary.passed_checks, 0);
        assert!(!report.render().contains("Limitations:"));
        assert!(!report.render().contains("task count is inherited"));
        assert!(
            report
                .render_verbose()
                .contains("1 category of undetermined comparisons")
        );
        assert!(report.render_verbose().contains("task count is inherited"));

        report.static_findings.push(LintFinding::warning(
            "HPC012",
            "OpenMP threads exceed the declared CPU request.",
            Some("trainer".into()),
            Some("services.trainer.environment.OMP_NUM_THREADS".into()),
            "Review the thread count.",
        ));
        assert!(report.has_warnings());
        assert!(!report.has_errors());
        let grouped = report.grouped();
        assert_eq!(grouped.summary.actionable_warnings, 1);
        assert_eq!(grouped.summary.passed_checks, 0);
        assert_eq!(grouped.actionable_warnings.len(), 1);
        assert_eq!(grouped.static_findings[0].code, "HPC012");
        assert_eq!(report.render().matches("HPC012").count(), 1);
        let json = serde_json::to_value(&grouped).expect("report JSON");
        assert_eq!(json["static_findings"][0]["service"], "trainer");
        assert_eq!(json["limitations"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn contextual_flag_not_message_text_decides_the_warning_group() {
        let report = Report {
            items: vec![
                Item::contextual("nvidia-smi not found", "expected on a login node"),
                // A message that used to match a contextual prefix stays
                // actionable unless its check marks it contextual.
                Item::warn("metrics collector 'gpu' is misconfigured", "fix it"),
                Item {
                    contextual: true,
                    ..Item::error("contextual flag never demotes a blocker", "repair")
                },
                Item {
                    contextual: true,
                    ..Item::ok("contextual flag never hides a passed check")
                },
            ],
            ..Report::default()
        };
        let grouped = report.grouped();
        assert_eq!(grouped.summary.contextual_warnings, 1);
        assert_eq!(
            grouped.contextual_warnings[0].message,
            "nvidia-smi not found"
        );
        assert_eq!(grouped.summary.actionable_warnings, 1);
        assert_eq!(grouped.summary.blockers, 1);
        assert_eq!(grouped.summary.passed_checks, 1);
        // The flag is presentation-only and never serialized.
        let json = serde_json::to_value(&grouped.contextual_warnings[0]).expect("item JSON");
        assert!(json.get("contextual").is_none(), "{json}");
    }

    #[test]
    fn grouped_report_serialization_preserves_warning_families_and_item_fields() {
        let report = Report {
            items: vec![
                Item {
                    level: Level::Error,
                    contextual: false,
                    message: "blocking check".into(),
                    remediation: Some("repair it".into()),
                },
                Item {
                    level: Level::Warn,
                    contextual: false,
                    message: "actionable check".into(),
                    remediation: Some("act on it".into()),
                },
                Item {
                    level: Level::Warn,
                    contextual: true,
                    message: "neither /etc/slurm/task_prolog.hk nor /etc/slurm/task_prolog exists"
                        .into(),
                    remediation: None,
                },
                Item {
                    level: Level::Warn,
                    contextual: true,
                    message: "site Pyxis helper path is /opt/site/pyxis".into(),
                    remediation: Some("check the site helper".into()),
                },
                Item {
                    level: Level::Warn,
                    contextual: true,
                    message: "metrics collector nvidia-smi not found on host".into(),
                    remediation: None,
                },
                Item {
                    level: Level::Ok,
                    contextual: false,
                    message: "passing check".into(),
                    remediation: None,
                },
            ],
            ..Report::default()
        };

        let serialized = serde_json::to_string_pretty(&report.grouped()).expect("grouped JSON");
        assert_eq!(
            serialized,
            r#"{
  "summary": {
    "blockers": 1,
    "actionable_warnings": 1,
    "contextual_warnings": 3,
    "passed_checks": 1
  },
  "blockers": [
    {
      "level": "error",
      "message": "blocking check",
      "remediation": "repair it"
    }
  ],
  "actionable_warnings": [
    {
      "level": "warn",
      "message": "actionable check",
      "remediation": "act on it"
    }
  ],
  "contextual_warnings": [
    {
      "level": "warn",
      "message": "neither /etc/slurm/task_prolog.hk nor /etc/slurm/task_prolog exists",
      "remediation": null
    },
    {
      "level": "warn",
      "message": "site Pyxis helper path is /opt/site/pyxis",
      "remediation": "check the site helper"
    },
    {
      "level": "warn",
      "message": "metrics collector nvidia-smi not found on host",
      "remediation": null
    }
  ],
  "passed_checks": [
    {
      "level": "ok",
      "message": "passing check",
      "remediation": null
    }
  ]
}"#
        );
    }

    #[test]
    fn notice_serialization_preserves_exact_compact_contract() {
        let warning = Notice::warning("cache unavailable");
        assert_eq!(
            serde_json::to_string(&warning).expect("warning JSON"),
            r#"{"schema_version":1,"level":"warning","code":null,"message":"cache unavailable","remediation":null}"#
        );

        let mut coded = Notice::informational("cache restored").with_code("cache_ready");
        coded.remediation = Some("retry the command".into());
        assert_eq!(
            serde_json::to_string(&coded).expect("coded notice JSON"),
            r#"{"schema_version":1,"level":"notice","code":"cache_ready","message":"cache restored","remediation":"retry the command"}"#
        );
    }

    #[test]
    fn grouped_report_and_emit_notices_cover_error_findings_fieldless_and_limitations() {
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
        let grouped = report.grouped();
        assert_eq!(grouped.summary.blockers, 1);
        assert_eq!(grouped.blockers[0].level, Level::Error);
        assert_eq!(grouped.blockers[0].message, "HPC999: fatal static issue");
        assert_eq!(limitation_categories(1), "1 limitation category");
        assert_eq!(limitation_categories(3), "3 limitation categories");

        presentation::init_logging(1, false);
        emit_report_notices(&report, true);
        presentation::init_logging(0, false);
    }
}
