//! Shared diagnostic findings model used by both [`crate::preflight`] and
//! [`crate::cluster`].
//!
//! These types are the common vocabulary for "a list of severity-tagged
//! findings with optional remediation". Hosting them here (rather than in
//! `preflight`) lets `cluster` build reports without depending on `preflight`,
//! breaking the former `cluster` <-> `preflight` import cycle. Terminal
//! rendering, logging initialization, and CLI error formatting live in Layer-4
//! `output::diagnostics`; this module stays free of terminal and presentation
//! dependencies and exposes only a pure notice-dispatch seam for lower-layer
//! warnings.

use std::cell::Cell;
use std::fmt;
use std::io::{self, Write};
use std::sync::RwLock;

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

/// Structured origin of a diagnostic item for in-process consumers so Layer-4
/// handlers can react to known check outcomes without scraping English prose.
/// Never serialized to JSON, keeping output schemas byte-identical.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ItemKind {
    /// Cache directory resolves under `$HOME` (`defaulted` is `true` when
    /// `slurm.cache_dir` was omitted).
    CacheDirUnderHome { defaulted: bool },
    /// Anonymous Docker Hub pull warning for a named service.
    MissingDockerHubCredentials { service: String },
    /// Required host binary missing from `PATH`.
    MissingRequiredBinary { binary: String },
    /// `srun --help` / Pyxis container-support probe failed.
    PyxisSupportProbeFailed,
    /// Active shared-filesystem probe failed after Slurm accepted a job ID.
    SharedFsProbeJobFailure { job_id: String },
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
    /// Optional structured classification for in-process enrichment/routing.
    #[serde(skip)]
    pub kind: Option<ItemKind>,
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
            kind: None,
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
            kind: None,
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

    /// Attaches a structured [`ItemKind`] to this diagnostic item.
    #[must_use]
    pub(crate) fn with_kind(mut self, kind: ItemKind) -> Self {
        self.kind = Some(kind);
        self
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
                kind: None,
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

/// Formats one static lint finding's code, message, and optional field path.
pub(crate) fn finding_message(finding: &LintFinding) -> String {
    match &finding.field {
        Some(field) => format!("{}: {} (field: {field})", finding.code, finding.message),
        None => format!("{}: {}", finding.code, finding.message),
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

/// Severity level for one user-facing stderr notice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum NoticeLevel {
    /// A blocking error notice.
    Error,
    /// A non-fatal warning notice.
    Warning,
    /// An informational notice.
    Notice,
}

impl NoticeLevel {
    /// Returns the lowercase wire/text spelling of this notice level.
    #[must_use]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warning => "warning",
            Self::Notice => "notice",
        }
    }
}

impl fmt::Display for NoticeLevel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// One user-facing notice emitted on stderr.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct Notice {
    pub schema_version: u32,
    #[schemars(with = "String")]
    pub level: NoticeLevel,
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
            level: NoticeLevel::Warning,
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
            level: NoticeLevel::Notice,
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

thread_local! {
    static NOTICE_FORMAT: Cell<NoticeFormat> = const { Cell::new(NoticeFormat::Text) };
}

static NOTICE_SINK: RwLock<Option<fn(Notice)>> = RwLock::new(None);

/// Installs the presentation-layer sink that formats and writes notices to
/// stderr. Until registered (for example in standalone library unit tests),
/// [`emit`] falls back to an unstyled stderr writer.
pub(crate) fn register_notice_sink(sink: fn(Notice)) {
    if let Ok(mut guard) = NOTICE_SINK.write() {
        *guard = Some(sink);
    }
}

/// Returns the notice format active on this thread.
pub(crate) fn current_notice_format() -> NoticeFormat {
    NOTICE_FORMAT.with(Cell::get)
}

/// Sets how subsequent user-facing notices are emitted by this thread.
pub(crate) fn set_notice_format(format: NoticeFormat) {
    NOTICE_FORMAT.with(|cell| cell.set(format));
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

/// Emits a full notice through the registered presentation sink, falling back
/// to unstyled stderr output when no presentation layer has been initialized.
pub(crate) fn emit(notice: Notice) {
    let sink = NOTICE_SINK.read().ok().and_then(|guard| *guard);
    if let Some(sink) = sink {
        sink(notice);
        return;
    }
    emit_plain_notice(notice);
}

fn emit_plain_notice(notice: Notice) {
    match current_notice_format() {
        NoticeFormat::Text => {
            let mut stderr = io::stderr();
            let _ = writeln!(stderr, "{}: {}", notice.level, notice.message);
            if let Some(remediation) = &notice.remediation {
                let _ = writeln!(stderr, "  help: {remediation}");
            }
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
        // Neither contextual nor structured kind are serialized.
        let tagged = Item::warn("cache under home", "pick shared storage")
            .with_kind(ItemKind::CacheDirUnderHome { defaulted: true });
        let json = serde_json::to_value(&tagged).expect("item JSON");
        assert!(json.get("contextual").is_none(), "{json}");
        assert!(json.get("kind").is_none(), "{json}");
    }

    #[test]
    fn grouped_report_serialization_preserves_warning_families_and_item_fields() {
        let report = Report {
            items: vec![
                Item {
                    level: Level::Error,
                    contextual: false,
                    kind: None,
                    message: "blocking check".into(),
                    remediation: Some("repair it".into()),
                },
                Item {
                    level: Level::Warn,
                    contextual: false,
                    kind: None,
                    message: "actionable check".into(),
                    remediation: Some("act on it".into()),
                },
                Item {
                    level: Level::Warn,
                    contextual: true,
                    kind: None,
                    message: "neither /etc/slurm/task_prolog.hk nor /etc/slurm/task_prolog exists"
                        .into(),
                    remediation: None,
                },
                Item {
                    level: Level::Warn,
                    contextual: true,
                    kind: None,
                    message: "site Pyxis helper path is /opt/site/pyxis".into(),
                    remediation: Some("check the site helper".into()),
                },
                Item {
                    level: Level::Warn,
                    contextual: true,
                    kind: None,
                    message: "metrics collector nvidia-smi not found on host".into(),
                    remediation: None,
                },
                Item {
                    level: Level::Ok,
                    contextual: false,
                    kind: None,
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

        let error = Notice {
            schema_version: Notice::SCHEMA_VERSION,
            level: NoticeLevel::Error,
            code: None,
            message: "fatal".into(),
            remediation: None,
        };
        assert_eq!(
            serde_json::to_string(&error).expect("error JSON"),
            r#"{"schema_version":1,"level":"error","code":null,"message":"fatal","remediation":null}"#
        );
    }

    #[test]
    fn notice_format_is_thread_local_and_defaults_to_text() {
        std::thread::spawn(|| {
            assert_eq!(
                current_notice_format(),
                NoticeFormat::Text,
                "a new thread must start in text mode"
            );
            set_notice_format(NoticeFormat::Json);
            assert_eq!(current_notice_format(), NoticeFormat::Json);

            let nested = std::thread::spawn(current_notice_format)
                .join()
                .expect("nested notice-format thread");
            assert_eq!(
                nested,
                NoticeFormat::Text,
                "notice format must not leak into another thread"
            );
        })
        .join()
        .expect("notice-format thread");
    }

    #[test]
    fn grouped_report_covers_error_findings_fieldless_and_limitations() {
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
    }
}
