//! Pure finding, limitation, and static-analysis result models shared across
//! linting and diagnostic reports.

use serde::{Deserialize, Serialize};

/// Severity for a lint finding.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LintLevel {
    /// Advisory finding that is worth reviewing.
    Warning,
    /// Finding severe enough to reject a spec.
    Error,
}

/// A machine-readable remediation that `lint --fix` can apply to the source
/// compose file.
///
/// Only findings whose fix is deterministic and semantics-preserving carry a
/// [`SuggestedFix`]; everything else stays advisory.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum SuggestedFix {
    /// Rewrite a `depends_on` edge so its condition is explicit instead of
    /// relying on the implicit `service_started` default.
    DependsOnCondition {
        /// Service that owns the `depends_on` block.
        service: String,
        /// Dependency edge whose condition should be made explicit.
        dependency: String,
        /// Condition to write into the source file.
        condition: String,
    },
}

/// One stable lint finding emitted by `hpc-compose lint`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub(crate) struct LintFinding {
    /// Finding severity.
    pub level: LintLevel,
    /// Stable native rule code (for example `HPC001` or `HPC900`).
    pub code: String,
    /// Human-readable finding message.
    pub message: String,
    /// Service associated with this finding, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    /// Spec field associated with this finding, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    /// Suggested remediation, when available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recommendation: Option<String>,
    /// Machine-readable fix `lint --fix` can apply, when available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fix: Option<SuggestedFix>,
}

/// Which part of a static comparison could not be established.
#[derive(
    Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LimitationScope {
    /// The total request across the allocation.
    Total,
    /// The request on an individual allocation node.
    PerNode,
    /// Both total and per-node requests.
    TotalAndPerNode,
    /// The injected OpenMP setting compared with a service CPU request.
    InjectedThreads,
}

/// Non-failing explanation of an undetermined static comparison.
#[derive(
    Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, schemars::JsonSchema,
)]
pub(crate) struct AnalysisLimitation {
    /// Stable, descriptive reason identifier, separate from warning codes.
    pub code: String,
    /// The finding rule whose comparison is affected.
    pub rule: String,
    /// Service whose declaration is unresolved; absent for allocation settings.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    /// Full configuration field path associated with the missing information.
    pub field: String,
    /// Comparison scope; a per-node unknown need not prevent a total comparison.
    pub scope: LimitationScope,
    /// Concrete reason the comparison remains undetermined.
    pub message: String,
    /// What information would permit a comparison, without requiring a change.
    pub recommendation: String,
}

impl AnalysisLimitation {
    /// Detailed text shared by lint and preflight; never a warning or pass.
    pub(crate) fn render(&self) -> String {
        format!(
            "[{} / {}] {} (field: {}). {}",
            self.rule, self.code, self.message, self.field, self.recommendation
        )
    }
}

impl LintFinding {
    pub(crate) fn warning(
        code: &str,
        message: impl Into<String>,
        service: Option<String>,
        field: Option<String>,
        recommendation: impl Into<String>,
    ) -> Self {
        Self {
            level: LintLevel::Warning,
            code: code.to_string(),
            message: message.into(),
            service,
            field,
            recommendation: Some(recommendation.into()),
            fix: None,
        }
    }

    pub(crate) fn warning_with_fix(
        code: &str,
        message: impl Into<String>,
        service: Option<String>,
        field: Option<String>,
        recommendation: impl Into<String>,
        fix: SuggestedFix,
    ) -> Self {
        Self {
            level: LintLevel::Warning,
            code: code.to_string(),
            message: message.into(),
            service,
            field,
            recommendation: Some(recommendation.into()),
            fix: Some(fix),
        }
    }
}

/// Output of host-independent static analysis over a runtime plan.
#[derive(Debug, Default)]
pub(crate) struct StaticAnalysis {
    pub findings: Vec<LintFinding>,
    pub limitations: Vec<String>,
    pub limitation_details: Vec<AnalysisLimitation>,
}
