//! Pure finding, limitation, and static-analysis result models shared across
//! linting, static analysis, rule catalogs, and diagnostic reports.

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

/// Catalog context attached to a finding so it can be read without the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub(crate) struct RuleInfo {
    /// Catalog name of the anti-pattern.
    pub name: String,
    /// Mechanism group, for example `M1.2.1`.
    pub mechanism: String,
    /// Name of the mechanism group.
    pub mechanism_name: String,
    /// Consequence codes.
    pub consequences: Vec<String>,
    /// The catalog's best practice.
    pub practice: String,
    /// When the pattern is benign, if the sources say so.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub benign: Option<String>,
}

/// One stable lint finding emitted by `hpc-compose lint`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub(crate) struct LintFinding {
    /// Finding severity.
    pub level: LintLevel,
    /// Stable rule code: the catalog entry the finding detects (`AP-B05`), or
    /// an `HPC` code for rules without a catalog entry.
    pub code: String,
    /// The code the finding had before catalog coding (`HPC009`), kept for
    /// consumers and selectors that use it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub legacy_code: Option<String>,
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
    /// Catalog context (name, mechanism, consequences, best practice) for
    /// catalog-coded rules.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<RuleInfo>,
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
    /// The code as shown to people: `AP-F25 (HPC001)` while the legacy code
    /// is still in use, otherwise the code alone.
    pub(crate) fn display_code(&self) -> String {
        match &self.legacy_code {
            Some(legacy) if *legacy != self.code => format!("{} ({legacy})", self.code),
            _ => self.code.clone(),
        }
    }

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
            legacy_code: None,
            message: message.into(),
            service,
            field,
            recommendation: Some(recommendation.into()),
            fix: None,
            catalog: None,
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
            legacy_code: None,
            message: message.into(),
            service,
            field,
            recommendation: Some(recommendation.into()),
            fix: Some(fix),
            catalog: None,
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
