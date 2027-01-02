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

/// Alias matching the catalog's finding-severity vocabulary.
pub(crate) type FindingSeverity = LintLevel;

/// Metadata for one native `hpc-compose` static lint rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LintRuleMeta {
    /// Stable rule identifier (e.g. `HPC001` or `HPC900`).
    pub(crate) code: &'static str,
    /// Default finding severity emitted by this rule.
    pub(crate) level: FindingSeverity,
    /// Short human-readable rule title.
    pub(crate) title: &'static str,
    /// Prevents external modules from constructing unregistered rule metadata.
    _sealed: (),
}

macro_rules! define_lint_rules {
    ($( $ident:ident => ($code:literal, $level:expr, $title:literal) ),* $(,)?) => {
        $(
            pub(crate) const $ident: LintRuleMeta = LintRuleMeta {
                code: $code,
                level: $level,
                title: $title,
                _sealed: (),
            };
        )*

        /// Exhaustive catalog of native `HPC` lint rules. Every emitted rule must be
        /// registered here and documented in `docs/src/lint-rules.md`.
        pub(crate) const LINT_RULES: &[LintRuleMeta] = &[ $( $ident ),* ];
    };
}

define_lint_rules! {
    RULE_HPC001 => ("HPC001", FindingSeverity::Warning, "depends_on uses service_started instead of readiness"),
    RULE_HPC002 => ("HPC002", FindingSeverity::Warning, "memory-per-CPU ratio outside expected band"),
    RULE_HPC003 => ("HPC003", FindingSeverity::Warning, "failure_policy ignore with writable shared state"),
    RULE_HPC004 => ("HPC004", FindingSeverity::Warning, "slurm.cache_dir resolves under a node-local path"),
    RULE_HPC005 => ("HPC005", FindingSeverity::Warning, "service volume host path resolves under a node-local path"),
    RULE_HPC006 => ("HPC006", FindingSeverity::Warning, "implicit depends_on condition"),
    RULE_HPC007 => ("HPC007", FindingSeverity::Warning, "mutable or missing container image tag"),
    RULE_HPC008 => ("HPC008", FindingSeverity::Warning, "ntasks exceeds nodes * ntasks_per_node"),
    RULE_HPC009 => ("HPC009", FindingSeverity::Warning, "bare memory value without unit suffix"),
    RULE_HPC010 => ("HPC010", FindingSeverity::Warning, "concurrent CPU requests exceed allocation budget"),
    RULE_HPC011 => ("HPC011", FindingSeverity::Warning, "concurrent GPU requests exceed allocation budget"),
    RULE_HPC012 => ("HPC012", FindingSeverity::Warning, "OMP_NUM_THREADS exceeds service cpus_per_task"),
    RULE_HPC013 => ("HPC013", FindingSeverity::Warning, "service_healthy depends on fixed sleep readiness"),
    RULE_HPC014 => ("HPC014", FindingSeverity::Warning, "SBATCH_* environment variable overrides spec resources"),
    RULE_HPC015 => ("HPC015", FindingSeverity::Warning, "multi-node metrics sampling approaches Slurm MaxStepCount"),
    RULE_HPC016 => ("HPC016", FindingSeverity::Warning, "log phase trigger targets potentially block-buffered stdout"),
    RULE_HPC017 => ("HPC017", FindingSeverity::Warning, "hardcoded plaintext credential in compose spec"),
    RULE_HPC018 => ("HPC018", FindingSeverity::Warning, "double-dollar variable inside uninterpolated script block"),
    RULE_HPC019 => ("HPC019", FindingSeverity::Warning, "read_only rootfs without slurm.scratch or writable /tmp"),
    RULE_HPC020 => ("HPC020", FindingSeverity::Warning, "persistent server paired with finite client lacks slurm.complete_on"),
    RULE_HPC021 => ("HPC021", FindingSeverity::Warning, "rendered batch script approaches Slurm max_script_size"),
    RULE_HPC022 => ("HPC022", FindingSeverity::Warning, "service name used as network hostname"),
    RULE_HPC900 => ("HPC900", FindingSeverity::Warning, "cluster profile advisory"),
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
    /// Insert `slurm.complete_on: <service>` so persistent companion services
    /// stop cleanly once the unambiguous driving client finishes.
    CompleteOn {
        /// Driving client service name to write under `slurm.complete_on`.
        service: String,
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
    pub(crate) fn from_rule(
        rule: LintRuleMeta,
        message: impl Into<String>,
        service: Option<String>,
        field: Option<String>,
        recommendation: Option<String>,
    ) -> Self {
        debug_assert!(
            LINT_RULES
                .iter()
                .any(|entry| entry.code == rule.code && !entry.title.is_empty()),
            "lint rule {} must be registered in LINT_RULES with a non-empty title",
            rule.code
        );
        Self {
            level: rule.level,
            code: rule.code.to_string(),
            message: message.into(),
            service,
            field,
            recommendation,
            fix: None,
        }
    }

    pub(crate) fn from_rule_with_fix(
        rule: LintRuleMeta,
        message: impl Into<String>,
        service: Option<String>,
        field: Option<String>,
        recommendation: impl Into<String>,
        fix: SuggestedFix,
    ) -> Self {
        debug_assert!(
            LINT_RULES
                .iter()
                .any(|entry| entry.code == rule.code && !entry.title.is_empty()),
            "lint rule {} must be registered in LINT_RULES with a non-empty title",
            rule.code
        );
        Self {
            level: rule.level,
            code: rule.code.to_string(),
            message: message.into(),
            service,
            field,
            recommendation: Some(recommendation.into()),
            fix: Some(fix),
        }
    }

    #[cfg(test)]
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
}

/// Output of host-independent static analysis over a runtime plan.
#[derive(Debug, Default)]
pub(crate) struct StaticAnalysis {
    pub findings: Vec<LintFinding>,
    pub limitations: Vec<String>,
    pub limitation_details: Vec<AnalysisLimitation>,
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::Path;

    use super::*;

    #[test]
    fn lint_rule_catalog_matches_docs_lint_rules_table() {
        let mut catalog_codes = BTreeSet::new();
        for rule in LINT_RULES {
            assert!(
                !rule.title.trim().is_empty(),
                "catalog rule {} must have a non-empty title",
                rule.code
            );
            assert!(
                catalog_codes.insert(rule.code.to_string()),
                "duplicate rule code in LINT_RULES: {}",
                rule.code
            );
        }

        let docs_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/src/lint-rules.md");
        let docs = fs::read_to_string(&docs_path).expect("read docs/src/lint-rules.md");
        let mut documented_codes = BTreeSet::new();
        for line in docs.lines() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("| `HPC")
                && let Some((digits, _)) = rest.split_once('`')
            {
                let code = format!("HPC{digits}");
                assert!(
                    documented_codes.insert(code.clone()),
                    "duplicate row for {code} in docs/src/lint-rules.md"
                );
            }
        }

        assert_eq!(
            catalog_codes, documented_codes,
            "LINT_RULES catalog and docs/src/lint-rules.md table must stay in sync"
        );
    }

    #[test]
    fn suggested_fix_complete_on_serializes_with_kind_discriminator() {
        let fix = SuggestedFix::CompleteOn {
            service: "client".to_string(),
        };
        let json = serde_json::to_value(&fix).expect("serialize SuggestedFix::CompleteOn");
        assert_eq!(
            json,
            serde_json::json!({
                "kind": "complete_on",
                "service": "client",
            })
        );
        let decoded: SuggestedFix =
            serde_json::from_value(json).expect("deserialize SuggestedFix::CompleteOn");
        assert_eq!(decoded, fix);
    }
}
