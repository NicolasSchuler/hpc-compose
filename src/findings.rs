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
}

pub(crate) const RULE_HPC001: LintRuleMeta = LintRuleMeta {
    code: "HPC001",
    level: FindingSeverity::Warning,
    title: "depends_on uses service_started instead of readiness",
};
pub(crate) const RULE_HPC002: LintRuleMeta = LintRuleMeta {
    code: "HPC002",
    level: FindingSeverity::Warning,
    title: "memory-per-CPU ratio outside expected band",
};
pub(crate) const RULE_HPC003: LintRuleMeta = LintRuleMeta {
    code: "HPC003",
    level: FindingSeverity::Warning,
    title: "failure_policy ignore with writable shared state",
};
pub(crate) const RULE_HPC004: LintRuleMeta = LintRuleMeta {
    code: "HPC004",
    level: FindingSeverity::Warning,
    title: "slurm.cache_dir resolves under a node-local path",
};
pub(crate) const RULE_HPC005: LintRuleMeta = LintRuleMeta {
    code: "HPC005",
    level: FindingSeverity::Warning,
    title: "service volume host path resolves under a node-local path",
};
pub(crate) const RULE_HPC006: LintRuleMeta = LintRuleMeta {
    code: "HPC006",
    level: FindingSeverity::Warning,
    title: "implicit depends_on condition",
};
pub(crate) const RULE_HPC007: LintRuleMeta = LintRuleMeta {
    code: "HPC007",
    level: FindingSeverity::Warning,
    title: "mutable or missing container image tag",
};
pub(crate) const RULE_HPC008: LintRuleMeta = LintRuleMeta {
    code: "HPC008",
    level: FindingSeverity::Warning,
    title: "ntasks exceeds nodes * ntasks_per_node",
};
pub(crate) const RULE_HPC009: LintRuleMeta = LintRuleMeta {
    code: "HPC009",
    level: FindingSeverity::Warning,
    title: "bare memory value without unit suffix",
};
pub(crate) const RULE_HPC010: LintRuleMeta = LintRuleMeta {
    code: "HPC010",
    level: FindingSeverity::Warning,
    title: "concurrent CPU requests exceed allocation budget",
};
pub(crate) const RULE_HPC011: LintRuleMeta = LintRuleMeta {
    code: "HPC011",
    level: FindingSeverity::Warning,
    title: "concurrent GPU requests exceed allocation budget",
};
pub(crate) const RULE_HPC012: LintRuleMeta = LintRuleMeta {
    code: "HPC012",
    level: FindingSeverity::Warning,
    title: "OMP_NUM_THREADS exceeds service cpus_per_task",
};
pub(crate) const RULE_HPC013: LintRuleMeta = LintRuleMeta {
    code: "HPC013",
    level: FindingSeverity::Warning,
    title: "service_healthy depends on fixed sleep readiness",
};
pub(crate) const RULE_HPC014: LintRuleMeta = LintRuleMeta {
    code: "HPC014",
    level: FindingSeverity::Warning,
    title: "SBATCH_* environment variable overrides spec resources",
};
pub(crate) const RULE_HPC015: LintRuleMeta = LintRuleMeta {
    code: "HPC015",
    level: FindingSeverity::Warning,
    title: "multi-node metrics sampling approaches Slurm MaxStepCount",
};
pub(crate) const RULE_HPC016: LintRuleMeta = LintRuleMeta {
    code: "HPC016",
    level: FindingSeverity::Warning,
    title: "log phase trigger targets potentially block-buffered stdout",
};
pub(crate) const RULE_HPC017: LintRuleMeta = LintRuleMeta {
    code: "HPC017",
    level: FindingSeverity::Warning,
    title: "hardcoded plaintext credential in compose spec",
};
pub(crate) const RULE_HPC018: LintRuleMeta = LintRuleMeta {
    code: "HPC018",
    level: FindingSeverity::Warning,
    title: "double-dollar variable inside uninterpolated script block",
};
pub(crate) const RULE_HPC019: LintRuleMeta = LintRuleMeta {
    code: "HPC019",
    level: FindingSeverity::Warning,
    title: "read_only rootfs without slurm.scratch or writable /tmp",
};
pub(crate) const RULE_HPC020: LintRuleMeta = LintRuleMeta {
    code: "HPC020",
    level: FindingSeverity::Warning,
    title: "persistent server paired with finite client lacks slurm.complete_on",
};
pub(crate) const RULE_HPC021: LintRuleMeta = LintRuleMeta {
    code: "HPC021",
    level: FindingSeverity::Warning,
    title: "rendered batch script approaches Slurm max_script_size",
};
pub(crate) const RULE_HPC022: LintRuleMeta = LintRuleMeta {
    code: "HPC022",
    level: FindingSeverity::Warning,
    title: "service name used as network hostname",
};
pub(crate) const RULE_HPC900: LintRuleMeta = LintRuleMeta {
    code: "HPC900",
    level: FindingSeverity::Warning,
    title: "cluster profile advisory",
};

/// Exhaustive catalog of native `HPC` lint rules. Every emitted rule must be
/// registered here and documented in `docs/src/lint-rules.md`.
pub(crate) const LINT_RULES: &[LintRuleMeta] = &[
    RULE_HPC001,
    RULE_HPC002,
    RULE_HPC003,
    RULE_HPC004,
    RULE_HPC005,
    RULE_HPC006,
    RULE_HPC007,
    RULE_HPC008,
    RULE_HPC009,
    RULE_HPC010,
    RULE_HPC011,
    RULE_HPC012,
    RULE_HPC013,
    RULE_HPC014,
    RULE_HPC015,
    RULE_HPC016,
    RULE_HPC017,
    RULE_HPC018,
    RULE_HPC019,
    RULE_HPC020,
    RULE_HPC021,
    RULE_HPC022,
    RULE_HPC900,
];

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
}
