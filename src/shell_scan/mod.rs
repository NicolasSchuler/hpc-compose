//! Catalog-coded analysis of shell text: complete `#SBATCH` batch scripts and
//! the shell fragments of a spec (service commands, `x-slurm.setup`, hooks,
//! image prepare commands). The text is read lexically and never executed.
//!
//! Findings are coded by the anti-pattern catalog entry they detect, like
//! lint findings. Every rule decides from the text and the allocation shape
//! alone; rules that need site facts or measurements are not here.

mod directives;
mod lexer;
mod rules;

use serde::Serialize;

/// What a piece of shell text is and where it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ScriptKind {
    /// A complete batch script with `#SBATCH` directives.
    Batch,
    /// A script without directives, run on a login node (a submission driver).
    Driver,
    /// A service command or script, run in a job step.
    Service,
    /// Batch-shell text hpc-compose runs before or around services
    /// (`x-slurm.setup`, host hooks).
    Setup,
    /// Commands that prepare an image on the submission host.
    Prepare,
}

/// The allocation a piece of shell text runs under: from a spec's plan, or
/// from a batch script's directives.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Allocation {
    /// Nodes in the allocation (or the step).
    pub nodes: Option<u32>,
    /// Total tasks.
    pub tasks: Option<u32>,
    /// CPUs per task, when requested.
    pub cpus_per_task: Option<u32>,
    /// Tasks per node, when requested.
    pub ntasks_per_node: Option<u32>,
    /// GPUs are requested.
    pub gpus: bool,
    /// Memory is requested explicitly.
    pub memory: bool,
    /// Nodes are requested exclusively.
    pub exclusive: bool,
    /// `--cpu-bind` that applies to the text's step, if any.
    pub cpu_bind: Option<String>,
    /// `--export=NONE` (or `NIL`) applies to the job.
    pub export_none: bool,
}

/// One catalog-coded finding in shell text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
pub(crate) struct ShellFinding {
    /// Catalog entry, for example `AP-F01`.
    pub code: String,
    /// 1-based line in the analyzed text.
    pub line: usize,
    /// What was found.
    pub message: String,
    /// What to change.
    pub recommendation: String,
}

/// Analyzes `text`. For [`ScriptKind::Batch`] the allocation comes from the
/// script's own directives and `allocation` is ignored.
#[must_use]
pub(crate) fn scan(text: &str, kind: ScriptKind, allocation: &Allocation) -> Vec<ShellFinding> {
    rules::scan(text, kind, allocation)
}

/// What one rule concluded about one script.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    /// The rule found the anti-pattern.
    Detected,
    /// The rule found nothing in the text it could read.
    NotDetected,
    /// The rule found nothing, but code it cannot read (a sourced file,
    /// `eval`, a wrapper script, a command in a variable) could hold what it
    /// looks for, so the absence is not established.
    Undetermined,
}

/// One checked rule's result for one script.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
pub(crate) struct RuleResult {
    /// Catalog entry, for example `AP-F01`.
    pub code: String,
    /// What the rule concluded.
    pub outcome: Outcome,
    /// For undetermined outcomes, the unread code that prevents a conclusion.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
}

/// Analyzes `text` and reports, besides the findings, the outcome of every
/// rule checked for `kind`. Undetermined outcomes must not be counted as
/// negatives.
#[must_use]
pub(crate) fn scan_with_outcomes(
    text: &str,
    kind: ScriptKind,
    allocation: &Allocation,
) -> (Vec<ShellFinding>, Vec<RuleResult>) {
    let (findings, outcomes) = rules::report(text, kind, allocation);
    let results = outcomes
        .into_iter()
        .map(|outcome| RuleResult {
            code: outcome.code.to_string(),
            outcome: if outcome.detected {
                Outcome::Detected
            } else if outcome.undetermined.is_empty() {
                Outcome::NotDetected
            } else {
                Outcome::Undetermined
            },
            reasons: outcome.undetermined,
        })
        .collect();
    (findings, results)
}

/// The catalog entries checked for `kind`, so a missing finding can be read
/// as "not detected" rather than "not checked".
#[cfg(test)]
#[must_use]
pub(crate) fn checked_rules(kind: ScriptKind) -> Vec<&'static str> {
    rules::checked(kind)
}

/// Whether `text` has `#SBATCH` directives that sbatch reads (a batch
/// script, not a driver). Directive lines after the first command, such as
/// those of a script a driver writes through a heredoc, do not count.
#[must_use]
pub(crate) fn has_directives(text: &str) -> bool {
    directives::directives(text)
        .0
        .iter()
        .any(|directive| !directive.inert)
}
