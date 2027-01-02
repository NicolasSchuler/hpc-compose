//! The first-party exit-code catalog and the typed error layer that drives it.
//!
//! `hpc-compose` maps its own failures onto a small, stable set of process exit
//! codes so that scripts and CI can distinguish "spec invalid" from "cluster
//! unreachable" from "lint findings present" without scraping stderr. The set is
//! deliberately minimal because **every code is a contract forever**:
//!
//! | Code | Meaning                                         |
//! |------|-------------------------------------------------|
//! | 0    | success                                         |
//! | 1    | generic / unexpected failure                    |
//! | 2    | usage or spec validation error                  |
//! | 3    | preflight / environment not ready (unreachable) |
//! | 4    | lint findings present                           |
//! | 130  | interrupted by Ctrl-C (`SIGINT`)                 |
//! | *n*  | a spawned child process's status, propagated    |
//!
//! Codes 1-4 and 130 are what `hpc-compose` emits for *its own* failures. 130 is
//! the shell convention for `SIGINT` (128 + 2), so wrappers that already treat a
//! Ctrl-C'd process as "interrupted" keep working after the CLI unwinds cleanly.
//! Direct-execution
//! commands (`run`, `alloc`, `shell`, `notebook`, and `reach`) instead execute a
//! child on the user's behalf; that child's exit status is surfaced verbatim via
//! `crate::exit::ExitCodeError` and may coincide with a reserved code, exactly as `env(1)`,
//! `timeout(1)`, and shells behave.
//!
//! ## How a failure gets its code
//!
//! Command code never calls `process::exit`; `main.rs` is the only exit site. A
//! failing command returns an [`anyhow::Error`], and `main.rs` calls
//! [`crate::exit::exit_code_for`] to derive the code by inspecting the error chain:
//!
//! - an `crate::exit::ExitCodeError` carries a child's status (pass-through);
//! - a `crate::spec_error::SpecError` or generic spec-validation carrier
//!   means the spec is invalid (code 2);
//! - a `crate::exit::UsageError` means a command-level flag or argument combination is invalid → code 2;
//! - a `crate::exit::LintFindingsError` means lint findings failed the gate → code 4;
//! - an `crate::exit::EnvironmentError` means a preflight, `doctor`, or
//!   reachability check found blockers → code 3;
//! - a `crate::interrupt::InterruptedError` means the user pressed Ctrl-C → code 130;
//! - anything else is an uncategorized failure → code 1.
//!
//! A command that has already printed its own detailed report (the lint gate,
//! a preflight or `doctor` report with blockers, a declined confirmation)
//! wraps its error with `crate::exit::already_reported`. The internal
//! `AlreadyReportedError` marker keeps the typed error above
//! intact for the exit code, and tells `main.rs` to print one short
//! `error: <summary>` line instead of repeating the details.
//!
//! Clap already exits with code 2 for parse-level usage errors (unknown flags,
//! missing arguments) before a command ever runs, which is why code 2 also means
//! "usage": the two spellings of a usage error share one code.

use thiserror::Error;

/// The first-party exit-code catalog: the codes `hpc-compose` returns for its
/// own failures. Child pass-through statuses are carried separately by
/// `ExitCodeError`; see the module docs for the full contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitCode {
    /// The command completed successfully (`0`).
    Success,
    /// A generic or unexpected failure with no more specific category (`1`).
    General,
    /// A usage error (bad flags/argument combination) or an invalid spec (`2`).
    Usage,
    /// A preflight or environment readiness failure, including an unreachable
    /// cluster (`3`).
    Environment,
    /// Lint findings are present and failed the configured gate (`4`).
    Lint,
    /// The user interrupted the command with Ctrl-C (`130`).
    Interrupted,
}

impl ExitCode {
    /// Returns the numeric process exit code for this category.
    #[must_use]
    pub fn code(self) -> i32 {
        match self {
            ExitCode::Success => 0,
            ExitCode::General => 1,
            ExitCode::Usage => 2,
            ExitCode::Environment => 3,
            ExitCode::Lint => 4,
            ExitCode::Interrupted => crate::interrupt::INTERRUPTED_EXIT_CODE,
        }
    }
}

/// An error carrying a specific process exit code to propagate to the caller's
/// shell. Construct it at a site where a child process exited nonzero and that
/// status is meaningful to the user (`run`/`alloc`/`shell`/`notebook`/`reach`).
/// It takes precedence over the [`ExitCode`] catalog: a real child
/// status is surfaced verbatim rather than remapped onto a reserved code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("command exited with status {0}")]
pub(crate) struct ExitCodeError(pub(crate) i32);

impl ExitCodeError {
    /// Returns the carried exit code.
    #[must_use]
    pub(crate) fn code(self) -> i32 {
        self.0
    }
}

/// A preflight or environment-readiness failure: the cluster is unreachable, a
/// probe failed, or a required part of the environment is not ready. Classified
/// as [`ExitCode::Environment`] (code 3). Construct it in place of a generic
/// `bail!` at the site that determines the environment is not usable.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0}")]
pub(crate) struct EnvironmentError(pub(crate) String);

impl EnvironmentError {
    /// Builds an environment-readiness error from a message.
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

/// A semantic command-line usage error discovered after Clap parsing. Classified
/// as [`ExitCode::Usage`] (code 2), matching parser-level unknown flag / missing
/// argument failures. Use this for value-dependent or context-dependent
/// argument combinations that cannot be expressed cleanly in Clap metadata.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0}")]
pub(crate) struct UsageError(pub(crate) String);

impl UsageError {
    /// Builds a command usage error from a message.
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

/// Signals that `lint` found findings that fail the configured gate (errors, or
/// warnings without `--allow-warnings`). Classified as [`ExitCode::Lint`]
/// (code 4). The message names only the nonzero counts and mentions
/// `--allow-warnings` only when warnings alone failed the gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) struct LintFindingsError {
    /// The number of warning-level findings.
    pub(crate) warning_count: usize,
    /// The number of error-level findings.
    pub(crate) error_count: usize,
}

impl LintFindingsError {
    /// Builds a lint-findings error from the failing counts.
    #[must_use]
    pub(crate) fn new(warning_count: usize, error_count: usize) -> Self {
        Self {
            warning_count,
            error_count,
        }
    }
}

impl std::fmt::Display for LintFindingsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut counts = Vec::new();
        if self.error_count > 0 {
            counts.push(count_noun(self.error_count, "error"));
        }
        if self.warning_count > 0 || self.error_count == 0 {
            counts.push(count_noun(self.warning_count, "warning"));
        }
        write!(f, "lint found {}", counts.join(" and "))?;
        if self.error_count == 0 {
            write!(f, "; pass --allow-warnings to allow warnings")?;
        }
        Ok(())
    }
}

/// `1 warning`, `2 warnings`.
fn count_noun(count: usize, noun: &str) -> String {
    if count == 1 {
        format!("{count} {noun}")
    } else {
        format!("{count} {noun}s")
    }
}

/// Marks a failure whose details the command already wrote for the user — lint
/// findings, a preflight report, or a declined confirmation prompt. The CLI
/// prints only this one-line summary instead of a second, redundant
/// diagnostic. Attach it with [`already_reported`], which keeps the underlying
/// typed error in the chain so the exit code is unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0}")]
struct AlreadyReportedError(String);

/// Wraps `error` as [`AlreadyReportedError`] context carrying the same summary
/// line. `downcast_ref` still finds the original error (for example a
/// [`LintFindingsError`] or [`EnvironmentError`]), so [`exit_code_for`] keeps
/// returning its code.
pub(crate) fn already_reported(error: impl Into<anyhow::Error>) -> anyhow::Error {
    let error = error.into();
    let summary = error.to_string();
    error.context(AlreadyReportedError(summary))
}

/// Returns `true` when the failure's details were already shown to the user.
#[must_use]
pub(crate) fn is_already_reported(error: &anyhow::Error) -> bool {
    error.downcast_ref::<AlreadyReportedError>().is_some()
}

/// Categorizes a first-party failure into the [`ExitCode`] catalog by walking
/// the error chain. This ignores [`ExitCodeError`] child pass-through, which
/// [`exit_code_for`] handles first; call [`exit_code_for`] for the final code.
#[must_use]
pub(crate) fn classify(error: &anyhow::Error) -> ExitCode {
    // Ctrl-C wins over whatever partial failure the unwinding phase reported.
    if error
        .downcast_ref::<crate::interrupt::InterruptedError>()
        .is_some()
    {
        return ExitCode::Interrupted;
    }
    // An invalid spec is a usage/validation error. Specialized failures use
    // SpecError; generic parsing and validation failures are marked at the
    // ComposeSpec load boundary. Checked before Environment so a spec error
    // surfaced from `preflight`/`doctor` is reported as 2, not 3.
    if error
        .downcast_ref::<crate::spec_error::SpecError>()
        .is_some()
        || error
            .downcast_ref::<crate::spec_error::SpecValidationError>()
            .is_some()
    {
        return ExitCode::Usage;
    }
    if error.downcast_ref::<UsageError>().is_some() {
        return ExitCode::Usage;
    }
    if error.downcast_ref::<LintFindingsError>().is_some() {
        return ExitCode::Lint;
    }
    if error.downcast_ref::<EnvironmentError>().is_some() {
        return ExitCode::Environment;
    }
    ExitCode::General
}

/// Derives the process exit code for a failed command. A child process's status
/// (`ExitCodeError`) takes precedence and is surfaced verbatim (remapping a
/// child's `0` to `1` so a "failure" never exits `0`); otherwise the error is
/// classified into the [`ExitCode`] catalog.
#[must_use]
pub fn exit_code_for(error: &anyhow::Error) -> i32 {
    if let Some(child) = error.downcast_ref::<ExitCodeError>() {
        let code = child.code();
        // A child that "failed" but reported 0 must not exit 0, or callers would
        // read the run as successful.
        return if code == 0 { 1 } else { code };
    }
    classify(error).code()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec_error::{SpecError, SpecValidationError};

    #[test]
    fn catalog_codes_are_stable() {
        assert_eq!(ExitCode::Success.code(), 0);
        assert_eq!(ExitCode::General.code(), 1);
        assert_eq!(ExitCode::Usage.code(), 2);
        assert_eq!(ExitCode::Environment.code(), 3);
        assert_eq!(ExitCode::Lint.code(), 4);
        assert_eq!(ExitCode::Interrupted.code(), 130);
    }

    #[test]
    fn classify_maps_interrupted_error_to_130_through_context() {
        let err = anyhow::Error::from(crate::interrupt::InterruptedError::new(
            "queue wait",
            "job keeps running",
        ))
        .context("while watching");
        assert_eq!(classify(&err), ExitCode::Interrupted);
        assert_eq!(exit_code_for(&err), 130);
    }

    #[test]
    fn code_round_trips_the_carried_status() {
        assert_eq!(ExitCodeError(0).code(), 0);
        assert_eq!(ExitCodeError(1).code(), 1);
        assert_eq!(ExitCodeError(2).code(), 2);
        assert_eq!(ExitCodeError(137).code(), 137);
        assert_eq!(ExitCodeError(-1).code(), -1);
    }

    #[test]
    fn display_reports_the_status() {
        assert_eq!(ExitCodeError(5).to_string(), "command exited with status 5");
    }

    #[test]
    fn downcasts_through_anyhow_preserving_the_code() {
        // main.rs downcasts the error carrier off the anyhow channel; this
        // pins that the code survives the boxing round-trip.
        let err: anyhow::Error = ExitCodeError(2).into();
        let recovered = err
            .downcast_ref::<ExitCodeError>()
            .expect("ExitCodeError survives anyhow round-trip");
        assert_eq!(recovered.code(), 2);
    }

    #[test]
    fn is_copy_eq_and_distinct_by_code() {
        let err = ExitCodeError(42);
        let copied = err; // Copy
        assert_eq!(err, copied);
        assert_ne!(ExitCodeError(1), ExitCodeError(2));
    }

    #[test]
    fn environment_error_carries_its_message() {
        let err = EnvironmentError::new("login node unreachable");
        assert_eq!(err.to_string(), "login node unreachable");
    }

    #[test]
    fn lint_findings_error_names_nonzero_counts_and_allow_warnings_only_for_warnings() {
        assert_eq!(
            LintFindingsError::new(3, 1).to_string(),
            "lint found 1 error and 3 warnings"
        );
        assert_eq!(
            LintFindingsError::new(0, 2).to_string(),
            "lint found 2 errors"
        );
        assert_eq!(
            LintFindingsError::new(1, 0).to_string(),
            "lint found 1 warning; pass --allow-warnings to allow warnings"
        );
        assert_eq!(
            LintFindingsError::new(2, 0).to_string(),
            "lint found 2 warnings; pass --allow-warnings to allow warnings"
        );
    }

    #[test]
    fn already_reported_keeps_the_summary_and_the_exit_code() {
        let lint = already_reported(LintFindingsError::new(2, 0));
        assert!(is_already_reported(&lint));
        assert_eq!(
            lint.to_string(),
            "lint found 2 warnings; pass --allow-warnings to allow warnings"
        );
        assert_eq!(exit_code_for(&lint), 4);
        let preflight = already_reported(EnvironmentError::new("preflight failed"));
        assert_eq!(preflight.to_string(), "preflight failed");
        assert_eq!(exit_code_for(&preflight), 3);
        let declined = already_reported(anyhow::anyhow!("aborted: prune cache"));
        assert_eq!(exit_code_for(&declined), 1);
        assert!(!is_already_reported(&anyhow::anyhow!("plain failure")));
    }

    #[test]
    fn classify_maps_spec_error_to_usage() {
        let err: anyhow::Error = SpecError::MissingServices.into();
        assert_eq!(classify(&err), ExitCode::Usage);
        assert_eq!(exit_code_for(&err), 2);
    }

    #[test]
    fn classify_finds_spec_error_through_context() {
        // Commands wrap load failures with context; the code must still resolve.
        let err = anyhow::Error::from(SpecError::MissingServices).context("while loading the spec");
        assert_eq!(classify(&err), ExitCode::Usage);
        assert_eq!(exit_code_for(&err), 2);
    }

    #[test]
    fn classify_maps_generic_spec_validation_carrier_to_usage() {
        let err: anyhow::Error =
            SpecValidationError::new(anyhow::anyhow!("invalid semantic value")).into();
        assert_eq!(classify(&err), ExitCode::Usage);
        assert_eq!(exit_code_for(&err), 2);
    }

    #[test]
    fn classify_maps_lint_findings_to_lint() {
        let err: anyhow::Error = LintFindingsError::new(1, 0).into();
        assert_eq!(classify(&err), ExitCode::Lint);
        assert_eq!(exit_code_for(&err), 4);
    }

    #[test]
    fn classify_maps_environment_error_to_environment() {
        let err: anyhow::Error = EnvironmentError::new("cluster unreachable").into();
        assert_eq!(classify(&err), ExitCode::Environment);
        assert_eq!(exit_code_for(&err), 3);
    }

    #[test]
    fn classify_defaults_uncategorized_to_general() {
        let err = anyhow::anyhow!("something unexpected happened");
        assert_eq!(classify(&err), ExitCode::General);
        assert_eq!(exit_code_for(&err), 1);
    }

    #[test]
    fn exit_code_for_prefers_child_status_over_catalog() {
        // A child status wins even when it collides with a reserved code.
        let err: anyhow::Error = ExitCodeError(3).into();
        assert_eq!(exit_code_for(&err), 3);
        let err: anyhow::Error = ExitCodeError(137).into();
        assert_eq!(exit_code_for(&err), 137);
    }

    #[test]
    fn exit_code_for_remaps_child_zero_to_one() {
        let err: anyhow::Error = ExitCodeError(0).into();
        assert_eq!(exit_code_for(&err), 1);
    }
}
