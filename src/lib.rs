//! Contributor-facing library surface for `hpc-compose`.
//!
//! The documented core pipeline comprises four modules:
//!
//! 1. [`spec`] parses and validates the Compose-like input file.
//! 2. [`planner`] normalizes the validated spec into a deterministic plan.
//! 3. [`runtime_plan`] derives the runtime-ready service model and cache paths.
//! 4. [`render`] generates the batch or local script executed by Slurm or host runs.
//!
//! Internal CLI and runtime support modules (`context`, `prepare`, `job`,
//! `cache`, `trust`, `exit`, `cli`, `commands`, `manpages`) are kept
//! accessible only for the binary entrypoint, benches, and integration tests
//! and are hidden from public rustdoc.
//!
//! This crate is primarily an implementation detail of the CLI. Public items
//! are exposed so the binary and integration tests can share the same logic;
//! they are documented for contributors, not as a semver-stable general
//! purpose API.
//!
//! ```no_run
//! use std::path::Path;
//!
//! use hpc_compose::planner::build_plan;
//! use hpc_compose::render::render_script;
//! use hpc_compose::runtime_plan::build_runtime_plan;
//! use hpc_compose::spec::ComposeSpec;
//!
//! let compose_path = Path::new("compose.yaml");
//! let spec = ComposeSpec::load(compose_path)?;
//! let plan = build_plan(compose_path, spec)?;
//! let runtime_plan = build_runtime_plan(&plan);
//! let script = render_script(&runtime_plan)?;
//! assert!(script.contains("#SBATCH"));
//! # Ok::<(), anyhow::Error>(())
//! ```
#![warn(missing_docs, unreachable_pub)]

extern crate self as hpc_compose;

#[doc(hidden)]
pub mod cache;
#[doc(hidden)]
pub mod cli;
pub(crate) mod cluster;
/// CLI command orchestration used by the binary entrypoint.
#[doc(hidden)]
pub mod commands;
#[doc(hidden)]
pub mod context;
pub(crate) mod design_tokens;
pub(crate) mod diagnostics;
pub(crate) mod domain;
pub(crate) mod dotenv;
/// Process exit-code propagation for direct-execution commands.
#[doc(hidden)]
pub mod exit;
pub(crate) mod findings;
pub(crate) mod insight;
pub(crate) mod interrupt;
#[doc(hidden)]
pub mod job;
pub(crate) mod launch_environment;
pub(crate) mod lint;
pub(crate) mod lint_fix;
#[doc(hidden)]
pub mod manpages;
pub(crate) mod memory;
pub(crate) mod mpi_util;
pub(crate) mod output;
pub(crate) mod path_util;
pub mod planner;
pub(crate) mod platform;
pub(crate) mod preflight;
#[doc(hidden)]
pub mod prepare;
pub(crate) mod process_probe;
pub(crate) mod progress;
pub(crate) mod readiness_analysis;
pub(crate) mod readiness_util;
pub(crate) mod redaction;
pub mod render;
pub(crate) mod report;
pub(crate) mod runtime_control;
pub mod runtime_plan;
pub(crate) mod schema;
pub(crate) mod secure_io;
pub(crate) mod shell_quote;
pub(crate) mod signing;
pub mod spec;
pub(crate) mod spec_error;
pub(crate) mod submission_environment;
pub(crate) mod suggest;
pub(crate) mod term;
pub(crate) mod terminal_state;
pub(crate) mod time_util;
pub(crate) mod tracked_paths;
#[doc(hidden)]
pub mod trust;
pub(crate) mod watch_ui;
pub(crate) mod workspace;

/// Converts a CLI failure into a rendered diagnostic report while preserving
/// structured spec diagnostics when they are present inside an `anyhow::Error`.
pub fn cli_error_report(error: anyhow::Error) -> miette::Report {
    diagnostics::cli_error_report(error)
}

/// Writes a failed command's final error to stderr: an NDJSON object in
/// `--format json` mode, a single summary line when the command already
/// printed the details, a Miette diagnostic for spec errors, and plain
/// `error:`/`caused by:` lines otherwise.
pub fn report_cli_error(error: anyhow::Error, exit_code: i32) {
    diagnostics::report_cli_error(error, exit_code);
}

/// The concise stderr line for a command stopped by Ctrl-C, or `None` when
/// `error` is not an interruption. The binary prints this instead of a full
/// diagnostic report: an interruption is a user decision, not a failure, and
/// the interrupted command has already said what is still running.
#[must_use]
pub fn interrupted_message(error: &anyhow::Error) -> Option<String> {
    let interrupted = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<interrupt::InterruptedError>())?;
    let style = term::StyleContext::stderr();
    Some(format!(
        "{} {interrupted}",
        style.warning(style.glyph_warn())
    ))
}

/// Test-only shared synchronization primitives.
///
/// Declared last so it does not trip `clippy::items-after-test-module`.
#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::{Mutex, OnceLock};

    /// Process-wide lock serializing tests that mutate global process state
    /// (environment variables, `set_current_dir`, etc.).
    ///
    /// All in-crate unit tests share this single mutex so that env mutation is
    /// serialized across modules within the one lib-test binary — per-module
    /// mutexes cannot do this because each guards a distinct critical section.
    /// Call sites acquire with `env_lock().lock().expect(..)`, matching the
    /// prior per-module pattern (a poisoned lock surfaces as a test panic).
    pub(crate) fn env_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }
}
