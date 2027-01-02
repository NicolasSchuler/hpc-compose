//! CLI binary entrypoint for `hpc-compose`.
//!
//! Collects raw OS arguments, handles the hidden shell-completion endpoint,
//! dispatches parsed commands into the library crate, renders failures once,
//! and exits with the stable typed exit code.

use hpc_compose::cli::parse_cli_from;
use hpc_compose::commands::{run_cli, run_completion_values_from_raw_args};
use hpc_compose::report_cli_error;

/// Restores default `SIGPIPE` disposition on Unix so piping stdout into
/// `head`, `grep -q`, `less`, or `true` terminates cleanly instead of
/// panicking on `ErrorKind::BrokenPipe`.
#[cfg(unix)]
fn reset_sigpipe() {
    // SAFETY: Setting SIGPIPE to SIG_DFL before spawning worker threads is
    // async-signal-safe and standard for pure read-only Unix CLI output.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

fn main() {
    let raw_args = std::env::args_os().collect::<Vec<_>>();
    match run_completion_values_from_raw_args(&raw_args) {
        Ok(true) => return,
        Ok(false) => {}
        Err(err) => {
            let code = hpc_compose::exit::exit_code_for(&err);
            report_cli_error(err, code);
            std::process::exit(code);
        }
    }
    let cli = parse_cli_from(&raw_args);
    #[cfg(unix)]
    if cli.command.allows_default_sigpipe() {
        reset_sigpipe();
    }
    if let Err(err) = run_cli(cli) {
        // Primary process exit site for command results (two narrow boundary
        // exceptions also exit directly: `src/cli/mod.rs` for zero-argument
        // help and Clap parse/help/version exits, and `src/watch_ui/terminal.rs`
        // for terminal signal re-raise). Derive the process code from the typed
        // error layer's stable catalog (see `hpc_compose::exit`): 1 (generic),
        // 2 (usage/spec), 3 (environment), 4 (lint), 130 (Ctrl-C), or a child
        // process's own status.
        let code = hpc_compose::exit::exit_code_for(&err);
        // Renders the failure exactly once: silent for a child's pass-through
        // status, one line for Ctrl-C or details the command already printed,
        // an NDJSON object under `--format json`, a Miette diagnostic for spec
        // errors, and `error:`/`caused by:` lines otherwise.
        report_cli_error(err, code);
        std::process::exit(code);
    }
}
