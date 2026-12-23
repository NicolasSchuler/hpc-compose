use hpc_compose::cli::parse_cli_from;
#[cfg(unix)]
use hpc_compose::cli::{
    AuthoringCommand, CacheCommands, Commands, LifecycleCommand, ObservationCommand,
};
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

/// Returns `true` only for pure read-only, non-interactive commands whose
/// stdout output is safe to terminate directly via `SIGPIPE` (`SIG_DFL`).
///
/// Stateful, file-writing, interactive, SSH/remote, or lock-holding commands
/// keep Rust's default `SIG_IGN` so RAII guards (invocation locks, raw-mode
/// terminal state, child cleanup, and atomic state commits) always unwind, and
/// commands with explicit `BrokenPipe => Ok(())` handlers (`schema`,
/// `completions`) keep exiting 0 cleanly.
#[cfg(unix)]
fn allows_default_sigpipe(command: &Commands) -> bool {
    matches!(
        command,
        Commands::Authoring(
            AuthoringCommand::Validate { .. }
                | AuthoringCommand::Plan { .. }
                | AuthoringCommand::Inspect { .. }
                | AuthoringCommand::Config { .. }
                | AuthoringCommand::Context { .. }
                | AuthoringCommand::Explain { .. }
                | AuthoringCommand::Render { output: None, .. }
                | AuthoringCommand::Lint {
                    fix: false,
                    migrate: false,
                    ..
                }
                | AuthoringCommand::Lint { dry_run: true, .. }
        ) | Commands::Observation(ObservationCommand::Prompt { .. })
            | Commands::Lifecycle(LifecycleCommand::Cache {
                command: CacheCommands::List { .. } | CacheCommands::Inspect { .. }
            })
    )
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
    if allows_default_sigpipe(&cli.command) {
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

#[cfg(all(test, unix))]
mod tests {
    use std::ffi::OsString;

    use hpc_compose::cli::parse_cli_from;

    use super::allows_default_sigpipe;

    fn parse_command(args: &[&str]) -> hpc_compose::cli::Commands {
        let os_args: Vec<OsString> = args.iter().map(OsString::from).collect();
        std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(move || parse_cli_from(&os_args).command)
            .expect("spawn cli parser thread")
            .join()
            .expect("cli parser thread panicked")
    }

    #[test]
    fn default_sigpipe_is_limited_to_pure_read_only_stdout_commands() {
        for allowed in [
            &["hpc-compose", "plan"][..],
            &["hpc-compose", "render"][..],
            &["hpc-compose", "validate"][..],
            &["hpc-compose", "config"][..],
            &["hpc-compose", "context"][..],
            &["hpc-compose", "inspect"][..],
            &["hpc-compose", "explain"][..],
            &["hpc-compose", "lint"][..],
            &["hpc-compose", "lint", "--fix", "--dry-run"][..],
            &["hpc-compose", "lint", "--migrate", "--dry-run"][..],
            &["hpc-compose", "prompt"][..],
            &["hpc-compose", "cache", "list"][..],
            &["hpc-compose", "cache", "inspect"][..],
        ] {
            let cmd = parse_command(allowed);
            assert!(
                allows_default_sigpipe(&cmd),
                "read-only command {allowed:?} should allow SIG_DFL SIGPIPE"
            );
        }

        for guarded in [
            &["hpc-compose", "up"][..],
            &["hpc-compose", "watch"][..],
            &["hpc-compose", "down"][..],
            &["hpc-compose", "cancel"][..],
            &["hpc-compose", "notebook"][..],
            &["hpc-compose", "dev"][..],
            &["hpc-compose", "run", "app", "--", "true"][..],
            &["hpc-compose", "prepare"][..],
            &["hpc-compose", "render", "-o", "job.sbatch"][..],
            &["hpc-compose", "lint", "--fix"][..],
            &["hpc-compose", "lint", "--migrate"][..],
            &["hpc-compose", "schema"][..],
            &["hpc-compose", "completions", "bash"][..],
            &["hpc-compose", "cache", "prune", "--all-unused"][..],
            &["hpc-compose", "remote", "status"][..],
        ] {
            let cmd = parse_command(guarded);
            assert!(
                !allows_default_sigpipe(&cmd),
                "stateful/interactive/broken-pipe-handled command {guarded:?} must keep SIG_IGN"
            );
        }
    }
}
