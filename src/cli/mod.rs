//! Shared CLI definitions for the runtime binary, completion generation, and
//! generated manpages.
#![allow(missing_docs)]

use std::ffi::{OsStr, OsString};
use std::path::PathBuf;

use clap::builder::styling::{AnsiColor, Styles};
use clap::parser::ValueSource;
use clap::{Arg, ColorChoice, CommandFactory, FromArgMatches, ValueEnum};

mod commands;
mod help;

pub use crate::term::ColorPolicy;
pub use commands::{
    CacheCommands, Cli, Commands, CompletionValueKind, DoctorCommands, JobsCommands,
    LineageRelationArg, NotebookCommands, RemoteArgs, RuntimeLaunchArgs, WorkspaceCommands,
    WorkspaceToolArgs,
};

/// ANSI-16 help palette so styled help follows the terminal theme. Clap strips
/// the escapes when `--color never`, `NO_COLOR`, or a non-TTY disables color.
pub const HELP_STYLES: Styles = Styles::styled()
    .header(AnsiColor::Green.on_default().bold())
    .usage(AnsiColor::Green.on_default().bold())
    .literal(AnsiColor::Cyan.on_default().bold())
    .placeholder(AnsiColor::Cyan.on_default())
    .error(AnsiColor::Red.on_default().bold())
    .valid(AnsiColor::Green.on_default())
    .invalid(AnsiColor::Yellow.on_default());
pub use help::examples_for_path;

#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum OutputFormat {
    Text,
    Json,
}

/// Interactive server preset for the `notebook` command.
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum NotebookKindArg {
    /// JupyterLab notebook server.
    Jupyter,
    /// VS Code remote tunnel (`code tunnel`).
    Vscode,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum StatsOutputFormat {
    Text,
    Json,
    Csv,
    Jsonl,
}

/// Output format for tabular commands that additionally support CSV, i.e. the
/// N-way `diff --jobs` matrix (column-per-run). CSV is table-specific and
/// cannot live on the shared [`OutputFormat`] (which is Text/Json only).
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum CsvOutputFormat {
    Text,
    Json,
    Csv,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum DependencyOutputFormat {
    Text,
    Dot,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum WatchMode {
    Auto,
    Tui,
    Line,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum HoldOnExit {
    Never,
    Failure,
    Always,
}

/// Controls whether `up --remote` bootstraps/upgrades `hpc-compose` on the login
/// node before delegating.
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum RemoteInstallMode {
    /// Install the newest release only when the login node's `hpc-compose` is
    /// missing or older than the local version.
    Auto,
    /// Never install; fail with a clear error if the login node's binary is
    /// missing or too old (use on locked-down/air-gapped login nodes).
    Never,
    /// Always (re)install the newest release before delegating.
    Force,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum SchemaKind {
    Compose,
    Settings,
}

/// Parses process arguments into the top-level CLI struct.
pub fn parse_cli() -> Cli {
    let raw_args = std::env::args_os().collect::<Vec<_>>();
    parse_cli_from(&raw_args)
}

/// Configures the presentation policy needed before Clap parses the command
/// line. This keeps explicit `--color` behavior consistent for help, parse
/// failures, and runtime diagnostics.
pub fn init_early_presentation(raw_args: &[OsString]) -> ColorPolicy {
    let policy = color_policy_from_raw_args(raw_args);
    crate::term::init_color(policy);
    crate::diagnostics::install_miette_handler();
    policy
}

/// Parses the supplied process arguments after applying their explicit color
/// policy to Clap itself.
///
/// A bare `hpc-compose` prints the short `Start here:` help to stdout and exits
/// 0 instead of clap's missing-subcommand usage error, so a first run teaches
/// the tool. (Clap's own `arg_required_else_help` cannot cover this alone: a
/// set `HPC_COMPOSE_*` environment default counts as a supplied argument.)
pub fn parse_cli_from(raw_args: &[OsString]) -> Cli {
    let policy = init_early_presentation(raw_args);
    let mut command = ignore_empty_env_defaults(build_cli_command(), |name| {
        std::env::var_os(name).is_some_and(|value| value.is_empty())
    })
    .color(match policy {
        ColorPolicy::Auto => ColorChoice::Auto,
        ColorPolicy::Always => ColorChoice::Always,
        ColorPolicy::Never => ColorChoice::Never,
    });
    if raw_args.len() <= 1 {
        let _ = command.print_help();
        std::process::exit(0);
    }
    let matches = command
        .try_get_matches_from_mut(raw_args)
        .unwrap_or_else(|err| err.exit());
    let mut cli =
        Cli::from_arg_matches(&matches).expect("Clap matches must construct the derived CLI");
    cli.file_from_env = matches.value_source("file") == Some(ValueSource::EnvVariable);
    if cli.file_from_env && cli.file.len() == 1 {
        cli.file = split_compose_file_env(cli.file[0].as_os_str());
    }
    cli
}

/// Splits an `HPC_COMPOSE_FILE` value using the platform path-list separator
/// (`:` on Unix, `;` on Windows) unless the raw value itself points to an
/// existing file on disk.
#[must_use]
pub fn split_compose_file_env(raw: &OsStr) -> Vec<PathBuf> {
    let literal = PathBuf::from(raw);
    if literal.exists() {
        return vec![literal];
    }
    let split = std::env::split_paths(raw)
        .filter(|path| !path.as_os_str().is_empty())
        .collect::<Vec<_>>();
    if split.is_empty() {
        vec![literal]
    } else {
        split
    }
}

/// Global options whose environment default is ignored while the variable is
/// set but empty, keyed by Clap argument id. `export HPC_COMPOSE_FILE=` then
/// behaves like an unset variable instead of an empty path or profile name.
/// `HPC_COMPOSE_OFFLINE` is absent because its falsey parser already reads an
/// empty value as "off".
const EMPTY_MEANS_UNSET_ENV_DEFAULTS: &[(&str, &str)] = &[
    ("file", "HPC_COMPOSE_FILE"),
    ("profile", "HPC_COMPOSE_PROFILE"),
    ("settings_file", "HPC_COMPOSE_SETTINGS_FILE"),
];

/// Drops the environment binding of every [`EMPTY_MEANS_UNSET_ENV_DEFAULTS`]
/// option whose variable `is_set_but_empty` reports. Clap captures environment
/// values when the argument is defined and would otherwise feed `""` to the
/// value parser. Explicit empty flags (`--file ""`) are still rejected.
fn ignore_empty_env_defaults(
    mut command: clap::Command,
    is_set_but_empty: impl Fn(&str) -> bool,
) -> clap::Command {
    for (id, variable) in EMPTY_MEANS_UNSET_ENV_DEFAULTS {
        if is_set_but_empty(variable) {
            command = command.mut_arg(*id, |arg| arg.env(None::<&'static str>));
        }
    }
    command
}

fn color_policy_from_raw_args(raw_args: &[OsString]) -> ColorPolicy {
    let mut policy = ColorPolicy::Auto;
    let mut index = 1;
    while index < raw_args.len() {
        let arg = &raw_args[index];
        // Everything after `--` belongs to a child command for the CLI's
        // trailing-argv surfaces (`run`, `alloc`, and `notebook`). Treating a
        // forwarded `--color=...` as our global flag would make the early Clap
        // and Miette renderers disagree with the `Cli` value parsed below.
        if arg == OsStr::new("--") {
            break;
        }
        if arg == OsStr::new("--color") {
            if let Some(value) = raw_args.get(index + 1).and_then(|value| value.to_str()) {
                policy = parse_early_color_value(value).unwrap_or(policy);
                index += 1;
            }
        } else if let Some(value) = arg
            .to_str()
            .and_then(|value| value.strip_prefix("--color="))
        {
            policy = parse_early_color_value(value).unwrap_or(policy);
        }
        index += 1;
    }
    policy
}

fn parse_early_color_value(value: &str) -> Option<ColorPolicy> {
    match value {
        "auto" => Some(ColorPolicy::Auto),
        "always" => Some(ColorPolicy::Always),
        "never" => Some(ColorPolicy::Never),
        _ => None,
    }
}

/// Builds the Clap command tree used by the binary, completion generator, and
/// manpage generator: the derived [`Cli`] plus the styled root help layout (the
/// short `Start here:` guide for `-h`, the described workflow groups and exit
/// codes for `--help`).
#[must_use]
pub fn build_cli_command() -> clap::Command {
    let command = Cli::command().styles(HELP_STYLES);
    let long_help = help::top_level_long_help(&command, &HELP_STYLES);
    command
        .help_template(help::root_help_template(&HELP_STYLES))
        .after_help(help::top_level_short_help(&HELP_STYLES))
        .after_long_help(long_help)
        // `notebook` synthesizes its own spec and rejects -f. A hidden,
        // non-global arg with the same id stops clap from propagating the
        // global -f/--file into notebook's help while still parsing a stray
        // `notebook -f X` so dispatch can reject it with a clear message.
        .mut_subcommand("notebook", |notebook| {
            notebook.arg(
                Arg::new("file")
                    .short('f')
                    .long("file")
                    .value_name("FILE")
                    .action(clap::ArgAction::Append)
                    .value_parser(clap::value_parser!(PathBuf))
                    .hide(true),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn early_color_policy_accepts_global_forms_and_last_value() {
        assert_eq!(
            color_policy_from_raw_args(&args(&[
                "hpc-compose",
                "plan",
                "--color=always",
                "--color",
                "never",
            ])),
            ColorPolicy::Never
        );
        assert_eq!(
            color_policy_from_raw_args(&args(&["hpc-compose", "--color", "always", "--help"])),
            ColorPolicy::Always
        );
        assert_eq!(
            color_policy_from_raw_args(&args(&["hpc-compose", "--help"])),
            ColorPolicy::Auto
        );
    }

    #[test]
    fn empty_environment_defaults_drop_only_their_own_env_binding() {
        let env_of = |command: &clap::Command, id: &str| {
            command
                .get_arguments()
                .find(|arg| arg.get_id() == id)
                .and_then(|arg| arg.get_env().map(|name| name.to_os_string()))
        };
        std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let untouched = ignore_empty_env_defaults(build_cli_command(), |_| false);
                for (id, variable) in EMPTY_MEANS_UNSET_ENV_DEFAULTS {
                    assert_eq!(env_of(&untouched, id), Some(OsString::from(variable)));
                }

                let cleared = ignore_empty_env_defaults(build_cli_command(), |name| {
                    name == "HPC_COMPOSE_FILE" || name == "HPC_COMPOSE_PROFILE"
                });
                assert_eq!(env_of(&cleared, "file"), None);
                assert_eq!(env_of(&cleared, "profile"), None);
                assert_eq!(
                    env_of(&cleared, "settings_file"),
                    Some(OsString::from("HPC_COMPOSE_SETTINGS_FILE"))
                );
                assert_eq!(
                    env_of(&cleared, "offline"),
                    Some(OsString::from("HPC_COMPOSE_OFFLINE"))
                );
            })
            .expect("spawn cli builder thread")
            .join()
            .expect("cli builder thread panicked");
    }

    #[test]
    fn invalid_early_color_value_is_left_for_clap_to_report() {
        assert_eq!(
            color_policy_from_raw_args(&args(&["hpc-compose", "--color=surprise", "--help"])),
            ColorPolicy::Auto
        );
    }

    #[test]
    fn early_color_policy_stops_at_the_forwarded_argv_separator() {
        assert_eq!(
            color_policy_from_raw_args(&args(&[
                "hpc-compose",
                "--color",
                "always",
                "run",
                "service",
                "--",
                "child",
                "--color=never",
            ])),
            ColorPolicy::Always
        );
        assert_eq!(
            color_policy_from_raw_args(&args(&[
                "hpc-compose",
                "run",
                "service",
                "--",
                "child",
                "--color=always",
            ])),
            ColorPolicy::Auto
        );
    }
}
