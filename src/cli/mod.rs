//! Shared CLI definitions for the runtime binary, completion generation, and
//! generated manpages.
#![allow(missing_docs)]

use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::sync::OnceLock;

use clap::builder::styling::{AnsiColor, Styles};
use clap::parser::ValueSource;
use clap::{Arg, ColorChoice, CommandFactory, FromArgMatches, ValueEnum};

mod commands;
mod help;

pub use crate::term::ColorPolicy;
pub use commands::{
    CacheCommands, Cli, Commands, CompletionValueKind, DoctorCommands, JobsCommands,
    LineageRelationArg, NotebookCommands, RemoteArgs, RemoteCommands, RuntimeLaunchArgs,
    WorkspaceCommands, WorkspaceToolArgs,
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

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, ValueEnum)]
pub enum WatchGlyphMode {
    #[default]
    Auto,
    Utf8,
    Ascii,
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
    let explicit_files = collect_explicit_compose_files(&command, raw_args);
    if !explicit_files.is_empty() {
        cli.file = explicit_files;
        cli.file_from_env = false;
    } else {
        cli.file_from_env = matches.value_source("file") == Some(ValueSource::EnvVariable);
        if cli.file_from_env && cli.file.len() == 1 {
            cli.file = split_compose_file_env(cli.file[0].as_os_str());
        }
    }
    cli
}

/// Scans `raw_args` (including `argv[0]`) using Clap's command tree to collect
/// every explicit `-f`/`--file` occurrence in exact command-line order across
/// root and nested subcommands.
///
/// Clap 4 overwrites parent global `ArgAction::Append` values when the same
/// global flag is passed both before and after a subcommand (for example
/// `hpc-compose -f base.yaml context -f overlay.yaml`). Walking the built Clap
/// command tree preserves all occurrences while respecting value-taking flags,
/// `--`, and `trailing_var_arg` command payloads.
fn collect_explicit_compose_files(root: &clap::Command, raw_args: &[OsString]) -> Vec<PathBuf> {
    if raw_args.len() <= 1 {
        return Vec::new();
    }
    let tree = CliScanNode::from_built_command(root);
    let mut files = Vec::new();
    let _ = scan_cli_args_for_files_and_payload(&tree, &raw_args[1..], Some(&mut files));
    files
}

/// Returns the index in `args` (excluding `argv[0]`) where positional trailing
/// payload begins—either at a literal `--` separator or at the first positional
/// argument of a subcommand that declares `trailing_var_arg = true` (such as
/// `shell`, `run`, `alloc`, or `notebook`).
#[must_use]
pub fn find_trailing_payload_start(args: &[String]) -> Option<usize> {
    let tree = cached_cli_scan_tree();
    let os_args: Vec<OsString> = args.iter().map(OsString::from).collect();
    scan_cli_args_for_files_and_payload(tree, &os_args, None)
}

struct CliScanNode {
    value_long_flags: Vec<String>,
    value_short_flags: Vec<char>,
    trailing_var_arg_positional_index: Option<usize>,
    subcommands: Vec<(Vec<String>, CliScanNode)>,
}

impl CliScanNode {
    fn from_built_command(cmd: &clap::Command) -> Self {
        let mut value_long_flags = Vec::new();
        let mut value_short_flags = Vec::new();
        for arg in cmd.get_arguments() {
            if arg.get_action().takes_values() && !arg.is_require_equals_set() {
                if let Some(long) = arg.get_long() {
                    value_long_flags.push(long.to_string());
                }
                if let Some(aliases) = arg.get_all_aliases() {
                    for alias in aliases {
                        value_long_flags.push(alias.to_string());
                    }
                }
                if let Some(short) = arg.get_short() {
                    value_short_flags.push(short);
                }
                if let Some(aliases) = arg.get_all_short_aliases() {
                    value_short_flags.extend(aliases);
                }
            }
        }
        let trailing_var_arg_positional_index = cmd
            .get_positionals()
            .enumerate()
            .find_map(|(idx, pos)| pos.is_trailing_var_arg_set().then_some(idx));
        let subcommands = cmd
            .get_subcommands()
            .map(|sub| {
                let mut names = vec![sub.get_name().to_string()];
                names.extend(sub.get_all_aliases().map(str::to_string));
                (names, Self::from_built_command(sub))
            })
            .collect();
        Self {
            value_long_flags,
            value_short_flags,
            trailing_var_arg_positional_index,
            subcommands,
        }
    }

    fn takes_separate_value_long(&self, name: &str) -> bool {
        self.value_long_flags.iter().any(|flag| flag == name)
    }

    fn takes_separate_value_short(&self, ch: char) -> bool {
        self.value_short_flags.contains(&ch)
    }

    fn find_subcommand(&self, name: &str) -> Option<&CliScanNode> {
        self.subcommands
            .iter()
            .find(|(names, _)| names.iter().any(|candidate| candidate == name))
            .map(|(_, node)| node)
    }
}

fn cached_cli_scan_tree() -> &'static CliScanNode {
    static TREE: OnceLock<CliScanNode> = OnceLock::new();
    TREE.get_or_init(|| {
        // Building the full Clap derive tree in unoptimized debug builds can
        // exceed the default 2 MiB worker-thread stack size, so initialize it
        // once on a dedicated thread with a generous stack.
        std::thread::Builder::new()
            .name("hpc-compose-cli-scan-tree".to_string())
            .stack_size(16 * 1024 * 1024)
            .spawn(|| {
                let mut built = build_cli_command();
                built.build();
                CliScanNode::from_built_command(&built)
            })
            .expect("spawn cli scan tree builder thread")
            .join()
            .expect("cli scan tree builder thread panicked")
    })
}

fn strip_os_prefix<'a>(value: &'a OsStr, prefix: &str) -> Option<&'a OsStr> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        value
            .as_bytes()
            .strip_prefix(prefix.as_bytes())
            .map(OsStr::from_bytes)
    }
    #[cfg(not(unix))]
    {
        value.to_str()?.strip_prefix(prefix).map(OsStr::new)
    }
}

fn os_starts_with(value: &OsStr, prefix: &str) -> bool {
    strip_os_prefix(value, prefix).is_some()
}

fn scan_cli_args_for_files_and_payload(
    root: &CliScanNode,
    args: &[OsString],
    mut files: Option<&mut Vec<PathBuf>>,
) -> Option<usize> {
    let mut current_cmd = root;
    let mut positional_index = 0usize;
    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_os_str();
        if arg == "--" {
            return Some(i);
        }
        if arg == "-f" || arg == "--file" {
            if let Some(val) = args.get(i + 1) {
                if let Some(out) = files.as_deref_mut() {
                    out.push(PathBuf::from(val));
                }
                i += 2;
                continue;
            }
            i += 1;
            continue;
        }
        if let Some(rest) = strip_os_prefix(arg, "--file=") {
            if let Some(out) = files.as_deref_mut() {
                out.push(PathBuf::from(rest));
            }
            i += 1;
            continue;
        }
        if let Some(long_body) = strip_os_prefix(arg, "--") {
            let long_str = long_body.to_string_lossy();
            if long_str.contains('=') {
                i += 1;
                continue;
            }
            if current_cmd.takes_separate_value_long(&long_str) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if os_starts_with(arg, "-") && arg != "-" {
            // Walk short-flag cluster (e.g. `-qf foo.yaml`, `-ffoo.yaml`, `-f=foo.yaml`, `-e KEY=VAL`).
            #[cfg(unix)]
            let raw_bytes = {
                use std::os::unix::ffi::OsStrExt;
                &arg.as_bytes()[1..]
            };
            #[cfg(not(unix))]
            let raw_owned = arg.to_string_lossy().into_owned();
            #[cfg(not(unix))]
            let raw_bytes = &raw_owned.as_bytes()[1..];

            let mut consumed_next = false;
            let mut pos = 0;
            while pos < raw_bytes.len() {
                let b = raw_bytes[pos];
                let ch = b as char;
                if ch == 'f' {
                    let remainder = &raw_bytes[pos + 1..];
                    if !remainder.is_empty() {
                        let remainder = remainder.strip_prefix(b"=").unwrap_or(remainder);
                        if let Some(out) = files.as_deref_mut() {
                            #[cfg(unix)]
                            {
                                use std::os::unix::ffi::OsStrExt;
                                out.push(PathBuf::from(OsStr::from_bytes(remainder)));
                            }
                            #[cfg(not(unix))]
                            {
                                out.push(PathBuf::from(
                                    String::from_utf8_lossy(remainder).as_ref(),
                                ));
                            }
                        }
                    } else if let Some(val) = args.get(i + 1) {
                        if let Some(out) = files.as_deref_mut() {
                            out.push(PathBuf::from(val));
                        }
                        consumed_next = true;
                    }
                    break;
                }
                if current_cmd.takes_separate_value_short(ch) {
                    if pos + 1 >= raw_bytes.len() {
                        consumed_next = true;
                    }
                    break;
                }
                pos += 1;
            }
            i += if consumed_next { 2 } else { 1 };
            continue;
        }
        if let Some(arg_str) = arg.to_str()
            && let Some(sub) = current_cmd.find_subcommand(arg_str)
        {
            current_cmd = sub;
            positional_index = 0;
            i += 1;
            continue;
        }
        if current_cmd.trailing_var_arg_positional_index == Some(positional_index) {
            return Some(i);
        }
        positional_index += 1;
        i += 1;
    }
    None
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

    #[test]
    fn explicit_compose_files_preserve_straddling_order_and_ignore_payload() {
        let tree = cached_cli_scan_tree();
        let collect = |argv: &[&str]| {
            let os = args(argv);
            let mut out = Vec::new();
            let _ = scan_cli_args_for_files_and_payload(tree, &os[1..], Some(&mut out));
            out
        };

        assert_eq!(
            collect(&[
                "hpc-compose",
                "-f",
                "base.yaml",
                "context",
                "-f",
                "overlay.yaml",
                "--file=extra.yaml",
                "-fattached.yaml",
            ]),
            vec![
                PathBuf::from("base.yaml"),
                PathBuf::from("overlay.yaml"),
                PathBuf::from("extra.yaml"),
                PathBuf::from("attached.yaml"),
            ]
        );
        assert_eq!(
            collect(&[
                "hpc-compose",
                "-f",
                "base.yaml",
                "jobs",
                "list",
                "-f",
                "overlay.yaml",
            ]),
            vec![PathBuf::from("base.yaml"), PathBuf::from("overlay.yaml")]
        );
        // Trailing payload of `shell` and `run` (even without `--`) must never leak `-f`.
        assert_eq!(
            collect(&[
                "hpc-compose",
                "-f",
                "base.yaml",
                "shell",
                "--service",
                "app",
                "curl",
                "-fsSL",
                "https://example.com",
            ]),
            vec![PathBuf::from("base.yaml")]
        );
        assert_eq!(
            collect(&[
                "hpc-compose",
                "-f",
                "base.yaml",
                "run",
                "train",
                "python",
                "-f",
                "not-a-compose.yaml",
            ]),
            vec![PathBuf::from("base.yaml")]
        );
        // Full `parse_cli_from` preserves both straddling files in exact order.
        std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(|| {
                let parsed = parse_cli_from(&args(&[
                    "hpc-compose",
                    "-f",
                    "base.yaml",
                    "context",
                    "-f",
                    "overlay.yaml",
                ]));
                assert_eq!(
                    parsed.file,
                    vec![PathBuf::from("base.yaml"), PathBuf::from("overlay.yaml")]
                );
                assert!(!parsed.file_from_env);
            })
            .expect("spawn parse thread")
            .join()
            .expect("parse thread panicked");
    }

    #[test]
    fn find_trailing_payload_start_handles_separator_and_bare_trailing_commands() {
        let to_vec = |items: &[&str]| items.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            find_trailing_payload_start(&to_vec(&[
                "shell",
                "--service",
                "app",
                "--remote",
                "hostname",
            ])),
            Some(4)
        );
        assert_eq!(
            find_trailing_payload_start(&to_vec(&[
                "shell",
                "--service",
                "app",
                "curl",
                "-fsSL",
                "https://example.com",
            ])),
            Some(3)
        );
        assert_eq!(
            find_trailing_payload_start(&to_vec(
                &["shell", "--service", "app", "--", "-f", "foo",]
            )),
            Some(3)
        );
        assert_eq!(
            find_trailing_payload_start(&to_vec(&["jobs", "list", "--all-profiles"])),
            None
        );
    }
}
