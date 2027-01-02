//! Shared CLI definitions for the runtime binary, completion generation, and
//! generated manpages.
#![allow(missing_docs)]

use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::sync::OnceLock;

use clap::builder::styling::{AnsiColor, Styles};
use clap::error::{ContextKind, ContextValue};
use clap::parser::ValueSource;
use clap::{Arg, ColorChoice, CommandFactory, FromArgMatches, ValueEnum};

mod commands;
mod help;

pub use crate::term::{ColorPolicy, TerminalNotificationMode};
pub use commands::{
    AccessCommand, AllocArgs, ArtifactSigningArgs, ArtifactsArgs, AuthoringCommand, CacheCommands,
    CancelArgs, CleanArgs, Cli, ClusterReportArgs, Commands, CompletionValueKind, ContainerBinArgs,
    DebugArgs, DevArgs, DiffArgs, DoctorArgs, DoctorBinArgs, DoctorCommands, DownArgs,
    EphemeralResourceArgs, EventsArgs, FabricSmokeArgs, InspectArgs, JobsCommands, JobsExportArgs,
    JobsListArgs, JobsTrendsArgs, LifecycleCommand, LineageRelationArg, LogsArgs, MpiSmokeArgs,
    NotebookArgs, NotebookCommands, ObservationCommand, PhasesArgs, PlanArgs, PreflightArgs,
    PrepareArgs, PromptArgs, PsArgs, PullArgs, ReachArgs, ReadinessArgs, RemoteArgs,
    RemoteCommands, ReportsCommand, RestartArgs, RunArgs, RuntimeLaunchArgs, ShellArgs,
    SlurmQueryBinArgs, SlurmSubmitBinArgs, StatsArgs, StatusArgs, SubmissionCommand, TestArgs,
    TrackedJobTargetArgs, UpArgs, WatchArgs, WorkspaceCommands, WorkspaceToolArgs,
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
pub(crate) use help::{
    ENV_COMPOSE_FILE, ENV_COMPOSE_OFFLINE, ENV_COMPOSE_PROFILE, ENV_COMPOSE_SETTINGS_FILE,
    EXIT_CODE_DOCS,
};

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
    /// Marimo reactive Python notebook server.
    Marimo,
    /// RStudio Server web IDE.
    Rstudio,
}

/// Runtime backend override for synthetic commands such as `notebook`.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, ValueEnum)]
pub enum RuntimeBackendArg {
    /// Pyxis/Enroot container runtime (default).
    #[default]
    Pyxis,
    /// Apptainer container runtime.
    Apptainer,
    /// Singularity container runtime.
    Singularity,
    /// Host runtime without a container image.
    Host,
}

impl RuntimeBackendArg {
    /// Converts this CLI backend selector into [`crate::spec::RuntimeBackend`].
    #[must_use]
    pub fn into_runtime_backend(self) -> crate::spec::RuntimeBackend {
        match self {
            Self::Pyxis => crate::spec::RuntimeBackend::Pyxis,
            Self::Apptainer => crate::spec::RuntimeBackend::Apptainer,
            Self::Singularity => crate::spec::RuntimeBackend::Singularity,
            Self::Host => crate::spec::RuntimeBackend::Host,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum StatsOutputFormat {
    Text,
    Json,
    Csv,
    Jsonl,
    Markdown,
}

/// Output format for tabular/comparison commands that additionally support CSV
/// and GitHub-Flavored Markdown (`diff`, `jobs trends`).
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum CsvOutputFormat {
    Text,
    Json,
    Csv,
    Markdown,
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

/// Output format for `hpc-compose prompt`.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, ValueEnum)]
pub enum PromptFormat {
    /// Plain single-line UTF-8 text (empty stdout when idle).
    #[default]
    Text,
    /// ANSI-colored compact segment for Starship (`[custom.hpc_compose]`), zsh, or fish.
    Starship,
    /// `tmux` status-line segment (`#[fg=...]...#[default]`).
    Tmux,
    /// Machine-readable JSON payload (`PromptOutput`, schema version 1).
    Json,
}

/// Local data source for `hpc-compose prompt` (never contacts SSH or Slurm).
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, ValueEnum)]
pub enum PromptSource {
    /// Prefer local `.hpc-compose/` when active/alerting, else fall back to `hpc-compose-bar` cache.
    #[default]
    Auto,
    /// Read only local `.hpc-compose/` tracking files under the current directory tree.
    Local,
    /// Read only `hpc-compose-bar`'s cached `snapshot.json`.
    Bar,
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

/// How much of the run `stats --receipt` / `--receipt-svg` shows.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, ValueEnum)]
pub enum StatsReceiptLayout {
    /// Every group, including utilization details, application metrics, and
    /// the findings headline.
    #[default]
    Full,
    /// What ran, what it cost, and how much was measured, set in larger type
    /// on the SVG card.
    Summary,
}

/// What `stats --receipt-svg` draws behind the paper card.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, ValueEnum)]
pub enum StatsReceiptBackdrop {
    /// A tinted rounded panel behind the card.
    #[default]
    Tinted,
    /// No panel: the card sits on whatever is behind the image.
    Transparent,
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
    apply_early_presentation(policy);
    policy
}

fn apply_early_presentation(policy: ColorPolicy) {
    crate::term::init_color(policy);
    crate::term::install_miette_handler();
}

/// Parses the supplied process arguments after applying their explicit color
/// policy to Clap itself.
///
/// A bare `hpc-compose` prints the short `Start here:` help to stdout and exits
/// 0 instead of clap's missing-subcommand usage error, so a first run teaches
/// the tool. (Clap's own `arg_required_else_help` cannot cover this alone: a
/// set `HPC_COMPOSE_*` environment default counts as a supplied argument.)
pub fn parse_cli_from(raw_args: &[OsString]) -> Cli {
    let mut explicit_files = Vec::new();
    let invocation = Invocation::capture(raw_args, &mut explicit_files);
    apply_early_presentation(invocation.color_policy);
    let mut command = build_cli_command();
    if invocation.asks_for_subcommand_help {
        command = without_global_options_in_help(command);
    }
    let mut command = ignore_empty_env_defaults(command, |name| {
        std::env::var_os(name).is_some_and(|value| value.is_empty())
    })
    .color(match invocation.color_policy {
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
        .unwrap_or_else(|mut err| {
            improve_subcommand_tip(&command, raw_args, &mut err);
            if is_bare_logs_follow_mistake(raw_args, &err) {
                let _ = err.print();
                eprintln!(
                    "\ntip: in hpc-compose, -f selects the compose file; use --follow to stream logs (for example: hpc-compose logs --follow)"
                );
                std::process::exit(err.exit_code());
            }
            err.exit()
        });
    let mut cli =
        Cli::from_arg_matches(&matches).expect("Clap matches must construct the derived CLI");
    cli.invocation = invocation;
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

/// Keep the process argument boundary together with the parsed command.
/// Global append flags can occur on either side of a subcommand. Clap alone
/// only retains the last group in that case, so collect every file in order
/// during the same walk that identifies the workload, color policy, effective
/// format, and help intent.
#[derive(Debug, Clone)]
pub(crate) struct Invocation {
    // Includes argv[0] for early presentation.
    flags: Vec<OsString>,
    pub(crate) payload: Vec<OsString>,
    color_policy: ColorPolicy,
    effective_format: Option<String>,
    asks_for_subcommand_help: bool,
}

impl Default for Invocation {
    fn default() -> Self {
        Self {
            flags: Vec::new(),
            payload: Vec::new(),
            color_policy: ColorPolicy::Auto,
            effective_format: None,
            asks_for_subcommand_help: false,
        }
    }
}

impl Invocation {
    pub(crate) fn capture(raw: &[OsString], files: &mut Vec<PathBuf>) -> Self {
        let args = raw.get(1..).unwrap_or_default();
        let mut flags = Vec::with_capacity(raw.len());
        let mut start = 0;
        let scan = cached_cli_scan_tree().scan_with_files(args, |i, prefix, path| {
            files.push(path.to_owned().into());
            if prefix > 0 {
                // Expand e.g. -qfbase.yaml here. Only the Clap-aware scan knows
                // whether 'f' is a flag or part of another option's value.
                let index = i + 1;
                let value = raw[index].as_encoded_bytes();
                let Ok(cluster) = std::str::from_utf8(&value[..prefix + 1]) else {
                    return;
                };
                flags.extend_from_slice(&raw[start..index]);
                flags.push(OsString::from(cluster));
                let mut file = OsString::from("-f");
                if value.len() > prefix + 2 {
                    file.push("=");
                    file.push(path);
                }
                flags.push(file);
                start = index + 1;
            }
        });
        let (head, payload) = raw.split_at(scan.payload_start.map_or(raw.len(), |i| i + 1));
        flags.extend_from_slice(&head[start..]);
        Self {
            flags,
            payload: payload.to_owned(),
            color_policy: scan.color_policy,
            effective_format: scan.effective_format,
            asks_for_subcommand_help: scan.asks_for_subcommand_help,
        }
    }

    pub(crate) fn arguments(&self) -> &[OsString] {
        self.flags.get(1..).unwrap_or_default()
    }

    /// Whether the invocation selects `--format json` / `--matrix-format json`.
    pub(crate) fn requests_json_output(&self) -> bool {
        self.effective_format.as_deref() == Some("json")
    }

    /// Whether the invocation selects a non-text output format (JSON, CSV, etc.).
    pub(crate) fn uses_structured_format(&self) -> bool {
        self.effective_format
            .as_deref()
            .is_some_and(|val| !val.eq_ignore_ascii_case("text"))
    }
}

/// Returns the index in `args` (excluding `argv[0]`) where positional trailing
/// payload begins—either at a literal `--` separator or at the first positional
/// argument of a subcommand that declares `trailing_var_arg = true` (such as
/// `shell`, `run`, `alloc`, or `notebook`).
#[must_use]
pub fn find_trailing_payload_start(args: &[String]) -> Option<usize> {
    let os_args: Vec<OsString> = args.iter().map(OsString::from).collect();
    trailing_payload_start_os(&os_args)
}

/// Same Clap-derived boundary for the original OS arguments, excluding argv[0].
pub(crate) fn trailing_payload_start_os(args: &[OsString]) -> Option<usize> {
    cached_cli_scan_tree().scan(args).payload_start
}

/// Returns the index in `raw_args` (including `argv[0]`) of `command_name`
/// when it appears as the first non-option word at top level, after only known
/// global CLI flags and their values.
pub(crate) fn top_level_command_index(raw_args: &[OsString], command_name: &str) -> Option<usize> {
    let args = raw_args.get(1..)?;
    let scan = cached_cli_scan_tree().scan(args);
    let idx = scan.first_top_level_positional_index?;
    let raw_idx = idx + 1;
    (raw_args.get(raw_idx).map(OsString::as_os_str) == Some(OsStr::new(command_name)))
        .then_some(raw_idx)
}

/// Returns the last `--format` or `--matrix-format` value before the workload
/// payload boundary in `raw_args` (including `argv[0]`).
#[cfg(test)]
pub(crate) fn effective_format_from_raw_args(raw_args: &[OsString]) -> Option<String> {
    let args = raw_args.get(1..).unwrap_or_default();
    cached_cli_scan_tree().scan(args).effective_format
}

/// Single-pass scan result produced by [`CliScanNode::scan_with_files`].
struct CliArgScan {
    payload_start: Option<usize>,
    color_policy: ColorPolicy,
    effective_format: Option<String>,
    subcommand_path: Vec<String>,
    asks_for_subcommand_help: bool,
    first_top_level_positional_index: Option<usize>,
}

struct CliScanNode {
    known_long_flags: Vec<String>,
    known_short_flags: Vec<char>,
    value_long_flags: Vec<String>,
    value_short_flags: Vec<char>,
    trailing_var_arg_positional_index: Option<usize>,
    trailing_allows_hyphen_values: bool,
    subcommands: Vec<(Vec<String>, CliScanNode)>,
}

impl CliScanNode {
    fn from_built_command(cmd: &clap::Command) -> Self {
        let mut known_long_flags = Vec::new();
        let mut known_short_flags = Vec::new();
        let mut value_long_flags = Vec::new();
        let mut value_short_flags = Vec::new();
        for arg in cmd.get_arguments() {
            let takes_separate_value =
                arg.get_action().takes_values() && !arg.is_require_equals_set();
            if let Some(long) = arg.get_long() {
                known_long_flags.push(long.to_string());
                if takes_separate_value {
                    value_long_flags.push(long.to_string());
                }
            }
            if let Some(aliases) = arg.get_all_aliases() {
                for alias in aliases {
                    known_long_flags.push(alias.to_string());
                    if takes_separate_value {
                        value_long_flags.push(alias.to_string());
                    }
                }
            }
            if let Some(short) = arg.get_short() {
                known_short_flags.push(short);
                if takes_separate_value {
                    value_short_flags.push(short);
                }
            }
            if let Some(aliases) = arg.get_all_short_aliases() {
                for alias in aliases {
                    known_short_flags.push(alias);
                    if takes_separate_value {
                        value_short_flags.push(alias);
                    }
                }
            }
        }
        let trailing_var_arg = cmd
            .get_positionals()
            .enumerate()
            .find(|(_, pos)| pos.is_trailing_var_arg_set());
        let trailing_var_arg_positional_index = trailing_var_arg.map(|(idx, _)| idx);
        let trailing_allows_hyphen_values =
            trailing_var_arg.is_some_and(|(_, pos)| pos.is_allow_hyphen_values_set());
        let subcommands = cmd
            .get_subcommands()
            .map(|sub| {
                let mut names = vec![sub.get_name().to_string()];
                names.extend(sub.get_all_aliases().map(str::to_string));
                (names, Self::from_built_command(sub))
            })
            .collect();
        Self {
            known_long_flags,
            known_short_flags,
            value_long_flags,
            value_short_flags,
            trailing_var_arg_positional_index,
            trailing_allows_hyphen_values,
            subcommands,
        }
    }

    fn is_known_long_flag(&self, name: &str) -> bool {
        self.known_long_flags.iter().any(|flag| flag == name)
    }

    fn is_known_short_flag(&self, ch: char) -> bool {
        self.known_short_flags.contains(&ch)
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

    fn scan(&self, args: &[OsString]) -> CliArgScan {
        self.scan_with_files(args, |_, _, _| {})
    }

    /// Walks `args` (excluding `argv[0]`) once against the Clap command tree,
    /// collecting files, workload payload start, early `--color`, effective
    /// `--format`/`--matrix-format`, matched subcommand path, subcommand help
    /// intent, and the first top-level positional token index.
    fn scan_with_files(
        &self,
        args: &[OsString],
        mut on_file: impl FnMut(usize, usize, &OsStr),
    ) -> CliArgScan {
        let mut current_cmd = self;
        let mut positional_index = 0usize;
        let mut subcommand_path = Vec::new();
        let mut subcommand_matching_closed = false;
        let mut in_help = false;
        let mut asks_for_subcommand_help = false;
        let mut color_policy = ColorPolicy::Auto;
        let mut effective_format: Option<String> = None;
        let mut saw_non_forwarding_root_flag = false;
        let mut first_top_level_positional_index = None;
        let mut payload_start = None;
        let mut i = 0;

        while i < args.len() {
            let arg = args[i].as_os_str();
            if arg == "--" {
                payload_start = Some(i);
                break;
            }
            let at_trailing_hyphen_boundary = current_cmd.trailing_var_arg_positional_index
                == Some(positional_index)
                && current_cmd.trailing_allows_hyphen_values;
            if arg == "-f" || arg == "--file" {
                if let Some(val) = args.get(i + 1) {
                    on_file(i, 0, val);
                    i += 2;
                    continue;
                }
                i += 1;
                continue;
            }
            if let Some(rest) = strip_os_prefix(arg, "--file=") {
                on_file(i, 0, rest);
                i += 1;
                continue;
            }
            if let Some(long_body) = strip_os_prefix(arg, "--") {
                let long_str = long_body.to_string_lossy();
                let (flag_name, inline_value) = match long_str.split_once('=') {
                    Some((name, val)) => (name, Some(val)),
                    None => (long_str.as_ref(), None),
                };
                if at_trailing_hyphen_boundary && !current_cmd.is_known_long_flag(flag_name) {
                    payload_start = Some(i);
                    break;
                }
                if subcommand_path.is_empty()
                    && (!current_cmd.is_known_long_flag(flag_name)
                        || matches!(flag_name, "help" | "version"))
                {
                    saw_non_forwarding_root_flag = true;
                }
                if flag_name == "help" && inline_value.is_none() && !subcommand_path.is_empty() {
                    asks_for_subcommand_help = true;
                }
                if let Some(val) = inline_value {
                    match flag_name {
                        "color" => {
                            color_policy = parse_early_color_value(val).unwrap_or(color_policy);
                        }
                        "format" | "matrix-format" => {
                            effective_format = Some(val.to_string());
                        }
                        _ => {}
                    }
                    i += 1;
                    continue;
                }
                if current_cmd.takes_separate_value_long(flag_name) {
                    if let Some(val) = args.get(i + 1) {
                        match flag_name {
                            "color" => {
                                if let Some(val_str) = val.to_str() {
                                    color_policy =
                                        parse_early_color_value(val_str).unwrap_or(color_policy);
                                }
                            }
                            "format" | "matrix-format" => {
                                effective_format = Some(val.to_string_lossy().into_owned());
                            }
                            _ => {}
                        }
                    }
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
                    if at_trailing_hyphen_boundary && !current_cmd.is_known_short_flag(ch) {
                        payload_start = Some(i);
                        break;
                    }
                    if subcommand_path.is_empty()
                        && (!current_cmd.is_known_short_flag(ch) || matches!(ch, 'h' | 'V'))
                    {
                        saw_non_forwarding_root_flag = true;
                    }
                    if ch == 'f' {
                        let remainder = &raw_bytes[pos + 1..];
                        if !remainder.is_empty() {
                            let remainder = remainder.strip_prefix(b"=").unwrap_or(remainder);
                            #[cfg(unix)]
                            {
                                use std::os::unix::ffi::OsStrExt;
                                on_file(i, pos, OsStr::from_bytes(remainder));
                            }
                            #[cfg(not(unix))]
                            on_file(
                                i,
                                pos,
                                OsStr::new(String::from_utf8_lossy(remainder).as_ref()),
                            );
                        } else if let Some(val) = args.get(i + 1) {
                            on_file(i, pos, val);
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
                if payload_start.is_some() {
                    break;
                }
                i += if consumed_next { 2 } else { 1 };
                continue;
            }
            if let Some(arg_str) = arg.to_str() {
                if !in_help && arg_str == "help" {
                    if !subcommand_path.is_empty() {
                        asks_for_subcommand_help = true;
                    }
                    in_help = true;
                    subcommand_matching_closed = true;
                    i += 1;
                    continue;
                }
                if in_help {
                    if current_cmd.find_subcommand(arg_str).is_some() {
                        asks_for_subcommand_help = true;
                    }
                    i += 1;
                    continue;
                }
                if !subcommand_matching_closed
                    && let Some(sub) = current_cmd.find_subcommand(arg_str)
                {
                    subcommand_path.push(arg_str.to_string());
                    current_cmd = sub;
                    positional_index = 0;
                    i += 1;
                    continue;
                }
            }
            if subcommand_path.is_empty()
                && !saw_non_forwarding_root_flag
                && first_top_level_positional_index.is_none()
            {
                first_top_level_positional_index = Some(i);
            }
            subcommand_matching_closed = true;
            if current_cmd.trailing_var_arg_positional_index == Some(positional_index) {
                payload_start = Some(i);
                break;
            }
            positional_index += 1;
            i += 1;
        }

        CliArgScan {
            payload_start,
            color_policy,
            effective_format,
            subcommand_path,
            asks_for_subcommand_help,
            first_top_level_positional_index,
        }
    }
}

fn cached_cli_scan_tree() -> &'static CliScanNode {
    static TREE: OnceLock<CliScanNode> = OnceLock::new();
    TREE.get_or_init(|| {
        let mut built = build_cli_command();
        built.build();
        CliScanNode::from_built_command(&built)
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
    ("file", ENV_COMPOSE_FILE),
    ("profile", ENV_COMPOSE_PROFILE),
    ("settings_file", ENV_COMPOSE_SETTINGS_FILE),
];

/// Drops the environment binding of every [`EMPTY_MEANS_UNSET_ENV_DEFAULTS`]
/// option whose variable `is_set_but_empty` reports. Clap captures environment
/// values when the argument is defined and would otherwise feed `""` to the
/// value parser. Explicit empty flags (`--file ""`) are still rejected.
pub(crate) fn ignore_empty_env_defaults(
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
    let args = raw_args.get(1..).unwrap_or_default();
    cached_cli_scan_tree().scan(args).color_policy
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
    let command = command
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
        });
    compact_short_help(command, true)
}

/// Keeps `-h` concise by hiding repetitive `Global options`, `Tool overrides`,
/// and `Remote` blocks from short help while preserving every option in
/// `--help`, completions, and generated manpages.
fn compact_short_help(mut cmd: clap::Command, is_root: bool) -> clap::Command {
    let is_remote_cmd = cmd.get_name() == "remote";
    let ids_to_hide: Vec<clap::Id> = cmd
        .get_arguments()
        .filter(|arg| {
            let heading = arg.get_help_heading();
            if is_root {
                heading == Some(commands::GLOBAL_OPTIONS_HEADING)
            } else {
                heading == Some(commands::TOOL_OVERRIDES_HEADING)
                    || (!is_remote_cmd && heading == Some(commands::REMOTE_HEADING))
            }
        })
        .map(|arg| arg.get_id().clone())
        .collect();
    for id in ids_to_hide {
        cmd = cmd.mut_arg(id, |arg| arg.hide_short_help(true));
    }
    if !is_root && !cmd.is_hide_set() {
        let existing = cmd.get_after_help().map(ToString::to_string);
        if cmd.get_after_long_help().is_none() {
            cmd = cmd.after_long_help(existing.clone().unwrap_or_default());
        }
        let note = "Global options: hpc-compose --help (run with --help for tool overrides and remote flags)";
        let updated = match existing {
            Some(text) if !text.contains("Global options: hpc-compose --help") => {
                format!("{text}\n\n{note}")
            }
            Some(text) => text,
            None => note.to_string(),
        };
        cmd = cmd.after_help(updated);
    }
    let sub_names: Vec<String> = cmd
        .get_subcommands()
        .map(|sub| sub.get_name().to_string())
        .collect();
    for name in sub_names {
        cmd = cmd.mut_subcommand(name, |sub| compact_short_help(sub, false));
    }
    cmd
}

/// Commands of earlier releases that became an option of another command.
const MOVED_COMMANDS: [(&str, &str); 3] = [
    ("submit", "up"),
    ("tmux", "logs --tmux"),
    ("replay", "watch --replay"),
];

/// Names the replacement of a removed command, and puts the likeliest command
/// first for a typo. Clap ranks by its own measure and also suggests names
/// that share little more than a few letters.
fn improve_subcommand_tip(root: &clap::Command, raw_args: &[OsString], err: &mut clap::Error) {
    let Some(ContextValue::String(given)) = err.get(ContextKind::InvalidSubcommand).cloned() else {
        return;
    };
    let suggested = err.remove(ContextKind::SuggestedSubcommand);
    let subcommand_path = matched_subcommand_path(raw_args);
    if subcommand_path.is_empty()
        && let Some((_, now)) = MOVED_COMMANDS
            .iter()
            .find(|(old, _)| old.eq_ignore_ascii_case(&given))
    {
        let tip = format!("'{given}' is now 'hpc-compose {now}'");
        err.insert(
            ContextKind::Suggested,
            ContextValue::StyledStrs(vec![tip.into()]),
        );
        return;
    }
    let mut candidates = match suggested {
        Some(ContextValue::String(one)) => vec![one],
        Some(ContextValue::Strings(many)) => many,
        _ => Vec::new(),
    };
    let mut active = root;
    for segment in &subcommand_path {
        if let Some(sub) = active.find_subcommand(segment) {
            active = sub;
        }
    }
    let given_lower = given.to_ascii_lowercase();
    for sub in active.get_subcommands() {
        if sub.is_hide_set() {
            continue;
        }
        let name = sub.get_name();
        if name == "help" {
            continue;
        }
        if crate::suggest::osa_distance(&given_lower, &name.to_ascii_lowercase()) <= 1
            && !candidates.iter().any(|existing| existing == name)
        {
            candidates.push(name.to_string());
        }
    }
    let names: Vec<&str> = candidates.iter().map(String::as_str).collect();
    let ranked = crate::suggest::rank_typos(&given, &names);
    if ranked.is_empty() {
        // Clap leaves an empty list here, which would print a blank line.
        if matches!(err.get(ContextKind::Suggested), Some(ContextValue::StyledStrs(tips)) if tips.is_empty())
        {
            err.remove(ContextKind::Suggested);
        }
    } else {
        err.insert(
            ContextKind::SuggestedSubcommand,
            ContextValue::Strings(ranked.into_iter().map(str::to_string).collect()),
        );
    }
}

/// Walks raw CLI arguments with the shared Clap-derived scan tree, skipping
/// option values (such as `--profile status` or `-f up`) so they are never
/// mistaken for subcommand names, and returns the matched subcommand path.
fn matched_subcommand_path(args: &[OsString]) -> Vec<String> {
    cached_cli_scan_tree()
        .scan(args.get(1..).unwrap_or_default())
        .subcommand_path
}

/// Whether the arguments ask for the help of a subcommand rather than of
/// `hpc-compose` itself.
#[cfg(test)]
fn asks_for_subcommand_help(args: &[OsString]) -> bool {
    cached_cli_scan_tree()
        .scan(args.get(1..).unwrap_or_default())
        .asks_for_subcommand_help
}

/// Replaces the global options, which are the same for every command, by a
/// pointer to `hpc-compose --help`. Applied to the running CLI only: manpages
/// and completions are built from [`build_cli_command`] and list every option.
fn without_global_options_in_help(root: clap::Command) -> clap::Command {
    let globals: Vec<clap::Id> = root
        .get_arguments()
        .filter(|arg| arg.is_global_set())
        .map(|arg| arg.get_id().clone())
        .collect();
    let root = globals.into_iter().fold(root, |root, id| {
        root.mut_arg(id, |arg| arg.hide_long_help(true))
    });
    root.mut_subcommands(point_to_global_options)
}

fn point_to_global_options(command: clap::Command) -> clap::Command {
    let note = "Global options (-f, --profile, -v, ...): hpc-compose --help";
    let text = match command.get_after_long_help().map(ToString::to_string) {
        Some(text) if !text.trim().is_empty() => format!("{text}\n\n{note}"),
        _ => note.to_string(),
    };
    command
        .after_long_help(text)
        .mut_subcommands(point_to_global_options)
}

/// Detects Docker-reflex `hpc-compose logs -f` (bare `-f` with no value) so
/// users get a direct pointer to `--follow` instead of only Clap's missing
/// `--file <FILE>` value error.
fn is_bare_logs_follow_mistake(raw_args: &[OsString], err: &clap::Error) -> bool {
    let has_logs = raw_args.iter().skip(1).any(|arg| arg == "logs");
    let has_bare_f = raw_args.iter().skip(1).any(|arg| arg == "-f");
    if !has_logs || !has_bare_f {
        return false;
    }
    let rendered = err.to_string();
    rendered.contains("--file <FILE>")
        && (rendered.contains("a value is required")
            || err.kind() == clap::error::ErrorKind::InvalidValue)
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
    fn clustered_global_files_expand_for_remote_forwarding_only_before_the_workload() {
        let raw = args(&[
            "hpc-compose",
            "-qfbase.yaml",
            "shell",
            "-qf",
            "overlay.yaml",
            "--service",
            "svc",
            "--",
            "-qfapp.yaml",
        ]);
        let mut files = Vec::new();
        let invocation = Invocation::capture(&raw, &mut files);
        assert_eq!(
            files,
            [PathBuf::from("base.yaml"), PathBuf::from("overlay.yaml")]
        );
        assert_eq!(
            invocation.arguments(),
            args(&[
                "-q",
                "-f=base.yaml",
                "shell",
                "-q",
                "-f",
                "overlay.yaml",
                "--service",
                "svc"
            ])
        );
        assert_eq!(invocation.payload, args(&["--", "-qfapp.yaml"]));
    }

    #[test]
    fn explicit_compose_files_preserve_straddling_order_and_ignore_payload() {
        let tree = cached_cli_scan_tree();
        let collect = |argv: &[&str]| {
            let os = args(argv);
            let mut out = Vec::new();
            let _ = tree.scan_with_files(&os[1..], |_, _, path| out.push(PathBuf::from(path)));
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

    #[test]
    fn trailing_hyphen_values_stop_flag_and_file_scanning_at_unknown_flags() {
        let to_vec = |items: &[&str]| items.iter().map(|s| s.to_string()).collect::<Vec<_>>();

        // 1. Unknown long flag at `run`'s trailing-var-arg boundary starts the payload before `--`.
        assert_eq!(
            find_trailing_payload_start(&to_vec(&[
                "run",
                "--image",
                "ubuntu:24.04",
                "--bogus",
                "--",
                "echo",
                "hi",
            ])),
            Some(3)
        );
        let raw_run = args(&[
            "hpc-compose",
            "run",
            "--image",
            "ubuntu:24.04",
            "--bogus",
            "--",
            "echo",
            "hi",
        ]);
        let mut run_files = Vec::new();
        let run_inv = Invocation::capture(&raw_run, &mut run_files);
        assert!(run_files.is_empty());
        assert_eq!(
            run_inv.arguments(),
            args(&["run", "--image", "ubuntu:24.04"])
        );
        assert_eq!(run_inv.payload, args(&["--bogus", "--", "echo", "hi"]));

        // 2. Unknown short flag at `shell`'s trailing-var-arg boundary starts the payload so a
        //    subsequent `-f` is not captured as a compose file.
        let raw_shell_short = args(&[
            "hpc-compose",
            "-f",
            "base.yaml",
            "shell",
            "--service",
            "app",
            "-x",
            "-f",
            "not-compose.yaml",
        ]);
        let mut shell_files = Vec::new();
        let shell_short_inv = Invocation::capture(&raw_shell_short, &mut shell_files);
        assert_eq!(shell_files, vec![PathBuf::from("base.yaml")]);
        assert_eq!(
            shell_short_inv.arguments(),
            args(&["-f", "base.yaml", "shell", "--service", "app"])
        );
        assert_eq!(
            shell_short_inv.payload,
            args(&["-x", "-f", "not-compose.yaml"])
        );
        assert_eq!(
            find_trailing_payload_start(&to_vec(&[
                "shell",
                "--service",
                "app",
                "-x",
                "-f",
                "not-compose.yaml",
            ])),
            Some(3)
        );

        // 3. Unknown long flag at `shell`'s trailing-var-arg boundary prevents subsequent
        //    `--format=json` and `--color=always` from leaking into early presentation/flags.
        let raw_shell_long = args(&[
            "hpc-compose",
            "shell",
            "--service",
            "app",
            "--bogus",
            "--format=json",
            "--color=always",
        ]);
        let mut long_files = Vec::new();
        let shell_long_inv = Invocation::capture(&raw_shell_long, &mut long_files);
        assert!(long_files.is_empty());
        assert_eq!(
            shell_long_inv.arguments(),
            args(&["shell", "--service", "app"])
        );
        assert_eq!(
            shell_long_inv.payload,
            args(&["--bogus", "--format=json", "--color=always"])
        );
        assert_eq!(
            color_policy_from_raw_args(&shell_long_inv.flags),
            ColorPolicy::Auto
        );

        // Known built-in flags (`--help`, `-h`) are still recognized as CLI flags, not payload.
        assert_eq!(
            find_trailing_payload_start(&to_vec(&["shell", "--service", "app", "--help"])),
            None
        );
        assert_eq!(
            find_trailing_payload_start(&to_vec(&["shell", "--service", "app", "-h"])),
            None
        );
    }

    #[test]
    fn subcommand_long_help_omits_short_help_hint_and_preserves_examples() {
        let mut root = build_cli_command().term_width(120);
        root.build();
        let short_hint = "run with --help for tool overrides and remote flags";

        for name in ["up", "plan", "render", "cache"] {
            let sub = root
                .find_subcommand_mut(name)
                .unwrap_or_else(|| panic!("missing subcommand {name}"));
            let short = sub.render_help().to_string();
            let long = sub.render_long_help().to_string();
            assert!(
                short.contains(short_hint),
                "short help for `{name}` should include compact-help hint:\n{short}"
            );
            assert!(
                !long.contains(short_hint),
                "long help for `{name}` must not tell users to run --help:\n{long}"
            );
        }

        // Subcommands with existing after-help examples still preserve them in `--help`.
        let plan = root.find_subcommand_mut("plan").expect("plan");
        let plan_long = plan.render_long_help().to_string();
        assert!(
            plan_long.contains("Examples:"),
            "long help for `plan` should preserve its examples section:\n{plan_long}"
        );

        // Nested subcommands (such as `cache prune`) also keep the hint out of `--help`.
        let prune = root
            .find_subcommand_mut("cache")
            .expect("cache")
            .find_subcommand_mut("prune")
            .expect("cache prune");
        let prune_short = prune.render_help().to_string();
        let prune_long = prune.render_long_help().to_string();
        assert!(prune_short.contains(short_hint), "{prune_short}");
        assert!(!prune_long.contains(short_hint), "{prune_long}");
    }

    #[test]
    fn subcommand_help_detection_skips_option_values_and_handles_nested_help() {
        assert!(!asks_for_subcommand_help(&args(&[
            "hpc-compose",
            "--profile",
            "status",
            "--help",
        ])));
        assert!(!asks_for_subcommand_help(&args(&[
            "hpc-compose",
            "-f",
            "up",
            "--help",
        ])));
        assert!(!asks_for_subcommand_help(&args(&["hpc-compose", "help"])));
        assert!(asks_for_subcommand_help(&args(&[
            "hpc-compose",
            "--color=never",
            "help",
            "up",
        ])));
        assert!(asks_for_subcommand_help(&args(&[
            "hpc-compose",
            "jobs",
            "help",
            "list",
        ])));
        assert!(asks_for_subcommand_help(&args(&[
            "hpc-compose",
            "up",
            "--help",
        ])));
    }

    #[test]
    fn improve_subcommand_tip_scopes_moved_commands_and_finds_short_swaps() {
        let run_err = |argv: &[&str]| {
            let raw = args(argv);
            let mut cmd = build_cli_command();
            let mut err = cmd
                .try_get_matches_from_mut(&raw)
                .expect_err("expected clap error");
            improve_subcommand_tip(&cmd, &raw, &mut err);
            err.to_string()
        };

        // Case-insensitive root moved command works.
        let moved = run_err(&["hpc-compose", "SUBMIT"]);
        assert!(moved.contains("is now 'hpc-compose up'"), "{moved}");

        // Nested invalid subcommand must NOT fire top-level MOVED_COMMANDS.
        let nested = run_err(&["hpc-compose", "jobs", "submit"]);
        assert!(
            !nested.contains("is now 'hpc-compose up'"),
            "nested subcommand triggered root moved tip:\n{nested}"
        );

        // Short 2-letter transpositions suggest the transposed command first.
        let pu = run_err(&["hpc-compose", "pu"]);
        assert!(pu.contains("'up'"), "{pu}");
        let sp = run_err(&["hpc-compose", "sp"]);
        assert!(sp.contains("'ps'"), "{sp}");
    }

    #[test]
    fn default_sigpipe_is_limited_to_pure_read_only_stdout_commands() {
        let parse_command = |argv: &[&str]| -> Commands { parse_cli_from(&args(argv)).command };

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
                cmd.allows_default_sigpipe(),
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
                !cmd.allows_default_sigpipe(),
                "stateful/interactive/broken-pipe-handled command {guarded:?} must keep SIG_IGN"
            );
        }
    }
}
