//! Shared CLI definitions for the runtime binary, completion generation, and
//! generated manpages.

use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::sync::OnceLock;

use clap::builder::styling::{AnsiColor, Styles};
use clap::error::{ContextKind, ContextValue};
use clap::parser::ValueSource;
use clap::{Arg, ColorChoice, CommandFactory, FromArgMatches, ValueEnum};

mod commands;
mod help;
mod scan;
#[cfg(test)]
mod tests;

use scan::CliScanNode;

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

/// Standard human-readable or machine-readable CLI output format.
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum OutputFormat {
    /// Human-readable terminal text.
    Text,
    /// Machine-readable JSON envelope (`schema_version = 1`).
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

/// Output format selector for `hpc-compose stats`.
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum StatsOutputFormat {
    /// Human-readable terminal text.
    Text,
    /// Machine-readable JSON envelope (`schema_version = 1`).
    Json,
    /// Comma-separated values table.
    Csv,
    /// Newline-delimited JSON records.
    Jsonl,
    /// GitHub-Flavored Markdown table or receipt.
    Markdown,
}

/// Output format for tabular/comparison commands that additionally support CSV
/// and GitHub-Flavored Markdown (`diff`, `jobs trends`).
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum CsvOutputFormat {
    /// Human-readable terminal text.
    Text,
    /// Machine-readable JSON envelope (`schema_version = 1`).
    Json,
    /// Comma-separated values table.
    Csv,
    /// GitHub-Flavored Markdown table.
    Markdown,
}

/// Output format selector for `hpc-compose inspect --dependencies`.
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum DependencyOutputFormat {
    /// Human-readable text listing.
    Text,
    /// Graphviz DOT digraph.
    Dot,
}

/// Output mode selector for `watch`, `up`, and `run`.
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum WatchMode {
    /// Use the interactive alternate-screen TUI on a TTY, otherwise line mode.
    Auto,
    /// Force the alternate-screen terminal UI.
    Tui,
    /// Stream line-oriented updates without alternate-screen controls.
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

/// Glyph set policy for the watch terminal UI.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, ValueEnum)]
pub enum WatchGlyphMode {
    /// Detect UTF-8 support from the terminal locale.
    #[default]
    Auto,
    /// Emit Unicode box-drawing and status glyphs.
    Utf8,
    /// Emit 7-bit ASCII glyphs only.
    Ascii,
}

/// Controls whether the watch TUI stays open after the tracked job finishes.
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum HoldOnExit {
    /// Exit immediately once the job reaches a terminal state.
    Never,
    /// Stay open only when the job finishes in a failed or degraded state.
    Failure,
    /// Always stay open until the user quits.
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

/// Document kind exported by `hpc-compose schema`.
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum SchemaKind {
    /// Compose specification schema (`compose.yaml`).
    Compose,
    /// Project settings schema (`.hpc-compose/settings.toml`).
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

fn cached_cli_scan_tree() -> &'static CliScanNode {
    static TREE: OnceLock<CliScanNode> = OnceLock::new();
    TREE.get_or_init(|| {
        let mut built = build_cli_command();
        built.build();
        CliScanNode::from_built_command(&built)
    })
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
