//! Runtime observation and diagnostics CLI command definitions (`status`,
//! `events`, `logs`, `ps`, `watch`, `prompt`, `debug`, `metrics-probe`).

use std::path::PathBuf;

use clap::Subcommand;

use super::super::help::*;
use super::super::{
    HoldOnExit, OutputFormat, PromptFormat, PromptSource, TerminalNotificationMode, WatchGlyphMode,
    WatchMode,
};
use super::shared_args::{
    ContainerBinArgs, OUTPUT_HEADING, RemoteArgs, SlurmQueryBinArgs, SlurmSubmitBinArgs,
    TARGET_HEADING, TOOL_OVERRIDES_HEADING, TrackedJobTargetArgs, WATCH_HEADING,
};

/// Arguments for `hpc-compose status`.
#[derive(Debug, Default, clap::Args)]
pub struct StatusArgs {
    /// Narrow internal transport for remote spec comparisons.
    #[arg(long, hide = true, requires = "format", conflicts_with_all = ["archive_root", "remote", "array", "verify"])]
    pub for_spec_diff: bool,
    /// Tracked job or archive target selection.
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    /// Include Slurm array task rows from `squeue --array` and `sacct --array`.
    #[arg(
        long,
        help = "Include Slurm array task rows from squeue --array and sacct --array"
    )]
    pub array: bool,
    /// Cross-check scheduler, runtime files, logs, checkpoints, and artifacts for drift.
    #[arg(
        long,
        help = "Cross-check scheduler, tracked runtime files, logs, checkpoints, and artifacts for drift"
    )]
    pub verify: bool,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose events`.
#[derive(Debug, Default, clap::Args)]
pub struct EventsArgs {
    /// Tracked job or archive target selection.
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    /// Return only events with sequence number strictly greater than `since`.
    #[arg(
        long,
        value_name = "SEQ",
        help = "Return only events with sequence number strictly greater than SEQ"
    )]
    pub since: Option<u64>,
    /// Filter events to a single service name.
    #[arg(
        long,
        value_name = "SERVICE",
        help_heading = TARGET_HEADING,
        help = "Filter events to a single service name"
    )]
    pub service: Option<String>,
    /// Filter events whose kind starts with this prefix.
    #[arg(
        long,
        value_name = "PREFIX",
        help = "Filter events whose kind starts with PREFIX (for example: service., job., phase.)"
    )]
    pub kind: Option<String>,
    /// Read events from a specific resume attempt directory.
    #[arg(
        long,
        value_name = "ATTEMPT",
        help = "Read events from a specific resume attempt under attempts/<ATTEMPT>/events.jsonl"
    )]
    pub attempt: Option<u32>,
    /// Maximum number of matching events to return.
    #[arg(
        long,
        value_name = "COUNT",
        help = "Maximum number of matching events to return"
    )]
    pub limit: Option<usize>,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
}

/// Arguments for `hpc-compose logs`.
#[derive(Debug, clap::Args)]
pub struct LogsArgs {
    /// Tracked job or archive target selection.
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    /// Positional service name whose log should be printed.
    #[arg(
        value_name = "SERVICE",
        help = "Service name whose log should be printed (same as --service)"
    )]
    pub service_name: Option<String>,
    /// Named `--service` flag selecting the service whose log should be printed.
    #[arg(
        long,
        value_name = "SERVICE",
        help_heading = TARGET_HEADING,
        help = "Service name whose log should be printed"
    )]
    pub service: Option<String>,
    /// Follow appended log output until interrupted.
    #[arg(
        long,
        conflicts_with = "archive_root",
        help = "Follow appended log output until interrupted"
    )]
    pub follow: bool,
    /// Filter printed log lines by Rust regular expression.
    #[arg(
        long = "grep",
        value_name = "PATTERN",
        help = "Only print log lines matching this Rust regex pattern"
    )]
    pub grep: Option<String>,
    /// Restrict initial tails to log files updated within this duration.
    #[arg(
        long,
        value_name = "DURATION",
        help = "Only show initial tails of logs updated within this duration (30s, 15m, 2h, 1d)",
        long_help = "Only print initial log tails for files updated within this coarse duration, e.g. 30s, 15m, 2h, or 1d. Follow mode still streams every new line."
    )]
    pub since: Option<String>,
    /// Number of trailing log lines to show before follow mode begins.
    #[arg(
        short = 'n',
        long,
        value_name = "LINES",
        default_value_t = 100,
        help = "Number of trailing log lines to show before follow mode begins"
    )]
    pub lines: usize,
    /// Open a local `tmux` pane dashboard tailing tracked service logs.
    #[arg(
        long,
        conflicts_with_all = ["archive_root", "remote", "follow", "grep", "since"],
        help = "Open a local tmux pane dashboard tailing tracked service logs"
    )]
    pub tmux: bool,
    /// Custom `tmux` session name when `--tmux` is set.
    #[arg(
        long,
        value_name = "NAME",
        requires = "tmux",
        help = "tmux session name; defaults to hpc-compose-<job-id>"
    )]
    pub session: Option<String>,
    /// Create or update the `tmux` session without attaching.
    #[arg(
        long,
        requires = "tmux",
        help = "Create or update the tmux session without attaching"
    )]
    pub no_attach: bool,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Path to the `tmux` executable.
    #[arg(
        long,
        value_name = "PATH",
        requires = "tmux",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the tmux executable (defaults to tmux)"
    )]
    pub tmux_bin: Option<String>,
}

/// Arguments for `hpc-compose ps`.
#[derive(Debug, Default, clap::Args)]
pub struct PsArgs {
    /// Tracked job or archive target selection.
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose watch`.
#[derive(Debug, clap::Args)]
pub struct WatchArgs {
    /// Tracked job or archive target selection.
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    /// Service to focus initially in the watch UI.
    #[arg(
        long,
        value_name = "SERVICE",
        help_heading = TARGET_HEADING,
        help = "Service to focus initially in the watch UI"
    )]
    pub service: Option<String>,
    /// Number of trailing log lines to seed into the watch view.
    #[arg(
        long,
        value_name = "LINES",
        default_value_t = 100,
        help_heading = WATCH_HEADING,
        help = "Number of trailing log lines to seed into the watch view"
    )]
    pub lines: usize,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Watch output mode (`auto`, `tui`, or `line`).
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        default_value = "auto",
        help_heading = WATCH_HEADING,
        help = "Watch output mode; use line to avoid alternate-screen controls for recording, piping, or assistive tools"
    )]
    pub watch_mode: WatchMode,
    /// Policy for keeping the watch UI open after terminal job states.
    #[arg(
        long,
        value_enum,
        value_name = "WHEN",
        default_value = "failure",
        help_heading = WATCH_HEADING,
        help = "Keep the watch UI open after terminal states"
    )]
    pub hold_on_exit: HoldOnExit,
    /// Disable mutating TUI controls such as restart and graceful stop.
    #[arg(
        long,
        help_heading = WATCH_HEADING,
        help = "Disable mutating TUI controls (service restart and graceful stop)"
    )]
    pub readonly: bool,
    /// Glyph set policy for the watch TUI (`auto`, `utf8`, or `ascii`).
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        default_value = "auto",
        help_heading = WATCH_HEADING,
        help = "Glyph set for the watch TUI (auto detects UTF-8 locale, ascii forces 7-bit ASCII)"
    )]
    pub glyphs: WatchGlyphMode,
    /// Play back an archived run as an interactive timeline DVR.
    #[arg(
        long,
        requires = "archive_root",
        conflicts_with = "remote",
        help_heading = WATCH_HEADING,
        help = "Play back an archived run as a timeline DVR (Space play/pause, Left/Right step, +/- speed)"
    )]
    pub replay: bool,
    /// Export a deterministic asciinema v2 (`.cast`) screencast from `--archive-root`.
    #[arg(
        long,
        value_name = "FILE",
        requires = "archive_root",
        conflicts_with_all = ["remote", "replay"],
        help_heading = WATCH_HEADING,
        help = "Export an offline, byte-deterministic asciinema v2 (.cast) screencast from --archive-root"
    )]
    pub export_cast: Option<PathBuf>,
    /// Playback speed multiplier for `--export-cast`.
    #[arg(
        long,
        value_name = "MULTIPLIER",
        requires = "export_cast",
        default_value_t = 15.0,
        help_heading = WATCH_HEADING,
        help = "Playback speed multiplier for --export-cast relative to recorded wall time (0.05..=1000, e.g. 15)"
    )]
    pub cast_speed: f64,
    /// Virtual terminal width in columns for `--export-cast`.
    #[arg(
        long,
        value_name = "COLS",
        requires = "export_cast",
        default_value_t = 120,
        help_heading = WATCH_HEADING,
        help = "Virtual terminal width in columns for --export-cast (40..=300)"
    )]
    pub cast_cols: u16,
    /// Virtual terminal height in rows for `--export-cast`.
    #[arg(
        long,
        value_name = "ROWS",
        requires = "export_cast",
        default_value_t = 30,
        help_heading = WATCH_HEADING,
        help = "Virtual terminal height in rows for --export-cast (12..=120)"
    )]
    pub cast_rows: u16,
    /// Terminal notification mode for job state transitions.
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "auto",
        conflicts_with = "archive_root",
        help_heading = WATCH_HEADING,
        help = "Emit terminal notifications (OSC 777/9 + bell) on job transitions (auto|osc|bell|off; env: HPC_COMPOSE_NOTIFY)"
    )]
    pub notify: Option<TerminalNotificationMode>,
    /// Suppress printing the run receipt after reaching a terminal state.
    #[arg(
        long,
        help_heading = WATCH_HEADING,
        help = "Do not print the run receipt after the watched job reaches a terminal state"
    )]
    pub no_receipt: bool,
    /// Hidden remote hint forwarded over SSH PTY sessions for local follow-up commands.
    #[arg(long = "hint-remote", hide = true)]
    pub hint_remote: Option<String>,
    /// Hidden compose file hints forwarded over SSH PTY sessions.
    #[arg(long = "hint-file", hide = true)]
    pub hint_file: Vec<String>,
    /// Hidden settings profile hint forwarded over SSH PTY sessions.
    #[arg(long = "hint-profile", hide = true)]
    pub hint_profile: Option<String>,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose prompt`.
#[derive(Debug, clap::Args)]
pub struct PromptArgs {
    /// Prompt output format (`text`, `starship`, `tmux`, or `json`).
    #[arg(
        long,
        value_enum,
        value_name = "FORMAT",
        default_value = "text",
        help_heading = OUTPUT_HEADING,
        help = "Prompt output format (text, starship, tmux, json)"
    )]
    pub format: PromptFormat,
    /// Local state source read without contacting Slurm or SSH.
    #[arg(
        long,
        value_enum,
        value_name = "SOURCE",
        default_value = "auto",
        help_heading = TARGET_HEADING,
        help = "Local state source to read without contacting Slurm or SSH (auto, local, bar)"
    )]
    pub source: PromptSource,
    /// Override `hpc-compose-bar` state directory containing `snapshot.json`.
    #[arg(
        long,
        value_name = "DIR",
        help_heading = TARGET_HEADING,
        help = "Override hpc-compose-bar state directory containing snapshot.json (env: HPC_COMPOSE_BAR_STATE_DIR)"
    )]
    pub bar_state_dir: Option<PathBuf>,
    /// Also render cleanly completed jobs rather than staying quiet when idle.
    #[arg(
        long,
        help = "Also render cleanly completed jobs (hidden by default so idle prompts stay quiet)"
    )]
    pub show_completed: bool,
    /// Use 7-bit ASCII status glyphs instead of Unicode symbols.
    #[arg(
        long,
        help = "Use 7-bit ASCII status glyphs instead of Unicode symbols"
    )]
    pub ascii: bool,
    /// Hide cached snapshots or pending records older than this many seconds.
    #[arg(
        long,
        value_name = "SECONDS",
        default_value_t = 1800,
        help = "Hide cached snapshots or pending records older than this many seconds (0 disables expiry)"
    )]
    pub max_age_seconds: u64,
}

/// Arguments for `hpc-compose debug`.
#[derive(Debug, clap::Args)]
pub struct DebugArgs {
    /// Tracked job or archive target selection.
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    /// Service whose log tail should be emphasized.
    #[arg(
        long,
        value_name = "SERVICE",
        help_heading = TARGET_HEADING,
        help = "Service whose log tail should be emphasized"
    )]
    pub service: Option<String>,
    /// Number of trailing log lines to include.
    #[arg(
        long,
        value_name = "LINES",
        default_value_t = 100,
        help = "Number of trailing log lines to include"
    )]
    pub lines: usize,
    /// Rerun preflight checks and include their findings in the triage report.
    #[arg(
        long,
        conflicts_with = "archive_root",
        help = "Rerun preflight and include its findings"
    )]
    pub preflight: bool,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
    /// Container runtime executable overrides.
    #[command(flatten)]
    pub container_bins: ContainerBinArgs,
    /// Slurm submission executable overrides (`sbatch`, `srun`).
    #[command(flatten)]
    pub submit_bins: SlurmSubmitBinArgs,
    /// Path to the `scontrol` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scontrol executable (default: scontrol)"
    )]
    pub scontrol_bin: Option<String>,
}

/// Observation-family top-level commands (`status`, `events`, `logs`, `ps`,
/// `watch`, `prompt`, `debug`, and hidden `metrics-probe`).
#[derive(Debug, Subcommand)]
pub enum ObservationCommand {
    /// Show tracked scheduler state and log locations.
    #[command(
        display_order = 220,
        about = "Show tracked scheduler state and log locations",
        long_about = "Read tracked submission metadata and query the scheduler to show the batch state, the services, and the log files of the job.",
        after_help = STATUS_HELP
    )]
    Status(Box<StatusArgs>),
    /// Read append-only supervisor lifecycle events.
    #[command(
        display_order = 225,
        about = "Read append-only supervisor lifecycle events",
        long_about = "Read the append-only events.jsonl lifecycle stream written by the in-allocation supervisor, including monotonic sequence numbers, timestamps, service transitions, signals, and service log byte offsets. Pass --since <SEQ> for incremental polling or --archive-root <DIR> for offline replay.",
        after_help = EVENTS_HELP
    )]
    Events(Box<EventsArgs>),
    /// Print tracked service logs or open a `tmux` pane dashboard.
    #[command(
        display_order = 230,
        about = "Print tracked service logs or open a tmux pane dashboard",
        long_about = "Print tracked service logs from a previous run. Follow mode tails appended log data as it appears, and --tmux opens one local tmux pane per tracked service log.",
        after_help = LOGS_HELP
    )]
    Logs(Box<LogsArgs>),
    /// Show tracked per-service runtime state.
    #[command(
        display_order = 240,
        about = "Show tracked per-service runtime state",
        long_about = "Read tracked runtime state, log metadata, and scheduler state for each service in a submitted job. This is the compose-style per-service process view.",
        after_help = PS_HELP
    )]
    Ps(Box<PsArgs>),
    /// Watch a tracked job in a live terminal UI.
    #[command(
        display_order = 210,
        about = "Watch a tracked job in a live terminal UI",
        long_about = "Open a live watch view for a tracked job. On TTYs this uses the alternate-screen watch UI; otherwise it falls back to line-oriented scheduler and log streaming.",
        after_help = WATCH_HELP
    )]
    Watch(Box<WatchArgs>),
    /// Print a local-only shell prompt segment.
    #[command(
        display_order = 212,
        about = "Print a fast, local-only shell prompt segment (Starship, zsh, fish, tmux)",
        long_about = "Emit a compact one-line status segment for shell prompts (Starship, zsh, fish, tmux) using strictly local files: `.hpc-compose/` tracked state and/or `hpc-compose-bar`'s cached `snapshot.json`. Never forks `squeue`/`sacct` or opens SSH connections, and prints nothing (exit 0) when idle.",
        after_help = PROMPT_HELP
    )]
    Prompt(Box<PromptArgs>),
    /// Diagnose the latest tracked run.
    #[command(
        display_order = 200,
        about = "Diagnose the latest tracked run",
        long_about = "Say why the latest tracked run failed: the likely cause, a fix, and the next command, then service state and log tails. Add --preflight to rerun cluster prerequisite checks.",
        after_help = DEBUG_HELP
    )]
    Debug(Box<DebugArgs>),
    /// Hidden internal metrics overhead probe command.
    #[command(name = "metrics-probe", hide = true)]
    MetricsProbe {
        /// Duration of the internal CPU workload in seconds.
        #[arg(
            long,
            value_name = "SECONDS",
            default_value_t = 5,
            help = "Duration of the internal CPU workload used for perf counter probing"
        )]
        duration_seconds: u64,
        /// Output format selector.
        #[arg(
            long,
            value_enum,
            value_name = "FORMAT",
            default_value = "json",
            help = "Output format"
        )]
        format: OutputFormat,
        /// Also time one `nvidia-smi` query for overhead comparison.
        #[arg(
            long,
            help = "Also time one nvidia-smi query for rough overhead comparison"
        )]
        compare_nvidia_smi: bool,
    },
}
