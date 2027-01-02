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
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    #[command(flatten)]
    pub remote: RemoteArgs,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[arg(
        long,
        help = "Include Slurm array task rows from squeue --array and sacct --array"
    )]
    pub array: bool,
    #[arg(
        long,
        help = "Cross-check scheduler, tracked runtime files, logs, checkpoints, and artifacts for drift"
    )]
    pub verify: bool,
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose events`.
#[derive(Debug, Default, clap::Args)]
pub struct EventsArgs {
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    #[arg(
        long,
        value_name = "SEQ",
        help = "Return only events with sequence number strictly greater than SEQ"
    )]
    pub since: Option<u64>,
    #[arg(
        long,
        value_name = "SERVICE",
        help_heading = TARGET_HEADING,
        help = "Filter events to a single service name"
    )]
    pub service: Option<String>,
    #[arg(
        long,
        value_name = "PREFIX",
        help = "Filter events whose kind starts with PREFIX (for example: service., job., phase.)"
    )]
    pub kind: Option<String>,
    #[arg(
        long,
        value_name = "ATTEMPT",
        help = "Read events from a specific resume attempt under attempts/<ATTEMPT>/events.jsonl"
    )]
    pub attempt: Option<u32>,
    #[arg(
        long,
        value_name = "COUNT",
        help = "Maximum number of matching events to return"
    )]
    pub limit: Option<usize>,
    #[command(flatten)]
    pub remote: RemoteArgs,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
}

/// Arguments for `hpc-compose logs`.
#[derive(Debug, clap::Args)]
pub struct LogsArgs {
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    #[arg(
        value_name = "SERVICE",
        help = "Service name whose log should be printed (same as --service)"
    )]
    pub service_name: Option<String>,
    #[arg(
        long,
        value_name = "SERVICE",
        help_heading = TARGET_HEADING,
        help = "Service name whose log should be printed"
    )]
    pub service: Option<String>,
    #[arg(
        long,
        conflicts_with = "archive_root",
        help = "Follow appended log output until interrupted"
    )]
    pub follow: bool,
    #[arg(
        long = "grep",
        value_name = "PATTERN",
        help = "Only print log lines matching this Rust regex pattern"
    )]
    pub grep: Option<String>,
    #[arg(
        long,
        value_name = "DURATION",
        help = "Only show initial tails of logs updated within this duration (30s, 15m, 2h, 1d)",
        long_help = "Only print initial log tails for files updated within this coarse duration, e.g. 30s, 15m, 2h, or 1d. Follow mode still streams every new line."
    )]
    pub since: Option<String>,
    #[arg(
        short = 'n',
        long,
        value_name = "LINES",
        default_value_t = 100,
        help = "Number of trailing log lines to show before follow mode begins"
    )]
    pub lines: usize,
    #[arg(
        long,
        conflicts_with_all = ["archive_root", "remote", "follow", "grep", "since"],
        help = "Open a local tmux pane dashboard tailing tracked service logs"
    )]
    pub tmux: bool,
    #[arg(
        long,
        value_name = "NAME",
        requires = "tmux",
        help = "tmux session name; defaults to hpc-compose-<job-id>"
    )]
    pub session: Option<String>,
    #[arg(
        long,
        requires = "tmux",
        help = "Create or update the tmux session without attaching"
    )]
    pub no_attach: bool,
    #[command(flatten)]
    pub remote: RemoteArgs,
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
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    #[command(flatten)]
    pub remote: RemoteArgs,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose watch`.
#[derive(Debug, clap::Args)]
pub struct WatchArgs {
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    #[arg(
        long,
        value_name = "SERVICE",
        help_heading = TARGET_HEADING,
        help = "Service to focus initially in the watch UI"
    )]
    pub service: Option<String>,
    #[arg(
        long,
        value_name = "LINES",
        default_value_t = 100,
        help_heading = WATCH_HEADING,
        help = "Number of trailing log lines to seed into the watch view"
    )]
    pub lines: usize,
    #[command(flatten)]
    pub remote: RemoteArgs,
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        default_value = "auto",
        help_heading = WATCH_HEADING,
        help = "Watch output mode; use line to avoid alternate-screen controls for recording, piping, or assistive tools"
    )]
    pub watch_mode: WatchMode,
    #[arg(
        long,
        value_enum,
        value_name = "WHEN",
        default_value = "failure",
        help_heading = WATCH_HEADING,
        help = "Keep the watch UI open after terminal states"
    )]
    pub hold_on_exit: HoldOnExit,
    #[arg(
        long,
        help_heading = WATCH_HEADING,
        help = "Disable mutating TUI controls (service restart and graceful stop)"
    )]
    pub readonly: bool,
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        default_value = "auto",
        help_heading = WATCH_HEADING,
        help = "Glyph set for the watch TUI (auto detects UTF-8 locale, ascii forces 7-bit ASCII)"
    )]
    pub glyphs: WatchGlyphMode,
    #[arg(
        long,
        requires = "archive_root",
        conflicts_with = "remote",
        help_heading = WATCH_HEADING,
        help = "Play back an archived run as a timeline DVR (Space play/pause, Left/Right step, +/- speed)"
    )]
    pub replay: bool,
    #[arg(
        long,
        value_name = "FILE",
        requires = "archive_root",
        conflicts_with_all = ["remote", "replay"],
        help_heading = WATCH_HEADING,
        help = "Export an offline, byte-deterministic asciinema v2 (.cast) screencast from --archive-root"
    )]
    pub export_cast: Option<PathBuf>,
    #[arg(
        long,
        value_name = "MULTIPLIER",
        requires = "export_cast",
        default_value_t = 15.0,
        help_heading = WATCH_HEADING,
        help = "Playback speed multiplier for --export-cast relative to recorded wall time (0.05..=1000, e.g. 15)"
    )]
    pub cast_speed: f64,
    #[arg(
        long,
        value_name = "COLS",
        requires = "export_cast",
        default_value_t = 120,
        help_heading = WATCH_HEADING,
        help = "Virtual terminal width in columns for --export-cast (40..=300)"
    )]
    pub cast_cols: u16,
    #[arg(
        long,
        value_name = "ROWS",
        requires = "export_cast",
        default_value_t = 30,
        help_heading = WATCH_HEADING,
        help = "Virtual terminal height in rows for --export-cast (12..=120)"
    )]
    pub cast_rows: u16,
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
    #[arg(
        long,
        help_heading = WATCH_HEADING,
        help = "Do not print the run receipt after the watched job reaches a terminal state"
    )]
    pub no_receipt: bool,
    #[arg(long = "hint-remote", hide = true)]
    pub hint_remote: Option<String>,
    #[arg(long = "hint-file", hide = true)]
    pub hint_file: Vec<String>,
    #[arg(long = "hint-profile", hide = true)]
    pub hint_profile: Option<String>,
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose prompt`.
#[derive(Debug, clap::Args)]
pub struct PromptArgs {
    #[arg(
        long,
        value_enum,
        value_name = "FORMAT",
        default_value = "text",
        help_heading = OUTPUT_HEADING,
        help = "Prompt output format (text, starship, tmux, json)"
    )]
    pub format: PromptFormat,
    #[arg(
        long,
        value_enum,
        value_name = "SOURCE",
        default_value = "auto",
        help_heading = TARGET_HEADING,
        help = "Local state source to read without contacting Slurm or SSH (auto, local, bar)"
    )]
    pub source: PromptSource,
    #[arg(
        long,
        value_name = "DIR",
        help_heading = TARGET_HEADING,
        help = "Override hpc-compose-bar state directory containing snapshot.json (env: HPC_COMPOSE_BAR_STATE_DIR)"
    )]
    pub bar_state_dir: Option<PathBuf>,
    #[arg(
        long,
        help = "Also render cleanly completed jobs (hidden by default so idle prompts stay quiet)"
    )]
    pub show_completed: bool,
    #[arg(
        long,
        help = "Use 7-bit ASCII status glyphs instead of Unicode symbols"
    )]
    pub ascii: bool,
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
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    #[arg(
        long,
        value_name = "SERVICE",
        help_heading = TARGET_HEADING,
        help = "Service whose log tail should be emphasized"
    )]
    pub service: Option<String>,
    #[arg(
        long,
        value_name = "LINES",
        default_value_t = 100,
        help = "Number of trailing log lines to include"
    )]
    pub lines: usize,
    #[arg(
        long,
        conflicts_with = "archive_root",
        help = "Rerun preflight and include its findings"
    )]
    pub preflight: bool,
    #[command(flatten)]
    pub remote: RemoteArgs,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
    #[command(flatten)]
    pub container_bins: ContainerBinArgs,
    #[command(flatten)]
    pub submit_bins: SlurmSubmitBinArgs,
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scontrol executable (default: scontrol)"
    )]
    pub scontrol_bin: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum ObservationCommand {
    #[command(
        display_order = 220,
        about = "Show tracked scheduler state and log locations",
        long_about = "Read tracked submission metadata and query the scheduler to show the batch state, the services, and the log files of the job.",
        after_help = STATUS_HELP
    )]
    Status(Box<StatusArgs>),
    #[command(
        display_order = 225,
        about = "Read append-only supervisor lifecycle events",
        long_about = "Read the append-only events.jsonl lifecycle stream written by the in-allocation supervisor, including monotonic sequence numbers, timestamps, service transitions, signals, and service log byte offsets. Pass --since <SEQ> for incremental polling or --archive-root <DIR> for offline replay.",
        after_help = EVENTS_HELP
    )]
    Events(Box<EventsArgs>),
    #[command(
        display_order = 230,
        about = "Print tracked service logs or open a tmux pane dashboard",
        long_about = "Print tracked service logs from a previous run. Follow mode tails appended log data as it appears, and --tmux opens one local tmux pane per tracked service log.",
        after_help = LOGS_HELP
    )]
    Logs(Box<LogsArgs>),
    #[command(
        display_order = 240,
        about = "Show tracked per-service runtime state",
        long_about = "Read tracked runtime state, log metadata, and scheduler state for each service in a submitted job. This is the compose-style per-service process view.",
        after_help = PS_HELP
    )]
    Ps(Box<PsArgs>),
    #[command(
        display_order = 210,
        about = "Watch a tracked job in a live terminal UI",
        long_about = "Open a live watch view for a tracked job. On TTYs this uses the alternate-screen watch UI; otherwise it falls back to line-oriented scheduler and log streaming.",
        after_help = WATCH_HELP
    )]
    Watch(Box<WatchArgs>),
    #[command(
        display_order = 212,
        about = "Print a fast, local-only shell prompt segment (Starship, zsh, fish, tmux)",
        long_about = "Emit a compact one-line status segment for shell prompts (Starship, zsh, fish, tmux) using strictly local files: `.hpc-compose/` tracked state and/or `hpc-compose-bar`'s cached `snapshot.json`. Never forks `squeue`/`sacct` or opens SSH connections, and prints nothing (exit 0) when idle.",
        after_help = PROMPT_HELP
    )]
    Prompt(Box<PromptArgs>),
    #[command(
        display_order = 200,
        about = "Diagnose the latest tracked run",
        long_about = "Say why the latest tracked run failed: the likely cause, a fix, and the next command, then service state and log tails. Add --preflight to rerun cluster prerequisite checks.",
        after_help = DEBUG_HELP
    )]
    Debug(Box<DebugArgs>),
    #[command(name = "metrics-probe", hide = true)]
    MetricsProbe {
        #[arg(
            long,
            value_name = "SECONDS",
            default_value_t = 5,
            help = "Duration of the internal CPU workload used for perf counter probing"
        )]
        duration_seconds: u64,
        #[arg(
            long,
            value_enum,
            value_name = "FORMAT",
            default_value = "json",
            help = "Output format"
        )]
        format: OutputFormat,
        #[arg(
            long,
            help = "Also time one nvidia-smi query for rough overhead comparison"
        )]
        compare_nvidia_smi: bool,
    },
}
