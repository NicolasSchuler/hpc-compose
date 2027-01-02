//! Reporting, metrics, comparison, and job history CLI command definitions
//! (`stats`, `diff`, `jobs`).

use std::path::PathBuf;

use clap::Subcommand;

use super::super::help::*;
use super::super::{
    CsvOutputFormat, OutputFormat, StatsOutputFormat, StatsReceiptBackdrop, StatsReceiptLayout,
};
use super::shared_args::{
    ArtifactSigningArgs, OUTPUT_HEADING, RemoteArgs, SlurmQueryBinArgs, TARGET_HEADING,
    TOOL_OVERRIDES_HEADING, TrackedJobTargetArgs,
};

/// Arguments for `hpc-compose stats`.
#[derive(Debug, Default, clap::Args)]
#[command(
    group = clap::ArgGroup::new("stats_html_target").args(["html", "open"]).multiple(true),
    group = clap::ArgGroup::new("stats_receipt_target").args(["receipt", "receipt_svg"]).multiple(true),
)]
pub struct StatsArgs {
    /// Tracked job or archive target selection.
    #[command(flatten)]
    pub target: TrackedJobTargetArgs,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<StatsOutputFormat>,
    /// Include on-demand `sacct` accounting rollups.
    #[arg(
        long,
        help = "Include on-demand sacct accounting rollups for completed or visible Slurm jobs"
    )]
    pub accounting: bool,
    /// Include run-level telemetry rollups and host hardware facts.
    #[arg(
        long,
        help = "Include run-level telemetry rollups and host hardware facts"
    )]
    pub summary: bool,
    /// Include per-phase boundary-clipped telemetry rollups and conservation check.
    #[arg(
        long,
        help = "Include per-phase boundary-clipped telemetry rollups and conservation check"
    )]
    pub by_phase: bool,
    /// Explicit Unix timestamp clip window (`<start_unix>..<end_unix>`).
    #[arg(
        long,
        value_name = "START..END",
        help = "Clip telemetry summary to an explicit Unix timestamp window (<start_unix>..<end_unix>)"
    )]
    pub window: Option<String>,
    /// Destination path for an offline interactive HTML report.
    #[arg(
        long,
        value_name = "FILE",
        conflicts_with = "remote",
        help_heading = OUTPUT_HEADING,
        help = "Write a zero-CDN offline interactive HTML report for this run to FILE"
    )]
    pub html: Option<PathBuf>,
    /// Destination path for a deterministic publication-grade SVG figure.
    #[arg(
        long,
        value_name = "FILE",
        conflicts_with = "remote",
        help_heading = OUTPUT_HEADING,
        help = "Write a deterministic publication-grade SVG figure for this run to FILE"
    )]
    pub svg: Option<PathBuf>,
    /// Render an offline HTML report and open it in the default browser.
    #[arg(
        long,
        conflicts_with = "remote",
        help_heading = OUTPUT_HEADING,
        help = "Render an offline HTML report (to --html or a private temp file) and open it in the default browser"
    )]
    pub open: bool,
    /// Print a terminal run receipt summary.
    #[arg(
        long,
        help_heading = OUTPUT_HEADING,
        help = "Print a terminal run receipt: what ran, what it cost, how much was measured, and the dataset digests"
    )]
    pub receipt: bool,
    /// Destination path for a deterministic SVG run receipt card.
    #[arg(
        long,
        value_name = "FILE",
        conflicts_with = "remote",
        help_heading = OUTPUT_HEADING,
        help = "Write a deterministic thermal-printer SVG run receipt card to FILE"
    )]
    pub receipt_svg: Option<PathBuf>,
    /// Layout density for `--receipt` and `--receipt-svg`.
    #[arg(
        long,
        value_enum,
        value_name = "LAYOUT",
        default_value_t = StatsReceiptLayout::Full,
        requires = "stats_receipt_target",
        help_heading = OUTPUT_HEADING,
        help = "Receipt layout for --receipt / --receipt-svg: full adds utilization details and app metrics; summary keeps what ran, what it cost, and how much was measured"
    )]
    pub receipt_layout: StatsReceiptLayout,
    /// Backdrop style behind the `--receipt-svg` paper card.
    #[arg(
        long,
        value_enum,
        value_name = "BACKDROP",
        default_value_t = StatsReceiptBackdrop::Tinted,
        requires = "receipt_svg",
        conflicts_with = "remote",
        help_heading = OUTPUT_HEADING,
        help = "What --receipt-svg draws behind the paper card: a tinted panel, or nothing so the card sits on the page"
    )]
    pub receipt_backdrop: StatsReceiptBackdrop,
    /// Optional grid carbon intensity (`gCO2/kWh`) for opt-in receipt estimates.
    #[arg(
        long,
        value_name = "G_PER_KWH",
        requires = "stats_receipt_target",
        help_heading = OUTPUT_HEADING,
        help = "Optional grid carbon intensity (gCO2/kWh) for opt-in CO2 estimate on --receipt / --receipt-svg"
    )]
    pub co2_g_per_kwh: Option<f64>,
    /// Destination path for a Shields-style offline SVG summary badge.
    #[arg(
        long,
        value_name = "FILE",
        conflicts_with = "remote",
        help_heading = OUTPUT_HEADING,
        help = "Write a Shields-style offline SVG summary badge for this run to FILE"
    )]
    pub badge: Option<PathBuf>,
    /// Include redacted local `annotations.jsonl` notes in the HTML report.
    #[arg(
        long,
        requires = "stats_html_target",
        conflicts_with = "remote",
        help_heading = OUTPUT_HEADING,
        help = "Add a panel of the local, non-authoritative annotations.jsonl notes (redacted) to the HTML report (omitted by default)"
    )]
    pub include_annotations: bool,
    /// Path to the `sstat` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the sstat executable (default: sstat)"
    )]
    pub sstat_bin: Option<String>,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose diff`.
#[derive(Debug, Default, clap::Args)]
pub struct DiffArgs {
    /// Earlier or left-hand tracked job id.
    #[arg(value_name = "JOB_ID_1", help = "Earlier or left-hand tracked job id")]
    pub job_id_1: Option<String>,
    /// Later or right-hand tracked job id.
    #[arg(value_name = "JOB_ID_2", help = "Later or right-hand tracked job id")]
    pub job_id_2: Option<String>,
    /// Comma-separated tracked job ids compared as an N-way matrix.
    #[arg(
        long,
        value_name = "JOB_IDS",
        value_delimiter = ',',
        conflicts_with_all = ["job_id_1", "job_id_2"],
        help = "Compare these tracked job ids as an N-way matrix (comma-separated)"
    )]
    pub jobs: Vec<String>,
    /// Include phase-aligned telemetry comparisons across `--jobs` runs.
    #[arg(
        long,
        requires = "jobs",
        help = "Include phase-aligned telemetry comparisons across --jobs runs"
    )]
    pub by_phase: bool,
    /// Primary independent-variable field path for the Factor-Isolation Matrix.
    #[arg(
        long,
        value_name = "PATH",
        conflicts_with = "against_spec",
        help = "Primary independent-variable config/resource field path for multi-run Factor-Isolation Matrix"
    )]
    pub factor: Option<String>,
    /// Destination path for an offline interactive comparison HTML report.
    #[arg(
        long,
        value_name = "FILE",
        conflicts_with_all = ["against_spec", "remote"],
        help_heading = OUTPUT_HEADING,
        help = "Write a zero-CDN offline interactive comparison HTML report to FILE"
    )]
    pub html: Option<PathBuf>,
    /// Destination path for a deterministic comparison SVG figure.
    #[arg(
        long,
        value_name = "FILE",
        conflicts_with_all = ["against_spec", "remote"],
        help_heading = OUTPUT_HEADING,
        help = "Write a deterministic publication-grade comparison SVG figure to FILE"
    )]
    pub svg: Option<PathBuf>,
    /// Render an offline HTML comparison report and open it in the default browser.
    #[arg(
        long,
        conflicts_with_all = ["against_spec", "remote"],
        help_heading = OUTPUT_HEADING,
        help = "Render an offline HTML comparison report (to --html or a private temp file) and open it in the default browser"
    )]
    pub open: bool,
    /// Compare the current effective compose config against a tracked run snapshot.
    #[arg(
        long,
        conflicts_with_all = ["job_id_1", "job_id_2", "jobs"],
        help = "Compare the current compose file's effective config against a tracked run",
        long_help = "Compare the current compose file's effective config (interpolated and profile-merged) against a tracked run's recorded config snapshot. Secret values are redacted on both sides."
    )]
    pub against_spec: bool,
    /// Tracked run id whose snapshot `--against-spec` compares against.
    #[arg(
        long,
        value_name = "JOB_ID",
        help_heading = TARGET_HEADING,
        requires = "against_spec",
        help = "Tracked run whose snapshot --against-spec compares against (default: the latest tracked run)"
    )]
    pub job_id: Option<String>,
    /// Read-only unpacked archive directory to inspect offline.
    #[arg(
        long,
        value_name = "DIR",
        conflicts_with = "remote",
        help_heading = TARGET_HEADING,
        help = "Read-only unpacked archive directory to inspect offline"
    )]
    pub archive_root: Option<PathBuf>,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Exit non-zero when `--against-spec` finds any effective config change.
    #[arg(
        long,
        requires = "against_spec",
        help = "Exit non-zero when --against-spec finds any change (scripted pre-submit gate)"
    )]
    pub fail_on_change: bool,
    /// Output format selector (`text`, `json`, `markdown`, or `csv`).
    #[arg(
        long,
        value_enum,
        value_name = "FORMAT",
        help_heading = OUTPUT_HEADING,
        help = "Output format: text, json, markdown, or csv (csv only for --jobs matrices)",
        long_help = "Output format. text, json, and markdown work for every comparison mode; csv is only available for the N-way --jobs matrix and is rejected for pairwise and --against-spec comparisons."
    )]
    pub format: Option<CsvOutputFormat>,
    /// Deprecated spelling of `--format` kept so existing matrix scripts keep working.
    #[arg(
        long = "matrix-format",
        value_enum,
        value_name = "FORMAT",
        conflicts_with = "format",
        hide = true
    )]
    pub matrix_format: Option<CsvOutputFormat>,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose jobs list` (and default bare `hpc-compose jobs`).
#[derive(Debug, Default, clap::Args)]
pub struct JobsListArgs {
    /// Include recursive disk-usage totals for tracked job paths.
    #[arg(
        long,
        help = "Include recursive disk-usage totals for tracked job paths"
    )]
    pub disk_usage: bool,
    /// Show parent-child lineage edges between tracked jobs.
    #[arg(
        long,
        help = "Show parent-child lineage edges between resumed, rerun, and derived jobs"
    )]
    pub lineage: bool,
    /// Read tracked jobs offline from an unpacked archive directory.
    #[arg(
        long,
        value_name = "DIR",
        conflicts_with_all = ["remote", "all_profiles"],
        help_heading = TARGET_HEADING,
        help = "Read tracked jobs offline from an unpacked --archive-root directory"
    )]
    pub archive_root: Option<PathBuf>,
    /// Maximum number of newest jobs to display.
    #[arg(
        long,
        value_name = "N",
        conflicts_with = "all",
        help = "Maximum number of newest jobs to display (default: 20 in text output)"
    )]
    pub limit: Option<usize>,
    /// Show all discovered jobs without truncating to the default display limit.
    #[arg(
        long,
        conflicts_with = "limit",
        help = "Show all discovered jobs without truncating to the default display limit"
    )]
    pub all: bool,
    /// Show only active (non-terminal) jobs.
    #[arg(long, help = "Show only active (non-terminal) jobs")]
    pub active: bool,
    /// Query tracked jobs across the local repo and every remote profile.
    #[arg(
        long,
        help = "Query tracked jobs across the local repo and every settings.toml profile that defines login_host"
    )]
    pub all_profiles: bool,
    /// Batch-probe scheduler state, attention, freshness, and brief telemetry.
    #[arg(
        long,
        help = "Batch-probe scheduler state, attention level, freshness, and brief telemetry for listed jobs in a single scheduler/remote round-trip"
    )]
    pub with_status: bool,
    /// Fail closed with zero network packets when no live ControlMaster socket exists.
    #[arg(
        long,
        help = "Fail closed with zero network packets when no live SSH ControlMaster socket exists (never triggers 2FA/OTP prompts)"
    )]
    pub mux_only: bool,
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

/// Arguments for `hpc-compose jobs export`.
#[derive(Debug, Default, clap::Args)]
pub struct JobsExportArgs {
    /// Export a single tracked job by ID (defaults to the latest tracked run).
    #[arg(
        long,
        value_name = "JOB_ID",
        conflicts_with = "jobs",
        help_heading = TARGET_HEADING,
        help = "Export one tracked job by ID (defaults to the latest tracked run)"
    )]
    pub job_id: Option<String>,
    /// Comma-separated tracked job ids exported together with consistent pseudonyms.
    #[arg(
        long,
        value_delimiter = ',',
        value_name = "JOB_IDS",
        help = "Export multiple tracked jobs together with consistent node/GPU pseudonyms (comma-separated)"
    )]
    pub jobs: Vec<String>,
    /// Destination directory for the exported publish-safe bundle.
    #[arg(
        long,
        value_name = "DIR",
        help = "Destination directory for the exported publish-safe bundle"
    )]
    pub out: Option<PathBuf>,
    /// Also write `<OUT>.tar.gz` and `<OUT>.tar.gz.sha256`.
    #[arg(long, help = "Also write <OUT>.tar.gz and <OUT>.tar.gz.sha256")]
    pub tarball: bool,
    /// Include secret-scrubbed batch and service logs.
    #[arg(
        long,
        help = "Include secret-scrubbed batch and service logs (omitted by default)"
    )]
    pub include_logs: bool,
    /// Include collected job artifacts when present.
    #[arg(
        long,
        help = "Include collected job artifacts when present (omitted by default)"
    )]
    pub include_artifacts: bool,
    /// Include redacted non-authoritative `annotations.jsonl`.
    #[arg(
        long,
        help = "Include redacted non-authoritative annotations.jsonl (omitted by default)"
    )]
    pub include_annotations: bool,
    /// Also emit Workflow Run RO-Crate metadata (`ro-crate-metadata.json`).
    #[arg(
        long,
        help = "Also write Workflow Run RO-Crate metadata (ro-crate-metadata.json)"
    )]
    pub ro_crate: bool,
    /// Also render and seal an offline `report.html` inside the bundle.
    #[arg(
        long,
        conflicts_with = "verify",
        help = "Also generate and seal an offline zero-CDN report.html inside the bundle before SHA256SUMS"
    )]
    pub report: bool,
    /// Also render and seal an offline `badge.svg` inside the bundle.
    #[arg(
        long,
        conflicts_with = "verify",
        help = "Also generate and seal a Shields-style offline SVG summary badge (badge.svg) inside the bundle before SHA256SUMS"
    )]
    pub badge: bool,
    /// SSHSIG signing and verification options.
    #[command(flatten)]
    pub signing: ArtifactSigningArgs,
    /// Verify an existing exported bundle directory or `.tar.gz` tarball offline.
    #[arg(
        long,
        value_name = "DIR_OR_TARBALL",
        help = "Verify an existing exported bundle directory or .tar.gz tarball offline (checksums, receipt digests, --archive-root replay, and signatures)"
    )]
    pub verify: Option<PathBuf>,
    /// Read source job records from an existing `--archive-root` directory.
    #[arg(
        long,
        value_name = "DIR",
        help_heading = TARGET_HEADING,
        help = "Read source job records from an existing --archive-root directory"
    )]
    pub archive_root: Option<PathBuf>,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
}

/// Arguments for `hpc-compose jobs trends`.
#[derive(Debug, clap::Args)]
pub struct JobsTrendsArgs {
    /// Maximum number of most recent runs to display.
    #[arg(
        long,
        value_name = "N",
        default_value_t = 12,
        help = "Maximum number of most recent runs to display (1..=200, oldest -> newest)"
    )]
    pub limit: usize,
    /// Application metric names to include in trend columns.
    #[arg(
        long = "metric",
        value_name = "NAME",
        help = "Application metric name to include (repeat for multiple; defaults to top 4 observed metrics)"
    )]
    pub metrics: Vec<String>,
    /// Include one-off `run` and `notebook` submissions alongside compose runs.
    #[arg(
        long,
        help = "Include one-off `run` and `notebook` submissions alongside main compose runs"
    )]
    pub all_kinds: bool,
    /// Filter runs submitted within this relative duration or since an ISO date.
    #[arg(
        long,
        value_name = "DURATION|DATE",
        help = "Only include runs submitted within this period (e.g. 30d, 2w, 2026-12-01)"
    )]
    pub since: Option<String>,
    /// Print period totals for runs, GPU-hours, and measured GPU energy.
    #[arg(
        long,
        help = "Print period totals (runs, allocated vs used GPU-hours, measured GPU energy with coverage)"
    )]
    pub totals: bool,
    /// Read tracked runs offline from an unpacked archive directory.
    #[arg(
        long,
        value_name = "DIR",
        help_heading = TARGET_HEADING,
        help = "Read tracked runs offline from an unpacked --archive-root directory"
    )]
    pub archive_root: Option<PathBuf>,
    /// Output format selector (`text`, `json`, `csv`, or `markdown`).
    #[arg(
        long,
        value_enum,
        value_name = "FORMAT",
        help_heading = OUTPUT_HEADING,
        help = "Output format (text, json, csv, or markdown)"
    )]
    pub format: Option<CsvOutputFormat>,
}

/// Subcommands under `hpc-compose jobs`.
#[derive(Debug, Subcommand)]
pub enum JobsCommands {
    /// List tracked jobs discovered under the repository tree.
    #[command(
        about = "List tracked jobs discovered under the repo tree",
        long_about = "Scan the nearest git repository root, or the current directory when no git root exists, for tracked hpc-compose submissions and list the recorded jobs.",
        after_help = JOBS_HELP
    )]
    List(Box<JobsListArgs>),
    /// Export tracked jobs into a publish-safe archive bundle.
    #[command(
        about = "Export one or more tracked jobs into a publish-safe, --archive-root-replayable bundle",
        long_about = "Export allowlisted job metadata, redacted effective config snapshots, sealed #SBATCH scripts, hardware facts, runtime state, and metrics into a self-contained directory replayable offline via --archive-root. Strictly excludes raw cluster diagnostics, gpu_processes.jsonl, control directories, and .env files, sealing bundle-receipt.json, redaction-report.json, and SHA256SUMS. Pass --verify <DIR> to verify an existing bundle offline.",
        after_help = JOBS_EXPORT_HELP
    )]
    Export(Box<JobsExportArgs>),
    /// Show local experiment trends and sparklines across recent runs.
    #[command(
        about = "Show local experiment trends and sparklines across recent runs",
        long_about = "Summarize the most recent tracked runs for the active compose context (or an unpacked --archive-root directory) in chronological order with Unicode/ASCII sparklines, git commit SHAs, config changes vs. the previous run, GPU/CPU telemetry, and application metrics (`slurm.extract` / `$HPC_COMPOSE_APP_METRICS_FILE`). Strictly local and read-only: never contacts Slurm or SSH.",
        after_help = JOBS_TRENDS_HELP
    )]
    Trends(Box<JobsTrendsArgs>),
}

/// Reports-family top-level commands (`stats`, `diff`, `jobs`).
#[derive(Debug, Subcommand)]
pub enum ReportsCommand {
    /// Show tracked runtime metrics, accounting rollups, receipts, and reports.
    #[command(
        display_order = 250,
        about = "Show tracked runtime metrics and step stats",
        long_about = "Read tracked metrics and Slurm step statistics for a submitted job. Prefer machine-readable formats when integrating with dashboards or scripts.",
        after_help = STATS_HELP
    )]
    Stats(Box<StatsArgs>),
    /// Compare two or more tracked job submissions or compare against the current spec.
    #[command(
        display_order = 255,
        about = "Compare two tracked job submissions",
        long_about = "Compare tracked submission metadata, effective config snapshots, selected resource settings, and observed outcomes between two jobs. With --jobs <a,b,c> the comparison becomes an N-way matrix (one column per run, one row per field that differs in at least one run). With --against-spec the current compose file's effective config (interpolated and profile-merged, so an environment-variable change shows up even when the file is untouched) is compared against the config snapshot recorded on a tracked run — a pre-submit \"what changed since job X\" check. Secret values are redacted on both sides of that comparison, so a changed secret does not appear as a change.",
        after_help = DIFF_HELP
    )]
    Diff(Box<DiffArgs>),
    /// List, export, or summarize trends across tracked jobs.
    #[command(
        display_order = 310,
        about = "List tracked jobs under the current repo tree",
        long_about = "Scan the current repository tree for tracked hpc-compose submissions and list the recorded jobs without querying the scheduler.",
        after_help = JOBS_HELP
    )]
    Jobs {
        /// Defaults to `list` when omitted.
        #[command(subcommand)]
        command: Option<JobsCommands>,
    },
}
