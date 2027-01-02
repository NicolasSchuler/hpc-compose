//! Authoring and diagnostic CLI command definitions (`validate`, `lint`,
//! `render`, `explain`, `prepare`, `preflight`, `inspect`, `config`, `schema`,
//! `plan`, `doctor`, `context`, `completions`).

use std::path::PathBuf;

use clap::Subcommand;
use clap_complete::Shell;

use super::super::help::*;
use super::super::{DependencyOutputFormat, OutputFormat, SchemaKind};
use super::shared_args::{
    ContainerBinArgs, DoctorBinArgs, OUTPUT_HEADING, REMOTE_HEADING, SlurmSubmitBinArgs,
    TOOL_OVERRIDES_HEADING,
};

/// Arguments for `hpc-compose prepare`.
#[derive(Debug, Default, clap::Args)]
pub struct PrepareArgs {
    #[arg(
        long,
        help = "Keep failed preparation state on disk for later inspection"
    )]
    pub keep_failed_prep: bool,
    #[arg(
        long = "force-rebuild",
        help = "Refresh imported and prepared artifacts before running"
    )]
    pub force_rebuild: bool,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[command(flatten)]
    pub container_bins: ContainerBinArgs,
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the huggingface-cli used by hf:// stage_in inside the job (default: huggingface-cli)"
    )]
    pub huggingface_cli_bin: Option<String>,
}

/// Arguments for `hpc-compose preflight`.
#[derive(Debug, Default, clap::Args)]
pub struct PreflightArgs {
    #[arg(long, help = "Treat warnings as failures")]
    pub strict: bool,
    #[arg(
        long,
        help = "Submit a tiny Slurm job to actively probe shared filesystem visibility, rename atomicity, and compute-node headroom"
    )]
    pub fs_probes: bool,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[command(flatten)]
    pub container_bins: ContainerBinArgs,
    #[command(flatten)]
    pub submit_bins: SlurmSubmitBinArgs,
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scancel executable used to clean up timed-out filesystem probes (default: scancel)"
    )]
    pub scancel_bin: Option<String>,
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scontrol executable (default: scontrol)"
    )]
    pub scontrol_bin: Option<String>,
}

/// Arguments for `hpc-compose inspect`.
#[derive(Debug, clap::Args)]
pub struct InspectArgs {
    #[arg(
        long,
        conflicts_with = "dependencies",
        help = "Show services as a dependency tree"
    )]
    pub tree: bool,
    #[arg(
        long,
        conflicts_with = "tree",
        help = "Show the normalized service dependency graph"
    )]
    pub dependencies: bool,
    #[arg(
        long = "dependencies-format",
        requires = "dependencies",
        value_enum,
        value_name = "FORMAT",
        default_value = "text",
        help = "Dependency graph output format"
    )]
    pub dependencies_format: DependencyOutputFormat,
    #[arg(
        long,
        value_name = "[SERVICE=]ARGV",
        help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
    )]
    pub wrap: Vec<String>,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
}

/// Arguments for `hpc-compose plan`.
#[derive(Debug, Default, clap::Args)]
pub struct PlanArgs {
    #[arg(
        long,
        help = "Fail when ${VAR:-default} or ${VAR-default} fallbacks are used because VAR is missing"
    )]
    pub strict_env: bool,
    #[arg(long, help = "Show services as a dependency tree")]
    pub tree: bool,
    #[arg(
        long,
        help = "Print the rendered launcher script to stdout after the plan"
    )]
    pub show_script: bool,
    #[arg(
        long,
        requires = "show_script",
        help = "With --show-script, interleave provenance comments mapping script lines back to spec fields"
    )]
    pub annotate: bool,
    #[arg(long, help = "Show cache, runtime, and next-step planning hints")]
    pub explain: bool,
    #[arg(
        long,
        value_name = "[SERVICE=]ARGV",
        help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
    )]
    pub wrap: Vec<String>,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
}

/// Arguments for `hpc-compose doctor`.
#[derive(Debug, Default, clap::Args)]
pub struct DoctorArgs {
    #[command(subcommand)]
    pub command: Option<DoctorCommands>,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[command(flatten)]
    pub bins: DoctorBinArgs,
}

/// Arguments for `hpc-compose doctor cluster-report`.
#[derive(Debug, Default, clap::Args)]
pub struct ClusterReportArgs {
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[arg(
        long = "out",
        value_name = "PATH",
        help = "Write the cluster profile to this path (default: .hpc-compose/cluster.toml); use '-' to print TOML"
    )]
    pub out: Option<PathBuf>,
    #[arg(
        long,
        help = "Probe live cluster capabilities and diff against the baseline profile without writing"
    )]
    pub diff: bool,
    #[arg(
        long,
        help = "Like --diff, but exit non-zero when non-volatile capability drift is detected"
    )]
    pub check: bool,
    #[arg(
        long,
        value_name = "PATH",
        help = "Baseline cluster profile TOML to compare against for --diff/--check (defaults to active profile's cluster_profile or .hpc-compose/cluster.toml)"
    )]
    pub against: Option<PathBuf>,
    #[arg(
        long,
        help = "Include volatile fields (generated_at_unix, partitions[].state, shared_cache_paths) in --diff/--check"
    )]
    pub include_volatile: bool,
    #[arg(
        long,
        help = "Overwrite human-maintained policy sections instead of preserving them when updating an existing cluster profile"
    )]
    pub replace_policy: bool,
    #[arg(
        long,
        value_name = "HOST",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "",
        help_heading = REMOTE_HEADING,
        help = "Probe cluster capabilities on the login node over SSH",
        long_help = "Probe cluster capabilities from the login node over SSH without needing a staged checkout. Requires a matching hpc-compose binary on the login node (does not support --remote-install). With no value, uses the configured login_host; accepts user@host (otherwise HPC_COMPOSE_REMOTE_USER / login_user / ~/.ssh/config)."
    )]
    pub remote: Option<String>,
}

/// Arguments for `hpc-compose doctor mpi-smoke`.
#[derive(Debug, clap::Args)]
pub struct MpiSmokeArgs {
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[arg(
        long,
        value_name = "SERVICE",
        help = "MPI service to smoke-test; inferred when exactly one MPI service exists"
    )]
    pub service: Option<String>,
    #[arg(
        long,
        help = "Submit the MPI smoke probe to Slurm; without this, only render/explain it"
    )]
    pub submit: bool,
    #[arg(
        long,
        value_name = "OUTPUT",
        help = "Write the rendered MPI smoke batch script to this path"
    )]
    pub script_out: Option<PathBuf>,
    #[arg(
        long,
        value_name = "DURATION",
        default_value = "5m",
        help = "Timeout for a submitted MPI smoke job"
    )]
    pub timeout: String,
}

/// Arguments for `hpc-compose doctor fabric-smoke`.
#[derive(Debug, clap::Args)]
pub struct FabricSmokeArgs {
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[arg(
        long,
        value_name = "SERVICE",
        help = "MPI service to smoke-test; inferred when exactly one MPI service exists"
    )]
    pub service: Option<String>,
    #[arg(
        long,
        value_name = "CHECKS",
        help = "Fabric smoke checks: auto, mpi, nccl, ucx, ofi, or a comma-separated list"
    )]
    pub checks: Option<String>,
    #[arg(
        long,
        help = "Submit the fabric smoke probe to Slurm; without this, only render/explain it"
    )]
    pub submit: bool,
    #[arg(
        long,
        value_name = "OUTPUT",
        help = "Write the rendered fabric smoke batch script to this path"
    )]
    pub script_out: Option<PathBuf>,
    #[arg(
        long,
        value_name = "DURATION",
        default_value = "5m",
        help = "Timeout for a submitted fabric smoke job"
    )]
    pub timeout: String,
}

/// Arguments for `hpc-compose doctor readiness`.
#[derive(Debug, Default, clap::Args)]
pub struct ReadinessArgs {
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[arg(
        long,
        value_name = "SERVICE",
        help = "Service readiness probe to inspect; inferred when exactly one service defines readiness"
    )]
    pub service: Option<String>,
    #[arg(
        long,
        help = "Run the readiness probe from the current host instead of only explaining it"
    )]
    pub run: bool,
    #[arg(
        long,
        value_name = "PATH",
        help = "Log file to inspect for readiness.type=log when --run is used"
    )]
    pub log_file: Option<PathBuf>,
    #[arg(
        long,
        value_name = "DURATION",
        help = "Override the probe timeout for this doctor run only"
    )]
    pub timeout: Option<String>,
}

/// Arguments for `hpc-compose doctor phases`.
#[derive(Debug, clap::Args)]
pub struct PhasesArgs {
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[arg(
        long,
        value_name = "SERVICE",
        help = "Service whose log triggers to dry-run; inferred when only one service defines type: log phase triggers"
    )]
    pub service: Option<String>,
    #[arg(
        long,
        value_name = "PATH",
        help = "Log file to scan against declared phase triggers"
    )]
    pub log_file: PathBuf,
}

#[derive(Debug, Subcommand)]
pub enum DoctorCommands {
    #[command(
        about = "Generate or diff a best-effort cluster capability profile",
        long_about = "Generate a best-effort cluster capability profile (.hpc-compose/cluster.toml by default; preserves site-maintained policy sections when updating an existing profile unless --replace-policy is passed). Use --out - to print TOML without writing, --diff to compare against the checked-in profile without writing, --check to exit non-zero on capability drift, or --remote[=<HOST>] to probe a login node over ControlMaster SSH.",
        after_help = DOCTOR_HELP
    )]
    ClusterReport(Box<ClusterReportArgs>),
    #[command(
        about = "Render or run an MPI smoke probe for one service",
        after_help = DOCTOR_HELP
    )]
    MpiSmoke(Box<MpiSmokeArgs>),
    #[command(
        about = "Render or run MPI and fabric smoke probes for one service",
        after_help = DOCTOR_HELP
    )]
    FabricSmoke(Box<FabricSmokeArgs>),
    #[command(
        about = "Explain or run one service readiness probe from the current host",
        after_help = DOCTOR_HELP
    )]
    Readiness(Box<ReadinessArgs>),
    #[command(
        about = "Dry-run declared slurm.phases log triggers locally against a log file",
        after_help = DOCTOR_HELP
    )]
    Phases(Box<PhasesArgs>),
}

#[derive(Debug, Subcommand)]
pub enum AuthoringCommand {
    #[command(
        display_order = 400,
        about = "Validate a compose spec without submitting a job",
        long_about = "Parse, normalize, and validate the compose specification without touching cluster state or submitting a Slurm job.",
        after_help = VALIDATE_HELP
    )]
    Validate {
        #[arg(
            long,
            help = "Fail when ${VAR:-default} or ${VAR-default} fallbacks are used because VAR is missing"
        )]
        strict_env: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 405,
        about = "Run opinionated static lint checks on a compose spec",
        long_about = "Run stricter static checks on a validated compose specification. Lint reports risky dependencies, conflicting declared resource requests, and explicit thread settings without probing the host or cluster. Use --verbose or --format json to inspect analysis limitations; an unknown result is not a passed check.",
        after_help = LINT_HELP
    )]
    Lint {
        #[arg(
            long,
            help = "Fail when ${VAR:-default} or ${VAR-default} fallbacks are used because VAR is missing"
        )]
        strict_env: bool,
        #[arg(
            long,
            help = "Exit successfully when only warning-level findings are present"
        )]
        allow_warnings: bool,
        #[arg(
            long,
            help = "Apply every auto-fixable finding to the compose file in place"
        )]
        fix: bool,
        #[arg(
            long,
            help = "Upgrade v1 (v0.4.x) compose specs to v2 (v0.5.0+) in place"
        )]
        migrate: bool,
        #[arg(
            long,
            help = "With --fix or --migrate, print a unified diff of the proposed changes without writing"
        )]
        dry_run: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 430,
        about = "Render the generated sbatch script",
        long_about = "Render the sbatch script produced from the normalized plan. Use this to inspect generated SBATCH directives, srun invocations, mounts, and environment forwarding without submitting the job. With --annotate, provenance comments (`# <- slurm.mem` markers and `# --- section ---` banners) map script lines back to the spec fields that produced them; annotations are preview-only and never appear in submitted scripts.",
        after_help = RENDER_HELP
    )]
    Render {
        #[arg(
            short,
            long,
            value_name = "OUTPUT",
            help = "Write the rendered batch script to this path instead of stdout"
        )]
        output: Option<PathBuf>,
        #[arg(
            long,
            help = "Interleave provenance comments mapping script lines back to spec fields (preview-only)"
        )]
        annotate: bool,
        #[arg(
            long,
            value_name = "[SERVICE=]ARGV",
            help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
        )]
        wrap: Vec<String>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 435,
        about = "Explain which spec fields produced which script lines",
        long_about = "Map the rendered preview script back to the compose spec fields that produced it, in both directions: `--field` lists the script lines a spec field generated, `--line` names the field behind one script line, and the bare command prints the full provenance map. Static-safe: renders the same preview script as `render` and `plan --show-script` without contacting Slurm, so line numbers match those previews exactly (submitted scripts can differ once submission paths bake absolute runtime paths). Coverage is best-effort: SBATCH directives, feature-block sections, readiness gates, and dependency waits are mapped. Echoed script lines are secret-redacted like other diagnostics; the full map lists line ranges without echoing contents.",
        after_help = EXPLAIN_HELP
    )]
    Explain {
        #[arg(
            long,
            value_name = "SPEC_PATH",
            help = "Show the script lines produced by this spec field (prefix match, e.g. slurm.mem or services.app.readiness)"
        )]
        field: Option<String>,
        #[arg(
            long,
            value_name = "N",
            conflicts_with = "field",
            help = "Show the spec field(s) that produced script line N (1-based, matching render / plan --show-script line numbers)"
        )]
        line: Option<usize>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 440,
        about = "Prepare imported and customized runtime images",
        long_about = "Import base images and build prepared runtime artifacts on the submission host with the selected runtime backend. This is the login-node image preparation phase reused later by up and run.",
        after_help = PREPARE_HELP
    )]
    Prepare(Box<PrepareArgs>),
    #[command(
        display_order = 450,
        about = "Check cluster prerequisites on the submission host",
        long_about = "Check static spec findings, recognized SBATCH resource environment overrides, and prerequisites on the submission host: required binaries, cache path safety, local mounts, selected runtime backend availability, Slurm availability, and any discovered cluster profile. Use --verbose or --format json to inspect analysis limitations, which do not count as warnings or passed checks.",
        after_help = PREFLIGHT_HELP
    )]
    Preflight(Box<PreflightArgs>),
    #[command(
        display_order = 410,
        about = "Inspect the normalized runtime plan",
        long_about = "Show the normalized runtime plan derived from the compose specification. Use verbose mode when you need cache, mount, or resolved environment details.",
        after_help = INSPECT_HELP
    )]
    Inspect(Box<InspectArgs>),
    #[command(
        display_order = 420,
        about = "Render the fully interpolated effective config",
        long_about = "Print the normalized effective compose config after interpolation, readiness normalization, and default application. Use this to inspect what plan, up, and inspect receive.",
        after_help = CONFIG_HELP
    )]
    Config {
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(long, help = "Show resolved interpolation variables and their sources")]
        variables: bool,
        #[arg(
            long,
            help = "Show sensitive values (secret-sourced or sensitive-named) instead of redacting them, in both the effective config and --variables output"
        )]
        show_values: bool,
    },
    #[command(
        display_order = 470,
        about = "Print the hpc-compose JSON Schema",
        long_about = "Print the checked-in JSON Schema for compose authoring tools (default) or settings.toml authoring tools (--kind settings). Rust validation remains the semantic source of truth.",
        after_help = SCHEMA_HELP
    )]
    Schema {
        #[arg(
            long,
            value_name = "KIND",
            help = "Which schema to print: 'compose' (default) or 'settings'"
        )]
        kind: Option<SchemaKind>,
        #[arg(
            long,
            value_name = "COMMAND",
            help = "Print the JSON Schema for a command's --format json output (e.g. status, jobs-list)"
        )]
        output: Option<String>,
        #[arg(
            long,
            conflicts_with_all = ["kind", "output"],
            help = "Print the YAML Language Server $schema modeline header for compose files"
        )]
        modeline: bool,
    },
    #[command(
        display_order = 100,
        about = "Validate and preview a static execution plan",
        long_about = "Run the safe static authoring path: validate the compose file, build the normalized runtime plan, and optionally print the generated launcher script without touching Slurm, preparing images, or writing script files.",
        after_help = PLAN_HELP
    )]
    Plan(Box<PlanArgs>),
    #[command(
        display_order = 460,
        about = "Check cluster readiness and tool availability",
        long_about = "Run environment diagnostics without requiring a compose file. Checks Slurm, runtime backend tools, GPU, and cache directory availability. Use the cluster-report, mpi-smoke, and fabric-smoke subcommands for targeted probes.",
        after_help = DOCTOR_HELP
    )]
    Doctor(Box<DoctorArgs>),
    #[command(
        display_order = 30,
        about = "Print resolved project-local settings context",
        long_about = "Print the effective project-local settings, selected profile, binaries, interpolation variables, and derived runtime paths for the active invocation context.",
        after_help = CONTEXT_HELP
    )]
    Context {
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            help = "Show sensitive-looking interpolation values instead of redacting them"
        )]
        show_values: bool,
    },
    #[command(
        display_order = 480,
        about = "Generate shell completions",
        long_about = "Generate shell completion scripts for the supported shells.",
        after_help = COMPLETIONS_HELP
    )]
    Completions {
        #[arg(
            value_enum,
            value_name = "SHELL",
            help = "Shell to generate completions for"
        )]
        shell: Shell,
    },
}
