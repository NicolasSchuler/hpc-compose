//! CLI entrypoint for the read-only `hpc-compose-mcp` stdio server,
//! policy verification command, and offline benchmark harness.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use clap::{Parser, Subcommand};

use hpc_compose_mcp::benchmark::run_benchmark_with_cli;
use hpc_compose_mcp::mcp_stdio::{DEFAULT_CLI_TIMEOUT_SECS, McpServerConfig, run_stdio_server};
use hpc_compose_mcp::policy::verify_embedded_policy_tiers;

#[derive(Parser)]
#[command(
    name = "hpc-compose-mcp",
    version,
    about = "Policy-compiled read-only MCP server and offline benchmark harness for hpc-compose"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the read-only MCP JSON-RPC 2.0 server over stdio (telemetry-only by default)
    Serve {
        #[arg(long, default_value = "hpc-compose")]
        hpc_compose_bin: String,
        #[arg(long, default_value = ".")]
        project_root: PathBuf,
        #[arg(long)]
        archive_root: Option<PathBuf>,
        /// Optional compose spec file(s) forwarded as `-f` to `drift` (`diff --against-spec`).
        #[arg(long = "compose-file", short = 'f')]
        compose_files: Vec<PathBuf>,
        #[arg(long, env = "HPC_COMPOSE_MCP_ALLOW_LOGS")]
        allow_log_windows: bool,
        /// Timeout in seconds for each read-only `hpc-compose` CLI invocation.
        #[arg(
            long,
            default_value_t = DEFAULT_CLI_TIMEOUT_SECS,
            value_parser = clap::value_parser!(u64).range(1..)
        )]
        cli_timeout_secs: u64,
    },
    /// Run the deterministic offline benchmark harness (zero live API key required)
    Benchmark {
        #[arg(long)]
        json: bool,
        /// Also check the generated overlay with this local hpc-compose binary.
        #[arg(long)]
        hpc_compose_bin: Option<String>,
    },
    /// Verify the compile-time embedded agent-command-policy.json read-only allowlist
    VerifyPolicy,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Serve {
            hpc_compose_bin,
            project_root,
            archive_root,
            compose_files,
            allow_log_windows,
            cli_timeout_secs,
        } => {
            verify_embedded_policy_tiers()?;
            run_stdio_server(McpServerConfig {
                hpc_compose_bin,
                project_root,
                archive_root,
                compose_files,
                allow_log_windows,
                cli_timeout: Duration::from_secs(cli_timeout_secs),
            })?;
        }
        Commands::Benchmark {
            json,
            hpc_compose_bin,
        } => {
            let report = run_benchmark_with_cli(hpc_compose_bin.as_deref())?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "hpc-compose-mcp offline benchmark: all_passed={} | forged_passthrough={:.1}% | actuators={} | ablation={:.0}%/{:.0}%/{:.0}% | 1h_wakeups={}/{} (vs {})",
                    report.all_passed,
                    report.unsupported_number_passthrough_rate * 100.0,
                    report.actuator_exposure_count,
                    report.logs_only_diagnosis_accuracy * 100.0,
                    report.telemetry_only_diagnosis_accuracy * 100.0,
                    report.telemetry_phases_events_accuracy * 100.0,
                    report.healthy_1h_wakeups,
                    report.single_anomaly_1h_wakeups,
                    report.continuous_polling_1h_wakeups,
                );
            }
            if !report.all_passed {
                anyhow::bail!("one or more offline benchmark scenarios failed");
            }
        }
        Commands::VerifyPolicy => {
            verify_embedded_policy_tiers()?;
            println!("policy-compiled read-only allowlist verified (8 tools, 0 actuators)");
        }
    }
    Ok(())
}
