//! Runtime command output DTOs and renderers (`pull`, `reach`, `debug`, `notebook`, `test`).

use std::path::PathBuf;

use crate::cli::OutputFormat;
use crate::job::SubmissionBackend;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// Machine-readable output for `pull --format json`.
#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct PullOutput {
    pub(crate) schema_version: u32,
    pub(crate) job_id: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) exported: bool,
    pub(crate) bundles: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) login_host: Option<String>,
    pub(crate) cluster_path: String,
    pub(crate) into: String,
    pub(crate) files: usize,
    pub(crate) bytes: u64,
    pub(crate) suggested_command: String,
    pub(crate) ssh_multiplex_hint: String,
}

/// Machine-readable output for `reach --format json`.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub(crate) struct ReachOutput {
    pub(crate) schema_version: u32,
    pub(crate) service: String,
    pub(crate) job_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) compute_node: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) login_host: Option<String>,
    pub(crate) local_port: u16,
    pub(crate) remote_port: u16,
    pub(crate) url: String,
    pub(crate) ssh_command: String,
    /// Loopback host targeted by the readiness probe when the service binds to loopback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) loopback_host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) loopback_warning: Option<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct NotebookDryRunOutput {
    pub(crate) schema_version: u32,
    pub(crate) dry_run: bool,
    pub(crate) submitted: bool,
    pub(crate) kind: String,
    pub(crate) script_path: PathBuf,
    pub(crate) cache_dir: PathBuf,
}

/// Machine-readable form of [`NotebookConnection`] for `--format json`.
///
/// Mirrors the human-readable output. `compute_node` and `login_host` are the
/// resolved hosts used to render the tunnel hint; they are descriptive only —
/// nothing here opens a connection.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct NotebookConnectionOutput {
    /// Version of this output document's schema.
    pub(crate) schema_version: u32,
    /// The URL to open (localhost for Jupyter, scraped link for VS Code).
    pub(crate) url: String,
    /// SSH tunnel hint, when one is needed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) tunnel_hint: Option<String>,
    /// Resolved compute node the server runs on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) compute_node: Option<String>,
    /// Resolved SSH login/jump host.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) login_host: Option<String>,
    /// Tracked Slurm (or local) job id.
    pub(crate) job_id: String,
    /// Login username when the notebook backend uses credential-based sign-in (for example RStudio).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) username: Option<String>,
    /// Login password when the notebook backend uses credential-based sign-in (for example RStudio).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) password: Option<String>,
    /// Suggested follow-up commands an agent can run next.
    pub(crate) next_commands: Vec<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct DebugLogTail {
    pub(crate) service_name: Option<String>,
    pub(crate) path: PathBuf,
    pub(crate) present: bool,
    pub(crate) lines: Vec<String>,
    pub(crate) note: Option<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct DebugSummary {
    pub(crate) scheduler_state: Option<String>,
    pub(crate) failed_service: Option<String>,
    pub(crate) exit_code: Option<i64>,
    pub(crate) log_path: Option<PathBuf>,
    /// What the scheduler state, exit code, or pending reason most likely
    /// means (for example an out-of-memory kill). Omitted for healthy runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) likely_cause: Option<String>,
    /// The user-level remediation for `likely_cause`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) fix: Option<String>,
    pub(crate) next_command: String,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct DebugReport {
    pub(crate) schema_version: u32,
    pub(crate) tracked: bool,
    pub(crate) compose_file: PathBuf,
    pub(crate) job_id: Option<String>,
    pub(crate) summary: DebugSummary,
    pub(crate) status: Option<crate::job::StatusSnapshot>,
    pub(crate) ps: Option<crate::job::PsSnapshot>,
    pub(crate) batch_log: Option<DebugLogTail>,
    pub(crate) service_logs: Vec<DebugLogTail>,
    pub(crate) notes: Vec<String>,
    pub(crate) recommendation: String,
    pub(crate) preflight: Option<crate::diagnostics::GroupedReport>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct SmokePhase {
    pub(crate) name: &'static str,
    pub(crate) status: &'static str,
}

#[derive(Debug, Clone, Copy, Serialize, schemars::JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SmokeTestMode {
    Smoke,
    Preemption,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct SmokeServiceResult {
    pub(crate) service_name: String,
    pub(crate) appeared: bool,
    pub(crate) launched: bool,
    pub(crate) readiness_configured: bool,
    pub(crate) ready: bool,
    pub(crate) completed_successfully: bool,
    pub(crate) last_exit_code: Option<i32>,
    pub(crate) status: Option<String>,
    pub(crate) failures: Vec<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct PreemptionTestSummary {
    pub(crate) signal: String,
    pub(crate) signal_target: &'static str,
    pub(crate) grace_seconds: u64,
    pub(crate) observed_attempt: Option<u32>,
    pub(crate) observed_is_resume: Option<bool>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct SmokeTestOutput {
    pub(crate) schema_version: u32,
    pub(crate) mode: SmokeTestMode,
    pub(crate) ok: bool,
    pub(crate) backend: SubmissionBackend,
    pub(crate) compose_file: PathBuf,
    pub(crate) job_id: String,
    pub(crate) script_path: PathBuf,
    pub(crate) timeout_seconds: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) preemption: Option<PreemptionTestSummary>,
    pub(crate) phases: Vec<SmokePhase>,
    pub(crate) services: Vec<SmokeServiceResult>,
    pub(crate) failure_reason: Option<String>,
}

pub(crate) fn render_smoke_text(report: &SmokeTestOutput) -> String {
    let mut lines = Vec::new();
    let label = match report.mode {
        SmokeTestMode::Smoke => "smoke test",
        SmokeTestMode::Preemption => "preemption test",
    };
    if report.ok {
        lines.push(format!("{label} passed: {}", report.job_id));
    } else {
        lines.push(format!("{label} failed: {}", report.job_id));
        if let Some(reason) = &report.failure_reason {
            lines.push(format!("reason: {reason}"));
        }
    }
    lines.push(format!("script: {}", report.script_path.display()));
    if let Some(preemption) = &report.preemption {
        lines.push(format!(
            "preemption: signal={} target={} grace={}s observed_attempt={} is_resume={}",
            preemption.signal,
            preemption.signal_target,
            preemption.grace_seconds,
            preemption
                .observed_attempt
                .map_or_else(|| "unknown".to_string(), |attempt| attempt.to_string()),
            preemption
                .observed_is_resume
                .map_or_else(|| "unknown".to_string(), |is_resume| is_resume.to_string())
        ));
    }
    for service in &report.services {
        let state = if service.failures.is_empty() {
            "ok".to_string()
        } else {
            service.failures.join("; ")
        };
        lines.push(format!("service {}: {state}", service.service_name));
    }
    lines.join("\n")
}

pub(crate) fn print_smoke_output(
    output_format: OutputFormat,
    report: &SmokeTestOutput,
) -> Result<()> {
    match output_format {
        OutputFormat::Text => {
            println!("{}", render_smoke_text(report));
        }
        OutputFormat::Json => {
            println!(
                "{}",
                super::json::to_pretty_json(report)
                    .context("failed to serialize smoke test output")?
            );
        }
    }
    Ok(())
}
