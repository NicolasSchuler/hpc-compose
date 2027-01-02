//! Typed `hpc-compose` CLI command builder, response validator, and bounded runner.

use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value as JsonValue;

use crate::policy::{merged_fail_closed_ssh_opts, validate_job_id, verify_compiled_argv};
use crate::process::run_command_bounded;

use super::sanitize::{retain_comparison_metadata, retain_observation_metadata};
use super::scrub::{sanitize_cli_error_text, scrub_sensitive_log_text};

const MAX_ERROR_CODE_BYTES: usize = 96;

/// Target execution scope for a CLI-backed MCP command.
#[derive(Debug)]
pub(super) enum CliScope {
    Local,
    Archive(PathBuf),
    Remote(String),
}

impl CliScope {
    fn push_standard_flags(&self, argv: &mut Vec<String>) {
        match self {
            Self::Local => {}
            Self::Archive(root) => {
                argv.push("--archive-root".into());
                argv.push(root.display().to_string());
            }
            Self::Remote(host) => {
                argv.push(format!("--remote={host}"));
            }
        }
    }
}

/// Typed representation of every read-only `hpc-compose` CLI invocation issued
/// by the MCP server, carrying both rendered argv and structured target metadata.
#[derive(Debug)]
pub(super) enum CliCommand {
    Fleet {
        scope: CliScope,
    },
    Status {
        job_id: Option<String>,
        verify: bool,
        scope: CliScope,
    },
    Stats {
        job_id: Option<String>,
        window: Option<String>,
        scope: CliScope,
    },
    Compare {
        job_ids: Vec<String>,
        scope: CliScope,
    },
    Drift {
        compose_files: Vec<PathBuf>,
        job_id: Option<String>,
        scope: CliScope,
    },
    Events {
        job_id: Option<String>,
        since: Option<u64>,
        limit: usize,
        scope: CliScope,
    },
}

impl CliCommand {
    #[must_use]
    pub(super) const fn subcommand_label(&self) -> &'static str {
        match self {
            Self::Fleet { .. } => "jobs",
            Self::Status { .. } => "status",
            Self::Stats { .. } => "stats",
            Self::Compare { .. } | Self::Drift { .. } => "diff",
            Self::Events { .. } => "events",
        }
    }

    #[must_use]
    pub(super) fn scope(&self) -> &CliScope {
        match self {
            Self::Fleet { scope }
            | Self::Status { scope, .. }
            | Self::Stats { scope, .. }
            | Self::Compare { scope, .. }
            | Self::Drift { scope, .. }
            | Self::Events { scope, .. } => scope,
        }
    }

    #[must_use]
    pub(super) fn is_remote(&self) -> bool {
        matches!(self.scope(), CliScope::Remote(_))
    }

    #[must_use]
    fn targets_specific_jobs(&self) -> bool {
        matches!(
            self,
            Self::Status {
                job_id: Some(_),
                ..
            } | Self::Stats {
                job_id: Some(_),
                ..
            } | Self::Drift {
                job_id: Some(_),
                ..
            } | Self::Events {
                job_id: Some(_),
                ..
            } | Self::Compare { .. }
        )
    }

    /// Renders the exact compiled-policy argv for this command.
    #[must_use]
    pub(super) fn to_argv(&self) -> Vec<String> {
        let mut argv = Vec::new();
        match self {
            Self::Fleet { scope } => {
                argv.push("jobs".into());
                argv.push("list".into());
                match scope {
                    CliScope::Archive(root) => {
                        argv.push("--archive-root".into());
                        argv.push(root.display().to_string());
                    }
                    CliScope::Local => {
                        argv.push("--with-status".into());
                    }
                    CliScope::Remote(host) => {
                        argv.push("--with-status".into());
                        argv.push("--mux-only".into());
                        argv.push(format!("--remote={host}"));
                    }
                }
            }
            Self::Status {
                job_id,
                verify,
                scope,
            } => {
                argv.push("status".into());
                if let Some(jid) = job_id {
                    argv.push("--job-id".into());
                    argv.push(jid.clone());
                }
                if *verify {
                    argv.push("--verify".into());
                }
                scope.push_standard_flags(&mut argv);
            }
            Self::Stats {
                job_id,
                window,
                scope,
            } => {
                argv.push("stats".into());
                argv.push("--summary".into());
                argv.push("--by-phase".into());
                if let Some(jid) = job_id {
                    argv.push("--job-id".into());
                    argv.push(jid.clone());
                }
                if let Some(win) = window {
                    argv.push("--window".into());
                    argv.push(win.clone());
                }
                scope.push_standard_flags(&mut argv);
            }
            Self::Compare { job_ids, scope } => {
                argv.push("diff".into());
                argv.push("--jobs".into());
                argv.push(job_ids.join(","));
                argv.push("--by-phase".into());
                scope.push_standard_flags(&mut argv);
            }
            Self::Drift {
                compose_files,
                job_id,
                scope,
            } => {
                argv.push("diff".into());
                argv.push("--against-spec".into());
                for file in compose_files {
                    argv.push("-f".into());
                    argv.push(file.to_string_lossy().into_owned());
                }
                if let Some(jid) = job_id {
                    argv.push("--job-id".into());
                    argv.push(jid.clone());
                }
                scope.push_standard_flags(&mut argv);
            }
            Self::Events {
                job_id,
                since,
                limit,
                scope,
            } => {
                argv.push("events".into());
                if let Some(jid) = job_id {
                    argv.push("--job-id".into());
                    argv.push(jid.clone());
                }
                if let Some(since_val) = since {
                    argv.push("--since".into());
                    argv.push(since_val.to_string());
                }
                argv.push("--limit".into());
                argv.push(limit.to_string());
                scope.push_standard_flags(&mut argv);
            }
        }
        argv.push("--format".into());
        argv.push("json".into());
        argv
    }

    /// Validates the envelope and target job IDs before the response reaches
    /// the session ledger, redacting private fields in-place.
    pub(super) fn check_response(&self, data: &mut JsonValue) -> Result<()> {
        let command = self.subcommand_label();
        if data["schema_version"] != 1 {
            bail!("missing or unsupported hpc-compose {command} schema version");
        }
        let valid_id = |id: &JsonValue, expected: Option<&str>| {
            id.as_str().is_some_and(|id| {
                validate_job_id(id).is_ok() && expected.is_none_or(|target| target == id)
            })
        };

        let valid = match self {
            Self::Fleet { .. } => data["jobs"]
                .as_array()
                .is_some_and(|jobs| jobs.iter().all(|job| valid_id(&job["job_id"], None))),
            Self::Status { job_id, .. } => {
                retain_observation_metadata(data);
                valid_id(&data["record"]["job_id"], job_id.as_deref())
                    && data["scheduler"].is_object()
            }
            Self::Stats { job_id, .. } => {
                retain_observation_metadata(data);
                valid_id(&data["job_id"], job_id.as_deref())
                    && data["scheduler"].is_object()
                    && (data["record"].is_null() || data["record"]["job_id"] == data["job_id"])
            }
            Self::Events { job_id, .. } => {
                valid_id(&data["job_id"], job_id.as_deref()) && data["events"].is_array()
            }
            Self::Compare { job_ids, .. } => {
                let ordered = data["runs"].as_array().is_some_and(|runs| {
                    runs.iter()
                        .map(|run| run["job_id"].as_str())
                        .eq(job_ids.iter().map(|id| Some(id.as_str())))
                });
                let columns = job_ids.len();
                ordered
                    && data["rows"].as_array().is_some_and(|rows| {
                        rows.iter().all(|row| {
                            row["section"].is_string()
                                && row["path"].is_string()
                                && row["values"].as_array().is_some_and(|cells| {
                                    cells.len() == columns
                                        && cells.iter().all(|v| v.is_string() || v.is_null())
                                })
                        })
                    })
            }
            Self::Drift { job_id, .. } => {
                valid_id(&data["job_id"], job_id.as_deref())
                    && ["config_changes", "resource_changes"]
                        .into_iter()
                        .all(|field| {
                            data[field].as_array().is_some_and(|changes| {
                                changes.iter().all(|change| change["path"].is_string())
                            })
                        })
            }
        };

        if !valid {
            bail!("invalid hpc-compose {command} response or mismatched job ID");
        }
        if matches!(self, Self::Compare { .. } | Self::Drift { .. }) {
            retain_comparison_metadata(data);
        }
        Ok(())
    }

    /// Formats a sanitized, actionable MCP tool error from child stderr.
    pub(super) fn format_failure(&self, status: ExitStatus, stderr: &[u8]) -> String {
        let subcmd = self.subcommand_label();
        let Some(envelope) = parse_cli_error_envelope(stderr) else {
            return format!(
                "hpc-compose {subcmd} failed ({status}). Run it locally to inspect private diagnostics."
            );
        };

        let msg = sanitize_cli_error_text(&envelope.message);
        let remediation = envelope
            .remediation
            .as_deref()
            .map(sanitize_cli_error_text)
            .filter(|s| !s.is_empty());

        let lower = envelope.message.to_ascii_lowercase();
        let extra_hint = if (lower.contains("no tracked job")
            || lower.contains("tracked job") && lower.contains("not found")
            || lower.contains("unknown job"))
            && self.targets_specific_jobs()
        {
            Some("Call the `fleet` tool to list tracked job IDs.")
        } else if matches!(self, Self::Drift { .. })
            && (lower.contains("compose")
                || lower.contains("spec")
                || lower.contains("no such file")
                || lower.contains("not found"))
        {
            Some(
                "`drift` requires `--compose-file` / `-f` or a `compose.yaml` in the project root.",
            )
        } else if lower.contains("controlmaster")
            || lower.contains("mux-only")
            || lower.contains("remote login")
        {
            Some("No open SSH ControlMaster session; run `hpc-compose remote login` locally first.")
        } else {
            None
        };

        let exit_label = envelope
            .exit_code
            .or_else(|| status.code().map(i64::from))
            .map_or_else(|| status.to_string(), |c| format!("exit {c}"));

        let mut out = format!(
            "hpc-compose {subcmd} failed ({exit_label}, {}): {msg}",
            envelope.code
        );
        if let Some(rem) = remediation {
            if !out.ends_with('.') {
                out.push('.');
            }
            out.push(' ');
            out.push_str(&rem);
        }
        if let Some(hint) = extra_hint
            && !out
                .to_ascii_lowercase()
                .contains(&hint.to_ascii_lowercase())
        {
            if !out.ends_with('.') {
                out.push('.');
            }
            out.push(' ');
            out.push_str(hint);
        }
        scrub_sensitive_log_text(&out)
    }
}

pub(super) struct CliErrorEnvelope {
    pub(super) code: String,
    pub(super) message: String,
    pub(super) remediation: Option<String>,
    pub(super) exit_code: Option<i64>,
}

fn is_valid_error_code(code: &str) -> bool {
    !code.is_empty()
        && code.len() <= MAX_ERROR_CODE_BYTES
        && code.split("::").all(|seg| {
            !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
}

/// Extracts the final structured NDJSON error envelope written by `hpc-compose
/// --format json` on stderr (`CliErrorNotice`), ignoring arbitrary unstructured
/// text so raw stderr never leaks private data.
pub(super) fn parse_cli_error_envelope(stderr: &[u8]) -> Option<CliErrorEnvelope> {
    let text = std::str::from_utf8(stderr).ok()?;
    for line in text.lines().rev() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') || !trimmed.ends_with('}') {
            continue;
        }
        let Ok(val) = serde_json::from_str::<JsonValue>(trimmed) else {
            continue;
        };
        if val.get("level").and_then(JsonValue::as_str) != Some("error") {
            continue;
        }
        let Some(code) = val
            .get("code")
            .and_then(JsonValue::as_str)
            .filter(|c| is_valid_error_code(c))
        else {
            continue;
        };
        let Some(message) = val
            .get("message")
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|m| !m.is_empty())
        else {
            continue;
        };
        let remediation = val
            .get("remediation")
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|r| !r.is_empty())
            .map(str::to_string);
        let exit_code = val.get("exit_code").and_then(JsonValue::as_i64);
        return Some(CliErrorEnvelope {
            code: code.to_string(),
            message: message.to_string(),
            remediation,
            exit_code,
        });
    }
    None
}

/// Runs `cmd_spec` via `hpc_compose_bin` with compiled-policy argv verification,
/// fail-closed SSH options for remote scopes, bounded timeout, and response checks.
pub(super) fn run_cli_json(
    hpc_compose_bin: &str,
    project_root: &Path,
    timeout: Duration,
    cmd_spec: &CliCommand,
) -> Result<(Vec<String>, JsonValue)> {
    let argv = cmd_spec.to_argv();
    verify_compiled_argv(&argv)?;
    let mut cmd = Command::new(hpc_compose_bin);
    cmd.current_dir(project_root).args(&argv);
    if cmd_spec.is_remote() {
        let merged_ssh_opts = merged_fail_closed_ssh_opts(
            std::env::var("HPC_COMPOSE_REMOTE_SSH_OPTS").ok().as_deref(),
        );
        cmd.env("HPC_COMPOSE_REMOTE_MUX_ONLY", "1")
            .env("HPC_COMPOSE_REMOTE_SSH_OPTS", merged_ssh_opts);
    }
    let out = run_command_bounded(cmd, timeout)
        .with_context(|| format!("failed to run {hpc_compose_bin}"))?;
    if out.timed_out {
        bail!(
            "hpc-compose {} timed out after {}s",
            cmd_spec.subcommand_label(),
            timeout.as_secs().max(1)
        );
    }
    let status = out
        .status
        .ok_or_else(|| anyhow!("hpc-compose exited without status"))?;
    if !status.success() {
        bail!("{}", cmd_spec.format_failure(status, &out.stderr));
    }
    let mut data =
        serde_json::from_slice(&out.stdout).context("failed to parse hpc-compose JSON")?;
    cmd_spec.check_response(&mut data)?;
    Ok((argv, data))
}
