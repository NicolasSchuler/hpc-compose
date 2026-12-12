//! Non-interactive SSH calls with deadlines, multiplexing policy and typed failure outcomes.

use super::super::ssh_hint::FAIL_CLOSED_MUX_ONLY_SSH_OPTS;
use super::install::{
    SSH_PROBE_TIMEOUT, parse_version, probe_remote_binary_with_preference_timeout,
};
use super::probe_cache::ProbePreference;
use super::staging::validate_remote_destination;
use super::transport::{
    REMOTE_MUX_ONLY_ENV, SSH_LOCAL_CONTROL_TIMEOUT, TimedCommandOutput, build_base_ssh_args,
    check_control_master_local, check_control_master_local_with_timeout,
    classify_remote_unreachable_reason, effective_remote_ssh_opts,
    effective_remote_ssh_opts_for_context, ensure_control_master_dir, env_mux_only_enabled,
    run_command_output_with_timeout,
};
use crate::shell_quote;
use anyhow::Result;
use hpc_compose::context::ResolvedContext;
use std::env;
use std::process::Command;
use std::time::Duration;

pub(super) const SSH_REMOTE_CAPTURE_TIMEOUT: Duration = Duration::from_secs(60);

/// Outcome of probing a remote cluster profile over ControlMaster SSH.
#[derive(Debug)]
pub(crate) enum RemoteHostCaptureOutcome {
    Ok(String),
    VersionSkew(String),
    Unreachable {
        detail: String,
        reason_kind: Option<String>,
    },
}

/// Runs a read-only `hpc-compose` command on a remote host (inside `stage` when
/// given, otherwise in the login node's default directory) over ControlMaster
/// SSH, classifying reachability vs version-skew failures honestly.
pub(crate) fn run_remote_host_command_capture(
    ssh_bin: &str,
    host: &str,
    stage: Option<&str>,
    profile_ssh_opts: &[String],
    subcommand_args: &[String],
) -> RemoteHostCaptureOutcome {
    run_remote_host_command_capture_with_options(
        ssh_bin,
        host,
        stage,
        profile_ssh_opts,
        subcommand_args,
        false,
    )
}

/// Strips `-J <dest>` and `-J<dest>` from caller SSH options before prepending
/// `FAIL_CLOSED_MUX_ONLY_SSH_OPTS` (`-o ProxyCommand=false`), because OpenSSH
/// rejects `-J` combined with `ProxyCommand`.
pub(super) fn strip_jump_host_ssh_opts(opts: &[String]) -> Vec<String> {
    let mut filtered = Vec::with_capacity(opts.len());
    let mut iter = opts.iter();
    while let Some(arg) = iter.next() {
        if arg == "-J" {
            let _ = iter.next();
            continue;
        }
        if arg.starts_with("-J") && arg.len() > 2 {
            continue;
        }
        filtered.push(arg.clone());
        // Preserve value tokens of value-taking SSH flags so an option value
        // cannot be misread as `-J`.
        if matches!(
            arg.as_str(),
            "-B" | "-b"
                | "-c"
                | "-D"
                | "-E"
                | "-e"
                | "-F"
                | "-I"
                | "-i"
                | "-L"
                | "-l"
                | "-m"
                | "-O"
                | "-o"
                | "-P"
                | "-p"
                | "-Q"
                | "-R"
                | "-S"
                | "-W"
                | "-w"
        ) && let Some(val) = iter.next()
        {
            filtered.push(val.clone());
        }
    }
    filtered
}

fn build_mux_only_ssh_opts(extra_opts: &[String]) -> Vec<String> {
    let filtered = strip_jump_host_ssh_opts(extra_opts);
    let mut opts = Vec::with_capacity(FAIL_CLOSED_MUX_ONLY_SSH_OPTS.len() + filtered.len());
    opts.extend(
        FAIL_CLOSED_MUX_ONLY_SSH_OPTS
            .iter()
            .map(|s| (*s).to_string()),
    );
    opts.extend(filtered);
    opts
}

/// Resolves effective SSH options for a single-host `--remote` follow-up and
/// enforces fail-closed mux-only semantics (`--mux-only` or
/// `HPC_COMPOSE_REMOTE_MUX_ONLY=1`): runs a 0-packet local `ssh -O check`
/// precheck first and prepends `FAIL_CLOSED_MUX_ONLY_SSH_OPTS` ahead of user
/// SSH options so neither binary probing nor command delegation can open a new
/// TCP connection or trigger a 2FA/OTP prompt.
pub(super) fn prepare_followup_ssh_opts(
    context: &ResolvedContext,
    host: &str,
    mux_only: bool,
) -> Result<Vec<String>> {
    let extra_opts = effective_remote_ssh_opts_for_context(context)?;
    let effective_mux_only = mux_only || env_mux_only_enabled();
    if effective_mux_only {
        let ssh_bin = context.binaries.ssh.value.as_str();
        if let Err(err) = check_control_master_local(ssh_bin, &extra_opts, host) {
            let login_hint = if let Some(profile) = context.selected_profile.as_deref() {
                format!(
                    "hpc-compose --profile {} remote login",
                    shell_quote::quote_if_needed_for_display(profile)
                )
            } else {
                format!(
                    "hpc-compose remote login --remote={}",
                    shell_quote::quote_if_needed_for_display(host)
                )
            };
            return Err(crate::exit::EnvironmentError::new(format!(
                "remote follow-up to {host} blocked by --mux-only / {REMOTE_MUX_ONLY_ENV}=1 ({}): {}; run `{login_hint}` first to open a ControlMaster session",
                err.reason, err.detail
            ))
            .into());
        }
        return Ok(build_mux_only_ssh_opts(&extra_opts));
    }
    Ok(extra_opts)
}

/// Like [`run_remote_host_command_capture`], with an optional fail-closed
/// `mux_only` guard (0 network packets if no live ControlMaster socket exists).
pub(crate) fn run_remote_host_command_capture_with_options(
    ssh_bin: &str,
    host: &str,
    stage: Option<&str>,
    profile_ssh_opts: &[String],
    subcommand_args: &[String],
    mux_only: bool,
) -> RemoteHostCaptureOutcome {
    run_remote_host_command_capture_with_timeout(
        ssh_bin,
        host,
        stage,
        profile_ssh_opts,
        subcommand_args,
        mux_only,
        SSH_REMOTE_CAPTURE_TIMEOUT,
    )
}

pub(super) fn run_remote_host_command_capture_with_timeout(
    ssh_bin: &str,
    host: &str,
    stage: Option<&str>,
    profile_ssh_opts: &[String],
    subcommand_args: &[String],
    mux_only: bool,
    timeout: Duration,
) -> RemoteHostCaptureOutcome {
    if let Err(err) = validate_remote_destination(host) {
        return RemoteHostCaptureOutcome::Unreachable {
            detail: err.to_string(),
            reason_kind: Some("ssh_error".to_string()),
        };
    }
    if let Err(err) = ensure_control_master_dir() {
        return RemoteHostCaptureOutcome::Unreachable {
            detail: err.to_string(),
            reason_kind: Some("ssh_error".to_string()),
        };
    }
    let mut extra_opts = match effective_remote_ssh_opts() {
        Ok(opts) => opts,
        Err(err) => {
            return RemoteHostCaptureOutcome::Unreachable {
                detail: err.to_string(),
                reason_kind: Some("ssh_error".to_string()),
            };
        }
    };
    extra_opts.extend(profile_ssh_opts.iter().cloned());

    let effective_mux_only = mux_only || env_mux_only_enabled();
    if effective_mux_only
        && let Err(err) = check_control_master_local_with_timeout(
            ssh_bin,
            &extra_opts,
            host,
            timeout.min(SSH_LOCAL_CONTROL_TIMEOUT),
        )
    {
        return RemoteHostCaptureOutcome::Unreachable {
            detail: err.detail,
            reason_kind: Some(err.reason.to_string()),
        };
    }

    let effective_opts = if effective_mux_only {
        build_mux_only_ssh_opts(&extra_opts)
    } else {
        extra_opts
    };
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let probe_timeout = timeout.min(SSH_PROBE_TIMEOUT);
    let remote_bin = match probe_remote_binary_with_preference_timeout(
        ssh_bin,
        &base_ssh_args,
        host,
        ProbePreference::PathFirst,
        required,
        probe_timeout,
    ) {
        Ok(Some(binary)) => match binary.version {
            Some(version) if version >= required => binary.path,
            Some(version) => {
                return RemoteHostCaptureOutcome::VersionSkew(format!(
                    "remote hpc-compose at {} is version {}.{}.{}, older than required {}.{}.{}",
                    binary.path,
                    version.0,
                    version.1,
                    version.2,
                    required.0,
                    required.1,
                    required.2
                ));
            }
            None => {
                return RemoteHostCaptureOutcome::VersionSkew(format!(
                    "remote hpc-compose at {} reported an unrecognized version (required >= {}.{}.{})",
                    binary.path, required.0, required.1, required.2
                ));
            }
        },
        Ok(None) => {
            return RemoteHostCaptureOutcome::Unreachable {
                detail: format!("remote hpc-compose was not found on {host}"),
                reason_kind: Some("missing_binary".to_string()),
            };
        }
        Err(err) => {
            let msg = err.to_string();
            let reason = classify_remote_unreachable_reason(&msg);
            return RemoteHostCaptureOutcome::Unreachable {
                detail: msg,
                reason_kind: Some(reason.to_string()),
            };
        }
    };

    let mut parts = Vec::new();
    if let Some(stage_dir) = stage {
        parts.push("cd".to_string());
        parts.push("--".to_string());
        parts.push(shell_quote::quote(stage_dir));
        parts.push("&&".to_string());
    }
    parts.push(shell_quote::quote(&remote_bin));
    parts.extend(subcommand_args.iter().map(|arg| shell_quote::quote(arg)));
    let remote_cmd = parts.join(" ");

    let mut args = base_ssh_args;
    args.push("--".to_string());
    args.push(host.to_string());
    args.push(remote_cmd);
    let (status, stdout, stderr) =
        match run_command_output_with_timeout(Command::new(ssh_bin).args(&args), timeout) {
            Ok(TimedCommandOutput::Exited {
                status,
                stdout,
                stderr,
            }) => (status, stdout, stderr),
            Ok(TimedCommandOutput::TimedOut) => {
                return RemoteHostCaptureOutcome::Unreachable {
                    detail: format!(
                        "remote command on {host} timed out after {}s",
                        timeout.as_secs()
                    ),
                    reason_kind: Some("timeout".to_string()),
                };
            }
            Err(err) => {
                return RemoteHostCaptureOutcome::Unreachable {
                    detail: format!("failed to execute ssh ({ssh_bin}) for {host}: {err}"),
                    reason_kind: Some("ssh_error".to_string()),
                };
            }
        };
    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr).trim().to_string();
        let detail = if stderr.is_empty() {
            format!("remote command exited with status {status}")
        } else {
            stderr
        };
        let reason = classify_remote_unreachable_reason(&detail);
        return RemoteHostCaptureOutcome::Unreachable {
            detail,
            reason_kind: Some(reason.to_string()),
        };
    }
    RemoteHostCaptureOutcome::Ok(String::from_utf8_lossy(&stdout).to_string())
}
