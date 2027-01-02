//! CLI handlers for `hpc-compose remote status|login|logout` SSH ControlMaster
//! session commands.

use std::path::PathBuf;

use anyhow::{Context, Result};

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;
use crate::job::diagnosis::FreshnessLevel;
use crate::remote::{
    RemoteUnreachableReason, close_remote_session, open_remote_login_session,
    probe_remote_session_status, resolve_remote_session_targets,
};

/// Checks local SSH ControlMaster session state with zero network packets.
pub(crate) fn remote_status(
    context: &ResolvedContext,
    settings_file_override: Option<PathBuf>,
    remote_flag: Option<&str>,
    all_profiles: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let targets =
        resolve_remote_session_targets(context, settings_file_override, remote_flag, all_profiles)?;
    let sessions = targets
        .into_iter()
        .map(probe_remote_session_status)
        .map(|probe| {
            let (session_state, freshness, reason_kind) = match probe.failure_reason {
                None => ("authenticated".to_string(), FreshnessLevel::Live, None),
                Some(RemoteUnreachableReason::AuthRequired) => (
                    RemoteUnreachableReason::AuthRequired.as_str().to_string(),
                    FreshnessLevel::AuthRequired,
                    Some(RemoteUnreachableReason::AuthRequired.as_str().to_string()),
                ),
                Some(other) => (
                    other.as_str().to_string(),
                    FreshnessLevel::Offline,
                    Some(other.as_str().to_string()),
                ),
            };
            crate::output::contract::RemoteSessionStatusEntry {
                profile: probe.profile,
                login_host: probe.login_host,
                authenticated: probe.authenticated,
                session_state,
                freshness,
                reason_kind,
                detail: probe.detail,
                socket_path: probe.socket_path.map(|p| p.display().to_string()),
                socket_present: probe.socket_present,
                control_persist_seconds: probe.control_persist_seconds,
                socket_age_seconds: probe.socket_age_seconds,
                estimated_expires_in_seconds: probe.estimated_expires_in_seconds,
                next_command: probe.next_command,
            }
        })
        .collect();
    let output = crate::output::contract::RemoteStatusOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        sessions,
    };
    match crate::output::resolve_output_format(format) {
        OutputFormat::Text => crate::output::print_remote_status_output(&output)
            .context("failed to write remote status output")?,
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output)
                    .context("failed to serialize remote status output")?
            );
        }
    }
    Ok(())
}

/// Opens (or reuses) an interactive SSH ControlMaster session so a 2FA/OTP
/// login node prompts once and subsequent `--remote` commands reuse the socket.
pub(crate) fn remote_login(
    context: &ResolvedContext,
    remote_flag: Option<&str>,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
    let targets = resolve_remote_session_targets(context, None, remote_flag, false)?;
    let target = targets
        .into_iter()
        .next()
        .context("no remote login_host configured")?;
    let output_format = crate::output::resolve_output_format(format);
    let outcome =
        open_remote_login_session(target, output_format == OutputFormat::Json, |login_host| {
            if !quiet && output_format == OutputFormat::Text {
                eprintln!("Opening ControlMaster SSH session for {login_host}...");
            }
        })?;
    let output = crate::output::contract::RemoteLoginOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        profile: outcome.profile,
        login_host: outcome.login_host,
        authenticated: true,
        reused_existing: outcome.reused_existing,
        stale_socket_removed: outcome.stale_socket_removed,
        socket_path: outcome.socket_path.map(|p| p.display().to_string()),
        control_persist_seconds: outcome.control_persist_seconds,
    };
    match output_format {
        OutputFormat::Text => crate::output::print_remote_login_output(&output)
            .context("failed to write remote login output")?,
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output)
                    .context("failed to serialize remote login output")?
            );
        }
    }
    Ok(())
}

/// Closes one or all active SSH ControlMaster sessions cleanly (`ssh -O exit`).
pub(crate) fn remote_logout(
    context: &ResolvedContext,
    settings_file_override: Option<PathBuf>,
    remote_flag: Option<&str>,
    all_profiles: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let targets =
        resolve_remote_session_targets(context, settings_file_override, remote_flag, all_profiles)?;
    let sessions = targets
        .into_iter()
        .map(close_remote_session)
        .map(|entry| crate::output::contract::RemoteLogoutEntry {
            profile: entry.profile,
            login_host: entry.login_host,
            closed: entry.closed,
            already_closed: entry.already_closed,
            socket_path: entry.socket_path.map(|p| p.display().to_string()),
            detail: entry.detail,
        })
        .collect();
    let output = crate::output::contract::RemoteLogoutOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        sessions,
    };
    match crate::output::resolve_output_format(format) {
        OutputFormat::Text => crate::output::print_remote_logout_output(&output)
            .context("failed to write remote logout output")?,
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output)
                    .context("failed to serialize remote logout output")?
            );
        }
    }
    let failed: Vec<&crate::output::contract::RemoteLogoutEntry> = output
        .sessions
        .iter()
        .filter(|entry| !entry.closed && !entry.already_closed)
        .collect();
    if !failed.is_empty() {
        let summary = failed
            .iter()
            .map(|entry| {
                format!(
                    "{} ({})",
                    entry.login_host,
                    entry.detail.as_deref().unwrap_or("unknown error")
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new(format!(
                "failed to close {} remote ControlMaster session(s): {summary}",
                failed.len()
            )),
        ));
    }
    Ok(())
}
