//! Remote ControlMaster session output DTOs and formatters (`remote status`,
//! `login`, `logout`).

use std::io::{self, Write};

use hpc_compose::job::FreshnessLevel;
use schemars::JsonSchema;
use serde::Serialize;

/// Local zero-packet SSH ControlMaster session status for one profile or host.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub(crate) struct RemoteSessionStatusEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) profile: Option<String>,
    pub(crate) login_host: String,
    pub(crate) authenticated: bool,
    pub(crate) session_state: String,
    pub(crate) freshness: FreshnessLevel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) reason_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) socket_path: Option<String>,
    pub(crate) socket_present: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) control_persist_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) socket_age_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) estimated_expires_in_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_command: Option<String>,
}

/// `remote status` JSON output (`--format json`).
#[derive(Debug, Serialize, JsonSchema)]
pub(crate) struct RemoteStatusOutput {
    pub(crate) schema_version: u32,
    pub(crate) sessions: Vec<RemoteSessionStatusEntry>,
}

/// `remote login` JSON output (`--format json`).
#[derive(Debug, Serialize, JsonSchema)]
pub(crate) struct RemoteLoginOutput {
    pub(crate) schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) profile: Option<String>,
    pub(crate) login_host: String,
    pub(crate) authenticated: bool,
    pub(crate) reused_existing: bool,
    pub(crate) stale_socket_removed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) socket_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) control_persist_seconds: Option<u64>,
}

/// Per-host outcome for `remote logout`.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub(crate) struct RemoteLogoutEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) profile: Option<String>,
    pub(crate) login_host: String,
    pub(crate) closed: bool,
    pub(crate) already_closed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) socket_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) detail: Option<String>,
}

/// `remote logout` JSON output (`--format json`).
#[derive(Debug, Serialize, JsonSchema)]
pub(crate) struct RemoteLogoutOutput {
    pub(crate) schema_version: u32,
    pub(crate) sessions: Vec<RemoteLogoutEntry>,
}

pub(crate) fn print_remote_status_output(output: &RemoteStatusOutput) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_remote_status_output(&mut stdout, output)
}

pub(super) fn write_remote_status_output(
    writer: &mut impl Write,
    output: &RemoteStatusOutput,
) -> io::Result<()> {
    if output.sessions.is_empty() {
        writeln!(writer, "No remote profiles configured.")?;
        return Ok(());
    }
    for entry in &output.sessions {
        let label = entry
            .profile
            .as_deref()
            .map(|p| format!("{p} ({})", entry.login_host))
            .unwrap_or_else(|| entry.login_host.clone());
        let state = if entry.authenticated {
            "authenticated"
        } else {
            entry.session_state.as_str()
        };
        let mut line = format!("{label}: {state}");
        if let Some(expires) = entry.estimated_expires_in_seconds {
            line.push_str(&format!(" (est. idle window >= {expires}s remaining)"));
        } else if let Some(reason) = entry.reason_kind.as_deref()
            && reason != state
        {
            line.push_str(&format!(" ({reason})"));
        }
        writeln!(writer, "{line}")?;
        if let Some(detail) = entry.detail.as_deref()
            && !entry.authenticated
            && entry.session_state != "auth_required"
        {
            writeln!(writer, "  detail: {detail}")?;
        }
        if let Some(socket) = entry.socket_path.as_deref() {
            writeln!(
                writer,
                "  socket: {socket} ({})",
                if entry.socket_present {
                    "present"
                } else {
                    "absent"
                }
            )?;
        }
        if let Some(next) = entry.next_command.as_deref() {
            writeln!(writer, "  next: {next}")?;
        }
    }
    Ok(())
}

pub(crate) fn print_remote_login_output(output: &RemoteLoginOutput) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_remote_login_output(&mut stdout, output)
}

pub(super) fn write_remote_login_output(
    writer: &mut impl Write,
    output: &RemoteLoginOutput,
) -> io::Result<()> {
    if output.reused_existing {
        writeln!(
            writer,
            "Reused active ControlMaster session for {}",
            output.login_host
        )?;
    } else {
        writeln!(
            writer,
            "Opened ControlMaster session for {}",
            output.login_host
        )?;
    }
    if let Some(socket) = output.socket_path.as_deref() {
        writeln!(writer, "  socket: {socket}")?;
    }
    if let Some(persist) = output.control_persist_seconds {
        writeln!(writer, "  control_persist: {persist}s")?;
    }
    Ok(())
}

pub(crate) fn print_remote_logout_output(output: &RemoteLogoutOutput) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_remote_logout_output(&mut stdout, output)
}

pub(super) fn write_remote_logout_output(
    writer: &mut impl Write,
    output: &RemoteLogoutOutput,
) -> io::Result<()> {
    if output.sessions.is_empty() {
        writeln!(writer, "No remote profiles configured.")?;
        return Ok(());
    }
    for entry in &output.sessions {
        let label = entry
            .profile
            .as_deref()
            .map(|p| format!("{p} ({})", entry.login_host))
            .unwrap_or_else(|| entry.login_host.clone());
        if entry.already_closed {
            writeln!(writer, "{label}: already closed")?;
        } else if entry.closed {
            writeln!(writer, "{label}: closed ControlMaster session")?;
        } else {
            writeln!(
                writer,
                "{label}: failed to close ({})",
                entry.detail.as_deref().unwrap_or("unknown error")
            )?;
        }
    }
    Ok(())
}
