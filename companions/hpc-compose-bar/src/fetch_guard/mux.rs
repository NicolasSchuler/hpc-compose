//! Zero-packet SSH ControlMaster probes (`remote status` + local `ssh -O check`)
//! and local project `context --format json` watch-path discovery.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use serde_json::Value as JsonValue;

use crate::config::TrackedProject;
use crate::fs_lock::now_unix;
use crate::process::{
    AuditLogEntry, append_audit_entry, redact_ssh_argv, run_command_with_timeout,
};
use crate::sanitize::sanitize_remote_text;
use crate::shell::{build_fail_closed_ssh_opts, split_shell_words};

pub(super) const SSH_MUX_CHECK_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const CONTEXT_WATCH_PATHS_TIMEOUT: Duration = Duration::from_secs(3);

/// Cached zero-packet local ControlMaster checks within one poll.
///
/// `remote_status` is keyed by `(project_root, profile, remote_host)` so
/// projects with distinct settings `ControlPath` configurations never collide,
/// while the plain `ssh -O check` fallback (`local_ssh`) is keyed by
/// `(ssh_bin, remote_host)` so multiple projects sharing a cluster still issue
/// at most one local `ssh -O check` per poll.
#[derive(Default)]
pub(super) struct MuxChecks {
    pub(super) remote_status: BTreeMap<(PathBuf, Option<String>, String), Option<bool>>,
    pub(super) local_ssh: BTreeMap<(String, String), bool>,
}

pub(super) fn specifies_control_path(opts: &[String]) -> bool {
    let mut iter = opts.iter();
    while let Some(arg) = iter.next() {
        if arg == "-S" || (arg.starts_with("-S") && arg.len() > 2) {
            return true;
        }
        let pair = if arg == "-o" {
            iter.next().map(String::as_str)
        } else {
            arg.strip_prefix("-o")
        };
        if let Some(pair) = pair
            && let Some((k, _)) = pair.split_once('=').or_else(|| pair.split_once(' '))
            && k.trim().eq_ignore_ascii_case("ControlPath")
        {
            return true;
        }
    }
    false
}

/// Checks locally whether an OpenSSH ControlMaster socket is live (`ssh -O check`)
/// with **zero network packets**. Returns `true` iff the master is alive.
#[cfg(test)]
pub(super) fn check_ssh_mux_local(
    ssh_bin: &str,
    host: &str,
    extra_ssh_opts: Option<&str>,
    state_dir: &Path,
) -> bool {
    check_ssh_mux_local_with_timeout(
        ssh_bin,
        host,
        extra_ssh_opts,
        state_dir,
        SSH_MUX_CHECK_TIMEOUT,
    )
}

pub(super) fn check_ssh_mux_local_with_timeout(
    ssh_bin: &str,
    host: &str,
    extra_ssh_opts: Option<&str>,
    state_dir: &Path,
    timeout: Duration,
) -> bool {
    // OpenSSH uses first-match-wins: place fail-closed options BEFORE any user options.
    let mut args = vec![
        "-o".to_string(),
        "BatchMode=yes".to_string(),
        "-o".to_string(),
        "ControlMaster=no".to_string(),
    ];
    let mut user_opts = Vec::new();
    if let Some(opts) = extra_ssh_opts
        && !opts.trim().is_empty()
    {
        match split_shell_words(opts) {
            Ok(parsed) => user_opts = parsed,
            Err(err) => {
                append_audit_entry(
                    state_dir,
                    &AuditLogEntry {
                        ts_unix: now_unix(),
                        program: ssh_bin.to_string(),
                        argv: redact_ssh_argv(&args),
                        exit_code: None,
                        duration_ms: 0,
                        note: Some(format!("mux_invalid_ssh_opts: {err}")),
                    },
                );
                return false;
            }
        }
    }
    let has_control_path = specifies_control_path(&user_opts);
    args.extend(user_opts);
    // Fallback ControlPath goes AFTER user options so explicit user ControlPath/-S wins.
    if !has_control_path {
        args.push("-o".to_string());
        args.push("ControlPath=~/.ssh/cm-%r@%h:%p".to_string());
    }
    args.push("-O".to_string());
    args.push("check".to_string());
    args.push("--".to_string());
    args.push(host.to_string());

    let t0 = Instant::now();
    let mut cmd = Command::new(ssh_bin);
    cmd.args(&args);
    let result = run_command_with_timeout(cmd, None, false, timeout);
    let (ok, exit_code, note) = match result {
        Ok(out) if out.timed_out => (false, None, "mux_timeout_killed"),
        Ok(out) => {
            let live = out.status.is_some_and(|s| s.success());
            (
                live,
                out.status.and_then(|s| s.code()),
                if live {
                    "mux_live"
                } else {
                    "mux_absent_0_packets"
                },
            )
        }
        Err(_) => (false, None, "mux_spawn_failed"),
    };
    append_audit_entry(
        state_dir,
        &AuditLogEntry {
            ts_unix: now_unix(),
            program: ssh_bin.to_string(),
            argv: redact_ssh_argv(&args),
            exit_code,
            duration_ms: t0.elapsed().as_millis() as u64,
            note: Some(note.to_string()),
        },
    );
    ok
}

/// Delegates the zero-packet local ControlMaster check to `hpc-compose remote
/// status --format json`, honoring project and user settings `ssh_opts` (such
/// as `ControlPath=~/.ssh/cm-%C`) strictly through the CLI JSON contract.
/// Returns `None` if the binary does not support `remote status` or returned a
/// non-matching payload so callers fall back cleanly to local `ssh -O check`.
pub(super) fn check_ssh_mux_via_remote_status(
    hpc_compose_bin: &str,
    project_root: &Path,
    profile: Option<&str>,
    host: &str,
    extra_ssh_opts: Option<&str>,
    state_dir: &Path,
    timeout: Duration,
) -> Option<bool> {
    if !project_root.is_dir() {
        return None;
    }
    let mut args = vec![
        "remote".to_string(),
        "status".to_string(),
        format!("--remote={host}"),
        "--format".to_string(),
        "json".to_string(),
    ];
    if let Some(prof) = profile {
        args.push("--profile".to_string());
        args.push(prof.to_string());
    }
    let fail_closed = build_fail_closed_ssh_opts(extra_ssh_opts);
    let t0 = Instant::now();
    let mut cmd = Command::new(hpc_compose_bin);
    cmd.current_dir(project_root)
        .args(&args)
        .env("HPC_COMPOSE_REMOTE_MUX_ONLY", "1")
        .env("HPC_COMPOSE_REMOTE_SSH_OPTS", &fail_closed);
    let result = run_command_with_timeout(cmd, None, true, timeout);
    let (parsed, exit_code, note) = match result {
        Ok(out) if out.timed_out => (Some(false), None, "remote_status_mux_timeout_killed"),
        Ok(out) if out.status.is_some_and(|s| s.success()) => {
            let status_bool = serde_json::from_slice::<JsonValue>(&out.stdout)
                .ok()
                .filter(|v| v.get("schema_version").and_then(JsonValue::as_u64) == Some(1))
                .and_then(|v| {
                    v.get("sessions")
                        .and_then(JsonValue::as_array)
                        .and_then(|arr| arr.first())
                        .and_then(|row| row.get("authenticated"))
                        .and_then(JsonValue::as_bool)
                });
            let note = match status_bool {
                Some(true) => "remote_status_mux_live",
                Some(false) => "remote_status_mux_absent_0_packets",
                None => "remote_status_unsupported_fallback",
            };
            (status_bool, out.status.and_then(|s| s.code()), note)
        }
        Ok(out) => (
            None,
            out.status.and_then(|s| s.code()),
            "remote_status_fallback",
        ),
        Err(_) => (None, None, "remote_status_spawn_fallback"),
    };
    append_audit_entry(
        state_dir,
        &AuditLogEntry {
            ts_unix: now_unix(),
            program: hpc_compose_bin.to_string(),
            argv: args,
            exit_code,
            duration_ms: t0.elapsed().as_millis() as u64,
            note: Some(note.to_string()),
        },
    );
    parsed
}

/// Parses `runtime_paths.{metadata_root, jobs_dir}` from `hpc-compose context
/// --format json` output into ordered, deduplicated, sanitized local watch paths.
fn parse_context_watch_paths(val: &JsonValue) -> Option<Vec<String>> {
    if val.get("schema_version").and_then(JsonValue::as_u64) != Some(1) {
        return None;
    }
    let runtime_paths = val.get("runtime_paths")?.as_object()?;
    let mut paths = Vec::new();
    for key in ["metadata_root", "jobs_dir"] {
        let Some(raw) = runtime_paths
            .get(key)
            .and_then(|entry| entry.get("value"))
            .and_then(JsonValue::as_str)
        else {
            continue;
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() || sanitize_remote_text(trimmed) != trimmed {
            continue;
        }
        let path = trimmed.to_string();
        if !paths.contains(&path) {
            paths.push(path);
        }
    }
    (!paths.is_empty()).then_some(paths)
}

/// Resolves local filesystem directories to watch for a tracked local project
/// strictly through `hpc-compose context --format json` (`runtime_paths.{
/// metadata_root, jobs_dir}`). Never runs for remote projects, preserving the
/// 0-packet 2FA guard. Returns `None` when the binary does not support
/// `context --format json` or fails, allowing callers to carry forward earlier
/// paths or fall back cleanly.
pub(super) fn resolve_local_watch_paths(
    hpc_compose_bin: &str,
    project: &TrackedProject,
    state_dir: &Path,
    timeout: Duration,
) -> Option<Vec<String>> {
    if project.remote.is_some() || !project.project_root.is_dir() || timeout.is_zero() {
        return None;
    }
    let mut args = vec![
        "context".to_string(),
        "--format".to_string(),
        "json".to_string(),
    ];
    if let Some(file) = project.configured_compose_file() {
        args.push("-f".to_string());
        args.push(file.to_string());
    }
    if let Some(profile) = project.profile.as_deref() {
        args.push("--profile".to_string());
        args.push(profile.to_string());
    }
    let t0 = Instant::now();
    let mut cmd = Command::new(hpc_compose_bin);
    cmd.current_dir(&project.project_root).args(&args);
    let result = run_command_with_timeout(cmd, None, true, timeout);
    let (paths, exit_code, note) = match result {
        Ok(out) if out.timed_out => (None, None, "context_watch_paths_timeout_killed"),
        Ok(out) if out.status.is_some_and(|s| s.success()) => {
            let parsed = serde_json::from_slice::<JsonValue>(&out.stdout)
                .ok()
                .and_then(|val| parse_context_watch_paths(&val));
            let note = if parsed.is_some() {
                "context_watch_paths_ok"
            } else {
                "context_watch_paths_unsupported"
            };
            (parsed, out.status.and_then(|s| s.code()), note)
        }
        Ok(out) => (
            None,
            out.status.and_then(|s| s.code()),
            "context_watch_paths_failed",
        ),
        Err(_) => (None, None, "context_watch_paths_spawn_failed"),
    };
    append_audit_entry(
        state_dir,
        &AuditLogEntry {
            ts_unix: now_unix(),
            program: hpc_compose_bin.to_string(),
            argv: args,
            exit_code,
            duration_ms: t0.elapsed().as_millis() as u64,
            note: Some(note.to_string()),
        },
    );
    paths
}
