//! Inspect, establish and close explicit login sessions.

use super::super::ssh_hint::CONTROL_MASTER_SSH_OPTS;
use super::probe_cache::invalidate_probe_cache_for_socket;
#[cfg(unix)]
use super::probe_cache::{invalidate_probe_cache_for_socket_in, probe_cache_dir};
use super::staging::{
    REMOTE_USER_ENV, apply_login_user, resolve_remote_host, validate_remote_destination,
};
#[cfg(unix)]
use super::transport::ControlSocketInfo;
use super::transport::{
    SSH_LOCAL_CONTROL_TIMEOUT, TimedCommandOutput, check_control_master_local,
    control_path_too_long_hint, effective_remote_ssh_opts, effective_remote_ssh_opts_for_context,
    ensure_control_master_dir, resolve_control_socket_info, run_command_output_with_timeout,
};
use crate::shell_quote;
use anyhow::{Context, Result};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use std::env;
#[cfg(unix)]
use std::fs;
use std::io;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::process::{Command, Stdio};

pub(super) struct RemoteSessionTarget {
    pub(super) profile: Option<String>,
    pub(super) login_host: String,
    pub(super) ssh_bin: String,
    pub(super) extra_opts: Vec<String>,
}

pub(super) fn resolve_all_profile_session_targets(
    settings: &hpc_compose::context::Settings,
    env_extra_opts: &[String],
    env_user: Option<&str>,
) -> Result<Vec<RemoteSessionTarget>> {
    let default_ssh = settings.defaults.binaries.ssh.as_deref().unwrap_or("ssh");
    fn non_empty(v: Option<&str>) -> Option<&str> {
        v.map(str::trim).filter(|s| !s.is_empty())
    }
    let mut targets = Vec::new();
    for (profile_name, profile) in &settings.profiles {
        let Some(raw_host) = non_empty(profile.login_host.as_deref())
            .or_else(|| non_empty(settings.defaults.login_host.as_deref()))
        else {
            continue;
        };
        let login_user = non_empty(profile.login_user.as_deref())
            .or_else(|| non_empty(settings.defaults.login_user.as_deref()));
        let login_host = apply_login_user(raw_host, login_user, env_user);
        validate_remote_destination(&login_host)?;
        let ssh_bin = profile
            .binaries
            .ssh
            .as_deref()
            .unwrap_or(default_ssh)
            .to_string();
        let mut extra_opts = env_extra_opts.to_vec();
        if !profile.ssh_opts.is_empty() {
            extra_opts.extend(profile.ssh_opts.iter().cloned());
        } else {
            extra_opts.extend(settings.defaults.ssh_opts.iter().cloned());
        }
        targets.push(RemoteSessionTarget {
            profile: Some(profile_name.clone()),
            login_host,
            ssh_bin,
            extra_opts,
        });
    }
    Ok(targets)
}

fn resolve_remote_session_targets(
    context: &ResolvedContext,
    settings_file_override: Option<PathBuf>,
    remote_flag: Option<&str>,
    all_profiles: bool,
) -> Result<Vec<RemoteSessionTarget>> {
    if all_profiles && remote_flag.is_some() {
        return Err(
            crate::exit::UsageError::new("cannot combine --all-profiles with --remote").into(),
        );
    }
    let env_extra_opts = effective_remote_ssh_opts()?;
    let env_user = env::var(REMOTE_USER_ENV).ok();
    if all_profiles {
        let cwd = env::current_dir().context("failed to determine current working directory")?;
        let settings_path =
            settings_file_override.or_else(|| hpc_compose::context::discover_settings_path(&cwd));
        if let Some(settings_path) = settings_path
            && let Some(settings) = hpc_compose::context::load_settings_if_exists(&settings_path)?
        {
            return resolve_all_profile_session_targets(
                &settings,
                &env_extra_opts,
                env_user.as_deref(),
            );
        }
        return Ok(Vec::new());
    }

    let bare_host = resolve_remote_host(remote_flag.unwrap_or(""), context.login_host.as_deref())?;
    let login_host = apply_login_user(
        &bare_host,
        context.login_user.as_deref(),
        env_user.as_deref(),
    );
    validate_remote_destination(&login_host)?;
    let extra_opts = effective_remote_ssh_opts_for_context(context)?;
    Ok(vec![RemoteSessionTarget {
        profile: context.selected_profile.clone(),
        login_host,
        ssh_bin: context.binaries.ssh.value.clone(),
        extra_opts,
    }])
}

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
    let mut sessions = Vec::with_capacity(targets.len());
    for target in targets {
        let info =
            resolve_control_socket_info(&target.ssh_bin, &target.extra_opts, &target.login_host);
        let check =
            check_control_master_local(&target.ssh_bin, &target.extra_opts, &target.login_host);
        let (authenticated, session_state, freshness, reason_kind, detail, next_command) =
            match check {
                Ok(()) => (
                    true,
                    "authenticated".to_string(),
                    hpc_compose::job::diagnosis::FreshnessLevel::Live,
                    None,
                    None,
                    None,
                ),
                Err(err) => {
                    let too_long_hint = info.socket_path_too_long.then(|| {
                        info.socket_path
                            .as_deref()
                            .map(|path| control_path_too_long_hint(path, info.socket_path_bytes))
                            .unwrap_or_else(|| {
                                "SSH ControlPath is too long for a Unix domain socket; set `-o ControlPath=~/.ssh/cm-%C` in settings `ssh_opts` or `~/.ssh/config`"
                                    .to_string()
                            })
                    });
                    let effective_reason = if err.reason == "controlpath_too_long"
                        || (err.reason == "ssh_error" && info.socket_path_too_long)
                    {
                        "controlpath_too_long"
                    } else {
                        err.reason
                    };
                    let effective_detail = match (effective_reason, too_long_hint) {
                        ("controlpath_too_long", Some(hint)) => {
                            if err.detail.is_empty() {
                                hint
                            } else {
                                format!("{hint} ({})", err.detail)
                            }
                        }
                        ("controlpath_too_long", None) => format!(
                            "{}; set `-o ControlPath=~/.ssh/cm-%C` in settings `ssh_opts` or `~/.ssh/config`",
                            err.detail
                        ),
                        (_, Some(hint)) => format!("{}; {hint}", err.detail),
                        (_, None) => err.detail,
                    };
                    let (session_state, freshness, next_cmd) = match effective_reason {
                        "auth_required" => {
                            let cmd = if let Some(profile) = target.profile.as_deref() {
                                format!(
                                    "hpc-compose --profile {} remote login",
                                    shell_quote::quote_if_needed_for_display(profile)
                                )
                            } else {
                                format!(
                                    "hpc-compose remote login --remote={}",
                                    shell_quote::quote_if_needed_for_display(&target.login_host)
                                )
                            };
                            (
                                "auth_required".to_string(),
                                hpc_compose::job::diagnosis::FreshnessLevel::AuthRequired,
                                Some(cmd),
                            )
                        }
                        other => (
                            other.to_string(),
                            hpc_compose::job::diagnosis::FreshnessLevel::Offline,
                            None,
                        ),
                    };
                    (
                        false,
                        session_state,
                        freshness,
                        Some(effective_reason.to_string()),
                        Some(effective_detail),
                        next_cmd,
                    )
                }
            };
        sessions.push(crate::output::contract::RemoteSessionStatusEntry {
            profile: target.profile,
            login_host: target.login_host,
            authenticated,
            session_state,
            freshness,
            reason_kind,
            detail,
            socket_path: info.socket_path.map(|p| p.display().to_string()),
            socket_present: info.socket_present,
            control_persist_seconds: info.control_persist_seconds,
            socket_age_seconds: info.socket_age_seconds,
            estimated_expires_in_seconds: if authenticated {
                info.estimated_expires_in_seconds
            } else {
                None
            },
            next_command,
        });
    }
    let output = crate::output::contract::RemoteStatusOutput {
        schema_version: crate::output::contract::RemoteStatusOutput::SCHEMA_VERSION,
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

/// Invalidates any cached probe entry for a stale Unix control socket's
/// `(dev, ino)` before unlinking it so a newly created socket that reuses the
/// same inode never inherits a stale binary cache entry.
#[cfg(unix)]
pub(super) fn remove_stale_login_socket_with_cache_dir(
    cache_dir: Option<&Path>,
    ssh_bin: &str,
    login_host: &str,
    info_before: &ControlSocketInfo,
    stale_socket: bool,
) -> bool {
    if info_before.socket_present
        && info_before.is_unix_socket
        && stale_socket
        && let Some(path) = info_before.socket_path.as_ref()
    {
        if let Some(dev_ino) = info_before.socket_dev_ino
            && let Some(dir) = cache_dir
        {
            invalidate_probe_cache_for_socket_in(dir, ssh_bin, login_host, dev_ino);
        }
        return fs::remove_file(path).is_ok();
    }
    false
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
    ensure_control_master_dir()?;

    let info_before =
        resolve_control_socket_info(&target.ssh_bin, &target.extra_opts, &target.login_host);
    let check_before =
        check_control_master_local(&target.ssh_bin, &target.extra_opts, &target.login_host);
    let already_live = check_before.is_ok();
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut stale_socket_removed = false;

    if let Err(check_err) = check_before {
        #[cfg(unix)]
        {
            stale_socket_removed = remove_stale_login_socket_with_cache_dir(
                probe_cache_dir().as_deref(),
                &target.ssh_bin,
                &target.login_host,
                &info_before,
                check_err.stale_socket,
            );
        }
        #[cfg(not(unix))]
        let _ = check_err;
        let output_format = crate::output::resolve_output_format(format);
        if !quiet && output_format == OutputFormat::Text {
            eprintln!(
                "Opening ControlMaster SSH session for {}...",
                target.login_host
            );
        }
        let mut args: Vec<String> =
            Vec::with_capacity(target.extra_opts.len() + CONTROL_MASTER_SSH_OPTS.len() + 4);
        args.extend(target.extra_opts.iter().cloned());
        args.extend(CONTROL_MASTER_SSH_OPTS.iter().map(|s| (*s).to_string()));
        args.push("-MNf".to_string());
        args.push("--".to_string());
        args.push(target.login_host.clone());
        let mut cmd = Command::new(&target.ssh_bin);
        cmd.args(&args)
            .stdin(Stdio::inherit())
            .stderr(Stdio::inherit());
        if output_format == OutputFormat::Json {
            cmd.stdout(Stdio::from(io::stderr()));
        } else {
            cmd.stdout(Stdio::inherit());
        }
        let status = cmd.status().with_context(|| {
            format!(
                "failed to run {} -MNf for {}",
                target.ssh_bin, target.login_host
            )
        })?;
        if !status.success() {
            let hint = if info_before.socket_path_too_long {
                info_before
                    .socket_path
                    .as_deref()
                    .map(|p| {
                        format!(
                            "; {}",
                            control_path_too_long_hint(p, info_before.socket_path_bytes)
                        )
                    })
                    .unwrap_or_default()
            } else {
                String::new()
            };
            return Err(crate::exit::EnvironmentError::new(format!(
                "remote login for {} failed (ssh exited with {status}){hint}",
                target.login_host
            ))
            .into());
        }
        // Recheck ControlMaster liveness before reporting `authenticated: true`
        // (e.g. ~/.ssh/config `ControlMaster no` can exit 0 without opening a socket).
        if let Err(err) =
            check_control_master_local(&target.ssh_bin, &target.extra_opts, &target.login_host)
        {
            let hint = if info_before.socket_path_too_long || err.reason == "controlpath_too_long" {
                "; set `-o ControlPath=~/.ssh/cm-%C` in settings `ssh_opts` or `~/.ssh/config`"
            } else {
                ""
            };
            return Err(crate::exit::EnvironmentError::new(format!(
                "remote login for {} exited 0, but no live ControlMaster session is active: {}{hint}",
                target.login_host, err.detail
            ))
            .into());
        }
    }

    let info_after =
        resolve_control_socket_info(&target.ssh_bin, &target.extra_opts, &target.login_host);
    let output = crate::output::contract::RemoteLoginOutput {
        schema_version: crate::output::contract::RemoteLoginOutput::SCHEMA_VERSION,
        profile: target.profile,
        login_host: target.login_host,
        authenticated: true,
        reused_existing: already_live,
        stale_socket_removed,
        socket_path: info_after.socket_path.map(|p| p.display().to_string()),
        control_persist_seconds: info_after.control_persist_seconds,
    };
    match crate::output::resolve_output_format(format) {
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
    let mut sessions = Vec::with_capacity(targets.len());
    for target in targets {
        let info =
            resolve_control_socket_info(&target.ssh_bin, &target.extra_opts, &target.login_host);
        if let Some(dev_ino) = info.socket_dev_ino {
            invalidate_probe_cache_for_socket(&target.ssh_bin, &target.login_host, dev_ino);
        }
        let check =
            check_control_master_local(&target.ssh_bin, &target.extra_opts, &target.login_host);
        if let Err(check_err) = check {
            if !check_err.stale_socket {
                sessions.push(crate::output::contract::RemoteLogoutEntry {
                    profile: target.profile,
                    login_host: target.login_host,
                    closed: false,
                    already_closed: false,
                    socket_path: info.socket_path.map(|p| p.display().to_string()),
                    detail: Some(check_err.detail),
                });
                continue;
            }
            #[cfg(unix)]
            if info.socket_present
                && info.is_unix_socket
                && let Some(path) = info.socket_path.as_ref()
            {
                let _ = fs::remove_file(path);
            }
            sessions.push(crate::output::contract::RemoteLogoutEntry {
                profile: target.profile,
                login_host: target.login_host,
                closed: false,
                already_closed: true,
                socket_path: info.socket_path.map(|p| p.display().to_string()),
                detail: None,
            });
            continue;
        }
        let mut args: Vec<String> =
            Vec::with_capacity(target.extra_opts.len() + CONTROL_MASTER_SSH_OPTS.len() + 4);
        args.extend(target.extra_opts.iter().cloned());
        args.extend(CONTROL_MASTER_SSH_OPTS.iter().map(|s| (*s).to_string()));
        args.push("-O".to_string());
        args.push("exit".to_string());
        args.push("--".to_string());
        args.push(target.login_host.clone());
        let out = run_command_output_with_timeout(
            Command::new(&target.ssh_bin).args(&args),
            SSH_LOCAL_CONTROL_TIMEOUT,
        );
        match out {
            Ok(TimedCommandOutput::Exited { status, .. }) if status.success() => {
                sessions.push(crate::output::contract::RemoteLogoutEntry {
                    profile: target.profile,
                    login_host: target.login_host,
                    closed: true,
                    already_closed: false,
                    socket_path: info.socket_path.map(|p| p.display().to_string()),
                    detail: None,
                });
            }
            Ok(TimedCommandOutput::Exited { status, stderr, .. }) => {
                let stderr = String::from_utf8_lossy(&stderr).trim().to_string();
                sessions.push(crate::output::contract::RemoteLogoutEntry {
                    profile: target.profile,
                    login_host: target.login_host,
                    closed: false,
                    already_closed: false,
                    socket_path: info.socket_path.map(|p| p.display().to_string()),
                    detail: Some(if stderr.is_empty() {
                        format!("ssh -O exit exited with {status}")
                    } else {
                        stderr
                    }),
                });
            }
            Ok(TimedCommandOutput::TimedOut) => {
                sessions.push(crate::output::contract::RemoteLogoutEntry {
                    profile: target.profile,
                    login_host: target.login_host,
                    closed: false,
                    already_closed: false,
                    socket_path: info.socket_path.map(|p| p.display().to_string()),
                    detail: Some(format!(
                        "ssh -O exit timed out after {}s",
                        SSH_LOCAL_CONTROL_TIMEOUT.as_secs()
                    )),
                });
            }
            Err(err) => {
                sessions.push(crate::output::contract::RemoteLogoutEntry {
                    profile: target.profile,
                    login_host: target.login_host,
                    closed: false,
                    already_closed: false,
                    socket_path: info.socket_path.map(|p| p.display().to_string()),
                    detail: Some(format!("failed to run ssh -O exit: {err}")),
                });
            }
        }
    }
    let output = crate::output::contract::RemoteLogoutOutput {
        schema_version: crate::output::contract::RemoteLogoutOutput::SCHEMA_VERSION,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_all_profile_session_targets_inherits_defaults_and_skips_unconfigured_profiles() {
        let toml = r#"
version = 1
[defaults]
login_host = "default.cluster.edu"
login_user = "alice"
ssh_opts = ["-o", "ServerAliveInterval=30"]
[defaults.binaries]
ssh = "/opt/ssh"

[profiles.gpu]
login_host = "gpu.cluster.edu"
ssh_opts = ["-p", "2222"]

[profiles.inherited]
remote_dir = "~/work"
"#;
        let settings: hpc_compose::context::Settings =
            toml::from_str(toml).expect("parse settings");
        let targets = resolve_all_profile_session_targets(&settings, &["-4".to_string()], None)
            .expect("resolve targets");
        assert_eq!(targets.len(), 2);
        let gpu = targets
            .iter()
            .find(|t| t.profile.as_deref() == Some("gpu"))
            .expect("gpu");
        assert_eq!(gpu.login_host, "alice@gpu.cluster.edu");
        assert_eq!(gpu.ssh_bin, "/opt/ssh");
        assert_eq!(gpu.extra_opts, vec!["-4", "-p", "2222"]);

        let inherited = targets
            .iter()
            .find(|t| t.profile.as_deref() == Some("inherited"))
            .expect("inherited");
        assert_eq!(inherited.login_host, "alice@default.cluster.edu");
        assert_eq!(
            inherited.extra_opts,
            vec!["-4", "-o", "ServerAliveInterval=30"]
        );
    }

    #[cfg(unix)]
    #[test]
    fn remove_stale_login_socket_unlinks_socket_and_invalidates_probe_cache() {
        use super::super::probe_cache::{
            ProbePreference, RemoteBinary, read_probe_cache_in, write_probe_cache_in,
        };
        use std::os::unix::fs::MetadataExt;
        use std::os::unix::net::UnixListener;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let sock_path = tmp.path().join("cm.sock");
        let listener = UnixListener::bind(&sock_path).expect("bind unix socket");
        let meta = fs::symlink_metadata(&sock_path).expect("sock meta");
        let dev_ino = (meta.dev(), meta.ino());
        let cache_dir = tmp.path().join("probe-cache");

        let bin = RemoteBinary {
            path: "/usr/local/bin/hpc-compose".to_string(),
            version: Some((0, 5, 4)),
        };
        write_probe_cache_in(
            &cache_dir,
            "/usr/bin/ssh",
            "alice@cluster",
            dev_ino,
            ProbePreference::PathFirst,
            &bin,
        );
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                dev_ino,
                ProbePreference::PathFirst,
                (0, 5, 0),
            )
            .is_some()
        );

        let info = ControlSocketInfo {
            socket_path: Some(sock_path.clone()),
            socket_present: true,
            is_unix_socket: true,
            socket_dev_ino: Some(dev_ino),
            socket_path_bytes: sock_path.as_os_str().len(),
            socket_path_too_long: false,
            control_persist_seconds: Some(600),
            socket_age_seconds: Some(5),
            estimated_expires_in_seconds: Some(595),
        };

        // Not stale -> untouched.
        assert!(!remove_stale_login_socket_with_cache_dir(
            Some(&cache_dir),
            "/usr/bin/ssh",
            "alice@cluster",
            &info,
            false,
        ));
        assert!(sock_path.exists());

        // Stale -> unlinks socket and invalidates probe cache.
        drop(listener);
        assert!(remove_stale_login_socket_with_cache_dir(
            Some(&cache_dir),
            "/usr/bin/ssh",
            "alice@cluster",
            &info,
            true,
        ));
        assert!(!sock_path.exists());
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                dev_ino,
                ProbePreference::PathFirst,
                (0, 5, 0),
            )
            .is_none()
        );
    }
}
