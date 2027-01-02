//! Inspect, establish, and close explicit SSH ControlMaster login sessions
//! without depending on CLI or presentation layers.

use super::probe_cache::invalidate_probe_cache_for_socket;
#[cfg(unix)]
use super::probe_cache::{invalidate_probe_cache_for_socket_in, probe_cache_dir};
use super::ssh_opts::CONTROL_MASTER_SSH_OPTS;
use super::staging::{
    REMOTE_USER_ENV, apply_login_user, resolve_remote_host, validate_remote_destination,
};
#[cfg(unix)]
use super::transport::ControlSocketInfo;
use super::transport::{
    RemoteUnreachableReason, SSH_LOCAL_CONTROL_TIMEOUT, TimedCommandOutput,
    check_control_master_local, control_path_too_long_hint, effective_remote_ssh_opts,
    effective_remote_ssh_opts_for_context, ensure_control_master_dir, resolve_control_socket_info,
    run_command_output_with_timeout,
};
use crate::context::{ResolvedContext, Settings, discover_settings_path, load_settings_if_exists};
use crate::shell_quote;
use anyhow::{Context, Result};
use std::env;
#[cfg(unix)]
use std::fs;
use std::io;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::process::{Command, Stdio};

/// Target specification for an SSH ControlMaster session operation.
#[derive(Debug, Clone)]
pub(crate) struct RemoteSessionTarget {
    pub(crate) profile: Option<String>,
    pub(crate) login_host: String,
    pub(crate) ssh_bin: String,
    pub(crate) extra_opts: Vec<String>,
}

/// Structured result of checking one ControlMaster session locally (0 packets).
#[derive(Debug, Clone)]
pub(crate) struct RemoteSessionProbe {
    pub(crate) profile: Option<String>,
    pub(crate) login_host: String,
    pub(crate) authenticated: bool,
    pub(crate) failure_reason: Option<RemoteUnreachableReason>,
    pub(crate) detail: Option<String>,
    pub(crate) socket_path: Option<PathBuf>,
    pub(crate) socket_present: bool,
    pub(crate) control_persist_seconds: Option<u64>,
    pub(crate) socket_age_seconds: Option<u64>,
    pub(crate) estimated_expires_in_seconds: Option<u64>,
    pub(crate) next_command: Option<String>,
}

/// Structured result of opening or reusing a ControlMaster login session.
#[derive(Debug, Clone)]
pub(crate) struct RemoteLoginOutcome {
    pub(crate) profile: Option<String>,
    pub(crate) login_host: String,
    pub(crate) reused_existing: bool,
    pub(crate) stale_socket_removed: bool,
    pub(crate) socket_path: Option<PathBuf>,
    pub(crate) control_persist_seconds: Option<u64>,
}

/// Structured result of closing one ControlMaster session.
#[derive(Debug, Clone)]
pub(crate) struct RemoteLogoutOutcome {
    pub(crate) profile: Option<String>,
    pub(crate) login_host: String,
    pub(crate) closed: bool,
    pub(crate) already_closed: bool,
    pub(crate) socket_path: Option<PathBuf>,
    pub(crate) detail: Option<String>,
}

/// Resolves all profile targets that have a configured `login_host`.
pub(crate) fn resolve_all_profile_session_targets(
    settings: &Settings,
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

/// Resolves either the single target from CLI/context or all profile targets.
pub(crate) fn resolve_remote_session_targets(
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
        let settings_path = settings_file_override.or_else(|| discover_settings_path(&cwd));
        if let Some(settings_path) = settings_path
            && let Some(settings) = load_settings_if_exists(&settings_path)?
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

/// Checks local SSH ControlMaster session state for `target` with zero network
/// packets.
pub(crate) fn probe_remote_session_status(target: RemoteSessionTarget) -> RemoteSessionProbe {
    let info = resolve_control_socket_info(&target.ssh_bin, &target.extra_opts, &target.login_host);
    let check = check_control_master_local(&target.ssh_bin, &target.extra_opts, &target.login_host);
    let (authenticated, failure_reason, detail, next_command) = match check {
        Ok(()) => (true, None, None, None),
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
            let effective_reason = if err.reason == RemoteUnreachableReason::ControlPathTooLong
                || (err.reason == RemoteUnreachableReason::SshError && info.socket_path_too_long)
            {
                RemoteUnreachableReason::ControlPathTooLong
            } else {
                err.reason
            };
            let effective_detail = match (effective_reason, too_long_hint) {
                (RemoteUnreachableReason::ControlPathTooLong, Some(hint)) => {
                    if err.detail.is_empty() {
                        hint
                    } else {
                        format!("{hint} ({})", err.detail)
                    }
                }
                (RemoteUnreachableReason::ControlPathTooLong, None) => format!(
                    "{}; set `-o ControlPath=~/.ssh/cm-%C` in settings `ssh_opts` or `~/.ssh/config`",
                    err.detail
                ),
                (_, Some(hint)) => format!("{}; {hint}", err.detail),
                (_, None) => err.detail,
            };
            let next_cmd = (effective_reason == RemoteUnreachableReason::AuthRequired).then(|| {
                if let Some(profile) = target.profile.as_deref() {
                    format!(
                        "hpc-compose --profile {} remote login",
                        shell_quote::quote_if_needed_for_display(profile)
                    )
                } else {
                    format!(
                        "hpc-compose remote login --remote={}",
                        shell_quote::quote_if_needed_for_display(&target.login_host)
                    )
                }
            });
            (
                false,
                Some(effective_reason),
                Some(effective_detail),
                next_cmd,
            )
        }
    };
    RemoteSessionProbe {
        profile: target.profile,
        login_host: target.login_host,
        authenticated,
        failure_reason,
        detail,
        socket_path: info.socket_path,
        socket_present: info.socket_present,
        control_persist_seconds: info.control_persist_seconds,
        socket_age_seconds: info.socket_age_seconds,
        estimated_expires_in_seconds: if authenticated {
            info.estimated_expires_in_seconds
        } else {
            None
        },
        next_command,
    }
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
pub(crate) fn open_remote_login_session(
    target: RemoteSessionTarget,
    redirect_stdout_to_stderr: bool,
    on_opening: impl FnOnce(&str),
) -> Result<RemoteLoginOutcome> {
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
        on_opening(&target.login_host);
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
        if redirect_stdout_to_stderr {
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
            let hint = if info_before.socket_path_too_long
                || err.reason == RemoteUnreachableReason::ControlPathTooLong
            {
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
    Ok(RemoteLoginOutcome {
        profile: target.profile,
        login_host: target.login_host,
        reused_existing: already_live,
        stale_socket_removed,
        socket_path: info_after.socket_path,
        control_persist_seconds: info_after.control_persist_seconds,
    })
}

/// Closes one active SSH ControlMaster session cleanly (`ssh -O exit`).
pub(crate) fn close_remote_session(target: RemoteSessionTarget) -> RemoteLogoutOutcome {
    let info = resolve_control_socket_info(&target.ssh_bin, &target.extra_opts, &target.login_host);
    if let Some(dev_ino) = info.socket_dev_ino {
        invalidate_probe_cache_for_socket(&target.ssh_bin, &target.login_host, dev_ino);
    }
    let check = check_control_master_local(&target.ssh_bin, &target.extra_opts, &target.login_host);
    if let Err(check_err) = check {
        if !check_err.stale_socket {
            return RemoteLogoutOutcome {
                profile: target.profile,
                login_host: target.login_host,
                closed: false,
                already_closed: false,
                socket_path: info.socket_path,
                detail: Some(check_err.detail),
            };
        }
        #[cfg(unix)]
        if info.socket_present
            && info.is_unix_socket
            && let Some(path) = info.socket_path.as_ref()
        {
            let _ = fs::remove_file(path);
        }
        return RemoteLogoutOutcome {
            profile: target.profile,
            login_host: target.login_host,
            closed: false,
            already_closed: true,
            socket_path: info.socket_path,
            detail: None,
        };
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
        Ok(TimedCommandOutput::Exited { status, .. }) if status.success() => RemoteLogoutOutcome {
            profile: target.profile,
            login_host: target.login_host,
            closed: true,
            already_closed: false,
            socket_path: info.socket_path,
            detail: None,
        },
        Ok(TimedCommandOutput::Exited { status, stderr, .. }) => {
            let stderr = String::from_utf8_lossy(&stderr).trim().to_string();
            RemoteLogoutOutcome {
                profile: target.profile,
                login_host: target.login_host,
                closed: false,
                already_closed: false,
                socket_path: info.socket_path,
                detail: Some(if stderr.is_empty() {
                    format!("ssh -O exit exited with {status}")
                } else {
                    stderr
                }),
            }
        }
        Ok(TimedCommandOutput::TimedOut) => RemoteLogoutOutcome {
            profile: target.profile,
            login_host: target.login_host,
            closed: false,
            already_closed: false,
            socket_path: info.socket_path,
            detail: Some(format!(
                "ssh -O exit timed out after {}s",
                SSH_LOCAL_CONTROL_TIMEOUT.as_secs()
            )),
        },
        Err(err) => RemoteLogoutOutcome {
            profile: target.profile,
            login_host: target.login_host,
            closed: false,
            already_closed: false,
            socket_path: info.socket_path,
            detail: Some(format!("failed to run ssh -O exit: {err}")),
        },
    }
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
        let settings: Settings = toml::from_str(toml).expect("parse settings");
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
    fn probe_open_and_close_remote_session_cover_authenticated_auth_required_and_exit_paths() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let ok_ssh = tmp.path().join("ssh-ok");
        crate::platform::write_test_script(
            &ok_ssh,
            "#!/bin/sh\ncase \"$*\" in\n  *\"-G\"*) printf 'user alice\\nhostname login.edu\\nport 22\\ncontrolpath none\\ncontrolpersist 10m\\n'; exit 0 ;;\n  *\"-O check\"*) exit 0 ;;\n  *\"-O exit\"*) exit 0 ;;\nesac\nexit 0\n",
        );
        let target = RemoteSessionTarget {
            profile: Some("gpu".to_string()),
            login_host: "alice@login.edu".to_string(),
            ssh_bin: ok_ssh.display().to_string(),
            extra_opts: Vec::new(),
        };
        let probed = probe_remote_session_status(target.clone());
        assert!(probed.authenticated);
        assert_eq!(probed.failure_reason, None);
        assert_eq!(probed.control_persist_seconds, Some(600));

        let login = open_remote_login_session(target.clone(), false, |_| {
            panic!("already live session should not open a new master")
        })
        .expect("reuse live session");
        assert!(login.reused_existing);
        assert!(!login.stale_socket_removed);

        let closed = close_remote_session(target);
        assert!(closed.closed);
        assert!(!closed.already_closed);

        // Auth-required target triggers `on_opening`, succeeds when fake `-MNf` activates master,
        // and reports `already_closed` when `-O check` reports stale socket.
        let marker = tmp.path().join("master.live");
        let auth_ssh = tmp.path().join("ssh-auth");
        crate::platform::write_test_script(
            &auth_ssh,
            &format!(
                "#!/bin/sh\ncase \"$*\" in\n  *\"-G\"*) exit 1 ;;\n  *\"-O check\"*) if [ -f '{m}' ]; then exit 0; else echo 'Control socket connect(/x): No such file or directory' >&2; exit 255; fi ;;\n  *\"-MNf\"*) touch '{m}'; exit 0 ;;\n  *\"-O exit\"*) echo 'exit denied' >&2; exit 1 ;;\nesac\nexit 0\n",
                m = marker.display()
            ),
        );
        let auth_target = RemoteSessionTarget {
            profile: Some("gpu".to_string()),
            login_host: "alice@login.edu".to_string(),
            ssh_bin: auth_ssh.display().to_string(),
            extra_opts: Vec::new(),
        };
        let unauth = probe_remote_session_status(auth_target.clone());
        assert!(!unauth.authenticated);
        assert_eq!(
            unauth.failure_reason,
            Some(RemoteUnreachableReason::AuthRequired)
        );
        assert!(
            unauth
                .next_command
                .as_deref()
                .is_some_and(|cmd| cmd.contains("--profile gpu remote login"))
        );

        let already = close_remote_session(auth_target.clone());
        assert!(already.already_closed);
        assert!(!already.closed);

        let mut opened_host = String::new();
        let opened = open_remote_login_session(auth_target.clone(), true, |host| {
            opened_host = host.to_string();
        })
        .expect("open session");
        assert_eq!(opened_host, "alice@login.edu");
        assert!(!opened.reused_existing);

        let exit_fail = close_remote_session(auth_target);
        assert!(!exit_fail.closed);
        assert!(!exit_fail.already_closed);
        assert_eq!(exit_fail.detail.as_deref(), Some("exit denied"));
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

        assert!(!remove_stale_login_socket_with_cache_dir(
            Some(&cache_dir),
            "/usr/bin/ssh",
            "alice@cluster",
            &info,
            false,
        ));
        assert!(sock_path.exists());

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
