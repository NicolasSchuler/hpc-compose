//! Probe the login node binary, resolve a compatible version, and apply
//! installation policy without depending on CLI or presentation layers.

use super::command::RemoteCommandBuilder;
use super::probe_cache::{
    ProbePreference, RemoteBinary, invalidate_probe_cache_for_socket, read_probe_cache,
    write_probe_cache,
};
use super::transport::{
    SSH_LOCAL_CONTROL_TIMEOUT, TimedCommandOutput, resolve_control_socket_info,
    resolve_control_socket_info_with_timeout, run_command_output_with_timeout,
};
use crate::shell_quote;
use anyhow::{Context, Result, anyhow, bail};
use std::env;
use std::process::Command;
use std::time::Duration;

/// Env override for the `--remote-install` mode (`auto`/`never`/`force`).
pub(crate) const REMOTE_INSTALL_ENV: &str = "HPC_COMPOSE_REMOTE_INSTALL";

/// Env override for the install-script URL used to bootstrap the login node.
const REMOTE_INSTALL_URL_ENV: &str = "HPC_COMPOSE_REMOTE_INSTALL_URL";

pub(super) const SSH_PROBE_TIMEOUT: Duration = Duration::from_secs(30);

/// Canonical installer. Fetching from `main` runs the moving script, which still
/// installs the newest published `releases/download/<tag>/...` asset (matches the
/// documented install one-liner), so no root and a checksum-verified tarball.
const DEFAULT_INSTALL_URL: &str =
    "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/install.sh";

/// Policy controlling whether a missing or outdated remote `hpc-compose`
/// binary may be installed automatically.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InstallPolicy {
    Auto,
    Never,
    Force,
}

/// Progress events emitted by [`ensure_remote_binary`] so Layer-4 callers can
/// format terminal notices while keeping transport pure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RemoteInstallEvent<'a> {
    UsingExisting(&'a RemoteBinary),
    Installing { reason: String },
    Installed(&'a RemoteBinary),
}

/// Whether this binary is an *unreleased* local build (tracked working tree had
/// uncommitted changes at build time, per `build.rs`). Used to warn before
/// delegating to a login node running the published release of the same version.
fn local_build_is_unreleased() -> bool {
    option_env!("HPC_COMPOSE_BUILD_DIRTY") == Some("1")
}

/// Parses a dotted `MAJOR.MINOR.PATCH` prefix from a token, ignoring any
/// pre-release/build suffix.
fn parse_semver(token: &str) -> Option<(u64, u64, u64)> {
    let core = token.split(['-', '+']).next().unwrap_or(token);
    let mut parts = core.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    Some((major, minor, patch))
}

/// Extracts a version from a `--version` line such as `hpc-compose 0.1.49`.
pub(crate) fn parse_version(line: &str) -> Option<(u64, u64, u64)> {
    line.split_whitespace().find_map(parse_semver)
}

/// Formats a semver tuple as `MAJOR.MINOR.PATCH`.
pub(crate) fn format_version(version: (u64, u64, u64)) -> String {
    format!("{}.{}.{}", version.0, version.1, version.2)
}

/// One-line manual install hint shown when auto-install is disabled or fails.
pub(crate) fn manual_install_hint() -> String {
    let install_cmd = build_install_command(DEFAULT_INSTALL_URL);
    format!(
        "on the login node run: {install_cmd} (or if v{} has no published release yet, copy a matching Linux binary to ~/.local/bin/hpc-compose)",
        env!("CARGO_PKG_VERSION")
    )
}

/// Resolves the effective remote-install policy: the `HPC_COMPOSE_REMOTE_INSTALL`
/// env value (when a recognized mode) wins over `default_policy`.
pub(crate) fn resolve_install_policy(
    default_policy: InstallPolicy,
    env_value: Option<&str>,
) -> InstallPolicy {
    match env_value
        .map(|value| value.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("auto") => InstallPolicy::Auto,
        Some("never") => InstallPolicy::Never,
        Some("force") => InstallPolicy::Force,
        _ => default_policy,
    }
}

/// Parses the capability probe's stdout (`<path>\t<version line>` lines, or `MISSING`).
pub(super) fn parse_probe_candidates(stdout: &str) -> Vec<RemoteBinary> {
    stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && *line != "MISSING")
        .filter_map(|line| {
            let (path, version_line) = line.split_once('\t').unwrap_or((line, ""));
            let path = path.trim();
            (!path.is_empty()).then(|| RemoteBinary {
                path: path.to_string(),
                version: parse_version(version_line),
            })
        })
        .collect()
}

/// Chooses the first probe candidate that satisfies this client, otherwise the
/// first resolved candidate so the install/error path can report what was found.
pub(super) fn select_probe_candidate(
    stdout: &str,
    required: (u64, u64, u64),
) -> Option<RemoteBinary> {
    let mut candidates = parse_probe_candidates(stdout);
    if let Some(index) = candidates
        .iter()
        .position(|binary| binary.version.is_some_and(|version| version >= required))
    {
        return Some(candidates.remove(index));
    }
    candidates.into_iter().next()
}

/// POSIX-sh snippet that resolves a usable `hpc-compose` (on `PATH` or in the
/// install dir) and prints `<path>\t<version line>`, or `MISSING`. Wrap with
/// [`RemoteCommandBuilder::posix_snippet`] before sending over SSH so it runs
/// under `/bin/sh` rather than the remote login shell (which may be csh/tcsh).
pub(super) fn build_probe_command(preference: ProbePreference) -> String {
    let candidates = match preference {
        ProbePreference::PathFirst => "hpc-compose \"$install_path\"",
        ProbePreference::InstallDirFirst => "\"$install_path\" hpc-compose",
    };
    format!(
        "install_path=\"${{HPC_COMPOSE_INSTALL_DIR:-$HOME/.local/bin}}/hpc-compose\"; \
found=0; \
for c in {candidates}; do \
if p=\"$(command -v \"$c\" 2>/dev/null)\"; then \
printf '%s\\t%s\\n' \"$p\" \"$(\"$p\" --version 2>/dev/null)\"; found=1; \
fi; \
done; \
if [ \"$found\" -eq 0 ]; then echo MISSING; fi; \
exit 0"
    )
}

/// Shell command that installs the matching hpc-compose release (into
/// `~/.local/bin` by default) via the official installer. Release builds pin
/// `HPC_COMPOSE_VERSION=v<CARGO_PKG_VERSION>` so laptop and login-node versions
/// stay matched; dirty local development builds fall back to floating latest.
fn build_install_command(url: &str) -> String {
    build_install_command_for_version(
        url,
        (!local_build_is_unreleased()).then_some(env!("CARGO_PKG_VERSION")),
    )
}

pub(super) fn build_install_command_for_version(url: &str, pinned_version: Option<&str>) -> String {
    let quoted_url = shell_quote::quote(url);
    match pinned_version.filter(|ver| !ver.trim().is_empty()) {
        Some(ver) => format!(
            "curl -fsSL {quoted_url} | HPC_COMPOSE_VERSION={} sh",
            shell_quote::quote(&format!("v{ver}"))
        ),
        None => format!("curl -fsSL {quoted_url} | sh"),
    }
}

/// What to do with the login node's `hpc-compose`. Carrying the resolved
/// [`RemoteBinary`] inside `Use` makes a missing-binary panic impossible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RemoteAction {
    Use(RemoteBinary),
    Install,
}

/// Decides what to do given the probe result and requested policy. Pure (no I/O).
pub(super) fn remote_binary_action(
    policy: InstallPolicy,
    probe: Option<RemoteBinary>,
    required: (u64, u64, u64),
) -> Result<RemoteAction> {
    let meets = |binary: &RemoteBinary| binary.version.is_some_and(|version| version >= required);
    match policy {
        InstallPolicy::Force => Ok(RemoteAction::Install),
        InstallPolicy::Auto => match probe {
            Some(binary) if meets(&binary) => Ok(RemoteAction::Use(binary)),
            _ => Ok(RemoteAction::Install),
        },
        InstallPolicy::Never => match probe {
            Some(binary) if meets(&binary) => Ok(RemoteAction::Use(binary)),
            Some(binary) => bail!(
                "remote hpc-compose on the login node is too old: found {}, need >= {}. \
                 Re-run without `--remote-install never` (auto upgrades it), or {}",
                binary
                    .version
                    .map(format_version)
                    .unwrap_or_else(|| "unknown".to_string()),
                format_version(required),
                manual_install_hint()
            ),
            None => bail!(
                "remote hpc-compose was not found on the login node (need >= {}). \
                 Re-run without `--remote-install never` (auto installs it), or {}",
                format_version(required),
                manual_install_hint()
            ),
        },
    }
}

/// Whether a freshly-installed remote binary is still older than the client
/// requires. An unparseable (`None`) version is allowed through: the install
/// succeeded and the binary runs, so we cannot prove it is too old.
pub(super) fn post_install_too_old(
    installed: Option<(u64, u64, u64)>,
    required: (u64, u64, u64),
) -> bool {
    matches!(installed, Some(version) if version < required)
}

/// Probes the login node for a usable `hpc-compose`, reusing the multiplexed
/// SSH connection (so an OTP login node does not prompt again). When a real
/// ControlMaster Unix domain socket exists on disk, caches the resolved binary
/// per `(ssh_bin, host, dev, ino, client_version, preference)` for 10 minutes
/// to avoid redundant SSH channels on live sessions.
fn probe_remote_binary_with_preference(
    ssh_bin: &str,
    base_ssh_args: &[String],
    host: &str,
    preference: ProbePreference,
    required: (u64, u64, u64),
) -> Result<Option<RemoteBinary>> {
    probe_remote_binary_with_preference_timeout(
        ssh_bin,
        base_ssh_args,
        host,
        preference,
        required,
        SSH_PROBE_TIMEOUT,
    )
}

pub(super) fn probe_remote_binary_with_preference_timeout(
    ssh_bin: &str,
    base_ssh_args: &[String],
    host: &str,
    preference: ProbePreference,
    required: (u64, u64, u64),
    timeout: Duration,
) -> Result<Option<RemoteBinary>> {
    let socket_timeout = timeout.min(SSH_LOCAL_CONTROL_TIMEOUT);
    let socket_info =
        resolve_control_socket_info_with_timeout(ssh_bin, base_ssh_args, host, socket_timeout);
    if socket_info.is_unix_socket
        && let Some(dev_ino) = socket_info.socket_dev_ino
        && let Some(cached) = read_probe_cache(ssh_bin, host, dev_ino, preference, required)
    {
        return Ok(Some(cached));
    }

    let mut args = base_ssh_args.to_vec();
    args.push("--".to_string());
    args.push(host.to_string());
    args.push(RemoteCommandBuilder::posix_snippet(build_probe_command(preference)).to_posix_sh());
    let (status, stdout, stderr) =
        match run_command_output_with_timeout(Command::new(ssh_bin).args(&args), timeout)
            .context("failed to run ssh while probing the remote hpc-compose version")?
        {
            TimedCommandOutput::Exited {
                status,
                stdout,
                stderr,
            } => (status, stdout, stderr),
            TimedCommandOutput::TimedOut => {
                return Err(crate::exit::EnvironmentError::new(format!(
                    "timed out probing the remote hpc-compose on {host} after {}s",
                    timeout.as_secs()
                ))
                .into());
            }
        };
    // The probe snippet always exits 0 (it prints MISSING when nothing is found),
    // so a non-zero exit is a real SSH/shell failure — surface it instead of
    // silently treating the host as having no hpc-compose.
    if !status.success() {
        // Could not reach/probe the login node: an unreachable cluster is an
        // environment failure, so exit 3.
        return Err(crate::exit::EnvironmentError::new(format!(
            "failed to probe the remote hpc-compose on {host}: {}",
            String::from_utf8_lossy(&stderr).trim()
        ))
        .into());
    }
    let selected = select_probe_candidate(&String::from_utf8_lossy(&stdout), required);
    if let Some(binary) = selected.as_ref()
        && binary.version.is_some_and(|v| v >= required)
    {
        // Re-check socket metadata after the probe (the probe itself may have
        // just established the ControlMaster socket on the first command).
        let after_socket =
            resolve_control_socket_info_with_timeout(ssh_bin, base_ssh_args, host, socket_timeout);
        if after_socket.is_unix_socket
            && let Some(dev_ino) = after_socket.socket_dev_ino
        {
            write_probe_cache(ssh_bin, host, dev_ino, preference, binary);
        }
    }
    Ok(selected)
}

pub(crate) fn probe_remote_binary(
    ssh_bin: &str,
    base_ssh_args: &[String],
    host: &str,
    required: (u64, u64, u64),
) -> Result<Option<RemoteBinary>> {
    probe_remote_binary_with_preference(
        ssh_bin,
        base_ssh_args,
        host,
        ProbePreference::PathFirst,
        required,
    )
}

/// Installs the newest hpc-compose release on the login node, streaming the
/// installer's output (stdio inherited) over the multiplexed connection.
fn install_remote_binary(ssh_bin: &str, base_ssh_args: &[String], host: &str) -> Result<()> {
    let url = env::var(REMOTE_INSTALL_URL_ENV)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_INSTALL_URL.to_string());
    let mut args = base_ssh_args.to_vec();
    args.push("--".to_string());
    args.push(host.to_string());
    args.push(RemoteCommandBuilder::posix_snippet(build_install_command(&url)).to_posix_sh());
    let status = Command::new(ssh_bin)
        .args(&args)
        .status()
        .context("failed to run ssh while installing hpc-compose on the login node")?;
    if !status.success() {
        // The login node could not fetch the release (no outbound network): an
        // environment readiness failure, so exit 3.
        return Err(crate::exit::EnvironmentError::new(format!(
            "failed to install hpc-compose on {host} (no outbound network from the login node?); {}",
            manual_install_hint()
        ))
        .into());
    }
    Ok(())
}

/// Ensures the login node has a usable `hpc-compose` before the expensive rsync:
/// probes its version and, per `policy`, auto-installs the newest release when
/// it is missing or too old. Returns the absolute invocation path to delegate to
/// (so a `~/.local/bin` install that is not on the non-interactive PATH works).
pub(crate) fn ensure_remote_binary(
    ssh_bin: &str,
    base_ssh_args: &[String],
    host: &str,
    policy: InstallPolicy,
    mut on_event: impl FnMut(RemoteInstallEvent<'_>),
) -> Result<String> {
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let probe = probe_remote_binary(ssh_bin, base_ssh_args, host, required)?;
    let install_reason = match &probe {
        None => "not found".to_string(),
        Some(binary) => format!(
            "version {}",
            binary
                .version
                .map(format_version)
                .unwrap_or_else(|| "unknown".to_string())
        ),
    };
    match remote_binary_action(policy, probe, required)? {
        RemoteAction::Use(binary) => {
            on_event(RemoteInstallEvent::UsingExisting(&binary));
            // Version-collision guard: an unreleased local build and the published
            // release share the same X.Y.Z, so the probe "Use"s a remote that may
            // lack the local tree's new spec fields/flags. The SemVer check cannot
            // see that, so warn (auto-install cannot fix it — the installer would
            // fetch the same published release).
            if local_build_is_unreleased() && binary.version == Some(required) {
                crate::diagnostics::warn(format!(
                    "your local hpc-compose is an unreleased build (uncommitted changes) but the login node runs the published {ver}; commands that use unreleased spec fields or flags may fail on the remote with an \"unknown field\" / \"unexpected argument\" error. To use them, build hpc-compose for the login node's OS/arch and copy it over the remote ~/.local/bin/hpc-compose.",
                    ver = format_version(required)
                ));
            }
            Ok(binary.path)
        }
        RemoteAction::Install => {
            on_event(RemoteInstallEvent::Installing {
                reason: install_reason,
            });
            install_remote_binary(ssh_bin, base_ssh_args, host)?;
            let post_install_socket = resolve_control_socket_info(ssh_bin, base_ssh_args, host);
            if post_install_socket.is_unix_socket
                && let Some(dev_ino) = post_install_socket.socket_dev_ino
            {
                invalidate_probe_cache_for_socket(ssh_bin, host, dev_ino);
            }
            let installed = probe_remote_binary_with_preference(
                ssh_bin,
                base_ssh_args,
                host,
                ProbePreference::InstallDirFirst,
                required,
            )?
            .ok_or_else(|| {
                anyhow!(
                    "remote install did not produce a usable hpc-compose on {host}; {}",
                    manual_install_hint()
                )
            })?;
            // The original failure was a remote binary too old to know `up`. If
            // auto-install still leaves it older than this client, fail hard
            // rather than delegate to a binary that may reject the subcommand.
            if post_install_too_old(installed.version, required) {
                bail!(
                    "remote install produced hpc-compose {} on {host}, but this client needs \
                     >= {} (the login node may pin an older release channel). {}",
                    installed
                        .version
                        .map(format_version)
                        .unwrap_or_else(|| "unknown".to_string()),
                    format_version(required),
                    manual_install_hint()
                );
            }
            on_event(RemoteInstallEvent::Installed(&installed));
            Ok(installed.path)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn install_helpers_parse_versions_select_candidates_and_decide_actions() {
        assert_eq!(
            parse_version("hpc-compose 0.5.4-rc1+build"),
            Some((0, 5, 4))
        );
        assert_eq!(parse_version("garbage"), None);
        assert_eq!(
            resolve_install_policy(InstallPolicy::Auto, Some("never")),
            InstallPolicy::Never
        );
        assert_eq!(
            resolve_install_policy(InstallPolicy::Never, Some("force")),
            InstallPolicy::Force
        );
        assert_eq!(
            resolve_install_policy(InstallPolicy::Never, Some("invalid")),
            InstallPolicy::Never
        );
        assert!(
            build_install_command_for_version("https://example.org/install.sh", Some("0.5.4"))
                .contains("HPC_COMPOSE_VERSION='v0.5.4'")
        );
        assert!(
            build_install_command_for_version(
                "https://example.org/install.sh",
                Some("0.5.4; touch /tmp/pwn")
            )
            .contains("HPC_COMPOSE_VERSION='v0.5.4; touch /tmp/pwn'")
        );
        assert!(
            !build_install_command_for_version("https://example.org/install.sh", None)
                .contains("HPC_COMPOSE_VERSION=")
        );

        let selected = select_probe_candidate(
            "/usr/bin/hpc-compose\thpc-compose 0.1.0\n/home/u/.local/bin/hpc-compose\thpc-compose 0.5.4\n",
            (0, 5, 0),
        )
        .expect("selected");
        assert_eq!(selected.path, "/home/u/.local/bin/hpc-compose");
        assert_eq!(selected.version, Some((0, 5, 4)));

        // Never mode errors when missing or too old.
        assert!(remote_binary_action(InstallPolicy::Never, None, (0, 5, 0)).is_err());
        let old = RemoteBinary {
            path: "/usr/bin/hpc-compose".to_string(),
            version: Some((0, 1, 0)),
        };
        assert!(remote_binary_action(InstallPolicy::Never, Some(old), (0, 5, 0)).is_err());
        assert_eq!(
            remote_binary_action(InstallPolicy::Auto, Some(selected.clone()), (0, 5, 0))
                .expect("auto"),
            RemoteAction::Use(selected.clone())
        );
        assert_eq!(
            remote_binary_action(InstallPolicy::Force, Some(selected), (0, 5, 0)).expect("force"),
            RemoteAction::Install
        );
    }

    #[cfg(unix)]
    #[test]
    fn ensure_remote_binary_covers_missing_install_ok_install_fail_too_old_and_post_missing() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();

        // 1. MISSING -> install -> re-probe returns usable binary, all via /bin/sh -c.
        let marker = root.join("installed.flag");
        let ssh_log = root.join("install-ssh.log");
        let ssh_ok = root.join("ssh-install-ok");
        crate::platform::write_test_script(
            &ssh_ok,
            &format!(
                r#"#!/bin/sh
printf '%s\n' "$*" >> '{log}'
case "$*" in
  *"-G"*) exit 1 ;;
  *"curl -fsSL"*) touch '{m}'; exit 0 ;;
  *"command -v"*)
    if [ -f '{m}' ]; then
      printf '/home/u/.local/bin/hpc-compose\thpc-compose 9.9.9\n'
    else
      echo MISSING
    fi
    exit 0 ;;
esac
exit 0
"#,
                log = ssh_log.display(),
                m = marker.display()
            ),
        );
        let mut events = Vec::new();
        let path = ensure_remote_binary(
            &ssh_ok.display().to_string(),
            &[],
            "alice@cluster",
            InstallPolicy::Auto,
            |ev| match ev {
                RemoteInstallEvent::UsingExisting(_) => events.push("use"),
                RemoteInstallEvent::Installing { .. } => events.push("installing"),
                RemoteInstallEvent::Installed(_) => events.push("installed"),
            },
        )
        .expect("MISSING -> install -> ok");
        assert_eq!(path, "/home/u/.local/bin/hpc-compose");
        assert_eq!(events, vec!["installing", "installed"]);
        assert!(marker.is_file());
        let logged = fs::read_to_string(&ssh_log).expect("install ssh log");
        let remote_lines: Vec<&str> = logged.lines().filter(|line| !line.contains("-G")).collect();
        assert!(
            remote_lines.len() >= 3,
            "expected probe + install + re-probe: {logged}"
        );
        assert!(
            remote_lines.iter().all(|line| {
                line.starts_with("-- alice@cluster /bin/sh -c ")
                    || line.contains(" -- alice@cluster /bin/sh -c ")
            }),
            "probe and install ssh calls must run via /bin/sh -c:\n{logged}"
        );

        // Existing binary -> UsingExisting event.
        let mut reuse_events = Vec::new();
        let reused = ensure_remote_binary(
            &ssh_ok.display().to_string(),
            &[],
            "alice@cluster",
            InstallPolicy::Auto,
            |ev| match ev {
                RemoteInstallEvent::UsingExisting(_) => reuse_events.push("use"),
                RemoteInstallEvent::Installing { .. } => reuse_events.push("installing"),
                RemoteInstallEvent::Installed(_) => reuse_events.push("installed"),
            },
        )
        .expect("reuse existing binary");
        assert_eq!(reused, "/home/u/.local/bin/hpc-compose");
        assert_eq!(reuse_events, vec!["use"]);

        // 2. Install step fails -> EnvironmentError.
        let ssh_install_fail = root.join("ssh-install-fail");
        crate::platform::write_test_script(
            &ssh_install_fail,
            r#"#!/bin/sh
case "$*" in
  *"-G"*) exit 1 ;;
  *"curl -fsSL"*) exit 22 ;;
  *"command -v"*) echo MISSING; exit 0 ;;
esac
exit 0
"#,
        );
        let err = ensure_remote_binary(
            &ssh_install_fail.display().to_string(),
            &[],
            "alice@cluster",
            InstallPolicy::Auto,
            |_| {},
        )
        .expect_err("install failure must error");
        assert!(
            err.downcast_ref::<crate::exit::EnvironmentError>()
                .is_some()
        );
        assert!(
            err.to_string()
                .contains("failed to install hpc-compose on alice@cluster"),
            "{err:#}"
        );

        // 3. Post-install returns 0.0.1 (too old) -> error.
        let ssh_too_old = root.join("ssh-too-old");
        let marker_old = root.join("old.flag");
        crate::platform::write_test_script(
            &ssh_too_old,
            &format!(
                r#"#!/bin/sh
case "$*" in
  *"-G"*) exit 1 ;;
  *"curl -fsSL"*) touch '{m}'; exit 0 ;;
  *"command -v"*)
    if [ -f '{m}' ]; then
      printf '/home/u/.local/bin/hpc-compose\thpc-compose 0.0.1\n'
    else
      echo MISSING
    fi
    exit 0 ;;
esac
exit 0
"#,
                m = marker_old.display()
            ),
        );
        let old_err = ensure_remote_binary(
            &ssh_too_old.display().to_string(),
            &[],
            "alice@cluster",
            InstallPolicy::Auto,
            |_| {},
        )
        .expect_err("post-install 0.0.1 must fail");
        assert!(
            old_err
                .to_string()
                .contains("remote install produced hpc-compose 0.0.1"),
            "{old_err:#}"
        );

        // 4. Post-install still MISSING -> error.
        let ssh_still_missing = root.join("ssh-still-missing");
        crate::platform::write_test_script(
            &ssh_still_missing,
            r#"#!/bin/sh
case "$*" in
  *"-G"*) exit 1 ;;
  *"curl -fsSL"*) exit 0 ;;
  *"command -v"*) echo MISSING; exit 0 ;;
esac
exit 0
"#,
        );
        let missing_err = ensure_remote_binary(
            &ssh_still_missing.display().to_string(),
            &[],
            "alice@cluster",
            InstallPolicy::Auto,
            |_| {},
        )
        .expect_err("post-install MISSING must fail");
        assert!(
            missing_err
                .to_string()
                .contains("remote install did not produce a usable hpc-compose"),
            "{missing_err:#}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn probe_remote_binary_with_preference_timeout_handles_timeout_and_nonzero_exit() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();

        let ssh_hang = root.join("ssh-hang");
        crate::platform::write_test_script(
            &ssh_hang,
            r#"#!/bin/sh
case "$*" in
  *"-G"*) exit 1 ;;
esac
sleep 2
exit 0
"#,
        );
        let timeout_err = probe_remote_binary_with_preference_timeout(
            &ssh_hang.display().to_string(),
            &[],
            "alice@hang",
            ProbePreference::PathFirst,
            (0, 5, 0),
            Duration::from_millis(50),
        )
        .expect_err("hanging probe must time out");
        assert!(
            timeout_err
                .downcast_ref::<crate::exit::EnvironmentError>()
                .is_some()
        );
        assert!(
            timeout_err
                .to_string()
                .contains("timed out probing the remote hpc-compose on alice@hang"),
            "{timeout_err:#}"
        );

        let ssh_fail = root.join("ssh-fail");
        crate::platform::write_test_script(
            &ssh_fail,
            r#"#!/bin/sh
case "$*" in
  *"-G"*) exit 1 ;;
esac
echo "ssh: connect to host badhost port 22: Connection refused" >&2
exit 255
"#,
        );
        let fail_err = probe_remote_binary_with_preference_timeout(
            &ssh_fail.display().to_string(),
            &[],
            "alice@badhost",
            ProbePreference::PathFirst,
            (0, 5, 0),
            Duration::from_secs(2),
        )
        .expect_err("nonzero ssh probe must fail");
        assert!(
            fail_err
                .downcast_ref::<crate::exit::EnvironmentError>()
                .is_some()
        );
        assert!(
            fail_err.to_string().contains("Connection refused"),
            "{fail_err:#}"
        );
        let _ = fs::remove_file(&ssh_hang);
    }
}
