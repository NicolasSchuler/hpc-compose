//! SSH options, timeouts, pipe draining, typed reachability failure reasons,
//! and local ControlMaster state.

use super::ssh_opts::{CONTROL_MASTER_SSH_OPTS, NONINTERACTIVE_SSH_OPTS};
use crate::context::ResolvedContext;
use crate::exit::ExitCodeError;
use crate::process_probe::PipeReader;
use crate::shell_quote;
use anyhow::{Context, Result, bail};
use std::env;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Optional env var of extra ssh options (POSIX shell-quoted word list)
/// appended to every ssh/rsync connection for this run — e.g.
/// `-p 2222 -i "/path with spaces/id_ed25519" -o 'ProxyCommand=ssh -W %h:%p jump'`.
pub(crate) const REMOTE_SSH_OPTS_ENV: &str = "HPC_COMPOSE_REMOTE_SSH_OPTS";

/// Env flag forcing fail-closed mux-only SSH polling (0 network packets if no
/// live ControlMaster socket exists).
pub(crate) const REMOTE_MUX_ONLY_ENV: &str = "HPC_COMPOSE_REMOTE_MUX_ONLY";

/// Maximum safe expanded `ControlPath` length in bytes (accounting for
/// `sockaddr_un.sun_path` — 104 bytes on macOS, 108 on Linux — minus OpenSSH's
/// 17-byte temporary bind suffix and NUL terminator).
#[cfg(target_os = "macos")]
pub(super) const MAX_CONTROL_SOCKET_PATH_BYTES: usize = 86;

#[cfg(not(target_os = "macos"))]
pub(super) const MAX_CONTROL_SOCKET_PATH_BYTES: usize = 90;

/// Bounded deadlines for non-interactive SSH subprocesses so a wedged control
/// socket or unresponsive remote host never hangs the CLI indefinitely.
pub(crate) const SSH_LOCAL_CONTROL_TIMEOUT: Duration = Duration::from_secs(10);

const SSH_PIPE_DRAIN_NORMAL_TIMEOUT: Duration = Duration::from_secs(2);

const SSH_PIPE_DRAIN_TIMED_OUT_TIMEOUT: Duration = Duration::from_millis(200);

/// Structured reason why a remote SSH/ControlMaster host could not be reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RemoteUnreachableReason {
    /// Expanded `ControlPath` exceeds the platform's Unix domain socket limit.
    ControlPathTooLong,
    /// No active SSH ControlMaster session exists (OTP/2FA login required).
    AuthRequired,
    /// DNS resolution or host routing failed.
    Network,
    /// Local ControlMaster check or remote SSH command exceeded its timeout.
    Timeout,
    /// Remote host was reachable, but `hpc-compose` was not installed there.
    MissingBinary,
    /// Any other SSH invocation or transport error.
    SshError,
}

impl RemoteUnreachableReason {
    /// Wire-stable snake_case identifier emitted in JSON outputs and logs.
    #[must_use]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::ControlPathTooLong => "controlpath_too_long",
            Self::AuthRequired => "auth_required",
            Self::Network => "network",
            Self::Timeout => "timeout",
            Self::MissingBinary => "missing_binary",
            Self::SshError => "ssh_error",
        }
    }
}

impl fmt::Display for RemoteUnreachableReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub(crate) enum TimedCommandOutput {
    Exited {
        status: std::process::ExitStatus,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
    },
    TimedOut,
}

/// Runs a non-interactive child command with piped stdout/stderr and a hard
/// wall-clock deadline, killing and reaping the child if it exceeds `timeout`.
pub(crate) fn run_command_output_with_timeout(
    cmd: &mut Command,
    timeout: Duration,
) -> io::Result<TimedCommandOutput> {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdout = PipeReader::start(child.stdout.take(), usize::MAX);
    let stderr = PipeReader::start(child.stderr.take(), usize::MAX);
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let deadline = Instant::now() + SSH_PIPE_DRAIN_NORMAL_TIMEOUT;
                let stdout = stdout.bytes_by(deadline);
                let stderr = stderr.bytes_by(deadline);
                return Ok(TimedCommandOutput::Exited {
                    status,
                    stdout,
                    stderr,
                });
            }
            Ok(None) => {}
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                let deadline = Instant::now() + SSH_PIPE_DRAIN_TIMED_OUT_TIMEOUT;
                let _ = stdout.bytes_by(deadline);
                let _ = stderr.bytes_by(deadline);
                return Err(err);
            }
        }
        if start.elapsed() >= timeout {
            let _ = child.kill();
            let _ = child.wait();
            let deadline = Instant::now() + SSH_PIPE_DRAIN_TIMED_OUT_TIMEOUT;
            let _ = stdout.bytes_by(deadline);
            let _ = stderr.bytes_by(deadline);
            return Ok(TimedCommandOutput::TimedOut);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Returns `true` when `HPC_COMPOSE_REMOTE_MUX_ONLY` requests fail-closed
/// mux-only polling.
pub(super) fn env_mux_only_enabled() -> bool {
    env::var(REMOTE_MUX_ONLY_ENV).ok().is_some_and(|raw| {
        matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

/// Classifies an SSH/ControlMaster failure message into a structured
/// [`RemoteUnreachableReason`].
pub(super) fn classify_remote_unreachable_reason(stderr: &str) -> RemoteUnreachableReason {
    let lower = stderr.to_ascii_lowercase();
    let has_control_socket_context = lower.contains("control socket")
        || lower.contains("controlpath")
        || lower.contains("controlmaster")
        || lower.contains("cm-");
    if (lower.contains("controlpath") || lower.contains("unix domain socket"))
        && lower.contains("too long")
    {
        RemoteUnreachableReason::ControlPathTooLong
    } else if lower.contains("control socket connect")
        || lower.contains("no active controlmaster")
        || (has_control_socket_context
            && (lower.contains("no such file or directory")
                || lower.contains("connection refused")
                || lower.contains("not running")))
    {
        RemoteUnreachableReason::AuthRequired
    } else if lower.contains("could not resolve hostname")
        || lower.contains("name or service not known")
        || lower.contains("nodename nor servname")
        || lower.contains("network is unreachable")
        || lower.contains("no route to host")
    {
        RemoteUnreachableReason::Network
    } else if lower.contains("timed out") || lower.contains("operation timed out") {
        RemoteUnreachableReason::Timeout
    } else {
        RemoteUnreachableReason::SshError
    }
}

#[derive(Debug, Clone)]
pub(super) struct ControlSocketInfo {
    pub(super) socket_path: Option<PathBuf>,
    pub(super) socket_path_bytes: usize,
    pub(super) socket_path_too_long: bool,
    pub(super) socket_present: bool,
    pub(super) is_unix_socket: bool,
    pub(super) socket_dev_ino: Option<(u64, u64)>,
    pub(super) control_persist_seconds: Option<u64>,
    pub(super) socket_age_seconds: Option<u64>,
    pub(super) estimated_expires_in_seconds: Option<u64>,
}

fn control_path_effective_len(path: &Path) -> usize {
    let raw = path.to_string_lossy();
    // OpenSSH expands `%C` to a 40-hex-character SHA-1 digest (+38 bytes over "%C").
    let pct_c_count = raw.matches("%C").count();
    path.as_os_str()
        .as_encoded_bytes()
        .len()
        .saturating_add(pct_c_count.saturating_mul(38))
}

pub(super) fn control_path_too_long_hint(path: &Path, byte_len: usize) -> String {
    format!(
        "SSH ControlPath '{}' ({byte_len} bytes) exceeds the Unix domain socket limit ({MAX_CONTROL_SOCKET_PATH_BYTES} bytes); set `-o ControlPath=~/.ssh/cm-%C` in settings `ssh_opts` or `~/.ssh/config`",
        path.display()
    )
}

fn parse_ssh_duration_seconds(raw: &str) -> Option<u64> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() || matches!(trimmed.as_str(), "no" | "yes" | "true" | "false") {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs);
    }
    let mut total: u64 = 0;
    let mut num = String::new();
    for ch in trimmed.chars() {
        if ch.is_ascii_digit() {
            num.push(ch);
        } else {
            let val = num.parse::<u64>().ok()?;
            num.clear();
            let mult = match ch {
                's' => 1,
                'm' => 60,
                'h' => 3600,
                'd' => 86_400,
                'w' => 604_800,
                _ => return None,
            };
            total = total.saturating_add(val.saturating_mul(mult));
        }
    }
    if !num.is_empty() {
        total = total.saturating_add(num.parse::<u64>().ok()?);
    }
    Some(total)
}

fn extract_ssh_option_first<'a>(opts: &'a [String], key: &str) -> Option<&'a str> {
    let mut iter = opts.iter();
    while let Some(arg) = iter.next() {
        let pair = if arg == "-o" {
            iter.next().map(String::as_str)
        } else {
            arg.strip_prefix("-o")
        };
        if let Some(pair) = pair
            && let Some((k, v)) = pair.split_once('=').or_else(|| pair.split_once(' '))
            && k.trim().eq_ignore_ascii_case(key)
        {
            return Some(v.trim());
        }
    }
    None
}

fn extract_ssh_port_first(opts: &[String]) -> Option<String> {
    let mut iter = opts.iter();
    while let Some(arg) = iter.next() {
        if arg == "-p" {
            if let Some(port) = iter.next() {
                return Some(port.trim().to_string());
            }
        } else if let Some(rest) = arg.strip_prefix("-p")
            && !rest.is_empty()
            && rest.bytes().all(|b| b.is_ascii_digit())
        {
            return Some(rest.to_string());
        }
    }
    extract_ssh_option_first(opts, "Port").map(ToOwned::to_owned)
}

fn expand_control_path_tokens(template: &str, user: &str, host: &str, port: &str) -> PathBuf {
    let mut expanded = template
        .replace("%r", user)
        .replace("%h", host)
        .replace("%p", port)
        .replace("%n", host);
    if let Some(rest) = expanded.strip_prefix("~/")
        && let Ok(home) = env::var("HOME")
    {
        expanded = format!("{home}/{rest}");
    }
    PathBuf::from(expanded)
}

pub(super) fn resolve_control_socket_info(
    ssh_bin: &str,
    extra_opts: &[String],
    host: &str,
) -> ControlSocketInfo {
    resolve_control_socket_info_with_timeout(ssh_bin, extra_opts, host, SSH_LOCAL_CONTROL_TIMEOUT)
}

pub(super) fn resolve_control_socket_info_with_timeout(
    ssh_bin: &str,
    extra_opts: &[String],
    host: &str,
    timeout: Duration,
) -> ControlSocketInfo {
    let (explicit_user, bare_host) = match host.split_once('@') {
        Some((u, h)) => (Some(u.to_string()), h.to_string()),
        None => (None, host.to_string()),
    };
    let default_user = explicit_user
        .or_else(|| env::var("USER").ok())
        .unwrap_or_else(|| "unknown".to_string());
    let default_port = extract_ssh_port_first(extra_opts).unwrap_or_else(|| "22".to_string());

    let mut control_path_raw = extract_ssh_option_first(extra_opts, "ControlPath")
        .unwrap_or("~/.ssh/cm-%r@%h:%p")
        .to_string();
    let mut control_persist_raw = extract_ssh_option_first(extra_opts, "ControlPersist")
        .unwrap_or("10m")
        .to_string();
    let mut resolved_user = default_user;
    let mut resolved_host = bare_host;
    let mut resolved_port = default_port;

    // Query `ssh -G` with any configured `ssh_bin` (including explicit paths
    // like `/usr/bin/ssh`) under a bounded timeout so ~/.ssh/config Host
    // aliases, User, Port, ControlPath, and ControlPersist are respected.
    let mut g_args: Vec<String> = Vec::with_capacity(extra_opts.len() + 10);
    g_args.extend(extra_opts.iter().cloned());
    g_args.extend(CONTROL_MASTER_SSH_OPTS.iter().map(|s| (*s).to_string()));
    g_args.push("-G".to_string());
    g_args.push("--".to_string());
    g_args.push(host.to_string());
    if let Ok(TimedCommandOutput::Exited { status, stdout, .. }) =
        run_command_output_with_timeout(Command::new(ssh_bin).args(&g_args), timeout)
        && status.success()
    {
        let stdout = String::from_utf8_lossy(&stdout);
        for line in stdout.lines() {
            if let Some((k, v)) = line.split_once(' ') {
                let v = v.trim();
                match k {
                    "user" if !v.is_empty() => resolved_user = v.to_string(),
                    "hostname" if !v.is_empty() => resolved_host = v.to_string(),
                    "port" if !v.is_empty() => resolved_port = v.to_string(),
                    "controlpath" if !v.is_empty() => {
                        control_path_raw = v.to_string();
                    }
                    "controlpersist" if !v.is_empty() => {
                        control_persist_raw = v.to_string();
                    }
                    _ => {}
                }
            }
        }
    }

    let socket_path = if control_path_raw.eq_ignore_ascii_case("none") {
        None
    } else {
        Some(expand_control_path_tokens(
            &control_path_raw,
            &resolved_user,
            &resolved_host,
            &resolved_port,
        ))
    };
    let socket_path_bytes = socket_path
        .as_deref()
        .map(control_path_effective_len)
        .unwrap_or(0);
    let socket_path_too_long = socket_path_bytes > MAX_CONTROL_SOCKET_PATH_BYTES;
    let control_persist_seconds = parse_ssh_duration_seconds(&control_persist_raw);

    let mut socket_present = false;
    let mut is_unix_socket = false;
    let mut socket_dev_ino = None;
    let mut socket_age_seconds = None;

    if let Some(path) = socket_path.as_ref()
        && let Ok(meta) = fs::symlink_metadata(path)
    {
        socket_present = true;
        #[cfg(unix)]
        {
            use std::os::unix::fs::{FileTypeExt, MetadataExt};
            is_unix_socket = meta.file_type().is_socket();
            if is_unix_socket {
                socket_dev_ino = Some((meta.dev(), meta.ino()));
            }
        }
        if let Ok(modified) = meta.modified()
            && let Ok(elapsed) = modified.elapsed()
        {
            socket_age_seconds = Some(elapsed.as_secs());
        }
    }

    // Unix socket mtime records creation time rather than last multiplexed
    // channel activity, and `-MNf` sessions (opened by `remote login`) do not
    // expire on `ControlPersist`. Omit `estimated_expires_in_seconds` when true
    // idle time is unknown instead of emitting a misleading countdown.
    let estimated_expires_in_seconds = None;

    ControlSocketInfo {
        socket_path,
        socket_path_bytes,
        socket_path_too_long,
        socket_present,
        is_unix_socket,
        socket_dev_ino,
        control_persist_seconds,
        socket_age_seconds,
        estimated_expires_in_seconds,
    }
}

#[derive(Debug)]
pub(super) struct ControlMasterCheckError {
    pub(super) detail: String,
    pub(super) reason: RemoteUnreachableReason,
    /// True only when `ssh -O check` actually executed and reported that no
    /// live ControlMaster is listening on the socket (so an existing Unix
    /// domain socket at `ControlPath` is genuinely stale).
    pub(super) stale_socket: bool,
}

/// Performs a 0-packet local `ssh -O check` against the ControlMaster socket.
pub(super) fn check_control_master_local(
    ssh_bin: &str,
    extra_opts: &[String],
    host: &str,
) -> std::result::Result<(), ControlMasterCheckError> {
    check_control_master_local_with_timeout(ssh_bin, extra_opts, host, SSH_LOCAL_CONTROL_TIMEOUT)
}

pub(super) fn check_control_master_local_with_timeout(
    ssh_bin: &str,
    extra_opts: &[String],
    host: &str,
    timeout: Duration,
) -> std::result::Result<(), ControlMasterCheckError> {
    let mut args: Vec<String> =
        Vec::with_capacity(extra_opts.len() + CONTROL_MASTER_SSH_OPTS.len() + 4);
    args.extend(extra_opts.iter().cloned());
    args.extend(CONTROL_MASTER_SSH_OPTS.iter().map(|s| (*s).to_string()));
    args.push("-O".to_string());
    args.push("check".to_string());
    args.push("--".to_string());
    args.push(host.to_string());
    let (status, stderr_bytes) =
        match run_command_output_with_timeout(Command::new(ssh_bin).args(&args), timeout) {
            Ok(TimedCommandOutput::Exited { status, stderr, .. }) => (status, stderr),
            Ok(TimedCommandOutput::TimedOut) => {
                return Err(ControlMasterCheckError {
                    detail: format!(
                        "ssh -O check ({ssh_bin}) for {host} timed out after {}s",
                        timeout.as_secs()
                    ),
                    reason: RemoteUnreachableReason::Timeout,
                    stale_socket: false,
                });
            }
            Err(err) => {
                return Err(ControlMasterCheckError {
                    detail: format!("failed to run ssh -O check ({ssh_bin}) for {host}: {err}"),
                    reason: RemoteUnreachableReason::SshError,
                    stale_socket: false,
                });
            }
        };
    if status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&stderr_bytes).trim().to_string();
    let detail = if stderr.is_empty() {
        format!("no active ControlMaster session for {host} (ssh -O check exited {status})")
    } else {
        stderr
    };
    let reason = classify_remote_unreachable_reason(&detail);
    Err(ControlMasterCheckError {
        detail,
        reason,
        stale_socket: reason == RemoteUnreachableReason::AuthRequired,
    })
}

/// Returns the caller's configured `HPC_COMPOSE_REMOTE_SSH_OPTS` parsed with
/// POSIX shell-quoting rules for forwarding to remote-assisted laptop commands.
pub(super) fn effective_remote_ssh_opts() -> Result<Vec<String>> {
    parse_extra_ssh_opts(env::var(REMOTE_SSH_OPTS_ENV).ok().as_deref())
}

/// Combines `HPC_COMPOSE_REMOTE_SSH_OPTS` (highest SSH first-value-wins
/// precedence) with profile/default `ssh_opts` from settings.
pub(crate) fn effective_remote_ssh_opts_for_context(
    context: &ResolvedContext,
) -> Result<Vec<String>> {
    let mut opts = effective_remote_ssh_opts()?;
    opts.extend(context.ssh_opts.iter().cloned());
    Ok(opts)
}

/// Parse [`REMOTE_SSH_OPTS_ENV`] into individual ssh arguments using POSIX
/// shell-word quoting rules (supporting embedded spaces in quotes or escapes).
pub(super) fn parse_extra_ssh_opts(raw: Option<&str>) -> Result<Vec<String>> {
    match raw {
        None => Ok(Vec::new()),
        Some(value) => shell_quote::split_shell_words(value).map_err(|reason| {
            crate::exit::UsageError::new(format!(
                "invalid {REMOTE_SSH_OPTS_ENV}: {reason} (got: {value})"
            ))
            .into()
        }),
    }
}

/// The ssh option vector shared by every connection a remote command makes
/// (mkdir, probe, rsync `-e`, delegate, follow-up). User-supplied
/// `HPC_COMPOSE_REMOTE_SSH_OPTS` come FIRST so they win ssh's first-value-wins
/// precedence (e.g. a longer `ControlPersist` for an agent loop); the defaults
/// then add connection multiplexing (one OTP per session) and neutralize an
/// interactive Host alias so delegation is not hijacked by it.
pub(crate) fn build_base_ssh_args(extra_opts: &[String]) -> Vec<String> {
    extra_opts
        .iter()
        .cloned()
        .chain(NONINTERACTIVE_SSH_OPTS.iter().map(|s| (*s).to_string()))
        .chain(CONTROL_MASTER_SSH_OPTS.iter().map(|s| (*s).to_string()))
        .collect()
}

/// Interactive ssh options for `shell --service --remote`: puts caller/profile
/// options first, neutralizes any ~/.ssh/config `RemoteCommand`, allocates a
/// remote PTY (`-t` or forced `-tt`), and reuses the shared ControlMaster socket
/// for zero second OTP.
pub(crate) fn build_interactive_ssh_args(extra_opts: &[String], force_tty: bool) -> Vec<String> {
    let mut args = extra_opts.to_vec();
    args.push("-o".to_string());
    args.push("RemoteCommand=none".to_string());
    args.push(if force_tty { "-tt" } else { "-t" }.to_string());
    args.extend(CONTROL_MASTER_SSH_OPTS.iter().map(|s| (*s).to_string()));
    args
}

pub(crate) fn child_status_result(
    status: std::process::ExitStatus,
    signal_message: &str,
) -> Result<()> {
    match status.code() {
        Some(0) => Ok(()),
        Some(code) => Err(ExitCodeError(code).into()),
        None => bail!("{signal_message}"),
    }
}

pub(crate) fn ensure_control_master_dir() -> Result<()> {
    let Some(home) = env::var_os("HOME") else {
        return Ok(());
    };
    let dir = PathBuf::from(home).join(".ssh");
    let existed = dir.exists();
    fs::create_dir_all(&dir).with_context(|| {
        format!(
            "failed to create SSH ControlMaster directory {}",
            dir.display()
        )
    })?;
    #[cfg(unix)]
    if !existed {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
            .with_context(|| format!("failed to chmod {}", dir.display()))?;
    }
    Ok(())
}
