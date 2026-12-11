//! Remote cluster delegation and SSH ControlMaster session management:
//! `up --remote[=HOST]`, read-only and interactive follow-up commands
//! (`status`, `ps`, `stats`, `logs`, `watch`, `shell`, `pull`, `jobs list`,
//! `jobs export`, `diff`, `cancel`, `down`), fail-closed `--mux-only` /
//! `HPC_COMPOSE_REMOTE_MUX_ONLY=1` polling, and `remote status` / `login` /
//! `logout` session control.
//!
//! Explicit opt-in with SSH ControlMaster multiplexing reused from `ssh_hint`
//! so a 2FA/OTP login node prompts once per session. The destination's port,
//! identity, and user belong in the caller's `~/.ssh/config` (or settings
//! `ssh_opts`), keeping the CLI surface a bare host or host alias.

use std::env;
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, RemoteInstallMode, WatchMode};
use hpc_compose::context::ResolvedContext;
use sha2::{Digest, Sha256};

use super::MetricsOverrides;
use super::ssh_hint::{
    CONTROL_MASTER_SSH_OPTS, FAIL_CLOSED_MUX_ONLY_SSH_OPTS, NONINTERACTIVE_SSH_OPTS,
    OTP_MULTIPLEX_NOTE,
};
use crate::domain::extract_human_sbatch_job_id;
use crate::exit::ExitCodeError;
use crate::memory::format_binary_bytes;
use crate::path_util::repo_root_or_cwd;
use crate::progress::ProgressReporter;
use crate::shell_quote;
use crate::term::StyleContext;

/// Optional env var of extra ssh options (POSIX shell-quoted word list)
/// appended to every ssh/rsync connection for this run — e.g.
/// `-p 2222 -i "/path with spaces/id_ed25519" -o 'ProxyCommand=ssh -W %h:%p jump'`.
const REMOTE_SSH_OPTS_ENV: &str = "HPC_COMPOSE_REMOTE_SSH_OPTS";

/// Env override for the SSH username applied to a bare `up --remote` host.
const REMOTE_USER_ENV: &str = "HPC_COMPOSE_REMOTE_USER";

/// Env override for the `--remote-install` mode (`auto`/`never`/`force`).
const REMOTE_INSTALL_ENV: &str = "HPC_COMPOSE_REMOTE_INSTALL";

/// Env override for the install-script URL used to bootstrap the login node.
const REMOTE_INSTALL_URL_ENV: &str = "HPC_COMPOSE_REMOTE_INSTALL_URL";

/// Env flag forcing fail-closed mux-only SSH polling (0 network packets if no
/// live ControlMaster socket exists).
const REMOTE_MUX_ONLY_ENV: &str = "HPC_COMPOSE_REMOTE_MUX_ONLY";

/// TTL (seconds) for caching `probe_remote_binary` results keyed by a live
/// ControlMaster Unix domain socket `(dev, ino)` and client version.
const PROBE_CACHE_TTL_SECONDS: u64 = 600;

/// Maximum safe expanded `ControlPath` length in bytes (accounting for
/// `sockaddr_un.sun_path` — 104 bytes on macOS, 108 on Linux — minus OpenSSH's
/// 17-byte temporary bind suffix and NUL terminator).
#[cfg(target_os = "macos")]
const MAX_CONTROL_SOCKET_PATH_BYTES: usize = 86;
#[cfg(not(target_os = "macos"))]
const MAX_CONTROL_SOCKET_PATH_BYTES: usize = 90;

/// Bounded deadlines for non-interactive SSH subprocesses so a wedged control
/// socket or unresponsive remote host never hangs the CLI indefinitely.
const SSH_LOCAL_CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
const SSH_PROBE_TIMEOUT: Duration = Duration::from_secs(30);
const SSH_REMOTE_CAPTURE_TIMEOUT: Duration = Duration::from_secs(60);
const SSH_PIPE_DRAIN_NORMAL_TIMEOUT: Duration = Duration::from_secs(2);
const SSH_PIPE_DRAIN_TIMED_OUT_TIMEOUT: Duration = Duration::from_millis(200);

enum TimedCommandOutput {
    Exited {
        status: std::process::ExitStatus,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
    },
    TimedOut,
}

struct SshPipeReader {
    buffer: Arc<Mutex<Vec<u8>>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl SshPipeReader {
    fn snapshot(&self) -> Vec<u8> {
        self.buffer
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    fn finish_by(mut self, deadline: Instant) -> Vec<u8> {
        if let Some(handle) = self.handle.take() {
            while !handle.is_finished() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            if handle.is_finished() {
                let _ = handle.join();
            }
        }
        self.snapshot()
    }
}

fn spawn_ssh_pipe_reader(pipe: Option<impl Read + Send + 'static>) -> SshPipeReader {
    let buffer = Arc::new(Mutex::new(Vec::new()));
    let handle = pipe.map(|mut pipe| {
        let buffer = Arc::clone(&buffer);
        std::thread::spawn(move || {
            let mut chunk = [0_u8; 4096];
            loop {
                match pipe.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        buffer
                            .lock()
                            .unwrap_or_else(|poison| poison.into_inner())
                            .extend_from_slice(&chunk[..n]);
                    }
                }
            }
        })
    });
    SshPipeReader { buffer, handle }
}

/// Runs a non-interactive child command with piped stdout/stderr and a hard
/// wall-clock deadline, killing and reaping the child if it exceeds `timeout`.
fn run_command_output_with_timeout(
    cmd: &mut Command,
    timeout: Duration,
) -> io::Result<TimedCommandOutput> {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdout = spawn_ssh_pipe_reader(child.stdout.take());
    let stderr = spawn_ssh_pipe_reader(child.stderr.take());
    let start = Instant::now();
    loop {
        if let Some(status) = child.try_wait()? {
            let deadline = Instant::now() + SSH_PIPE_DRAIN_NORMAL_TIMEOUT;
            let stdout = stdout.finish_by(deadline);
            let stderr = stderr.finish_by(deadline);
            return Ok(TimedCommandOutput::Exited {
                status,
                stdout,
                stderr,
            });
        }
        if start.elapsed() >= timeout {
            let _ = child.kill();
            let _ = child.wait();
            let deadline = Instant::now() + SSH_PIPE_DRAIN_TIMED_OUT_TIMEOUT;
            let _ = stdout.finish_by(deadline);
            let _ = stderr.finish_by(deadline);
            return Ok(TimedCommandOutput::TimedOut);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Returns `true` when `HPC_COMPOSE_REMOTE_MUX_ONLY` requests fail-closed
/// mux-only polling.
pub(crate) fn env_mux_only_enabled() -> bool {
    env::var(REMOTE_MUX_ONLY_ENV).ok().is_some_and(|raw| {
        matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

/// Classifies an SSH/ControlMaster failure message into a structured
/// `reason_kind` (`controlpath_too_long`, `auth_required`, `network`,
/// `timeout`, or `ssh_error`).
pub(crate) fn classify_remote_unreachable_reason(stderr: &str) -> &'static str {
    let lower = stderr.to_ascii_lowercase();
    let has_control_socket_context = lower.contains("control socket")
        || lower.contains("controlpath")
        || lower.contains("controlmaster")
        || lower.contains("cm-");
    if (lower.contains("controlpath") || lower.contains("unix domain socket"))
        && lower.contains("too long")
    {
        "controlpath_too_long"
    } else if lower.contains("control socket connect")
        || lower.contains("no active controlmaster")
        || (has_control_socket_context
            && (lower.contains("no such file or directory")
                || lower.contains("connection refused")
                || lower.contains("not running")))
    {
        "auth_required"
    } else if lower.contains("could not resolve hostname")
        || lower.contains("name or service not known")
        || lower.contains("nodename nor servname")
        || lower.contains("network is unreachable")
        || lower.contains("no route to host")
    {
        "network"
    } else if lower.contains("timed out") || lower.contains("operation timed out") {
        "timeout"
    } else {
        "ssh_error"
    }
}

#[derive(Debug, Clone)]
struct ControlSocketInfo {
    socket_path: Option<PathBuf>,
    socket_path_bytes: usize,
    socket_path_too_long: bool,
    socket_present: bool,
    is_unix_socket: bool,
    socket_dev_ino: Option<(u64, u64)>,
    control_persist_seconds: Option<u64>,
    socket_age_seconds: Option<u64>,
    estimated_expires_in_seconds: Option<u64>,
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

fn control_path_too_long_hint(path: &Path, byte_len: usize) -> String {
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

fn resolve_control_socket_info(
    ssh_bin: &str,
    extra_opts: &[String],
    host: &str,
) -> ControlSocketInfo {
    resolve_control_socket_info_with_timeout(ssh_bin, extra_opts, host, SSH_LOCAL_CONTROL_TIMEOUT)
}

fn resolve_control_socket_info_with_timeout(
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
                    "controlpath" if !v.is_empty() && v != "none" => {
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
struct ControlMasterCheckError {
    detail: String,
    reason: &'static str,
    /// True only when `ssh -O check` actually executed and reported that no
    /// live ControlMaster is listening on the socket (so an existing Unix
    /// domain socket at `ControlPath` is genuinely stale).
    stale_socket: bool,
}

/// Performs a 0-packet local `ssh -O check` against the ControlMaster socket.
fn check_control_master_local(
    ssh_bin: &str,
    extra_opts: &[String],
    host: &str,
) -> std::result::Result<(), ControlMasterCheckError> {
    check_control_master_local_with_timeout(ssh_bin, extra_opts, host, SSH_LOCAL_CONTROL_TIMEOUT)
}

fn check_control_master_local_with_timeout(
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
                    reason: "timeout",
                    stale_socket: false,
                });
            }
            Err(err) => {
                return Err(ControlMasterCheckError {
                    detail: format!("failed to run ssh -O check ({ssh_bin}) for {host}: {err}"),
                    reason: "ssh_error",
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
        stale_socket: reason == "auth_required",
    })
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ProbeCacheEntry {
    path: String,
    version: Option<(u64, u64, u64)>,
    checked_at_unix: u64,
}

fn probe_cache_dir() -> Option<PathBuf> {
    let base = env::var_os("XDG_CACHE_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".cache"))
        })?;
    Some(base.join("hpc-compose").join("probe-cache"))
}

#[cfg(unix)]
fn is_private_owned_dir(path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    let ft = meta.file_type();
    if ft.is_symlink() || !ft.is_dir() {
        return false;
    }
    // SAFETY: `geteuid` is always safe to call and has no preconditions.
    meta.uid() == unsafe { libc::geteuid() } && (meta.mode() & 0o077) == 0
}

#[cfg(not(unix))]
fn is_private_owned_dir(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .ok()
        .is_some_and(|meta| !meta.file_type().is_symlink() && meta.file_type().is_dir())
}

#[cfg(unix)]
fn is_private_owned_file(path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    let ft = meta.file_type();
    if ft.is_symlink() || !ft.is_file() {
        return false;
    }
    // SAFETY: `geteuid` is always safe to call and has no preconditions.
    meta.uid() == unsafe { libc::geteuid() } && (meta.mode() & 0o077) == 0
}

#[cfg(not(unix))]
fn is_private_owned_file(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .ok()
        .is_some_and(|meta| !meta.file_type().is_symlink() && meta.file_type().is_file())
}

fn probe_cache_key_path_in(
    dir: &Path,
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
) -> PathBuf {
    let pref = match preference {
        ProbePreference::PathFirst => "path",
        ProbePreference::InstallDirFirst => "install",
    };
    let mut hasher = Sha256::new();
    hasher.update(ssh_bin.as_bytes());
    hasher.update(b"\0");
    hasher.update(host.as_bytes());
    hasher.update(b"\0");
    hasher.update(dev_ino.0.to_le_bytes());
    hasher.update(dev_ino.1.to_le_bytes());
    hasher.update(env!("CARGO_PKG_VERSION").as_bytes());
    hasher.update(b"\0");
    hasher.update(pref.as_bytes());
    let mut digest = String::with_capacity(64);
    for byte in hasher.finalize() {
        use std::fmt::Write as _;
        let _ = write!(digest, "{byte:02x}");
    }
    dir.join(format!("{digest}.json"))
}

fn read_probe_cache(
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
    required: (u64, u64, u64),
) -> Option<RemoteBinary> {
    let dir = probe_cache_dir()?;
    read_probe_cache_in(&dir, ssh_bin, host, dev_ino, preference, required)
}

fn read_probe_cache_in(
    dir: &Path,
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
    required: (u64, u64, u64),
) -> Option<RemoteBinary> {
    if !is_private_owned_dir(dir) {
        return None;
    }
    let path = probe_cache_key_path_in(dir, ssh_bin, host, dev_ino, preference);
    if !is_private_owned_file(&path) {
        return None;
    }
    #[cfg(unix)]
    let raw = {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let mut file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .ok()?;
        let meta = file.metadata().ok()?;
        if !meta.file_type().is_file()
            || meta.uid() != unsafe { libc::geteuid() }
            || (meta.mode() & 0o077) != 0
        {
            return None;
        }
        let mut buf = String::new();
        file.read_to_string(&mut buf).ok()?;
        buf
    };
    #[cfg(not(unix))]
    let raw = fs::read_to_string(&path).ok()?;
    let entry: ProbeCacheEntry = serde_json::from_str(&raw).ok()?;
    let now = hpc_compose::time_util::unix_timestamp_now();
    if entry.checked_at_unix > now.saturating_add(60)
        || now.saturating_sub(entry.checked_at_unix) > PROBE_CACHE_TTL_SECONDS
    {
        return None;
    }
    if entry.version.is_some_and(|v| v >= required) {
        Some(RemoteBinary {
            path: entry.path,
            version: entry.version,
        })
    } else {
        None
    }
}

fn write_probe_cache(
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
    binary: &RemoteBinary,
) {
    let Some(dir) = probe_cache_dir() else {
        return;
    };
    write_probe_cache_in(&dir, ssh_bin, host, dev_ino, preference, binary);
}

fn write_probe_cache_in(
    dir: &Path,
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
    binary: &RemoteBinary,
) {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::{MetadataExt, PermissionsExt};
                if meta.uid() != unsafe { libc::geteuid() } {
                    return;
                }
                if (meta.mode() & 0o077) != 0
                    && fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).is_err()
                {
                    return;
                }
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if fs::create_dir_all(dir).is_err() {
                return;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).is_err() {
                    return;
                }
            }
        }
        Err(_) => return,
    }
    if !is_private_owned_dir(dir) {
        return;
    }
    let path = probe_cache_key_path_in(dir, ssh_bin, host, dev_ino, preference);
    match fs::symlink_metadata(&path) {
        Ok(_) if !is_private_owned_file(&path) => return,
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return,
    }
    let entry = ProbeCacheEntry {
        path: binary.path.clone(),
        version: binary.version,
        checked_at_unix: hpc_compose::time_util::unix_timestamp_now(),
    };
    if let Ok(bytes) = serde_json::to_vec(&entry) {
        let _ = hpc_compose::secure_io::write_atomic(&path, &bytes, true);
    }
}

fn invalidate_probe_cache_for_socket(ssh_bin: &str, host: &str, dev_ino: (u64, u64)) {
    let Some(dir) = probe_cache_dir() else {
        return;
    };
    if !is_private_owned_dir(&dir) {
        return;
    }
    for pref in [ProbePreference::PathFirst, ProbePreference::InstallDirFirst] {
        let path = probe_cache_key_path_in(&dir, ssh_bin, host, dev_ino, pref);
        if is_private_owned_file(&path) {
            let _ = fs::remove_file(path);
        }
    }
}

/// Canonical installer. Fetching from `main` runs the moving script, which still
/// installs the newest published `releases/download/<tag>/...` asset (matches the
/// documented install one-liner), so no root and a checksum-verified tarball.
const DEFAULT_INSTALL_URL: &str =
    "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/install.sh";

/// Resolve the SSH destination: the explicit `--remote=HOST` value when given,
/// otherwise the configured `login_host`.
pub(crate) fn resolve_remote_host(flag_value: &str, login_host: Option<&str>) -> Result<String> {
    let trimmed = flag_value.trim();
    if !trimmed.is_empty() {
        validate_remote_destination(trimmed)?;
        return Ok(trimmed.to_string());
    }
    match login_host.map(str::trim) {
        Some(host) if !host.is_empty() => {
            validate_remote_destination(host)?;
            Ok(host.to_string())
        }
        _ => bail!(
            "up --remote needs a destination: pass --remote=<host> or set login_host in settings \
             (the host's port, identity, and user belong in your ~/.ssh/config)"
        ),
    }
}

/// Keeps an SSH/rsync destination on the operand side of their command-line
/// grammars. `Command` avoids shell expansion, but both clients still parse a
/// leading dash as a local option; rsync also splits `user@host:path` itself.
/// Ports belong in SSH config, while IPv6 literals use the bracketed spelling
/// required by rsync's remote-destination syntax.
fn validate_remote_destination(destination: &str) -> Result<()> {
    let invalid = |reason: &str| {
        anyhow!(
            "invalid SSH destination {destination:?}: {reason}; use a host alias, user@host, or \
             bracketed IPv6 literal, and put ports/options in ~/.ssh/config or \
             {REMOTE_SSH_OPTS_ENV}"
        )
    };

    if destination.starts_with('-') {
        return Err(invalid("it must not begin with '-'"));
    }
    if destination
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(invalid("whitespace and control characters are not allowed"));
    }
    if destination.contains(['/', '\\']) {
        return Err(invalid("path separators are not allowed"));
    }

    let (user, host) = match destination.split_once('@') {
        Some((user, host)) => {
            if user.is_empty() || host.is_empty() || host.contains('@') {
                return Err(invalid(
                    "user@host must contain exactly one non-empty '@' pair",
                ));
            }
            (Some(user), host)
        }
        None => (None, destination),
    };
    if host.starts_with('-') {
        return Err(invalid("the host component must not begin with '-'"));
    }
    if user.is_some_and(|user| user.contains(['[', ']', ':'])) {
        return Err(invalid("the user component contains destination syntax"));
    }

    if let Some(inner) = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
    {
        if inner.is_empty() || !inner.contains(':') || inner.contains(['[', ']']) {
            return Err(invalid(
                "brackets are reserved for a non-empty IPv6 literal",
            ));
        }
    } else if host.contains(['[', ']', ':']) {
        return Err(invalid(
            "ports are not accepted here and IPv6 literals must be enclosed in brackets",
        ));
    }

    Ok(())
}

/// Remote staging directory (relative to the login node's home), derived from
/// the project directory name so repeated runs of the same project reuse it.
/// Sanitized to a shell- and filesystem-safe basename and suffixed with a short
/// hash of the full local project path, so two different projects that share a
/// basename (`/a/app` and `/b/app`) never sync into — and `--delete` — the same
/// remote stage.
#[cfg(test)]
pub(crate) fn remote_stage_path(project_dir: &Path) -> String {
    remote_stage_path_with_base(project_dir, None)
}

/// Derives the remote staging path under `remote_dir` (when configured by a
/// profile/default) or `.hpc-compose-remote` otherwise.
pub(crate) fn remote_stage_path_with_base(project_dir: &Path, remote_dir: Option<&str>) -> String {
    let name = project_dir
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| "project".to_string());
    let safe: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect();
    let digest = Sha256::digest(project_dir.to_string_lossy().as_bytes());
    // 12 hex digits (48 bits) keep accidental collisions between projects
    // that share a basename negligible; a collision would let one project's
    // `--delete` sync wipe another's stage.
    let hash12 = &hex::encode(digest)[..12];
    let base = remote_dir
        .map(str::trim)
        .filter(|b| !b.is_empty())
        .map(|b| b.trim_end_matches('/'))
        .filter(|b| !b.is_empty())
        .unwrap_or(".hpc-compose-remote");
    format!("{base}/{safe}-{hash12}")
}

/// Options that preserve the local `up` CLI contract when delegating the actual
/// submission to a login node. Tool-path overrides are intentionally excluded:
/// the login node should resolve its own scheduler/runtime binaries from its
/// environment and staged settings.
#[derive(Debug, Clone)]
pub(crate) struct RemoteUpOptions {
    pub keep_failed_prep: bool,
    pub skip_prepare: bool,
    pub force_rebuild: bool,
    pub no_preflight: bool,
    pub allow_resume_changes: bool,
    pub resume_diff_only: bool,
    pub dry_run: bool,
    pub detach: bool,
    pub format: Option<OutputFormat>,
    pub print_endpoints: bool,
    pub watch_mode: WatchMode,
    pub hold_on_exit: HoldOnExit,
    pub quiet: bool,
    pub install_mode: RemoteInstallMode,
    pub metrics_overrides: MetricsOverrides,
    /// Forward `--prepare-verbose` so the login node streams raw image-prepare
    /// output (the `HPC_COMPOSE_PREPARE_VERBOSE` env does not cross SSH).
    pub prepare_verbose: bool,
    /// Skip the confirmation prompt when the rsync preview shows that files on
    /// the login node would be deleted. Not forwarded to the remote `up`.
    pub yes: bool,
    /// Optional parent job id forwarded to remote `up --parent-job`.
    pub parent_job: Option<String>,
    /// Lineage relation forwarded with `--parent-job`.
    pub relation: crate::cli::LineageRelationArg,
}

fn output_format_arg(format: OutputFormat) -> &'static str {
    match format {
        OutputFormat::Text => "text",
        OutputFormat::Json => "json",
    }
}

fn watch_mode_arg(mode: WatchMode) -> &'static str {
    match mode {
        WatchMode::Auto => "auto",
        WatchMode::Tui => "tui",
        WatchMode::Line => "line",
    }
}

fn hold_on_exit_arg(hold: HoldOnExit) -> &'static str {
    match hold {
        HoldOnExit::Never => "never",
        HoldOnExit::Failure => "failure",
        HoldOnExit::Always => "always",
    }
}

/// Chooses the directory rsynced into the remote stage. When project settings
/// were discovered, the staged root must include both the compose file and the
/// settings base so the delegated command resolves the same defaults, profiles,
/// env files, and cluster profile.
pub(crate) fn remote_stage_root(context: &ResolvedContext, compose_file: &Path) -> Result<PathBuf> {
    let compose_dir = compose_file
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let Some(settings_base) = context.settings_base_dir.as_ref() else {
        return Ok(compose_dir);
    };

    if compose_file.starts_with(settings_base) {
        return Ok(settings_base.clone());
    }
    if settings_base.starts_with(&compose_dir) {
        return Ok(compose_dir);
    }
    bail!(
        "up --remote cannot stage settings from '{}' because they are outside the compose project '{}'",
        settings_base.display(),
        compose_dir.display()
    );
}

/// Global flags forwarded before the `up` subcommand so the remote process uses
/// the same settings context as the local command resolution.
pub(crate) fn forwarded_global_flags(
    context: &ResolvedContext,
    stage_root: &Path,
    quiet: bool,
) -> Result<Vec<String>> {
    let mut flags = Vec::new();
    if quiet {
        flags.push("--quiet".to_string());
    }
    if let Some(settings_path) = context.settings_path.as_ref() {
        let rel = settings_path.strip_prefix(stage_root).with_context(|| {
            format!(
                "up --remote cannot forward settings file '{}' because it is outside the staged project '{}'",
                settings_path.display(),
                stage_root.display()
            )
        })?;
        flags.push("--settings-file".to_string());
        flags.push(shell_quote::quote(&rel.to_string_lossy()));
    }
    if let Some(profile) = context.selected_profile.as_ref() {
        flags.push("--profile".to_string());
        flags.push(shell_quote::quote(profile));
    }
    Ok(flags)
}

/// Flags forwarded to the remote `hpc-compose up`. When not detaching, the
/// default remote stream runs over a non-TTY SSH pipe, so auto mode is converted
/// to line mode to keep output deterministic. Explicit TUI mode is rejected
/// before SSH because it cannot work through that non-TTY pipe.
pub(crate) fn forwarded_up_flags(options: RemoteUpOptions) -> Result<Vec<String>> {
    if !options.detach && options.watch_mode == WatchMode::Tui {
        bail!("up --remote cannot be combined with --watch-mode tui; use --watch-mode line");
    }

    let mut flags = Vec::new();
    if options.keep_failed_prep {
        flags.push("--keep-failed-prep".to_string());
    }
    if options.skip_prepare {
        flags.push("--skip-prepare".to_string());
    }
    if options.force_rebuild {
        flags.push("--force-rebuild".to_string());
    }
    if options.no_preflight {
        flags.push("--no-preflight".to_string());
    }
    if options.allow_resume_changes {
        flags.push("--allow-resume-changes".to_string());
    }
    if options.resume_diff_only {
        flags.push("--resume-diff-only".to_string());
    }
    if options.dry_run {
        flags.push("--dry-run".to_string());
    }
    if options.detach {
        flags.push("--detach".to_string());
    }
    if let Some(format) = options.format {
        flags.push("--format".to_string());
        flags.push(output_format_arg(format).to_string());
    }
    if options.print_endpoints {
        flags.push("--print-endpoints".to_string());
    }
    if !options.detach {
        flags.push("--watch-mode".to_string());
        flags.push(
            match options.watch_mode {
                WatchMode::Auto => "line",
                WatchMode::Line => "line",
                WatchMode::Tui => unreachable!("TUI mode rejected above"),
            }
            .to_string(),
        );
    } else if options.watch_mode != WatchMode::Auto {
        flags.push("--watch-mode".to_string());
        flags.push(watch_mode_arg(options.watch_mode).to_string());
    }
    if options.hold_on_exit != HoldOnExit::Failure {
        flags.push("--hold-on-exit".to_string());
        flags.push(hold_on_exit_arg(options.hold_on_exit).to_string());
    }
    if options.prepare_verbose {
        flags.push("--prepare-verbose".to_string());
    }
    if options.metrics_overrides.disable {
        flags.push("--no-metrics".to_string());
    } else if let Some(interval) = options.metrics_overrides.interval_seconds {
        flags.push("--metrics-interval".to_string());
        flags.push(interval.to_string());
    }
    if let Some(parent_job) = options.parent_job {
        validate_forwarded_job_id(&parent_job)?;
        flags.push("--parent-job".to_string());
        flags.push(shell_quote::quote(&parent_job));
        flags.push("--relation".to_string());
        flags.push(options.relation.as_str().to_string());
    }
    Ok(flags)
}

fn validate_forwarded_job_id(job_id: &str) -> Result<()> {
    let trimmed = job_id.trim();
    if trimmed.is_empty() || trimmed != job_id {
        return Err(crate::exit::UsageError::new(format!(
            "--parent-job {job_id:?} must be a non-empty job id without leading or trailing whitespace"
        ))
        .into());
    }
    let mut components = Path::new(job_id).components();
    let single_normal = matches!(
        (components.next(), components.next()),
        (Some(std::path::Component::Normal(c)), None) if c == std::ffi::OsStr::new(job_id)
    );
    if !single_normal
        || !job_id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
    {
        return Err(crate::exit::UsageError::new(format!(
            "--parent-job {job_id:?} contains unsupported characters; expected a Slurm or local job id"
        ))
        .into());
    }
    Ok(())
}

/// Computes stage-relative paths for every compose file in `compose_files`
/// (primary + overlays). Any file outside `project_dir` (including symlinks
/// resolving outside the staged project root) is rejected with a usage error
/// because `rsync` only mirrors `project_dir`.
fn stage_relative_compose_files(
    compose_files: &[PathBuf],
    project_dir: &Path,
) -> Result<Vec<String>> {
    let canonical_project = fs::canonicalize(project_dir).ok();
    let mut rels = Vec::with_capacity(compose_files.len());
    for path in compose_files {
        let rel = path
            .strip_prefix(project_dir)
            .map(|rel| rel.to_string_lossy().to_string())
            .map_err(|_| {
                crate::exit::UsageError::new(format!(
                    "--remote: compose file '{}' is outside staged project '{}'; move overlay files under the project root (or add a repo-root .hpc-compose/settings.toml) so rsync can stage them",
                    path.display(),
                    project_dir.display()
                ))
            })?;
        if rel.is_empty() {
            return Err(crate::exit::UsageError::new(
                "--remote: compose file path has no file name",
            )
            .into());
        }
        if let Some(canon_root) = canonical_project.as_deref() {
            if let Ok(canon_file) = fs::canonicalize(path) {
                if !canon_file.starts_with(canon_root) {
                    return Err(crate::exit::UsageError::new(format!(
                        "--remote: compose file '{}' resolves via symlink to '{}' outside staged project '{}'; copy or move the file inside the project root so rsync stages the exact file",
                        path.display(),
                        canon_file.display(),
                        project_dir.display()
                    ))
                    .into());
                }
            } else if fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_symlink()) {
                return Err(crate::exit::UsageError::new(format!(
                    "--remote: compose file '{}' is a broken or unresolvable symlink; replace it with a regular file inside '{}'",
                    path.display(),
                    project_dir.display()
                ))
                .into());
            }
        }
        rels.push(rel);
    }
    if rels.is_empty() {
        return Err(crate::exit::UsageError::new(
            "--remote: at least one compose file is required",
        )
        .into());
    }
    Ok(rels)
}

/// The remote shell command: cd into the staged project, then run `up`. The
/// user-controlled values (stage, spec path(s), forwarded settings/profile values)
/// are passed through the canonical shell quoter; `cd`, `&&`, and flag names are
/// fixed safe tokens.
#[cfg(test)]
pub(crate) fn build_remote_command(
    remote_bin: &str,
    stage: &str,
    spec_rel: &str,
    global_flags: &[String],
    up_flags: &[String],
) -> String {
    build_remote_command_many(
        remote_bin,
        stage,
        &[spec_rel.to_string()],
        global_flags,
        up_flags,
    )
}

/// Multi-file variant of [`build_remote_command`] that forwards every staged
/// `-f <rel>` compose file in overlay order.
pub(crate) fn build_remote_command_many(
    remote_bin: &str,
    stage: &str,
    spec_rels: &[String],
    global_flags: &[String],
    up_flags: &[String],
) -> String {
    let mut parts = vec![
        "cd".to_string(),
        shell_quote::quote(stage),
        "&&".to_string(),
        shell_quote::quote(remote_bin),
    ];
    parts.extend(global_flags.iter().cloned());
    parts.push("up".to_string());
    for spec_rel in spec_rels {
        parts.push("-f".to_string());
        parts.push(shell_quote::quote(spec_rel));
    }
    parts.extend(up_flags.iter().cloned());
    parts.join(" ")
}

/// Runs the delegated `up` over ssh, relaying its stdout and stderr back live
/// while capturing the submitted job id so the follow-up hints can carry the
/// real id instead of a `<job-id>` placeholder. The id comes from the remote
/// result line (`✓ Job <id> submitted`, `+ Job <id> submitted` in ASCII mode)
/// or from raw sbatch chatter (`Submitted batch job <id>`), which the remote
/// `up` echoes on stderr; a stdout match wins over a stderr one.
fn run_delegate_capturing_job_id(
    ssh_bin: &str,
    ssh_args: &[String],
) -> Result<(std::process::ExitStatus, Option<String>)> {
    let mut child = Command::new(ssh_bin)
        .args(ssh_args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed to run ssh")?;
    let stderr_relay = child
        .stderr
        .take()
        .map(|pipe| std::thread::spawn(move || relay_capturing_job_id(pipe, io::stderr())));
    let stdout_job_id = match child.stdout.take() {
        Some(pipe) => relay_capturing_job_id(pipe, io::stdout())
            .context("failed to read delegated hpc-compose output")?,
        None => None,
    };
    let stderr_job_id = stderr_relay
        .and_then(|handle| handle.join().ok())
        .and_then(Result::ok)
        .flatten();
    let status = child.wait().context("failed to wait for delegated ssh")?;
    Ok((status, stdout_job_id.or(stderr_job_id)))
}

/// Upper bound on the bytes of one line retained for job-id scanning; the
/// relay itself forwards every byte regardless.
const DELEGATE_SCAN_LINE_BYTES: usize = 16 * 1024;

/// Forwards `pipe` to `sink` chunk by chunk (so remote progress without a
/// trailing newline still appears promptly) and returns the first job id
/// found on a complete line.
fn relay_capturing_job_id(mut pipe: impl Read, mut sink: impl Write) -> io::Result<Option<String>> {
    let mut job_id = None;
    let mut line = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let read = match pipe.read(&mut chunk) {
            Ok(0) => break,
            Ok(read) => read,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };
        let _ = sink.write_all(&chunk[..read]);
        let _ = sink.flush();
        for &byte in &chunk[..read] {
            if byte == b'\n' {
                if job_id.is_none() {
                    job_id = delegated_job_id_from_line(&String::from_utf8_lossy(&line));
                }
                line.clear();
            } else if line.len() < DELEGATE_SCAN_LINE_BYTES {
                line.push(byte);
            }
        }
    }
    if job_id.is_none() && !line.is_empty() {
        job_id = delegated_job_id_from_line(&String::from_utf8_lossy(&line));
    }
    Ok(job_id)
}

/// Extracts a Slurm job id from one line of delegated `up` output: the legacy
/// `Submitted batch job <digits>` (anywhere in the line) or the result line
/// `Job <digits> submitted`, optionally led by a status glyph and wrapped in
/// ANSI color codes.
fn delegated_job_id_from_line(line: &str) -> Option<String> {
    let plain = strip_ansi_escapes(line);
    if let Some(job_id) = extract_human_sbatch_job_id(&plain) {
        return Some(job_id.to_string());
    }
    let tokens = plain.split_whitespace().collect::<Vec<_>>();
    let start = match tokens.first() {
        Some(&"Job") => 0,
        Some(glyph) if !glyph.chars().any(|ch| ch.is_ascii_alphanumeric()) => 1,
        _ => return None,
    };
    match tokens.get(start..start + 3) {
        Some(["Job", id, "submitted"])
            if !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            Some((*id).to_string())
        }
        _ => None,
    }
}

/// Removes ANSI CSI escape sequences (`ESC [ ... final-byte`) from `text`.
fn strip_ansi_escapes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
            continue;
        }
        out.push(ch);
    }
    out
}

/// Extra laptop-local presentation and hint context forwarded to `watch --remote --watch-mode tui`
/// when the remote `hpc-compose` binary version supports it (`>= 0.4.0`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct WatchRemoteForwarding {
    pub(crate) remote_hint: Option<String>,
    pub(crate) local_files: Vec<String>,
    pub(crate) profile: Option<String>,
    pub(crate) local_unicode: bool,
    pub(crate) explicit_glyphs: bool,
    pub(crate) forward_no_color: bool,
    pub(crate) explicit_color: bool,
}

/// Per-command adjustments applied when a follow-up argv is delegated with
/// `--remote`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct FollowupAdjustments {
    /// Append `--yes`: a destructive `cancel`/`down` was already confirmed on
    /// the laptop, and the SSH session has no terminal to prompt on.
    pub(crate) assume_yes: bool,
    /// Pin `--watch-mode line`: the alternate-screen watch TUI cannot be relayed
    /// over a non-interactive SSH session.
    pub(crate) force_line_watch: bool,
    /// Allocate an interactive remote PTY (`ssh -t`, `RemoteCommand=none`) over
    /// the active ControlMaster socket (used by `shell --service --remote` and
    /// `watch --remote --watch-mode tui`).
    pub(crate) tty: bool,
    /// Fail closed with zero network packets when no live SSH ControlMaster
    /// socket exists (`--mux-only` / `HPC_COMPOSE_REMOTE_MUX_ONLY=1`).
    pub(crate) mux_only: bool,
    /// Optional laptop-local hint/glyph/color context for `watch --remote --watch-mode tui`.
    pub(crate) watch_tui: Option<WatchRemoteForwarding>,
    /// Extra internal flags appended before any trailing `--` payload
    /// (for example `pull --remote` forwarding the laptop's SSH destination and
    /// effective ControlMaster/extra options).
    pub(crate) extra_args: Vec<String>,
}

/// Local `HPC_COMPOSE_*` defaults that must be spelled out as flags because the
/// environment does not cross SSH.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FollowupEnvDefaults<'a> {
    profile: Option<&'a str>,
    settings_file: bool,
}

fn is_short_flag_cluster_with(arg: &str, short: char) -> bool {
    arg.strip_prefix('-').is_some_and(|rest| {
        !rest.starts_with('-') && !rest.starts_with('f') && rest.contains(short)
    })
}

/// Rewrites a local follow-up argv (`status`/`ps`/`stats`/`logs`/`pull`/
/// `watch`/`debug`/`cancel`/`down` plus its flags) for delegation to the remote
/// staged checkout: drops the `--remote` flag, rewrites local compose/settings
/// paths to stage-relative paths, forwards environment-only defaults as flags,
/// applies `adjust`, and forwards every other argument — the subcommand name,
/// `--job-id`, `--format`, `--follow`, … — verbatim, so new flags work without
/// touching this code.
#[cfg(test)]
fn rewrite_followup_args(
    raw: &[String],
    spec_rel: &str,
    staged_settings_rel: Option<&str>,
    env_defaults: FollowupEnvDefaults<'_>,
    adjust: FollowupAdjustments,
) -> Vec<String> {
    rewrite_followup_args_many(
        raw,
        &[spec_rel.to_string()],
        staged_settings_rel,
        env_defaults,
        adjust,
    )
}

fn rewrite_followup_args_many(
    raw: &[String],
    spec_rels: &[String],
    staged_settings_rel: Option<&str>,
    env_defaults: FollowupEnvDefaults<'_>,
    adjust: FollowupAdjustments,
) -> Vec<String> {
    // Everything from `--` (or the first positional argument of a subcommand
    // with `trailing_var_arg`, such as `shell --service app CMD`) onward is
    // workload payload: never rewrite it, and inject pinned flags before it
    // separated by `--`.
    let (raw, trailing) = match hpc_compose::cli::find_trailing_payload_start(raw) {
        Some(index) => (&raw[..index], Some(&raw[index..])),
        None => (raw, None),
    };
    let mut out: Vec<String> = Vec::with_capacity(raw.len() + spec_rels.len() * 2 + 4);
    let mut emitted_files = false;
    let mut saw_settings = false;
    let mut saw_profile = false;
    let mut saw_yes = false;
    let mut saw_watch_mode = false;
    let mut iter = raw.iter();
    while let Some(arg) = iter.next() {
        // `--remote` uses require_equals, so the bare form carries no separate
        // value token (only `--remote=HOST` does) — never consume the next arg.
        // `--mux-only` is a laptop-side SSH transport flag; never forward it.
        if arg == "--remote" || arg.starts_with("--remote=") || arg == "--mux-only" {
            continue;
        }
        if arg == "-f" || arg == "--file" {
            iter.next(); // drop the local path
            if !emitted_files {
                for spec_rel in spec_rels {
                    out.push("-f".to_string());
                    out.push(spec_rel.clone());
                }
                emitted_files = true;
            }
            continue;
        }
        // `--file=PATH`, `-f=PATH`, and the attached short form `-fPATH`.
        if arg.starts_with("--file=") || (arg.starts_with("-f") && !arg.starts_with("--")) {
            if !emitted_files {
                for spec_rel in spec_rels {
                    out.push("-f".to_string());
                    out.push(spec_rel.clone());
                }
                emitted_files = true;
            }
            continue;
        }
        if arg == "--settings-file" || arg.starts_with("--settings-file=") {
            if arg == "--settings-file" {
                iter.next(); // drop the local path
            }
            if let Some(settings_rel) = staged_settings_rel {
                out.push("--settings-file".to_string());
                out.push(settings_rel.to_string());
            }
            saw_settings = true;
            continue;
        }
        if adjust.force_line_watch && (arg == "--watch-mode" || arg.starts_with("--watch-mode=")) {
            if arg == "--watch-mode" {
                iter.next(); // replaced below
            }
            out.push("--watch-mode".to_string());
            out.push("line".to_string());
            saw_watch_mode = true;
            continue;
        }
        saw_profile |= arg == "--profile" || arg.starts_with("--profile=");
        saw_yes |= arg == "--yes" || is_short_flag_cluster_with(arg, 'y');
        out.push(arg.clone());
    }
    if !emitted_files {
        // The user relied on default compose discovery or settings compose_files; pin staged paths.
        for spec_rel in spec_rels {
            out.push("-f".to_string());
            out.push(spec_rel.clone());
        }
    }
    if !saw_profile && let Some(profile) = env_defaults.profile {
        out.push("--profile".to_string());
        out.push(profile.to_string());
    }
    if !saw_settings
        && env_defaults.settings_file
        && let Some(settings_rel) = staged_settings_rel
    {
        out.push("--settings-file".to_string());
        out.push(settings_rel.to_string());
    }
    if adjust.force_line_watch && !saw_watch_mode {
        out.push("--watch-mode".to_string());
        out.push("line".to_string());
    }
    if adjust.assume_yes && !saw_yes {
        out.push("--yes".to_string());
    }
    out.extend(adjust.extra_args);
    if let Some(trailing) = trailing {
        if trailing.first().map(String::as_str) != Some("--") {
            out.push("--".to_string());
        }
        out.extend(trailing.iter().cloned());
    }
    out
}

/// Delegates a read-only follow-up command (`status`/`ps`/`stats`/`logs`/`pull`)
/// to the login node's staged checkout, reusing the same host/login-user/staging context
/// as `up --remote`. The project is assumed already staged by a prior
/// `up --remote`, so this does **not** rsync (which would clobber the remote
/// tracking state with the laptop's); it runs the command in the existing stage
/// dir and streams the output back. `pull --remote` therefore prints the rsync
/// command from the login-node context; the user still runs that command from
/// the laptop to copy artifacts locally.
/// Dispatch helper for the tracked-job follow-up commands
/// (`status`/`ps`/`stats`/`logs`/`pull`/`watch`/`debug`/`cancel`/`down`). When
/// `--remote` was supplied, delegate to [`remote_followup`] and return
/// `Some(result)`; otherwise return `None` so the caller runs the command
/// against local tracking state. The caller resolves the context first, so
/// context-dependent argument validation keeps running ahead of the remote
/// branch exactly as before.
pub(crate) fn maybe_remote_followup(
    context: &ResolvedContext,
    remote: Option<&str>,
    adjust: FollowupAdjustments,
    quiet: bool,
) -> Option<Result<()>> {
    remote.map(|remote_flag| remote_followup(context, remote_flag, adjust, quiet))
}

/// The validated login-node destination and staged paths a remote follow-up
/// runs against. Resolved before any confirmation prompt so the prompt names
/// the exact host and stage the delegated command will touch.
#[derive(Debug, Clone)]
pub(crate) struct RemoteFollowupTarget {
    bare_host: String,
    host: String,
    spec_rels: Vec<String>,
    staged_settings_rel: Option<String>,
    stage: String,
}

impl RemoteFollowupTarget {
    /// Resolves and validates the SSH destination (flag or `login_host`, plus
    /// the login user) and the staged compose/settings paths.
    pub(crate) fn resolve(context: &ResolvedContext, remote_flag: &str) -> Result<Self> {
        let bare_host = resolve_remote_host(remote_flag, context.login_host.as_deref())?;
        let env_user = env::var(REMOTE_USER_ENV).ok();
        let host = apply_login_user(
            &bare_host,
            context.login_user.as_deref(),
            env_user.as_deref(),
        );
        validate_remote_destination(&host)?;
        let compose_files = context.effective_compose_files();
        let compose_file = compose_files[0].clone();
        let project_dir = remote_stage_root(context, &compose_file)?;
        let spec_rels = stage_relative_compose_files(&compose_files, &project_dir)?;
        let staged_settings_rel = context
            .settings_path
            .as_ref()
            .map(|settings_path| {
                settings_path
                    .strip_prefix(&project_dir)
                    .map(|rel| rel.to_string_lossy().to_string())
                    .with_context(|| {
                        format!(
                            "--remote cannot forward settings file '{}' because it is outside the staged project '{}'",
                            settings_path.display(),
                            project_dir.display()
                        )
                    })
            })
            .transpose()?;
        let stage = remote_stage_path_with_base(&project_dir, context.remote_dir.as_deref());
        Ok(Self {
            bare_host,
            host,
            spec_rels,
            staged_settings_rel,
            stage,
        })
    }

    /// Context lines for a destructive remote confirmation prompt.
    pub(crate) fn confirmation_details(&self) -> Vec<String> {
        vec![
            format!("login node: {}", self.host),
            format!("stage: {}:{}", self.host, self.stage),
        ]
    }

    pub(crate) fn host(&self) -> &str {
        &self.host
    }

    pub(crate) fn spec_rel(&self) -> &str {
        &self.spec_rels[0]
    }

    pub(crate) fn stage(&self) -> &str {
        &self.stage
    }
}

/// Returns the caller's configured `HPC_COMPOSE_REMOTE_SSH_OPTS` parsed with
/// POSIX shell-quoting rules for forwarding to remote-assisted laptop commands.
pub(crate) fn effective_remote_ssh_opts() -> Result<Vec<String>> {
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

/// Resolves effective SSH options for a single-host `--remote` follow-up and
/// enforces fail-closed mux-only semantics (`--mux-only` or
/// `HPC_COMPOSE_REMOTE_MUX_ONLY=1`): runs a 0-packet local `ssh -O check`
/// precheck first and prepends `FAIL_CLOSED_MUX_ONLY_SSH_OPTS` ahead of user
/// SSH options so neither binary probing nor command delegation can open a new
/// TCP connection or trigger a 2FA/OTP prompt.
fn prepare_followup_ssh_opts(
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
        let mut opts = Vec::with_capacity(FAIL_CLOSED_MUX_ONLY_SSH_OPTS.len() + extra_opts.len());
        opts.extend(
            FAIL_CLOSED_MUX_ONLY_SSH_OPTS
                .iter()
                .map(|s| (*s).to_string()),
        );
        opts.extend(extra_opts);
        return Ok(opts);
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

fn run_remote_host_command_capture_with_timeout(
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
    if effective_mux_only && let Err(err) = check_control_master_local(ssh_bin, &extra_opts, host) {
        return RemoteHostCaptureOutcome::Unreachable {
            detail: err.detail,
            reason_kind: Some(err.reason.to_string()),
        };
    }

    let mut effective_opts = Vec::new();
    if effective_mux_only {
        effective_opts.extend(
            FAIL_CLOSED_MUX_ONLY_SSH_OPTS
                .iter()
                .map(|s| (*s).to_string()),
        );
    }
    effective_opts.extend(extra_opts);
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
            if msg.contains("older than") || msg.contains("version") {
                return RemoteHostCaptureOutcome::VersionSkew(msg);
            }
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

/// Runs a read-only command inside the login node's staged checkout over the
/// active ControlMaster SSH connection and returns its captured stdout.
pub(crate) fn run_remote_followup_capture(
    context: &ResolvedContext,
    target: &RemoteFollowupTarget,
    subcommand_args: &[String],
    quiet: bool,
) -> Result<String> {
    let RemoteFollowupTarget {
        bare_host,
        host,
        staged_settings_rel,
        stage,
        ..
    } = target;
    let show_banner = !quiet
        && crate::diagnostics::current_notice_format() != crate::diagnostics::NoticeFormat::Json;
    ensure_control_master_dir()?;
    let effective_opts = prepare_followup_ssh_opts(context, host, false)?;
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let remote_bin = probe_remote_binary(ssh_bin, &base_ssh_args, host, required)?
        .map(|binary| binary.path)
        .ok_or_else(|| {
            anyhow!(
                "remote hpc-compose was not found on {host}; run `hpc-compose up --remote={bare_host}` \
                 first (it installs it), or {}",
                manual_install_hint()
            )
        })?;

    let mut parts = vec![
        "cd".to_string(),
        shell_quote::quote(stage),
        "&&".to_string(),
        shell_quote::quote(&remote_bin),
    ];
    if let Some(settings_rel) = staged_settings_rel.as_deref() {
        parts.push("--settings-file".to_string());
        parts.push(shell_quote::quote(settings_rel));
    }
    if let Some(profile) = context.selected_profile.as_deref() {
        parts.push("--profile".to_string());
        parts.push(shell_quote::quote(profile));
    }
    parts.extend(subcommand_args.iter().map(|arg| shell_quote::quote(arg)));
    let remote_cmd = parts.join(" ");

    if show_banner {
        let style = StyleContext::stderr();
        eprintln!("{}", style.heading("Remote follow-up"));
        eprintln!("  {}  {host}", style.muted("host:"));
        eprintln!("  {} {host}:{stage}", style.muted("stage:"));
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    let mut args = base_ssh_args;
    args.push("--".to_string());
    args.push(host.clone());
    args.push(remote_cmd);
    let (status, stdout, stderr) = match run_command_output_with_timeout(
        Command::new(ssh_bin).args(&args),
        SSH_REMOTE_CAPTURE_TIMEOUT,
    )
    .context("failed to run ssh for the remote follow-up command")?
    {
        TimedCommandOutput::Exited {
            status,
            stdout,
            stderr,
        } => (status, stdout, stderr),
        TimedCommandOutput::TimedOut => {
            return Err(crate::exit::EnvironmentError::new(format!(
                "remote follow-up command on {host} timed out after {}s",
                SSH_REMOTE_CAPTURE_TIMEOUT.as_secs()
            ))
            .into());
        }
    };
    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr).trim().to_string();
        if !stderr.is_empty() {
            bail!("{stderr}");
        }
        return child_status_result(
            status,
            "remote follow-up command was terminated by a signal",
        )
        .map(|()| String::new());
    }
    Ok(String::from_utf8_lossy(&stdout).to_string())
}

#[derive(Debug, serde::Deserialize)]
struct RemoteStatusRecordEnvelope {
    record: hpc_compose::job::SubmissionRecord,
}

/// Laptop-side `diff --remote --against-spec`: fetches the tracked run's
/// redacted config snapshot read-only from the login node over the active
/// ControlMaster session (never uploading or clobbering the remote stage),
/// computes the current effective config locally on the laptop, and runs
/// `build_spec_diff_report` locally.
pub(crate) fn remote_diff_against_spec(
    context: &ResolvedContext,
    remote_flag: &str,
    job_id: Option<String>,
    fail_on_change: bool,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    let mut remote_args = vec![
        "status".to_string(),
        "-f".to_string(),
        target.spec_rel().to_string(),
        "--format".to_string(),
        "json".to_string(),
    ];
    if let Some(id) = job_id.as_deref() {
        remote_args.push("--job-id".to_string());
        remote_args.push(id.to_string());
    }
    let stdout = run_remote_followup_capture(context, &target, &remote_args, quiet)?;
    let envelope: RemoteStatusRecordEnvelope =
        serde_json::from_str(&stdout).with_context(|| {
            format!(
                "failed to parse remote `status --format json` snapshot from {}",
                target.host()
            )
        })?;
    let record = envelope.record;
    let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref() else {
        bail!(
            "remote tracked job {} on {} has no config snapshot to compare against; `run`-style submissions and records written before config snapshots existed do not carry one",
            record.job_id,
            target.host()
        );
    };

    let (effective_config, explicit_cache_dir) =
        crate::commands::load::load_effective_config_with_spec_cache_dir(
            crate::commands::load::LoadRequest::from_context(context),
        )?;
    let current_yaml =
        crate::job::effective_config_snapshot_yaml(&effective_config, &context.secret_values())?;
    let project_dir = remote_stage_root(context, &context.compose_file.value)?;
    let local_cache_path = Path::new(&effective_config.slurm.cache_dir);
    let relative_cache_dir_suffix = local_cache_path
        .strip_prefix(&project_dir)
        .ok()
        .map(|rel| rel.to_string_lossy().replace('\\', "/"))
        .filter(|rel| !rel.is_empty())
        .map(|rel| (target.stage().to_string(), rel));
    let diff_options = hpc_compose::job::SpecDiffOptions {
        normalize_implicit_cache_dir: explicit_cache_dir.is_none()
            && context.cache_dir.source == crate::context::ValueSource::Builtin,
        relative_cache_dir_suffix,
    };
    let report = hpc_compose::job::build_spec_diff_report_with_options(
        &record.job_id,
        record.submitted_at,
        &context.compose_file.value,
        snapshot_yaml,
        &current_yaml,
        &diff_options,
    )?;
    let changed = report.has_changes();
    match crate::output::resolve_output_format(format) {
        OutputFormat::Text => {
            crate::output::print_spec_diff_report(&report)
                .context("failed to write diff output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&crate::output::contract::DiffSpecOutput::new(
                    report
                ))
                .context("failed to serialize diff output")?
            );
        }
    }
    if fail_on_change && changed {
        bail!(
            "config changed since remote job {} on {}; review the diff above before resubmitting",
            record.job_id,
            target.host()
        );
    }
    Ok(())
}

/// Delegates `jobs export --remote` to the login node into an isolated remote
/// temporary directory outside the rsync stage, fetches the exported bundle
/// back to the laptop's `--out` directory via `rsync` over the same
/// ControlMaster SSH session, removes the remote temporary directory, verifies
/// the fetched bundle locally, and optionally builds a deterministic local
/// tarball.
pub(crate) fn remote_jobs_export(
    context: &ResolvedContext,
    remote_flag: &str,
    options: super::lifecycle::JobsExportCliOptions,
    quiet: bool,
) -> Result<()> {
    let Some(raw_out) = options.out.as_ref() else {
        return Err(crate::exit::UsageError::new(
            "jobs export --remote requires --out <DIR> (or use --verify <DIR> locally to verify an existing bundle)",
        )
        .into());
    };
    let local_out = crate::path_util::absolute_path(raw_out, &context.cwd);
    if fs::symlink_metadata(&local_out).is_ok() {
        bail!(
            "bundle destination {} already exists; choose a fresh --out directory",
            local_out.display()
        );
    }
    let out_name = local_out
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            anyhow!(
                "bundle destination {} has no file name",
                local_out.display()
            )
        })?;
    let local_parent = local_out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if options.tarball {
        let tar_path = local_parent.join(format!("{out_name}.tar.gz"));
        let sha_path = local_parent.join(format!("{out_name}.tar.gz.sha256"));
        if fs::symlink_metadata(&tar_path).is_ok() {
            bail!(
                "bundle tarball destination {} already exists; remove it or choose a fresh --out path",
                tar_path.display()
            );
        }
        if fs::symlink_metadata(&sha_path).is_ok() {
            bail!(
                "bundle tarball checksum destination {} already exists; remove it or choose a fresh --out path",
                sha_path.display()
            );
        }
    }

    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    let RemoteFollowupTarget {
        bare_host,
        host,
        spec_rels,
        staged_settings_rel,
        stage,
    } = target;
    let show_banner = !quiet
        && crate::diagnostics::current_notice_format() != crate::diagnostics::NoticeFormat::Json;
    ensure_control_master_dir()?;
    let effective_opts = prepare_followup_ssh_opts(context, &host, false)?;
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let remote_bin = match probe_remote_binary(ssh_bin, &base_ssh_args, &host, required)? {
        Some(binary) => match binary.version {
            Some(v) if v >= required => binary.path,
            Some(v) => bail!(
                "remote hpc-compose at {} on {host} is version {}.{}.{}, older than required {}.{}.{}",
                binary.path,
                v.0,
                v.1,
                v.2,
                required.0,
                required.1,
                required.2
            ),
            None => bail!(
                "remote hpc-compose at {} on {host} reported an unrecognized version",
                binary.path
            ),
        },
        None => bail!(
            "remote hpc-compose was not found on {host}; run `hpc-compose up --remote={bare_host}` first (it installs it), or {}",
            manual_install_hint()
        ),
    };

    let nonce = format!(
        "{}-{}",
        std::process::id(),
        crate::time_util::unix_timestamp_millis()
    );
    let remote_tmp_root = format!(".hpc-compose-export-{nonce}");
    let remote_out_rel = format!("{remote_tmp_root}/bundle");
    // Compute a safe remote absolute path under `$HOME` via `export_dir="$HOME/<remote_tmp_root>/<out_name>"`
    // so it always lives outside the rsync stage dir and never depends on remote `pwd`.
    let mut export_args: Vec<String> = Vec::new();
    if let Some(settings_rel) = staged_settings_rel.as_deref() {
        export_args.push("--settings-file".to_string());
        export_args.push(shell_quote::quote(settings_rel));
    }
    if let Some(profile) = context.selected_profile.as_deref() {
        export_args.push("--profile".to_string());
        export_args.push(shell_quote::quote(profile));
    }
    export_args.push("jobs".to_string());
    export_args.push("export".to_string());
    for spec_rel in &spec_rels {
        export_args.push("-f".to_string());
        export_args.push(shell_quote::quote(spec_rel));
    }
    if let Some(job_id) = options.job_id.as_deref() {
        export_args.push("--job-id".to_string());
        export_args.push(shell_quote::quote(job_id));
    }
    if !options.jobs.is_empty() {
        export_args.push("--jobs".to_string());
        export_args.push(shell_quote::quote(&options.jobs.join(",")));
    }
    if options.include_logs {
        export_args.push("--include-logs".to_string());
    }
    if options.include_artifacts {
        export_args.push("--include-artifacts".to_string());
    }
    if options.include_annotations {
        export_args.push("--include-annotations".to_string());
    }
    if options.ro_crate {
        export_args.push("--ro-crate".to_string());
    }
    if options.report {
        export_args.push("--report".to_string());
    }
    export_args.push("--format".to_string());
    export_args.push("json".to_string());
    export_args.push("--out".to_string());
    export_args.push("\"$remote_export_out\"".to_string());

    let remote_cmd = format!(
        "remote_export_root=\"$HOME/{}\"; remote_export_out=\"$HOME/{}\"; mkdir -p \"$remote_export_root\" && cd {} && {} {}",
        remote_tmp_root,
        remote_out_rel,
        shell_quote::quote(&stage),
        shell_quote::quote(&remote_bin),
        export_args.join(" ")
    );

    if show_banner {
        let style = StyleContext::stderr();
        eprintln!("{}", style.heading("Remote jobs export"));
        eprintln!("  {}  {host}", style.muted("host:"));
        eprintln!("  {} {host}:{stage}", style.muted("stage:"));
        eprintln!("  {}  {}", style.muted("dest:"), local_out.display());
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    let mut ssh_cmd_args = base_ssh_args.clone();
    ssh_cmd_args.push("--".to_string());
    ssh_cmd_args.push(host.clone());
    ssh_cmd_args.push(posix_sh(&remote_cmd));
    let remote_output = Command::new(ssh_bin)
        .args(&ssh_cmd_args)
        .output()
        .context("failed to run ssh for remote `jobs export`")?;

    let cleanup_remote = |ssh_bin: &str, base_ssh_args: &[String], host: &str, root: &str| {
        let mut args = base_ssh_args.to_vec();
        args.push("--".to_string());
        args.push(host.to_string());
        args.push(posix_sh(&format!("rm -rf \"$HOME/{root}\"")));
        let _ = Command::new(ssh_bin).args(&args).output();
    };

    if !remote_output.status.success() {
        cleanup_remote(ssh_bin, &base_ssh_args, &host, &remote_tmp_root);
        let stderr = String::from_utf8_lossy(&remote_output.stderr);
        let stdout = String::from_utf8_lossy(&remote_output.stdout);
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        bail!("remote `jobs export` on {host} failed: {detail}");
    }

    fs::create_dir_all(local_parent)
        .with_context(|| format!("failed to create {}", local_parent.display()))?;
    let local_staging = local_parent.join(format!(".{out_name}.remote-fetch-{nonce}"));
    fs::create_dir_all(&local_staging)
        .with_context(|| format!("failed to create {}", local_staging.display()))?;

    let rsync_bin = context.binaries.rsync.value.as_str();
    let ssh_transport = build_rsync_ssh_transport(ssh_bin, &base_ssh_args);
    let remote_src = format!("{host}:{remote_out_rel}/");
    let local_dst = format!("{}/", local_staging.display());
    let rsync_status = Command::new(rsync_bin)
        .args([
            "-a",
            "-z",
            "-e",
            &ssh_transport,
            "--",
            &remote_src,
            &local_dst,
        ])
        .status()
        .with_context(|| format!("failed to run '{rsync_bin}' to fetch exported bundle"))?;

    cleanup_remote(ssh_bin, &base_ssh_args, &host, &remote_tmp_root);

    if !rsync_status.success() {
        let _ = fs::remove_dir_all(&local_staging);
        bail!("failed to fetch exported bundle from {host} via {rsync_bin}");
    }

    let verified = match hpc_compose::job::verify_run_bundle(&local_staging) {
        Ok(report) => report,
        Err(err) => {
            let _ = fs::remove_dir_all(&local_staging);
            return Err(err).context("fetched remote bundle failed local integrity verification");
        }
    };

    if let Err(err) = fs::rename(&local_staging, &local_out) {
        let _ = fs::remove_dir_all(&local_staging);
        return Err(err).with_context(|| {
            format!(
                "failed to commit fetched bundle {} to {}",
                local_staging.display(),
                local_out.display()
            )
        });
    }

    let (tarball_path, tarball_sha256) = if options.tarball {
        let (path, sha) = hpc_compose::job::build_bundle_tarball_no_clobber(&local_out)?;
        (Some(path), Some(sha))
    } else {
        (None, None)
    };

    let report = hpc_compose::job::RunBundleExportReport {
        out_dir: local_out.clone(),
        receipt_path: local_out.join("bundle-receipt.json"),
        redaction_report_path: local_out.join("redaction-report.json"),
        checksums_path: local_out.join("SHA256SUMS"),
        ro_crate_path: options
            .ro_crate
            .then(|| local_out.join("ro-crate-metadata.json")),
        report_path: options.report.then(|| local_out.join("report.html")),
        tarball_path,
        tarball_sha256,
        file_count: verified.files_verified,
        receipt: verified.receipt,
        redaction: verified.redaction,
    };

    match crate::output::resolve_output_format(options.format) {
        OutputFormat::Text => {
            println!(
                "Exported publish-safe bundle from {host} to {} ({} files, {} job(s), replay verified)",
                report.out_dir.display(),
                report.file_count,
                report.receipt.jobs.len()
            );
            println!("  receipt:    {}", report.receipt_path.display());
            println!("  redaction:  {}", report.redaction_report_path.display());
            println!("  checksums:  {}", report.checksums_path.display());
            if let Some(ro_crate) = &report.ro_crate_path {
                println!("  ro-crate:   {}", ro_crate.display());
            }
            if let Some(html_report) = &report.report_path {
                println!("  report:     {}", html_report.display());
            }
            if let Some(tarball) = &report.tarball_path {
                println!(
                    "  tarball:    {} (sha256: {})",
                    tarball.display(),
                    report.tarball_sha256.as_deref().unwrap_or("")
                );
            }
            println!(
                "  replay:     hpc-compose status --offline --archive-root {}",
                report.out_dir.display()
            );
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(
                    &crate::output::contract::JobsExportOutput::exported(report)
                )
                .context("failed to serialize jobs export output")?
            );
        }
    }
    Ok(())
}

fn build_rsync_ssh_transport(ssh_bin: &str, base_ssh_args: &[String]) -> String {
    let mut parts = vec![shell_quote::quote(ssh_bin)];
    parts.extend(base_ssh_args.iter().map(|arg| shell_quote::quote(arg)));
    parts.join(" ")
}

pub(crate) fn remote_followup(
    context: &ResolvedContext,
    remote_flag: &str,
    adjust: FollowupAdjustments,
    quiet: bool,
) -> Result<()> {
    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    remote_followup_to(context, &target, adjust, quiet)
}

/// Runs the follow-up on an already-resolved destination. The `Remote
/// follow-up` banner goes to stderr only for interactive text output: `--quiet`
/// and JSON mode (whose stderr must stay NDJSON) suppress it.
pub(crate) fn remote_followup_to(
    context: &ResolvedContext,
    target: &RemoteFollowupTarget,
    adjust: FollowupAdjustments,
    quiet: bool,
) -> Result<()> {
    let RemoteFollowupTarget {
        bare_host,
        host,
        spec_rels,
        staged_settings_rel,
        stage,
    } = target;
    let show_banner = !quiet
        && crate::diagnostics::current_notice_format() != crate::diagnostics::NoticeFormat::Json;
    ensure_control_master_dir()?;
    let effective_opts = prepare_followup_ssh_opts(context, host, adjust.mux_only)?;
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let remote_binary = probe_remote_binary(ssh_bin, &base_ssh_args, host, required)?
        .ok_or_else(|| {
            anyhow!(
                "remote hpc-compose was not found on {host}; run `hpc-compose up --remote={bare_host}` \
                 first (it installs it), or {}",
                manual_install_hint()
            )
        })?;
    let remote_bin = remote_binary.path;
    let remote_supports_watch_tui_flags = remote_binary
        .version
        .is_some_and(|version| version >= (0, 4, 0));

    let raw: Vec<String> = std::env::args().skip(1).collect();
    let env_profile = env::var("HPC_COMPOSE_PROFILE")
        .ok()
        .filter(|value| !value.is_empty());
    let env_defaults = FollowupEnvDefaults {
        profile: env_profile.as_deref(),
        settings_file: env::var_os("HPC_COMPOSE_SETTINGS_FILE").is_some_and(|v| !v.is_empty()),
    };
    let mut adjust = adjust;
    let mut prepend_no_color = false;
    if let Some(fwd) = adjust.watch_tui.take()
        && remote_supports_watch_tui_flags
    {
        let hint_remote = fwd
            .remote_hint
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| host.clone());
        adjust.extra_args.push("--hint-remote".to_string());
        adjust.extra_args.push(hint_remote);
        for file in fwd.local_files {
            adjust.extra_args.push("--hint-file".to_string());
            adjust.extra_args.push(file);
        }
        if let Some(profile) = fwd.profile.filter(|value| !value.trim().is_empty()) {
            adjust.extra_args.push("--hint-profile".to_string());
            adjust.extra_args.push(profile);
        }
        if !fwd.explicit_glyphs {
            adjust.extra_args.push("--glyphs".to_string());
            adjust.extra_args.push(if fwd.local_unicode {
                "utf8".to_string()
            } else {
                "ascii".to_string()
            });
        }
        if fwd.forward_no_color && !fwd.explicit_color {
            prepend_no_color = true;
        }
    }
    let interactive_tty = adjust.tty;
    let mut parts = vec![
        "cd".to_string(),
        shell_quote::quote(stage),
        "&&".to_string(),
        shell_quote::quote(&remote_bin),
    ];
    if prepend_no_color {
        parts.push("--color".to_string());
        parts.push("never".to_string());
    }
    parts.extend(
        rewrite_followup_args_many(
            &raw,
            spec_rels,
            staged_settings_rel.as_deref(),
            env_defaults,
            adjust,
        )
        .iter()
        .map(|arg| shell_quote::quote(arg)),
    );
    let remote_cmd = parts.join(" ");

    if show_banner {
        let style = StyleContext::stderr();
        eprintln!("{}", style.heading("Remote follow-up"));
        eprintln!("  {}  {host}", style.muted("host:"));
        eprintln!("  {} {host}:{stage}", style.muted("stage:"));
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    let mut args = if interactive_tty {
        build_interactive_ssh_args(&effective_opts, false)
    } else {
        base_ssh_args
    };
    args.push("--".to_string());
    args.push(host.clone());
    args.push(remote_cmd);
    let status = Command::new(ssh_bin)
        .args(&args)
        .status()
        .context("failed to run ssh for the remote follow-up command")?;
    child_status_result(
        status,
        "remote follow-up command was terminated by a signal",
    )
}

/// How the live project sync reports progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RsyncProgress {
    /// No progress flags (`--quiet` runs and the dry-run deletion preview).
    None,
    /// rsync's own single-line whole-transfer progress (`--info=progress2`),
    /// drawn on an interactive terminal by rsync >= 3.1.
    Live,
    /// A captured transfer summary (`--stats`), condensed into one line after
    /// the sync; used when stderr is not interactive or rsync is too old.
    Stats,
}

/// Picks the sync progress style. `supports_progress2` probes the local rsync
/// and only runs for interactive, non-quiet invocations, so scripted and CI
/// runs never spawn an extra `rsync --version`.
fn choose_rsync_progress(
    show_progress: bool,
    interactive: bool,
    supports_progress2: impl FnOnce() -> bool,
) -> RsyncProgress {
    if !show_progress {
        RsyncProgress::None
    } else if interactive && supports_progress2() {
        RsyncProgress::Live
    } else {
        RsyncProgress::Stats
    }
}

/// Whether `rsync --version` reports 3.1 or newer (the first release with
/// `--info=progress2`). openrsync and Apple's rsync 2.6.9 report older
/// versions and fall back to `--stats`.
fn rsync_supports_info_progress2(rsync_bin: &str) -> bool {
    Command::new(rsync_bin)
        .arg("--version")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| parse_version(&String::from_utf8_lossy(&output.stdout)))
        .is_some_and(|version| version >= (3, 1, 0))
}

/// Condenses `rsync --stats` output into `N files updated (X transferred)`.
/// Handles both the rsync 3 (`regular files`) and 2.6 spellings and the
/// thousands separators rsync 3.1+ prints.
fn summarize_rsync_stats(stdout: &str) -> Option<String> {
    let field = |prefixes: &[&str]| {
        stdout.lines().find_map(|line| {
            let line = line.trim();
            prefixes
                .iter()
                .find_map(|prefix| line.strip_prefix(prefix))
                .and_then(|rest| rest.split_whitespace().next())
                .and_then(|value| value.replace(',', "").parse::<u64>().ok())
        })
    };
    let files = field(&[
        "Number of regular files transferred:",
        "Number of files transferred:",
    ])?;
    let bytes = field(&["Total transferred file size:"]).unwrap_or(0);
    let plural = if files == 1 { "" } else { "s" };
    Some(format!(
        "{files} file{plural} updated ({} transferred)",
        format_binary_bytes(bytes)
    ))
}

/// rsync arguments to mirror the local project into the remote stage dir. The
/// trailing slash on the source copies its contents into `stage/`. Heavy and
/// machine-local trees are always excluded; an optional `.hpcignore` adds more.
/// `progress` adds `--info=progress2` or `--stats` before the operands.
pub(crate) fn build_rsync_args(
    project_dir: &Path,
    host: &str,
    stage: &str,
    ssh_command: &str,
    hpcignore: Option<&Path>,
    protect_filters: &[String],
    progress: RsyncProgress,
) -> Vec<String> {
    let mut args = vec![
        "-az".to_string(),
        "--delete".to_string(),
        "-e".to_string(),
        ssh_command.to_string(),
        // Runtime/job state is excluded below and therefore protected from
        // `--delete`; do not protect the parent `.hpc-compose/` directory,
        // because staged settings/cluster files must still update or disappear.
        "--exclude".to_string(),
        ".git".to_string(),
        "--exclude".to_string(),
        "target".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/jobs/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/locks/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/logs/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/latest*.json".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/latest*.json.lock".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/[0-9]*/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/local-*/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose-remote".to_string(),
    ];
    if let Some(ignore) = hpcignore {
        args.push("--exclude-from".to_string());
        args.push(ignore.to_string_lossy().to_string());
    }
    args.extend(protect_filters.iter().cloned());
    match progress {
        RsyncProgress::None => {}
        RsyncProgress::Live => args.push("--info=progress2".to_string()),
        RsyncProgress::Stats => args.push("--stats".to_string()),
    }
    args.push("--".to_string());
    args.push(format!("{}/", project_dir.display()));
    args.push(format!("{host}:{stage}/"));
    args
}

/// Drops `--delete` from the option part (before the `--` operand separator)
/// of a live rsync invocation.
fn without_rsync_delete(args: Vec<String>) -> Vec<String> {
    let separator = args
        .iter()
        .rposition(|arg| arg == "--")
        .unwrap_or(args.len());
    args.into_iter()
        .enumerate()
        .filter(|(index, arg)| *index >= separator || arg != "--delete")
        .map(|(_, arg)| arg)
        .collect()
}

/// The same rsync invocation as a no-op preview: `--dry-run --itemize-changes`
/// is inserted before the `--` operand separator so the output lists every
/// `*deleting` path the live `--delete` sync would remove on the login node.
fn rsync_preview_args(live_args: &[String]) -> Vec<String> {
    let separator = live_args
        .iter()
        .rposition(|arg| arg == "--")
        .unwrap_or(live_args.len());
    let mut args = live_args[..separator].to_vec();
    args.push("--dry-run".to_string());
    args.push("--itemize-changes".to_string());
    args.extend_from_slice(&live_args[separator..]);
    args
}

/// Parses `rsync --itemize-changes` output into the paths it would delete.
fn parse_rsync_deletions(stdout: &str) -> Vec<String> {
    stdout
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix("*deleting"))
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(str::to_string)
        .collect()
}

/// Maximum number of remote paths listed in the deletion confirmation preview.
const REMOTE_DELETE_PREVIEW_LIMIT: usize = 20;

fn remote_deletion_details(host: &str, stage: &str, deletions: &[String]) -> Vec<String> {
    let mut details = vec![
        format!("login node: {host}"),
        format!("remote stage: {host}:{stage}"),
        format!(
            "will delete: {} path(s) on the login node that no longer exist locally",
            deletions.len()
        ),
    ];
    for path in deletions.iter().take(REMOTE_DELETE_PREVIEW_LIMIT) {
        details.push(format!("will delete: {stage}/{path}"));
    }
    let hidden = deletions.len().saturating_sub(REMOTE_DELETE_PREVIEW_LIMIT);
    if hidden > 0 {
        details.push(format!("... and {hidden} more"));
    }
    details.push(
        "keep remote-only files by listing them in .hpcignore or declaring x-slurm.artifacts.export_dir"
            .to_string(),
    );
    details
}

/// rsync protect filters (`P` rules shield paths from `--delete` without
/// changing what is transferred) for remote-only outputs that a sync from the
/// laptop must never wipe:
///
/// - a relative `x-slurm.artifacts.export_dir` under the staged project, where
///   `down`/`artifacts` export results on the login node; `${...}` templated
///   tails are cut at the first templated component (`./results/${SLURM_JOB_ID}`
///   protects `results/`). Every ancestor directory of a nested export dir is
///   protected too, so rsync never offers to delete (or fails to delete) a
///   parent that exists only on the login node;
/// - the default rendered batch script, which the remote `up` rewrites on every
///   submission next to the compose file.
///
/// The export dir is read with the resolved context's interpolation variables.
/// A spec that cannot be loaded is an error: the caller must not run a deleting
/// sync without knowing which remote results to protect.
fn remote_protect_filters(
    context: &ResolvedContext,
    compose_files: &[PathBuf],
    project_dir: &Path,
) -> Result<Vec<String>> {
    let compose_file = &compose_files[0];
    let spec = hpc_compose::spec::ComposeSpec::load_many_with_interpolation_vars(
        compose_files,
        &context.interpolation_vars,
    )
    .with_context(|| {
        format!(
            "failed to load '{}' to find x-slurm.artifacts.export_dir",
            compose_file.display()
        )
    })?;
    let mut filters = Vec::new();
    let compose_dir = compose_file.parent().unwrap_or(project_dir);
    if let Some(export_dir) = spec
        .slurm
        .artifacts
        .as_ref()
        .and_then(|artifacts| artifacts.export_dir.as_deref())
        && let Some(rel) = export_dir_protect_prefix(export_dir, compose_dir, project_dir)
    {
        let segments = rel.split('/').collect::<Vec<_>>();
        for depth in 1..=segments.len() {
            filters.push(rsync_protect_rule(&segments[..depth], "/"));
        }
        filters.push(rsync_protect_rule(&segments, "/**"));
    }
    filters.extend(rendered_script_protect_filter(compose_file, project_dir));
    Ok(filters)
}

/// The protect rule for the default rendered batch script alone, used when the
/// export dir cannot be resolved.
fn rendered_script_protect_filter(compose_file: &Path, project_dir: &Path) -> Option<String> {
    let script = crate::path_util::default_script_path(compose_file);
    let rel = script.strip_prefix(project_dir).ok()?;
    let rel = rel.to_string_lossy();
    let segments = rel.split('/').collect::<Vec<_>>();
    Some(rsync_protect_rule(&segments, ""))
}

/// Builds an anchored `--filter=P /<segments><suffix>` rule. rsync treats a
/// pattern as a wildcard pattern (where `\` escapes) only when it contains
/// `*`, `?`, or `[`; in that case every literal `\ * ? [ ]` in the path is
/// backslash-escaped so a directory named `run[1]` or `a*b` matches only
/// itself.
fn rsync_protect_rule(segments: &[&str], suffix: &str) -> String {
    let path = segments.join("/");
    let is_wildcard = |text: &str| text.contains(['*', '?', '[']);
    let path = if is_wildcard(&path) || is_wildcard(suffix) {
        let mut escaped = String::with_capacity(path.len());
        for ch in path.chars() {
            if matches!(ch, '\\' | '*' | '?' | '[' | ']') {
                escaped.push('\\');
            }
            escaped.push(ch);
        }
        escaped
    } else {
        path
    };
    format!("--filter=P /{path}{suffix}")
}

/// The static, project-relative directory prefix of a relative export dir, or
/// `None` when it is absolute, fully templated, or resolves outside (or to) the
/// staged project root.
fn export_dir_protect_prefix(
    export_dir: &str,
    compose_dir: &Path,
    project_dir: &Path,
) -> Option<String> {
    let export_dir = export_dir.trim();
    if export_dir.is_empty() || Path::new(export_dir).is_absolute() {
        return None;
    }
    let static_prefix: PathBuf = Path::new(export_dir)
        .components()
        .take_while(|component| !component.as_os_str().to_string_lossy().contains('$'))
        .collect();
    let resolved = lexical_join(compose_dir, &static_prefix);
    let rel = resolved.strip_prefix(project_dir).ok()?;
    let rel = rel.to_string_lossy().trim_matches('/').to_string();
    (!rel.is_empty()).then_some(rel)
}

/// Parse [`REMOTE_SSH_OPTS_ENV`] into individual ssh arguments using POSIX
/// shell-word quoting rules (supporting embedded spaces in quotes or escapes).
pub(crate) fn parse_extra_ssh_opts(raw: Option<&str>) -> Result<Vec<String>> {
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

/// Whether this binary is an *unreleased* local build (tracked working tree had
/// uncommitted changes at build time, per `build.rs`). Used to warn before
/// delegating to a login node running the published release of the same version.
fn local_build_is_unreleased() -> bool {
    option_env!("HPC_COMPOSE_BUILD_DIRTY") == Some("1")
}

/// Applies an SSH username to a bare destination. A destination that already
/// carries a user (`user@host`) is returned unchanged; otherwise the first
/// non-empty of `env_user` then `settings_user` is prepended as `user@host`.
pub(crate) fn apply_login_user(
    dest: &str,
    settings_user: Option<&str>,
    env_user: Option<&str>,
) -> String {
    if dest.contains('@') {
        return dest.to_string();
    }
    let user = env_user
        .map(str::trim)
        .filter(|user| !user.is_empty())
        .or_else(|| settings_user.map(str::trim).filter(|user| !user.is_empty()));
    match user {
        Some(user) => format!("{user}@{dest}"),
        None => dest.to_string(),
    }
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
fn parse_version(line: &str) -> Option<(u64, u64, u64)> {
    line.split_whitespace().find_map(parse_semver)
}

fn fmt_ver(version: (u64, u64, u64)) -> String {
    format!("{}.{}.{}", version.0, version.1, version.2)
}

/// One-line manual install hint shown when auto-install is disabled or fails.
fn manual_install_hint() -> String {
    let install_cmd = build_install_command(DEFAULT_INSTALL_URL);
    format!(
        "on the login node run: {install_cmd} (or if v{} has no published release yet, copy a matching Linux binary to ~/.local/bin/hpc-compose)",
        env!("CARGO_PKG_VERSION")
    )
}

/// Resolves the effective remote-install mode: the `HPC_COMPOSE_REMOTE_INSTALL`
/// env value (when a recognized mode) wins over the `--remote-install` flag.
fn resolve_install_mode(flag: RemoteInstallMode, env_value: Option<&str>) -> RemoteInstallMode {
    match env_value
        .map(|value| value.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("auto") => RemoteInstallMode::Auto,
        Some("never") => RemoteInstallMode::Never,
        Some("force") => RemoteInstallMode::Force,
        _ => flag,
    }
}

/// The login node's resolved `hpc-compose`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RemoteBinary {
    /// Invocation path, e.g. `/home/u/.local/bin/hpc-compose`.
    path: String,
    /// Parsed version; `None` when the printed `--version` was unrecognizable.
    version: Option<(u64, u64, u64)>,
}

/// Parses the capability probe's stdout (`<path>\t<version line>` lines, or `MISSING`).
fn parse_probe_candidates(stdout: &str) -> Vec<RemoteBinary> {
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
fn select_probe_candidate(stdout: &str, required: (u64, u64, u64)) -> Option<RemoteBinary> {
    let mut candidates = parse_probe_candidates(stdout);
    if let Some(index) = candidates
        .iter()
        .position(|binary| binary.version.is_some_and(|version| version >= required))
    {
        return Some(candidates.remove(index));
    }
    candidates.into_iter().next()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbePreference {
    PathFirst,
    InstallDirFirst,
}

/// POSIX-sh snippet that resolves a usable `hpc-compose` (on `PATH` or in the
/// install dir) and prints `<path>\t<version line>`, or `MISSING`. Wrap with
/// [`posix_sh`] before sending over SSH so it runs under `/bin/sh` rather than
/// the remote login shell (which may be csh/tcsh).
fn build_probe_command(preference: ProbePreference) -> String {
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

fn build_install_command_for_version(url: &str, pinned_version: Option<&str>) -> String {
    let quoted_url = shell_quote::quote(url);
    match pinned_version.filter(|ver| !ver.trim().is_empty()) {
        Some(ver) => format!("curl -fsSL {quoted_url} | HPC_COMPOSE_VERSION=v{ver} sh"),
        None => format!("curl -fsSL {quoted_url} | sh"),
    }
}

/// Wraps a POSIX-sh snippet so the remote login shell only sees a single
/// `/bin/sh -c '<snippet>'` token. The snippet contains no single quotes, so the
/// quoting survives even a csh/tcsh login shell's lexer.
fn posix_sh(snippet: &str) -> String {
    format!("/bin/sh -c {}", shell_quote::quote(snippet))
}

/// What to do with the login node's `hpc-compose`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RemoteAction {
    Use,
    Install,
}

/// Decides what to do given the probe result and requested mode. Pure (no I/O).
fn remote_binary_action(
    mode: RemoteInstallMode,
    probe: Option<&RemoteBinary>,
    required: (u64, u64, u64),
) -> Result<RemoteAction> {
    let meets = |binary: &RemoteBinary| binary.version.is_some_and(|version| version >= required);
    match mode {
        RemoteInstallMode::Force => Ok(RemoteAction::Install),
        RemoteInstallMode::Auto => match probe {
            Some(binary) if meets(binary) => Ok(RemoteAction::Use),
            _ => Ok(RemoteAction::Install),
        },
        RemoteInstallMode::Never => match probe {
            Some(binary) if meets(binary) => Ok(RemoteAction::Use),
            Some(binary) => bail!(
                "remote hpc-compose on the login node is too old: found {}, need >= {}. \
                 Re-run without `--remote-install never` (auto upgrades it), or {}",
                binary
                    .version
                    .map(fmt_ver)
                    .unwrap_or_else(|| "unknown".to_string()),
                fmt_ver(required),
                manual_install_hint()
            ),
            None => bail!(
                "remote hpc-compose was not found on the login node (need >= {}). \
                 Re-run without `--remote-install never` (auto installs it), or {}",
                fmt_ver(required),
                manual_install_hint()
            ),
        },
    }
}

/// Whether a freshly-installed remote binary is still older than the client
/// requires. An unparseable (`None`) version is allowed through: the install
/// succeeded and the binary runs, so we cannot prove it is too old.
fn post_install_too_old(installed: Option<(u64, u64, u64)>, required: (u64, u64, u64)) -> bool {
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

fn probe_remote_binary_with_preference_timeout(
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
    args.push(posix_sh(&build_probe_command(preference)));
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

fn probe_remote_binary(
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
    args.push(posix_sh(&build_install_command(&url)));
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
/// probes its version and, per `mode`, auto-installs the newest release when it
/// is missing or too old. Returns the absolute invocation path to delegate to
/// (so a `~/.local/bin` install that is not on the non-interactive PATH works).
fn ensure_remote_binary(
    ssh_bin: &str,
    base_ssh_args: &[String],
    host: &str,
    mode: RemoteInstallMode,
    quiet: bool,
) -> Result<String> {
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let probe = probe_remote_binary(ssh_bin, base_ssh_args, host, required)?;
    match remote_binary_action(mode, probe.as_ref(), required)? {
        RemoteAction::Use => {
            let binary = probe.expect("RemoteAction::Use implies a probed binary");
            if !quiet {
                eprintln!(
                    "      remote hpc-compose: {}{}",
                    binary.path,
                    binary
                        .version
                        .map(|version| format!(" ({})", fmt_ver(version)))
                        .unwrap_or_default()
                );
            }
            // Version-collision guard: an unreleased local build and the published
            // release share the same X.Y.Z, so the probe "Use"s a remote that may
            // lack the local tree's new spec fields/flags. The SemVer check cannot
            // see that, so warn (auto-install cannot fix it — the installer would
            // fetch the same published release).
            if local_build_is_unreleased() && binary.version == Some(required) {
                hpc_compose::diagnostics::warn(format!(
                    "your local hpc-compose is an unreleased build (uncommitted changes) but the login node runs the published {ver}; commands that use unreleased spec fields or flags may fail on the remote with an \"unknown field\" / \"unexpected argument\" error. To use them, build hpc-compose for the login node's OS/arch and copy it over the remote ~/.local/bin/hpc-compose.",
                    ver = fmt_ver(required)
                ));
            }
            Ok(binary.path)
        }
        RemoteAction::Install => {
            let reason = match &probe {
                None => "not found".to_string(),
                Some(binary) => format!(
                    "version {}",
                    binary
                        .version
                        .map(fmt_ver)
                        .unwrap_or_else(|| "unknown".to_string())
                ),
            };
            eprintln!(
                "{}",
                StyleContext::stderr().muted(&format!(
                    "      remote hpc-compose: {reason}; installing newest release into ~/.local/bin"
                ))
            );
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
                        .map(fmt_ver)
                        .unwrap_or_else(|| "unknown".to_string()),
                    fmt_ver(required),
                    manual_install_hint()
                );
            }
            if !quiet {
                eprintln!(
                    "      installed remote hpc-compose: {}{}",
                    installed.path,
                    installed
                        .version
                        .map(|version| format!(" ({})", fmt_ver(version)))
                        .unwrap_or_default()
                );
            }
            Ok(installed.path)
        }
    }
}

fn child_status_result(status: std::process::ExitStatus, signal_message: &str) -> Result<()> {
    match status.code() {
        Some(0) => Ok(()),
        Some(code) => Err(ExitCodeError(code).into()),
        None => bail!("{signal_message}"),
    }
}

fn ensure_control_master_dir() -> Result<()> {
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

/// Orchestrate the thin remote submit: resolve the destination, rsync the
/// project, then delegate `up` over SSH and propagate the remote exit code.
/// Lexically resolves `rel` against `base`, collapsing `.`/`..` without touching
/// the filesystem (the path may not exist on this host).
fn lexical_join(base: &Path, rel: &Path) -> PathBuf {
    let mut out = base.to_path_buf();
    for component in rel.components() {
        match component {
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Whether a bind-mount `source` is a *relative* path that escapes the staged
/// project dir (so it would be missing from the rsync'd copy on the login node).
/// Absolute sources and still-interpolated (`${...}`) sources are left alone:
/// the former are typically cluster paths (workspace/scratch) outside the staged
/// tree by design, the latter cannot be judged without the runtime environment.
fn volume_source_escapes_stage(source: &str, base: &Path, project_dir: &Path) -> bool {
    let source = source.trim();
    if source.is_empty() || source.contains('$') {
        return false;
    }
    let path = Path::new(source);
    if path.is_absolute() {
        return false;
    }
    !lexical_join(base, path).starts_with(project_dir)
}

/// Warns when any service bind-mount uses a relative source that escapes the
/// staged project dir. Advisory only: a spec-load failure is ignored here because
/// the login-node delegation performs the authoritative validation.
fn warn_volumes_outside_stage(
    compose_files: &[PathBuf],
    interpolation_vars: &std::collections::BTreeMap<String, String>,
    project_dir: &Path,
) {
    let Some(compose_file) = compose_files.first() else {
        return;
    };
    let Ok(spec) = hpc_compose::spec::ComposeSpec::load_many_with_interpolation_vars(
        compose_files,
        interpolation_vars,
    ) else {
        return;
    };
    let base = compose_file.parent().unwrap_or(project_dir);
    let mut offenders = Vec::new();
    for (service_name, service) in &spec.services {
        for volume in &service.volumes {
            let source = volume.split(':').next().unwrap_or("");
            if volume_source_escapes_stage(source, base, project_dir) {
                offenders.push(format!("{service_name}: {}", source.trim()));
            }
        }
    }
    if !offenders.is_empty() {
        hpc_compose::diagnostics::warn(format!(
            "relative bind-mount source(s) escape the staged project '{}' and will be missing on the login node: {}. Move them under the project root, stage from the repo root, or mount an absolute cluster path instead.",
            project_dir.display(),
            offenders.join(", ")
        ));
    }
}

/// Number of `[n/N]` phases `up --remote` reports.
const REMOTE_UP_STEPS: usize = 4;

/// Runs the live project sync. rsync's own output (progress or stats) never
/// reaches stdout, which belongs to the delegated command's results.
fn run_live_rsync(
    rsync_bin: &str,
    args: &[String],
    progress: RsyncProgress,
    style: &StyleContext,
) -> Result<std::process::ExitStatus> {
    const RSYNC_FAILED: &str = "failed to run rsync (is rsync installed on this host?)";
    match progress {
        RsyncProgress::None | RsyncProgress::Live => Command::new(rsync_bin)
            .args(args)
            .stdout(Stdio::from(io::stderr()))
            .status()
            .context(RSYNC_FAILED),
        RsyncProgress::Stats => {
            let spinner = ProgressReporter::interactive(true)
                .then(|| ProgressReporter::new(true).start("transferring files"));
            let output = Command::new(rsync_bin)
                .args(args)
                .stdin(Stdio::null())
                .stderr(Stdio::inherit())
                .output();
            if let Some(spinner) = spinner {
                spinner.clear();
            }
            let output = output.context(RSYNC_FAILED)?;
            if output.status.success()
                && let Some(summary) =
                    summarize_rsync_stats(&String::from_utf8_lossy(&output.stdout))
            {
                eprintln!("      {}", style.muted(&summary));
            }
            Ok(output.status)
        }
    }
}

pub(crate) fn remote_up(
    context: &ResolvedContext,
    remote_flag: &str,
    local: bool,
    options: RemoteUpOptions,
) -> Result<()> {
    if local {
        return Err(crate::exit::UsageError::new(
            "up --remote cannot be combined with --local: --local launches on this host, \
             --remote delegates submission to the login node",
        )
        .into());
    }

    let bare_host = resolve_remote_host(remote_flag, context.login_host.as_deref())?;
    let env_user = env::var(REMOTE_USER_ENV).ok();
    let host = apply_login_user(
        &bare_host,
        context.login_user.as_deref(),
        env_user.as_deref(),
    );
    validate_remote_destination(&host)?;
    let compose_files = context.effective_compose_files();
    let compose_file = compose_files[0].clone();
    let project_dir = remote_stage_root(context, &compose_file)?;
    // Warn when only a compose subdir is staged: without a repo-root
    // .hpc-compose/settings.toml the source tree above the compose file is hidden
    // from the remote job (a common --remote pitfall).
    let quiet = options.quiet;
    if context.settings_base_dir.is_none() && !quiet {
        let repo_root = repo_root_or_cwd(&project_dir);
        if repo_root != project_dir {
            eprintln!(
                "{}",
                StyleContext::stderr().muted(&format!(
                    "  note: staging only '{}'; add a repo-root .hpc-compose/settings.toml \
                     to stage the whole repo",
                    project_dir.display()
                ))
            );
        }
    }
    warn_volumes_outside_stage(&compose_files, &context.interpolation_vars, &project_dir);
    let spec_rels = stage_relative_compose_files(&compose_files, &project_dir)?;
    let global_flags = forwarded_global_flags(context, &project_dir, options.quiet)?;
    let install_env = env::var(REMOTE_INSTALL_ENV).ok();
    let install_mode = resolve_install_mode(options.install_mode, install_env.as_deref());
    let dry_run = options.dry_run;
    let assume_yes = options.yes;
    let up_flags = forwarded_up_flags(options.clone())?;
    let stage = remote_stage_path_with_base(&project_dir, context.remote_dir.as_deref());
    ensure_control_master_dir()?;

    let extra_opts = effective_remote_ssh_opts_for_context(context)?;
    // One option set for every connection this run makes (mkdir, probe, rsync,
    // delegate): multiplexing so an OTP login node authenticates once, plus
    // RemoteCommand=none/RequestTTY=no so an interactive Host alias does not
    // hijack the non-interactive commands.
    let base_ssh_args = build_base_ssh_args(&extra_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let rsync_bin = context.binaries.rsync.value.as_str();
    let ssh_command = shell_quote::join_quoted_for_shell(
        std::iter::once(ssh_bin).chain(base_ssh_args.iter().map(String::as_str)),
    );
    let hpcignore_path = project_dir.join(".hpcignore");
    let hpcignore = hpcignore_path.exists().then_some(hpcignore_path.as_path());
    // When the spec cannot be read locally, fall back to protecting only the
    // rendered script; a sync that would then delete anything is refused
    // below rather than run without export-dir protection.
    let (protect_filters, protect_error) =
        match remote_protect_filters(context, &compose_files, &project_dir) {
            Ok(filters) => (filters, None),
            Err(err) => (
                rendered_script_protect_filter(&compose_file, &project_dir)
                    .into_iter()
                    .collect(),
                Some(err),
            ),
        };
    let json = options
        .format
        .is_some_and(|format| format == OutputFormat::Json)
        || crate::diagnostics::current_notice_format() == crate::diagnostics::NoticeFormat::Json;
    let show_progress = !quiet;
    let rsync_progress = choose_rsync_progress(
        show_progress,
        ProgressReporter::interactive(show_progress),
        || rsync_supports_info_progress2(rsync_bin),
    );
    let mut rsync_args = build_rsync_args(
        &project_dir,
        &host,
        &stage,
        &ssh_command,
        hpcignore,
        &protect_filters,
        rsync_progress,
    );
    // The deletion preview parses itemized output, so it never carries the
    // live sync's progress flags.
    let preview_args = rsync_preview_args(&build_rsync_args(
        &project_dir,
        &host,
        &stage,
        &ssh_command,
        hpcignore,
        &protect_filters,
        RsyncProgress::None,
    ));

    // Progress goes to stderr so the remote command's stdout (e.g. "Submitted
    // batch job N") stays clean for callers that parse it. Steps are plain
    // lines rather than spinners: ssh may prompt for a password or OTP, and
    // the delegated `up` streams its own progress.
    let style = StyleContext::stderr();
    let remote_step = |index: usize, label: &str| {
        if show_progress {
            eprintln!(
                "{} {label}",
                style.muted(&format!("[{index}/{REMOTE_UP_STEPS}]"))
            );
        }
    };
    if show_progress {
        eprintln!("{}", style.heading("Remote submit"));
        eprintln!("  {}    {host}", style.muted("host:"));
        eprintln!("  {}   {host}:{stage}", style.muted("stage:"));
        eprintln!("  {} {}", style.muted("syncing:"), project_dir.display());
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    // 1. Create the remote stage dir (rsync does not portably create the
    // intermediate parent), then mirror the project into it.
    remote_step(1, &format!("Connecting to {host}"));
    let mut mkdir_args = base_ssh_args.clone();
    mkdir_args.push("--".to_string());
    mkdir_args.push(host.clone());
    mkdir_args.push(format!("mkdir -p {}", shell_quote::quote(&stage)));
    let mkdir_status = Command::new(ssh_bin)
        .args(&mkdir_args)
        .status()
        .context("failed to run ssh")?;
    if !mkdir_status.success() {
        // The first ssh connection failed: the login node is unreachable, so
        // exit 3 rather than the generic 1.
        return Err(crate::exit::EnvironmentError::new(format!(
            "failed to create remote stage dir '{stage}' on {host}; check your ~/.ssh/config"
        ))
        .into());
    }

    // 2. With the ControlMaster connection already open (the mkdir prompted for
    // any OTP), probe the login node's hpc-compose and bootstrap/upgrade it
    // before the expensive rsync, so an old/missing binary fails fast and gets
    // fixed rather than surfacing a raw shell error after a multi-GB sync.
    remote_step(2, "Checking remote hpc-compose");
    let remote_bin = ensure_remote_binary(ssh_bin, &base_ssh_args, &host, install_mode, quiet)?;

    // Preview the mirror first: `--delete` removes login-node files that are
    // missing locally (e.g. results written by an earlier remote run), so any
    // deletion must be shown and confirmed before the live sync runs.
    remote_step(3, &format!("Syncing project to {host}:{stage}"));
    let preview = Command::new(rsync_bin)
        .args(&preview_args)
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .context("failed to run rsync (is rsync installed on this host?)")?;
    if !preview.status.success() {
        return Err(crate::exit::EnvironmentError::new(format!(
            "rsync preview to {host} failed; check the destination and your ~/.ssh/config"
        ))
        .into());
    }
    let deletions = parse_rsync_deletions(&String::from_utf8_lossy(&preview.stdout));
    if deletions.is_empty() {
        // Nothing to delete was previewed, so the live sync runs without
        // `--delete`: a file a running job writes into the stage between the
        // preview and the transfer can never be removed unprompted.
        rsync_args = without_rsync_delete(rsync_args);
    } else {
        if let Some(err) = protect_error {
            return Err(err.context(format!(
                "refusing a deleting sync to {host}:{stage}: the remote x-slurm.artifacts.export_dir \
                 could not be resolved, so exported results there cannot be protected from rsync \
                 --delete; fix the spec locally or list remote-only paths in .hpcignore"
            )));
        }
        crate::commands::confirm::confirm_destructive_action_with_details(
            "remote sync will delete files on the login node that do not exist locally",
            &remote_deletion_details(&host, &stage, &deletions),
            assume_yes,
        )?;
    }

    let rsync_status = run_live_rsync(rsync_bin, &rsync_args, rsync_progress, &style)?;
    if !rsync_status.success() {
        // The transport to the login node failed: exit 3.
        return Err(crate::exit::EnvironmentError::new(format!(
            "rsync to {host} failed; check the destination and your ~/.ssh/config"
        ))
        .into());
    }

    // 3. Delegate to the login node's hpc-compose, streaming output back.
    let remote_command =
        build_remote_command_many(&remote_bin, &stage, &spec_rels, &global_flags, &up_flags);
    remote_step(4, &format!("Running up on {host}"));
    if show_progress {
        eprintln!(
            "{}",
            style.muted(&format!("      ssh {host} '{remote_command}'"))
        );
    }
    let mut ssh_args = base_ssh_args.clone();
    ssh_args.push("--".to_string());
    ssh_args.push(host.clone());
    ssh_args.push(remote_command);
    let (ssh_status, submitted_job_id) = run_delegate_capturing_job_id(ssh_bin, &ssh_args)?;
    match child_status_result(
        ssh_status,
        "remote hpc-compose up was terminated by a signal",
    ) {
        Ok(()) => {
            // A real submission produced a Slurm job id above; point the user at
            // the remote-aware follow-ups so they do not need to know the internal
            // remote staging paths. Skipped for dry runs (no job was submitted).
            if !dry_run && show_progress && !json {
                let compose_displays = context
                    .effective_compose_files()
                    .iter()
                    .map(|path| display_compose_path(path))
                    .collect::<Vec<_>>();
                eprintln!(
                    "{}",
                    StyleContext::stderr().muted(&remote_followup_hints(
                        &host,
                        &compose_displays,
                        context.selected_profile.as_deref(),
                        submitted_job_id.as_deref(),
                    ))
                );
            }
            Ok(())
        }
        Err(err) => Err(err),
    }
}

/// Best-effort display path for a compose file in follow-up hints: relative to
/// the current directory when possible (so it is copy-pasteable), else absolute.
fn display_compose_path(compose_file: &Path) -> String {
    std::env::current_dir()
        .ok()
        .and_then(|cwd| compose_file.strip_prefix(&cwd).ok().map(Path::to_path_buf))
        .unwrap_or_else(|| compose_file.to_path_buf())
        .display()
        .to_string()
}

/// The remote-aware follow-up command hints shown after `up --remote`, so the
/// metrics/logs/artifacts workflow stays laptop-native instead of requiring an
/// SSH into the remote staged checkout.
fn remote_followup_hints(
    host: &str,
    compose_displays: &[String],
    profile: Option<&str>,
    job_id: Option<&str>,
) -> String {
    // The real id when we captured it (copy-pasteable); otherwise a placeholder
    // the user fills from the `Submitted batch job N` line above.
    let target = job_id.unwrap_or("<job-id>");
    let hint_ctx = crate::output::HintContext {
        remote: Some(host.to_string()),
        files: compose_displays.to_vec(),
        profile: profile.map(ToOwned::to_owned),
        archive_root: None,
    };
    let line = |cmd: &str| {
        let formatted = hint_ctx.format_command_posix(cmd, Some(target), &[]);
        if cmd.len() < 6 {
            let prefix = format!("hpc-compose {cmd}");
            let padded = format!("hpc-compose {cmd:<6}");
            format!("  {}", formatted.replacen(&prefix, &padded, 1))
        } else {
            format!("  {formatted}")
        }
    };
    format!(
        "Next (run these from your laptop):\n{}\n{}\n{}\n{}\nStop the job:\n{}",
        line("status"),
        line("stats"),
        line("logs"),
        line("pull"),
        line("cancel"),
    )
}

struct RemoteSessionTarget {
    profile: Option<String>,
    login_host: String,
    ssh_bin: String,
    extra_opts: Vec<String>,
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
        let mut targets = Vec::new();
        if let Some(settings_path) = settings_path
            && let Some(settings) = hpc_compose::context::load_settings_if_exists(&settings_path)?
        {
            let default_ssh = settings.defaults.binaries.ssh.as_deref().unwrap_or("ssh");
            for (profile_name, profile) in &settings.profiles {
                let Some(raw_host) = profile
                    .login_host
                    .as_deref()
                    .or(settings.defaults.login_host.as_deref())
                    .filter(|h| !h.trim().is_empty())
                else {
                    continue;
                };
                let login_user = profile
                    .login_user
                    .as_deref()
                    .or(settings.defaults.login_user.as_deref());
                let login_host = apply_login_user(raw_host, login_user, env_user.as_deref());
                validate_remote_destination(&login_host)?;
                let ssh_bin = profile
                    .binaries
                    .ssh
                    .as_deref()
                    .unwrap_or(default_ssh)
                    .to_string();
                let mut extra_opts = env_extra_opts.clone();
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
        }
        return Ok(targets);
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
                    hpc_compose::job::FreshnessLevel::Live,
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
                                hpc_compose::job::FreshnessLevel::AuthRequired,
                                Some(cmd),
                            )
                        }
                        other => (
                            other.to_string(),
                            hpc_compose::job::FreshnessLevel::Offline,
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
        if info_before.socket_present
            && info_before.is_unix_socket
            && check_err.stale_socket
            && let Some(path) = info_before.socket_path.as_ref()
        {
            stale_socket_removed = fs::remove_file(path).is_ok();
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
    use hpc_compose::context::{
        ResolveRequest, Settings, SettingsProfile, resolve, write_settings,
    };

    fn remote_options() -> RemoteUpOptions {
        RemoteUpOptions {
            keep_failed_prep: false,
            skip_prepare: false,
            force_rebuild: false,
            no_preflight: false,
            allow_resume_changes: false,
            resume_diff_only: false,
            dry_run: false,
            detach: false,
            format: None,
            print_endpoints: false,
            watch_mode: WatchMode::Auto,
            hold_on_exit: HoldOnExit::Failure,
            quiet: false,
            install_mode: RemoteInstallMode::Auto,
            metrics_overrides: MetricsOverrides::default(),
            prepare_verbose: false,
            yes: false,
            parent_job: None,
            relation: crate::cli::LineageRelationArg::Rerun,
        }
    }

    #[test]
    fn resolve_remote_host_prefers_flag_over_login_host() {
        assert_eq!(
            resolve_remote_host("login01", Some("default-login")).unwrap(),
            "login01"
        );
    }

    #[test]
    fn resolve_remote_host_falls_back_to_login_host() {
        assert_eq!(
            resolve_remote_host("", Some("default-login")).unwrap(),
            "default-login"
        );
        assert_eq!(
            resolve_remote_host("  ", Some("default-login")).unwrap(),
            "default-login"
        );
    }

    #[test]
    fn resolve_remote_host_errors_when_no_destination() {
        let err = resolve_remote_host("", None).unwrap_err().to_string();
        assert!(err.contains("--remote=<host>"));
        assert!(err.contains("login_host"));
        assert!(resolve_remote_host("", Some("   ")).is_err());
    }

    #[test]
    fn resolve_remote_host_rejects_values_that_are_not_safe_ssh_operands() {
        for destination in [
            "-oProxyCommand=touch /tmp/pwned",
            "user@-oProxyCommand=touch",
            "login node",
            "login\nnode",
            "host/path",
            r"host\path",
            "user@@host",
            "@host",
            "user@",
            "host:2222",
            "[localhost]",
            "[]",
        ] {
            assert!(
                resolve_remote_host(destination, None).is_err(),
                "destination {destination:?} must be rejected before ssh/rsync"
            );
            assert!(
                resolve_remote_host("", Some(destination)).is_err(),
                "configured destination {destination:?} must be rejected before ssh/rsync"
            );
        }
    }

    #[test]
    fn resolve_remote_host_accepts_host_user_and_bracketed_ipv6_operands() {
        for destination in [
            "login01",
            "login-alias.example",
            "nicolas@login01",
            "[2001:db8::1]",
            "nicolas@[fe80::1%en0]",
        ] {
            assert_eq!(resolve_remote_host(destination, None).unwrap(), destination);
        }
    }

    #[test]
    fn remote_stage_path_sanitizes_the_project_name() {
        let stage = remote_stage_path(Path::new("/home/me/my proj!"));
        let suffix = stage
            .strip_prefix(".hpc-compose-remote/my-proj--")
            .expect("sanitized basename prefix");
        assert_eq!(suffix.len(), 12, "stage: {stage}");
        assert!(suffix.chars().all(|c| c.is_ascii_hexdigit()), "{stage}");
        assert!(
            remote_stage_path(Path::new("/home/me/specs"))
                .starts_with(".hpc-compose-remote/specs-")
        );
        // Deterministic so repeated runs reuse the same stage.
        assert_eq!(
            remote_stage_path(Path::new("/home/me/specs")),
            remote_stage_path(Path::new("/home/me/specs"))
        );
    }

    #[test]
    fn remote_stage_path_separates_projects_sharing_a_basename() {
        let a = remote_stage_path(Path::new("/a/app"));
        let b = remote_stage_path(Path::new("/b/app"));
        assert!(a.starts_with(".hpc-compose-remote/app-"), "{a}");
        assert!(b.starts_with(".hpc-compose-remote/app-"), "{b}");
        assert_ne!(a, b, "same basename must not share a --delete stage");
    }

    #[test]
    fn parse_rsync_deletions_reads_itemized_deleting_lines() {
        let stdout = "\
*deleting   results/12345/metrics.json
*deleting   old dir/
<f+++++++++ compose.yaml
cd+++++++++ src/
*deleting\x20\x20\x20
";
        assert_eq!(
            parse_rsync_deletions(stdout),
            vec!["results/12345/metrics.json", "old dir/"]
        );
        assert!(parse_rsync_deletions("<f.st...... compose.yaml\n").is_empty());
    }

    #[test]
    fn rsync_preview_args_insert_dry_run_before_operands() {
        let live = build_rsync_args(
            Path::new("/p"),
            "h",
            "s",
            "ssh",
            None,
            &[],
            RsyncProgress::None,
        );
        let preview = rsync_preview_args(&live);
        let separator = preview.iter().position(|arg| arg == "--").expect("--");
        assert!(preview[..separator].contains(&"--dry-run".to_string()));
        assert!(preview[..separator].contains(&"--itemize-changes".to_string()));
        assert!(preview[..separator].contains(&"--delete".to_string()));
        assert_eq!(&preview[separator..], &live[live.len() - 3..]);
    }

    #[test]
    fn remote_deletion_details_cap_listed_paths() {
        let deletions = (0..25).map(|i| format!("f{i}")).collect::<Vec<_>>();
        let details =
            remote_deletion_details("login01", ".hpc-compose-remote/app-abc123", &deletions);
        assert!(
            details
                .iter()
                .any(|d| d.contains("will delete: 25 path(s)"))
        );
        assert!(
            details
                .iter()
                .any(|d| d == "will delete: .hpc-compose-remote/app-abc123/f0")
        );
        assert!(!details.iter().any(|d| d.ends_with("/f20")));
        assert!(details.iter().any(|d| d == "... and 5 more"));
    }

    #[test]
    fn export_dir_protect_prefix_keeps_static_relative_parent() {
        let project = Path::new("/home/me/proj");
        let compose_dir = Path::new("/home/me/proj/specs");
        assert_eq!(
            export_dir_protect_prefix("./results/${SLURM_JOB_ID}", project, project).as_deref(),
            Some("results")
        );
        assert_eq!(
            export_dir_protect_prefix("out/runs", compose_dir, project).as_deref(),
            Some("specs/out/runs")
        );
        assert_eq!(
            export_dir_protect_prefix("../results", compose_dir, project).as_deref(),
            Some("results")
        );
        // Absolute, escaping, fully templated, or project-root dirs are skipped.
        assert_eq!(
            export_dir_protect_prefix("/shared/results", project, project),
            None
        );
        assert_eq!(
            export_dir_protect_prefix("../../elsewhere", compose_dir, project),
            None
        );
        assert_eq!(
            export_dir_protect_prefix("${OUT}/x", project, project),
            None
        );
        assert_eq!(export_dir_protect_prefix("./", project, project), None);
    }

    #[test]
    fn remote_protect_filters_cover_export_dir_and_rendered_script() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let project = tmpdir.path();
        let compose = project.join("compose.yaml");
        fs::write(
            &compose,
            "services:\n  app:\n    image: redis:7\nx-slurm:\n  artifacts:\n    export_dir: ./results/${SLURM_JOB_ID}\n    paths:\n      - /hpc-compose/job/metrics/**\n",
        )
        .expect("compose");
        let context = resolve(&ResolveRequest {
            cwd: project.to_path_buf(),
            compose_file_override: Some(compose.clone()),
            ..ResolveRequest::default()
        })
        .expect("resolve context");
        let filters = remote_protect_filters(&context, std::slice::from_ref(&compose), project)
            .expect("filters");
        assert!(
            filters.contains(&"--filter=P /results/".to_string()),
            "{filters:?}"
        );
        assert!(
            filters.contains(&"--filter=P /results/**".to_string()),
            "{filters:?}"
        );
        assert!(
            filters.contains(&"--filter=P /hpc-compose.sbatch".to_string()),
            "{filters:?}"
        );
        let args = build_rsync_args(
            project,
            "h",
            "s",
            "ssh",
            None,
            &filters,
            RsyncProgress::None,
        );
        let separator = args.iter().position(|arg| arg == "--").expect("--");
        assert!(args[..separator].contains(&"--filter=P /results/**".to_string()));
    }

    #[test]
    fn remote_followup_target_names_login_node_and_stage_for_confirmation() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let project = tmpdir.path();
        let compose = project.join("compose.yaml");
        fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
        let context = resolve(&ResolveRequest {
            cwd: project.to_path_buf(),
            compose_file_override: Some(compose.clone()),
            ..ResolveRequest::default()
        })
        .expect("resolve context");

        // Resolved before any prompt, so the confirmation shows exactly the
        // host and stage the delegated cancel/down will touch.
        let target =
            RemoteFollowupTarget::resolve(&context, "alice@login.example").expect("target");
        let stage = remote_stage_path(&remote_stage_root(&context, &compose).expect("stage root"));
        assert_eq!(
            target.confirmation_details(),
            vec![
                "login node: alice@login.example".to_string(),
                format!("stage: alice@login.example:{stage}"),
            ]
        );
        // An unusable destination fails during resolution, before prompting.
        assert!(RemoteFollowupTarget::resolve(&context, "-oProxyCommand=evil").is_err());
    }

    #[test]
    fn remote_protect_filters_use_context_vars_and_protect_every_ancestor() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let project = tmpdir.path();
        let compose = project.join("compose.yaml");
        fs::write(
            &compose,
            "services:\n  app:\n    image: redis:7\nx-slurm:\n  artifacts:\n    export_dir: ./${OUT_ROOT}/${SLURM_JOB_ID}\n    paths:\n      - /hpc-compose/job/metrics/**\n",
        )
        .expect("compose");
        let mut context = resolve(&ResolveRequest {
            cwd: project.to_path_buf(),
            compose_file_override: Some(compose.clone()),
            ..ResolveRequest::default()
        })
        .expect("resolve context");
        context
            .interpolation_vars
            .insert("OUT_ROOT".to_string(), "out/run[1]".to_string());
        let filters = remote_protect_filters(&context, std::slice::from_ref(&compose), project)
            .expect("filters");
        // Each ancestor is protected so rsync never offers `*deleting out/`;
        // wildcard rules escape the literal `[`/`]` in the directory name.
        assert_eq!(
            filters,
            vec![
                "--filter=P /out/",
                "--filter=P /out/run\\[1\\]/",
                "--filter=P /out/run\\[1\\]/**",
                "--filter=P /hpc-compose.sbatch",
            ],
        );
        assert_eq!(
            rsync_protect_rule(&["a\\b", "c"], "/"),
            "--filter=P /a\\b/c/",
            "a pattern without wildcards keeps backslashes literal"
        );
        assert_eq!(
            rsync_protect_rule(&["a\\b", "x*y?"], "/**"),
            "--filter=P /a\\\\b/x\\*y\\?/**"
        );

        // A spec that cannot be loaded is an error, never silently unprotected.
        fs::write(&compose, "services: [\n").expect("broken compose");
        assert!(remote_protect_filters(&context, std::slice::from_ref(&compose), project).is_err());
        assert_eq!(
            rendered_script_protect_filter(&compose, project).as_deref(),
            Some("--filter=P /hpc-compose.sbatch")
        );
    }

    #[test]
    fn live_rsync_without_previewed_deletions_drops_delete_before_operands() {
        let live = build_rsync_args(
            Path::new("/p/--delete"),
            "h",
            "s",
            "ssh",
            None,
            &[],
            RsyncProgress::None,
        );
        assert!(live.contains(&"--delete".to_string()));
        let safe = without_rsync_delete(live.clone());
        let separator = safe.iter().position(|arg| arg == "--").expect("--");
        assert!(!safe[..separator].contains(&"--delete".to_string()));
        assert_eq!(&safe[separator..], &live[live.len() - 3..]);
        assert_eq!(safe.len(), live.len() - 1);
    }

    #[test]
    fn forwarded_flags_force_line_mode_unless_detached() {
        assert_eq!(
            forwarded_up_flags(remote_options()).unwrap(),
            vec!["--watch-mode", "line"]
        );
        assert_eq!(
            forwarded_up_flags(RemoteUpOptions {
                detach: true,
                ..remote_options()
            })
            .unwrap(),
            vec!["--detach"]
        );
        assert_eq!(
            forwarded_up_flags(RemoteUpOptions {
                dry_run: true,
                no_preflight: true,
                ..remote_options()
            })
            .unwrap(),
            vec!["--no-preflight", "--dry-run", "--watch-mode", "line"]
        );
    }

    #[test]
    fn forwarded_flags_preserve_behavioral_up_options() {
        let flags = forwarded_up_flags(RemoteUpOptions {
            keep_failed_prep: true,
            skip_prepare: true,
            force_rebuild: true,
            no_preflight: true,
            allow_resume_changes: true,
            resume_diff_only: true,
            dry_run: true,
            detach: true,
            format: Some(OutputFormat::Json),
            print_endpoints: true,
            watch_mode: WatchMode::Line,
            hold_on_exit: HoldOnExit::Always,
            quiet: false,
            install_mode: RemoteInstallMode::Auto,
            metrics_overrides: MetricsOverrides::default(),
            prepare_verbose: false,
            yes: true,
            parent_job: None,
            relation: crate::cli::LineageRelationArg::Rerun,
        })
        .unwrap();
        assert_eq!(
            flags,
            vec![
                "--keep-failed-prep",
                "--skip-prepare",
                "--force-rebuild",
                "--no-preflight",
                "--allow-resume-changes",
                "--resume-diff-only",
                "--dry-run",
                "--detach",
                "--format",
                "json",
                "--print-endpoints",
                "--watch-mode",
                "line",
                "--hold-on-exit",
                "always",
            ]
        );
    }

    fn remote_opts_with_metrics(metrics: MetricsOverrides) -> RemoteUpOptions {
        RemoteUpOptions {
            keep_failed_prep: false,
            skip_prepare: false,
            force_rebuild: false,
            no_preflight: false,
            allow_resume_changes: false,
            resume_diff_only: false,
            dry_run: false,
            detach: false,
            format: None,
            print_endpoints: false,
            watch_mode: WatchMode::Line,
            hold_on_exit: HoldOnExit::Always,
            quiet: false,
            install_mode: RemoteInstallMode::Auto,
            metrics_overrides: metrics,
            prepare_verbose: false,
            yes: false,
            parent_job: None,
            relation: crate::cli::LineageRelationArg::Rerun,
        }
    }

    #[test]
    fn forwarded_up_flags_forwards_metrics_overrides() {
        // --no-metrics forwards through up --remote.
        let disabled = forwarded_up_flags(remote_opts_with_metrics(MetricsOverrides {
            disable: true,
            ..Default::default()
        }))
        .unwrap();
        assert!(disabled.iter().any(|flag| flag == "--no-metrics"));
        assert!(!disabled.iter().any(|flag| flag == "--metrics-interval"));

        // --metrics-interval N forwards the interval as a separate argument.
        let interval = forwarded_up_flags(remote_opts_with_metrics(MetricsOverrides {
            disable: false,
            interval_seconds: Some(2),
        }))
        .unwrap();
        let position = interval
            .iter()
            .position(|flag| flag == "--metrics-interval")
            .expect("interval flag forwarded");
        assert_eq!(interval.get(position + 1).map(String::as_str), Some("2"));
        assert!(!interval.iter().any(|flag| flag == "--no-metrics"));

        // Default overrides forward neither flag.
        let none =
            forwarded_up_flags(remote_opts_with_metrics(MetricsOverrides::default())).unwrap();
        assert!(!none.iter().any(|flag| flag == "--no-metrics"));
        assert!(!none.iter().any(|flag| flag == "--metrics-interval"));
    }

    #[test]
    fn forwarded_up_flags_forwards_prepare_verbose() {
        let on = forwarded_up_flags(RemoteUpOptions {
            prepare_verbose: true,
            ..remote_options()
        })
        .unwrap();
        assert!(on.iter().any(|flag| flag == "--prepare-verbose"));
        // Off by default, so a normal remote run does not enable it.
        let off = forwarded_up_flags(remote_options()).unwrap();
        assert!(!off.iter().any(|flag| flag == "--prepare-verbose"));
    }

    #[test]
    fn forwarded_flags_reject_tui_remote_watch() {
        let err = forwarded_up_flags(RemoteUpOptions {
            watch_mode: WatchMode::Tui,
            ..remote_options()
        })
        .unwrap_err()
        .to_string();
        assert!(err.contains("--watch-mode tui"));
    }

    #[test]
    fn remote_stage_root_and_globals_preserve_project_settings_context() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path();
        fs::create_dir_all(root.join(".hpc-compose")).expect("settings dir");
        fs::create_dir_all(root.join("configs")).expect("configs dir");
        fs::write(root.join("configs/app.yaml"), "name: demo\nservices: {}\n").expect("compose");

        let mut settings = Settings {
            default_profile: Some("gpu".to_string()),
            ..Settings::default()
        };
        settings
            .profiles
            .insert("gpu".to_string(), SettingsProfile::default());
        write_settings(&root.join(".hpc-compose/settings.toml"), &settings).expect("settings");

        let context = resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            compose_file_override: Some(root.join("configs/app.yaml")),
            ..ResolveRequest::default()
        })
        .expect("resolve context");
        let stage_root = remote_stage_root(&context, &context.compose_file.value).unwrap();
        assert_eq!(stage_root, root);
        assert_eq!(
            context
                .compose_file
                .value
                .strip_prefix(&stage_root)
                .unwrap()
                .to_string_lossy(),
            "configs/app.yaml"
        );
        assert_eq!(
            forwarded_global_flags(&context, &stage_root, true).unwrap(),
            vec![
                "--quiet",
                "--settings-file",
                "'.hpc-compose/settings.toml'",
                "--profile",
                "'gpu'",
            ]
        );
    }

    #[test]
    fn build_remote_command_quotes_and_chains() {
        let cmd = build_remote_command(
            "hpc-compose",
            ".hpc-compose-remote/specs",
            "configs/hello.yaml",
            &[
                "--settings-file".to_string(),
                "'.hpc-compose/settings.toml'".to_string(),
            ],
            &[
                "--detach".to_string(),
                "--format".to_string(),
                "json".to_string(),
            ],
        );
        assert_eq!(
            cmd,
            "cd '.hpc-compose-remote/specs' && 'hpc-compose' --settings-file '.hpc-compose/settings.toml' up -f 'configs/hello.yaml' --detach --format json"
        );
    }

    #[test]
    fn build_remote_command_uses_resolved_absolute_binary() {
        let cmd = build_remote_command(
            "/home/u/.local/bin/hpc-compose",
            ".hpc-compose-remote/specs",
            "hello.yaml",
            &[],
            &["--detach".to_string()],
        );
        assert_eq!(
            cmd,
            "cd '.hpc-compose-remote/specs' && '/home/u/.local/bin/hpc-compose' up -f 'hello.yaml' --detach"
        );
    }

    #[test]
    fn apply_login_user_prepends_user_and_respects_explicit_at() {
        assert_eq!(
            apply_login_user("haicore", Some("vy3326"), None),
            "vy3326@haicore"
        );
        // env user wins over settings user
        assert_eq!(
            apply_login_user("haicore", Some("settings"), Some("envuser")),
            "envuser@haicore"
        );
        // explicit user@host is left untouched
        assert_eq!(
            apply_login_user("real@haicore", Some("vy3326"), Some("envuser")),
            "real@haicore"
        );
        // no user configured anywhere -> bare host (ssh config decides)
        assert_eq!(apply_login_user("haicore", None, None), "haicore");
        assert_eq!(apply_login_user("haicore", Some("  "), Some("")), "haicore");
    }

    #[test]
    fn parse_version_reads_version_lines_and_bare_semvers() {
        assert_eq!(parse_version("hpc-compose 0.1.49"), Some((0, 1, 49)));
        assert_eq!(parse_version("0.1.49"), Some((0, 1, 49)));
        assert_eq!(parse_version("hpc-compose 1.2.3-rc1"), Some((1, 2, 3)));
        assert_eq!(parse_version("not a version"), None);
    }

    #[test]
    fn parse_probe_candidates_handles_missing_and_resolved() {
        assert_eq!(
            parse_probe_candidates("MISSING\n"),
            Vec::<RemoteBinary>::new()
        );
        assert_eq!(parse_probe_candidates("   \n"), Vec::<RemoteBinary>::new());
        let candidates =
            parse_probe_candidates("/home/u/.local/bin/hpc-compose\thpc-compose 0.1.49\n");
        let resolved = candidates.first().expect("resolved");
        assert_eq!(resolved.path, "/home/u/.local/bin/hpc-compose");
        assert_eq!(resolved.version, Some((0, 1, 49)));
        // path present but unparsable version
        let candidates = parse_probe_candidates("/bin/hpc-compose\tgarbage");
        let unknown = candidates.first().expect("present");
        assert_eq!(unknown.version, None);
    }

    #[test]
    fn select_probe_candidate_uses_installed_binary_when_path_candidate_is_old() {
        let selected = select_probe_candidate(
            "/usr/bin/hpc-compose\thpc-compose 0.1.40\n\
             /home/u/.local/bin/hpc-compose\thpc-compose 0.1.49\n",
            (0, 1, 49),
        )
        .expect("selected");

        assert_eq!(selected.path, "/home/u/.local/bin/hpc-compose");
        assert_eq!(selected.version, Some((0, 1, 49)));
    }

    #[test]
    fn select_probe_candidate_reports_first_candidate_when_none_are_new_enough() {
        let selected = select_probe_candidate(
            "/usr/bin/hpc-compose\thpc-compose 0.1.40\n\
             /home/u/.local/bin/hpc-compose\thpc-compose 0.1.45\n",
            (0, 1, 49),
        )
        .expect("selected");

        assert_eq!(selected.path, "/usr/bin/hpc-compose");
        assert_eq!(selected.version, Some((0, 1, 40)));
    }

    #[cfg(unix)]
    #[test]
    fn probe_command_reports_path_and_install_dir_candidates() {
        use std::os::unix::fs::PermissionsExt;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path_dir = tmpdir.path().join("path-bin");
        let home = tmpdir.path().join("home");
        let install_dir = home.join(".local/bin");
        fs::create_dir_all(&path_dir).expect("path bin");
        fs::create_dir_all(&install_dir).expect("install bin");

        let write_binary = |path: &Path, version: &str| {
            fs::write(path, format!("#!/bin/sh\necho 'hpc-compose {version}'\n"))
                .expect("write fake hpc-compose");
            fs::set_permissions(path, fs::Permissions::from_mode(0o755))
                .expect("chmod fake binary");
        };
        write_binary(&path_dir.join("hpc-compose"), "0.1.40");
        write_binary(&install_dir.join("hpc-compose"), "0.1.49");

        let output = Command::new("/bin/sh")
            .arg("-c")
            .arg(build_probe_command(ProbePreference::PathFirst))
            .env("HOME", &home)
            .env("PATH", &path_dir)
            .env_remove("HPC_COMPOSE_INSTALL_DIR")
            .output()
            .expect("run probe");
        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
        let candidates = parse_probe_candidates(&stdout);
        assert_eq!(candidates.len(), 2, "probe stdout was {stdout:?}");

        let selected = select_probe_candidate(&stdout, (0, 1, 49)).expect("selected");
        assert_eq!(
            selected.path,
            install_dir.join("hpc-compose").display().to_string()
        );
        assert_eq!(selected.version, Some((0, 1, 49)));
    }

    #[test]
    fn resolve_install_mode_env_overrides_flag() {
        assert_eq!(
            resolve_install_mode(RemoteInstallMode::Auto, Some("never")),
            RemoteInstallMode::Never
        );
        assert_eq!(
            resolve_install_mode(RemoteInstallMode::Never, Some(" FORCE ")),
            RemoteInstallMode::Force
        );
        assert_eq!(
            resolve_install_mode(RemoteInstallMode::Force, Some("bogus")),
            RemoteInstallMode::Force
        );
        assert_eq!(
            resolve_install_mode(RemoteInstallMode::Auto, None),
            RemoteInstallMode::Auto
        );
    }

    #[test]
    fn remote_binary_action_decides_per_mode() {
        let required = (0, 1, 49);
        let ok = RemoteBinary {
            path: "/bin/hpc-compose".to_string(),
            version: Some((0, 1, 49)),
        };
        let old = RemoteBinary {
            path: "/bin/hpc-compose".to_string(),
            version: Some((0, 1, 40)),
        };
        // auto
        assert_eq!(
            remote_binary_action(RemoteInstallMode::Auto, Some(&ok), required).unwrap(),
            RemoteAction::Use
        );
        assert_eq!(
            remote_binary_action(RemoteInstallMode::Auto, Some(&old), required).unwrap(),
            RemoteAction::Install
        );
        assert_eq!(
            remote_binary_action(RemoteInstallMode::Auto, None, required).unwrap(),
            RemoteAction::Install
        );
        // force always installs
        assert_eq!(
            remote_binary_action(RemoteInstallMode::Force, Some(&ok), required).unwrap(),
            RemoteAction::Install
        );
        // never: use if adequate, else error
        assert_eq!(
            remote_binary_action(RemoteInstallMode::Never, Some(&ok), required).unwrap(),
            RemoteAction::Use
        );
        assert!(remote_binary_action(RemoteInstallMode::Never, Some(&old), required).is_err());
        assert!(remote_binary_action(RemoteInstallMode::Never, None, required).is_err());
    }

    #[test]
    fn post_install_too_old_only_flags_known_older_versions() {
        let required = (0, 1, 49);
        // A known-older install is rejected (fail hard instead of delegating).
        assert!(post_install_too_old(Some((0, 1, 40)), required));
        // Equal or newer is accepted.
        assert!(!post_install_too_old(Some((0, 1, 49)), required));
        assert!(!post_install_too_old(Some((0, 2, 0)), required));
        // Unparseable version is allowed through (cannot prove it is too old).
        assert!(!post_install_too_old(None, required));
    }

    #[test]
    fn remote_followup_hints_substitute_real_job_id_or_placeholder() {
        // A captured job id is embedded so the hints are copy-pasteable.
        let with_id = remote_followup_hints(
            "vy3326@haicore.scc.kit.edu",
            &["hpc/uv.hpc-compose.yaml".to_string()],
            None,
            Some("1653779"),
        );
        assert!(with_id.contains(
            "hpc-compose stats  --remote=vy3326@haicore.scc.kit.edu -f hpc/uv.hpc-compose.yaml --job-id 1653779"
        ));
        // All follow-up commands, plus the stop line, are advertised.
        assert!(with_id.contains(
            "Stop the job:\n  hpc-compose cancel --remote=vy3326@haicore.scc.kit.edu -f hpc/uv.hpc-compose.yaml --job-id 1653779"
        ));
        for cmd in ["status", "stats", "logs", "pull", "cancel"] {
            assert!(
                with_id.contains(&format!("hpc-compose {cmd}")),
                "missing {cmd} hint"
            );
        }
        // Overlays and profile are preserved verbatim.
        let with_overlays = remote_followup_hints(
            "login01",
            &["base.yaml".to_string(), "haicore.yaml".to_string()],
            Some("haicore"),
            Some("42"),
        );
        assert!(with_overlays.contains(
            "hpc-compose status --remote=login01 -f base.yaml -f haicore.yaml --profile haicore --job-id 42"
        ));
        // With no captured id, fall back to a fillable placeholder.
        let placeholder = remote_followup_hints("host", &["c.yaml".to_string()], None, None);
        assert!(placeholder.contains("--job-id <job-id>"));
    }

    #[cfg(unix)]
    #[test]
    fn delegated_output_captures_owned_job_id_from_first_valid_line() {
        use std::os::unix::fs::PermissionsExt;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let fake_ssh = tmpdir.path().join("fake-ssh");
        fs::write(
            &fake_ssh,
            "#!/bin/sh\nprintf '%s\\n' 'Submitted batch job nope' 'Submitted batch job 1653779 (cluster)' 'Submitted batch job 42'\n",
        )
        .expect("write fake ssh");
        fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod fake ssh");

        let (status, job_id) =
            run_delegate_capturing_job_id(fake_ssh.to_str().expect("fake ssh path"), &[])
                .expect("capture delegated output");

        assert!(status.success());
        assert_eq!(job_id.as_deref(), Some("1653779"));
    }

    #[test]
    fn delegated_job_id_reads_result_line_and_legacy_marker() {
        for (line, expected) in [
            ("✓ Job 4242 submitted  (2 services)", Some("4242")),
            ("+ Job 4242 submitted  (1 service)", Some("4242")),
            ("Job 77 submitted", Some("77")),
            (
                "\u{1b}[32m✓\u{1b}[39m Job \u{1b}[1m88\u{1b}[22m submitted  \u{1b}[2m(1 service)\u{1b}[22m",
                Some("88"),
            ),
            ("Submitted batch job 991", Some("991")),
            ("  Submitted batch job 992 on cluster alpha", Some("992")),
            ("Job abc submitted", None),
            ("✓ Job 5 launched locally", None),
            ("Welcome to cluster 2026, Job 12 submitted elsewhere", None),
        ] {
            assert_eq!(
                delegated_job_id_from_line(line).as_deref(),
                expected,
                "{line:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn delegated_output_captures_job_id_from_stdout_result_or_stderr_legacy_line() {
        use std::os::unix::fs::PermissionsExt;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let write_fake = |name: &str, body: &str| {
            let path = tmpdir.path().join(name);
            fs::write(&path, body).expect("write fake ssh");
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("chmod");
            path
        };

        // Modern remote `up`: result line on stdout, raw sbatch chatter on stderr.
        let modern = write_fake(
            "fake-ssh-modern",
            "#!/bin/sh\nprintf 'Submitted batch job 4242\\n' >&2\nprintf '%s\\n' '✓ Job 4242 submitted  (1 service)'\n",
        );
        let (_, job_id) = run_delegate_capturing_job_id(modern.to_str().expect("path"), &[])
            .expect("capture modern output");
        assert_eq!(job_id.as_deref(), Some("4242"));

        // Only stderr carries an id (stdout has no result line).
        let stderr_only = write_fake(
            "fake-ssh-stderr",
            "#!/bin/sh\nprintf 'Submitted batch job 5150\\n' >&2\nprintf 'watching\\n'\n",
        );
        let (_, job_id) = run_delegate_capturing_job_id(stderr_only.to_str().expect("path"), &[])
            .expect("capture stderr output");
        assert_eq!(job_id.as_deref(), Some("5150"));
    }

    #[test]
    fn remote_followup_hints_quote_paths_with_spaces() {
        let hints = remote_followup_hints(
            "login01",
            &["my specs/app's compose.yaml".to_string()],
            None,
            Some("42"),
        );
        assert!(
            hints.contains(
                "hpc-compose status --remote=login01 -f 'my specs/app'\"'\"'s compose.yaml' --job-id 42"
            ),
            "{hints}"
        );
    }

    #[test]
    fn rewrite_followup_args_keeps_payload_after_separator_verbatim() {
        let raw = vec![
            "logs".to_string(),
            "--remote=login".to_string(),
            "--grep".to_string(),
            "x".to_string(),
            "--".to_string(),
            "-f".to_string(),
            "--yes".to_string(),
            "--remote".to_string(),
        ];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "c.yaml",
                Some("cfg/settings.toml"),
                FollowupEnvDefaults {
                    profile: Some("dev"),
                    settings_file: true,
                },
                FollowupAdjustments {
                    assume_yes: true,
                    force_line_watch: true,
                    ..FollowupAdjustments::default()
                },
            ),
            vec![
                "logs",
                "--grep",
                "x",
                "-f",
                "c.yaml",
                "--profile",
                "dev",
                "--settings-file",
                "cfg/settings.toml",
                "--watch-mode",
                "line",
                "--yes",
                "--",
                "-f",
                "--yes",
                "--remote",
            ]
        );
    }

    #[test]
    fn build_base_ssh_args_puts_user_opts_first_then_defaults() {
        let args = build_base_ssh_args(&["-o".to_string(), "ControlPersist=1h".to_string()]);
        // User opts come first so they win ssh's first-value-wins precedence.
        assert_eq!(&args[0], "-o");
        assert_eq!(&args[1], "ControlPersist=1h");
        // Interactive-alias neutralizers and multiplexing defaults are present.
        assert!(args.windows(2).any(|w| w == ["-o", "RemoteCommand=none"]));
        assert!(args.windows(2).any(|w| w == ["-o", "RequestTTY=no"]));
        assert!(args.iter().any(|a| a == "ControlMaster=auto"));
        // The user's ControlPersist precedes the hardcoded one, so it is the
        // first value ssh obtains.
        let first_persist = args
            .iter()
            .position(|a| a.starts_with("ControlPersist="))
            .expect("a ControlPersist value");
        assert_eq!(args[first_persist], "ControlPersist=1h");
    }

    #[test]
    fn rewrite_followup_args_drops_remote_and_pins_spec_path() {
        // --remote=HOST is dropped; -f is rewritten to the stage-relative path;
        // everything else is forwarded verbatim.
        let raw = vec![
            "stats".to_string(),
            "--remote=vy3326@host".to_string(),
            "-f".to_string(),
            "hpc/local-compose.yaml".to_string(),
            "--job-id".to_string(),
            "123".to_string(),
            "--format".to_string(),
            "json".to_string(),
        ];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "hpc/haicore/uv.hpc-compose.yaml",
                None,
                FollowupEnvDefaults::default(),
                FollowupAdjustments::default()
            ),
            vec![
                "stats",
                "-f",
                "hpc/haicore/uv.hpc-compose.yaml",
                "--job-id",
                "123",
                "--format",
                "json",
            ]
        );

        // Bare `--remote` (require_equals: no value token) and `--file=VALUE`; the
        // next arg must not be swallowed.
        let raw = vec![
            "logs".to_string(),
            "--remote".to_string(),
            "--file=compose.yaml".to_string(),
            "--follow".to_string(),
        ];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "compose.yaml",
                None,
                FollowupEnvDefaults::default(),
                FollowupAdjustments::default()
            ),
            vec!["logs", "-f", "compose.yaml", "--follow"]
        );

        // No -f at all: the staged spec path is appended so discovery is pinned.
        let raw = vec!["status".to_string(), "--remote=host".to_string()];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "x.yaml",
                None,
                FollowupEnvDefaults::default(),
                FollowupAdjustments::default()
            ),
            vec!["status", "-f", "x.yaml"]
        );
    }

    #[test]
    fn rewrite_followup_args_rewrites_explicit_settings_file() {
        let raw = vec![
            "--settings-file".to_string(),
            "/Users/me/project/.hpc-compose/settings.toml".to_string(),
            "stats".to_string(),
            "--remote=login".to_string(),
            "-f".to_string(),
            "/Users/me/project/compose.yaml".to_string(),
        ];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "compose.yaml",
                Some(".hpc-compose/settings.toml"),
                FollowupEnvDefaults::default(),
                FollowupAdjustments::default()
            ),
            vec![
                "--settings-file",
                ".hpc-compose/settings.toml",
                "stats",
                "-f",
                "compose.yaml",
            ]
        );

        let raw = vec![
            "logs".to_string(),
            "--settings-file=/tmp/local-settings.toml".to_string(),
            "--remote".to_string(),
        ];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "subdir/compose.yaml",
                Some("settings/cluster.toml"),
                FollowupEnvDefaults::default(),
                FollowupAdjustments::default()
            ),
            vec![
                "logs",
                "--settings-file",
                "settings/cluster.toml",
                "-f",
                "subdir/compose.yaml",
            ]
        );
    }

    #[test]
    fn rewrite_followup_args_applies_remote_parity_adjustments() {
        // cancel/down: confirmed locally, so the remote run gets --yes once.
        let raw = vec![
            "-f".to_string(),
            "/laptop/compose.yaml".to_string(),
            "cancel".to_string(),
            "--remote".to_string(),
            "--job-id".to_string(),
            "42".to_string(),
        ];
        let confirmed = FollowupAdjustments {
            assume_yes: true,
            ..FollowupAdjustments::default()
        };
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "compose.yaml",
                None,
                FollowupEnvDefaults::default(),
                confirmed.clone()
            ),
            vec!["-f", "compose.yaml", "cancel", "--job-id", "42", "--yes"]
        );
        let raw = vec!["down".to_string(), "-y".to_string(), "--remote".to_string()];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "c.yaml",
                None,
                FollowupEnvDefaults::default(),
                confirmed
            ),
            vec!["down", "-y", "-f", "c.yaml"]
        );

        // watch: an explicit mode is replaced and a missing one is pinned to line.
        let line_only = FollowupAdjustments {
            force_line_watch: true,
            ..FollowupAdjustments::default()
        };
        let raw = vec![
            "watch".to_string(),
            "--watch-mode=auto".to_string(),
            "--remote=login".to_string(),
            "-fc.yaml".to_string(),
        ];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "c.yaml",
                None,
                FollowupEnvDefaults::default(),
                line_only.clone()
            ),
            vec!["watch", "--watch-mode", "line", "-f", "c.yaml"]
        );
        let raw = vec!["watch".to_string(), "--remote".to_string()];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "c.yaml",
                None,
                FollowupEnvDefaults::default(),
                line_only
            ),
            vec!["watch", "-f", "c.yaml", "--watch-mode", "line"]
        );

        // HPC_COMPOSE_PROFILE / HPC_COMPOSE_SETTINGS_FILE do not cross SSH, so
        // they are spelled out unless the argv already names them.
        let env_defaults = FollowupEnvDefaults {
            profile: Some("dev"),
            settings_file: true,
        };
        let raw = vec!["status".to_string(), "--remote".to_string()];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "c.yaml",
                Some("cfg/settings.toml"),
                env_defaults,
                FollowupAdjustments::default()
            ),
            vec![
                "status",
                "-f",
                "c.yaml",
                "--profile",
                "dev",
                "--settings-file",
                "cfg/settings.toml"
            ]
        );
        let raw = vec![
            "--profile".to_string(),
            "prod".to_string(),
            "status".to_string(),
            "--remote".to_string(),
        ];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "c.yaml",
                None,
                env_defaults,
                FollowupAdjustments::default()
            ),
            vec!["--profile", "prod", "status", "-f", "c.yaml"]
        );
    }

    #[cfg(unix)]
    #[test]
    fn child_status_result_preserves_nonzero_exit_code() {
        use std::os::unix::process::ExitStatusExt;

        let err = child_status_result(std::process::ExitStatus::from_raw(7 << 8), "terminated")
            .unwrap_err();
        let exit = err
            .downcast_ref::<ExitCodeError>()
            .expect("exit code survives anyhow");
        assert_eq!(exit.code(), 7);
    }

    #[test]
    fn volume_source_escapes_stage_flags_relative_escapes_only() {
        let project = Path::new("/repo/sub");
        let base = Path::new("/repo/sub");
        // In-tree relative sources are fine.
        assert!(!volume_source_escapes_stage("./data", base, project));
        assert!(!volume_source_escapes_stage("data/out", base, project));
        // Relative sources that climb out of the staged subset are flagged.
        assert!(volume_source_escapes_stage("../common", base, project));
        assert!(volume_source_escapes_stage("../../outside", base, project));
        // Absolute (cluster) paths and still-interpolated sources are left alone.
        assert!(!volume_source_escapes_stage(
            "/scratch/workspace",
            base,
            project
        ));
        assert!(!volume_source_escapes_stage(
            "${WORKSPACE}/data",
            base,
            project
        ));
        assert!(!volume_source_escapes_stage("", base, project));
    }

    #[test]
    fn build_probe_and_install_commands_are_posix() {
        let probe = build_probe_command(ProbePreference::PathFirst);
        assert!(probe.contains("for c in hpc-compose \"$install_path\""));
        assert!(probe.contains("HPC_COMPOSE_INSTALL_DIR"));
        assert!(probe.contains(".local/bin"));
        assert!(probe.contains("--version"));
        assert!(!probe.contains("exit 0; fi;"));
        assert!(probe.contains("MISSING"));
        let post_install_probe = build_probe_command(ProbePreference::InstallDirFirst);
        assert!(post_install_probe.contains("for c in \"$install_path\" hpc-compose"));
        assert_eq!(
            build_install_command_for_version("https://example.test/install.sh", Some("0.3.0")),
            "curl -fsSL 'https://example.test/install.sh' | HPC_COMPOSE_VERSION=v0.3.0 sh"
        );
        assert_eq!(
            build_install_command_for_version("https://example.test/install.sh", None),
            "curl -fsSL 'https://example.test/install.sh' | sh"
        );
        // The snippet is wrapped to run under /bin/sh, not the login shell.
        assert_eq!(posix_sh("echo hi"), "/bin/sh -c 'echo hi'");
    }

    #[test]
    fn build_rsync_args_targets_stage_and_carries_ssh_and_excludes() {
        let args = build_rsync_args(
            Path::new("/home/me/specs"),
            "login01",
            ".hpc-compose-remote/specs",
            "ssh -o ControlMaster=auto",
            None,
            &[],
            RsyncProgress::None,
        );
        assert!(args.contains(&"-az".to_string()));
        assert!(args.contains(&"ssh -o ControlMaster=auto".to_string()));
        // Runtime state is excluded, but the parent settings dir stays mutable:
        // changed or removed config files must not be protected from rsync.
        assert!(
            !args
                .windows(2)
                .any(|w| w == ["--filter", "P .hpc-compose/"])
        );
        assert!(args.contains(&".git".to_string()));
        assert!(args.contains(&"target".to_string()));
        assert!(!args.contains(&".hpc-compose".to_string()));
        assert!(args.contains(&".hpc-compose/jobs/".to_string()));
        assert!(args.contains(&".hpc-compose/locks/".to_string()));
        assert!(args.contains(&".hpc-compose/latest*.json".to_string()));
        assert!(args.contains(&".hpc-compose/[0-9]*/".to_string()));
        assert!(args.contains(&".hpc-compose/local-*/".to_string()));
        // Source has a trailing slash; destination is host:stage/.
        assert_eq!(args[args.len() - 3], "--");
        assert_eq!(args[args.len() - 2], "/home/me/specs/");
        assert_eq!(args[args.len() - 1], "login01:.hpc-compose-remote/specs/");
    }

    #[test]
    fn build_rsync_args_appends_hpcignore_when_present() {
        let args = build_rsync_args(
            Path::new("/p"),
            "h",
            "s",
            "ssh",
            Some(Path::new("/p/.hpcignore")),
            &[],
            RsyncProgress::None,
        );
        let idx = args
            .iter()
            .position(|a| a == "--exclude-from")
            .expect("exclude-from present");
        assert_eq!(args[idx + 1], "/p/.hpcignore");
    }

    #[test]
    fn build_rsync_args_uses_live_progress_on_terminals_and_stats_elsewhere() {
        let build =
            |progress| build_rsync_args(Path::new("/p"), "h", "s", "ssh", None, &[], progress);
        // Interactive terminal with rsync >= 3.1: rsync draws its own
        // whole-transfer progress line.
        let live = build(choose_rsync_progress(true, true, || true));
        assert!(live.contains(&"--info=progress2".to_string()));
        assert!(!live.contains(&"--stats".to_string()));
        // Progress flags stay options: they precede the `--` operand separator.
        let separator = live.iter().position(|arg| arg == "--").expect("separator");
        let flag = live
            .iter()
            .position(|arg| arg == "--info=progress2")
            .expect("progress flag");
        assert!(flag < separator);
        // Non-interactive stderr (CI, pipes): a condensed --stats summary, and
        // the rsync version is never probed.
        let stats = build(choose_rsync_progress(true, false, || {
            panic!("non-interactive runs must not probe rsync")
        }));
        assert!(stats.contains(&"--stats".to_string()));
        assert!(!stats.contains(&"--info=progress2".to_string()));
        // An interactive terminal with an rsync too old for progress2.
        assert_eq!(
            choose_rsync_progress(true, true, || false),
            RsyncProgress::Stats
        );
        // --quiet: no progress flags at all.
        let quiet = build(choose_rsync_progress(false, true, || {
            panic!("quiet runs must not probe rsync")
        }));
        assert!(!quiet.contains(&"--stats".to_string()));
        assert!(!quiet.contains(&"--info=progress2".to_string()));
    }

    #[test]
    fn summarize_rsync_stats_reads_rsync3_and_rsync2_spellings() {
        let rsync3 = "\nNumber of files: 12 (reg: 10, dir: 2)\nNumber of created files: 1\n\
                      Number of regular files transferred: 3\nTotal file size: 9,999 bytes\n\
                      Total transferred file size: 2,048 bytes\n";
        assert_eq!(
            summarize_rsync_stats(rsync3).as_deref(),
            Some("3 files updated (2.0 KiB transferred)")
        );
        let rsync2 = "Number of files: 4\nNumber of files transferred: 1\n\
                      Total transferred file size: 10 bytes\n";
        assert_eq!(
            summarize_rsync_stats(rsync2).as_deref(),
            Some("1 file updated (10 B transferred)")
        );
        assert_eq!(summarize_rsync_stats("no stats here"), None);
    }

    #[test]
    fn parse_extra_ssh_opts_splits_shell_quoted_words() {
        assert_eq!(parse_extra_ssh_opts(None).unwrap(), Vec::<String>::new());
        assert_eq!(
            parse_extra_ssh_opts(Some("")).unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            parse_extra_ssh_opts(Some("-p 2222 -i /k")).unwrap(),
            vec!["-p", "2222", "-i", "/k"]
        );
        assert_eq!(
            parse_extra_ssh_opts(Some(
                r#"-p 2222 -i "/path with spaces/id_ed25519" -o 'ProxyCommand=ssh -W %h:%p jump'"#
            ))
            .unwrap(),
            vec![
                "-p",
                "2222",
                "-i",
                "/path with spaces/id_ed25519",
                "-o",
                "ProxyCommand=ssh -W %h:%p jump",
            ]
        );
        let err = parse_extra_ssh_opts(Some("-i '/unclosed")).unwrap_err();
        assert!(err.to_string().contains("HPC_COMPOSE_REMOTE_SSH_OPTS"));
        assert!(err.downcast_ref::<crate::exit::UsageError>().is_some());
    }

    #[test]
    fn forwarded_up_flags_rejects_shell_metacharacters_in_parent_job() {
        let bad = RemoteUpOptions {
            parent_job: Some("12345; touch /tmp/pwned".to_string()),
            detach: true,
            ..remote_options()
        };
        let err =
            forwarded_up_flags(bad).expect_err("must reject shell metacharacters in --parent-job");
        assert!(
            err.to_string().contains("--parent-job") && err.to_string().contains("unsupported"),
            "got: {err:#}"
        );

        let ok = RemoteUpOptions {
            parent_job: Some("12345_0".to_string()),
            detach: true,
            ..remote_options()
        };
        let flags = forwarded_up_flags(ok).expect("valid array job id");
        assert!(flags.iter().any(|f| f == "--parent-job"));
        assert!(flags.iter().any(|f| f == "'12345_0'"));
    }

    #[cfg(unix)]
    #[test]
    fn stage_relative_compose_files_rejects_symlink_escaping_project_root() {
        use std::os::unix::fs::symlink;

        let outside = tempfile::tempdir().expect("outside");
        let secret = outside.path().join("outside.yaml");
        fs::write(&secret, "services: {}\n").expect("outside yaml");
        let project = tempfile::tempdir().expect("project");
        let link = project.path().join("escape.yaml");
        symlink(&secret, &link).expect("symlink");

        let err = stage_relative_compose_files(&[link], project.path())
            .expect_err("symlink escaping project root must be rejected");
        assert!(
            err.to_string().contains("outside staged project"),
            "got: {err:#}"
        );
    }

    #[test]
    fn rewrite_followup_args_preserves_bare_shell_trailing_payload_without_separator() {
        let raw = vec![
            "shell".to_string(),
            "--service".to_string(),
            "app".to_string(),
            "--remote".to_string(),
            "hostname".to_string(),
        ];
        assert_eq!(
            rewrite_followup_args(
                &raw,
                "compose.yaml",
                None,
                FollowupEnvDefaults::default(),
                FollowupAdjustments::default(),
            ),
            vec![
                "shell",
                "--service",
                "app",
                "-f",
                "compose.yaml",
                "--",
                "hostname"
            ]
        );

        let raw_with_dash_f = vec![
            "shell".to_string(),
            "--service".to_string(),
            "app".to_string(),
            "--remote".to_string(),
            "curl".to_string(),
            "-fsSL".to_string(),
            "https://example.com".to_string(),
        ];
        assert_eq!(
            rewrite_followup_args(
                &raw_with_dash_f,
                "compose.yaml",
                None,
                FollowupEnvDefaults::default(),
                FollowupAdjustments::default(),
            ),
            vec![
                "shell",
                "--service",
                "app",
                "-f",
                "compose.yaml",
                "--",
                "curl",
                "-fsSL",
                "https://example.com",
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn run_remote_host_command_capture_flags_older_remote_binary_as_version_skew() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tmpdir");
        let fake_ssh = dir.path().join("fake-ssh");
        fs::write(
            &fake_ssh,
            "#!/bin/sh\nprintf '/usr/local/bin/hpc-compose\\thpc-compose 0.3.0\\n'\n",
        )
        .expect("write fake ssh");
        let mut perms = fs::metadata(&fake_ssh).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&fake_ssh, perms).expect("chmod");

        let outcome = run_remote_host_command_capture(
            fake_ssh.to_str().expect("path"),
            "login.example.edu",
            None,
            &[],
            &["jobs".into(), "list".into()],
        );
        match outcome {
            RemoteHostCaptureOutcome::VersionSkew(msg) => {
                assert!(msg.contains("0.3.0"), "got: {msg}");
            }
            other => panic!("expected VersionSkew, got {other:?}"),
        }
    }

    #[test]
    fn classify_remote_unreachable_reason_distinguishes_controlpath_auth_and_generic_errors() {
        assert_eq!(
            classify_remote_unreachable_reason(
                "ControlPath \"/very/long/path\" too long for Unix domain socket"
            ),
            "controlpath_too_long"
        );
        assert_eq!(
            classify_remote_unreachable_reason(
                "Control socket connect(/home/alice/.ssh/cm-a@b:22): No such file or directory"
            ),
            "auth_required"
        );
        assert_eq!(
            classify_remote_unreachable_reason("no active ControlMaster session for login01"),
            "auth_required"
        );
        // Bogus `Master running` (OpenSSH success banner) and unrelated missing files
        // must never be misclassified as `auth_required`.
        assert_eq!(
            classify_remote_unreachable_reason("Master running (pid=1234)"),
            "ssh_error"
        );
        assert_eq!(
            classify_remote_unreachable_reason(
                "Warning: Identity file /nonexistent/id_ed25519 not accessible: No such file or directory."
            ),
            "ssh_error"
        );
        assert_eq!(
            classify_remote_unreachable_reason("ssh: Could not resolve hostname login.example"),
            "network"
        );
        assert_eq!(
            classify_remote_unreachable_reason("ssh -O check timed out after 10s"),
            "timeout"
        );
    }

    #[test]
    fn probe_cache_dir_prefers_xdg_then_home_and_never_uses_shared_tmp() {
        let _guard = crate::test_support::env_lock()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let saved_xdg = env::var_os("XDG_CACHE_HOME");
        let saved_home = env::var_os("HOME");

        // SAFETY: serialized by process-wide env_lock().
        unsafe {
            env::set_var("XDG_CACHE_HOME", "/custom/xdg-cache");
            env::set_var("HOME", "/home/alice");
        }
        assert_eq!(
            probe_cache_dir(),
            Some(PathBuf::from("/custom/xdg-cache/hpc-compose/probe-cache"))
        );

        unsafe {
            env::remove_var("XDG_CACHE_HOME");
        }
        assert_eq!(
            probe_cache_dir(),
            Some(PathBuf::from("/home/alice/.cache/hpc-compose/probe-cache"))
        );

        unsafe {
            env::remove_var("HOME");
        }
        assert_eq!(
            probe_cache_dir(),
            None,
            "missing XDG_CACHE_HOME and HOME must skip caching instead of using /tmp"
        );

        unsafe {
            match saved_xdg {
                Some(v) => env::set_var("XDG_CACHE_HOME", v),
                None => env::remove_var("XDG_CACHE_HOME"),
            }
            match saved_home {
                Some(v) => env::set_var("HOME", v),
                None => env::remove_var("HOME"),
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn probe_cache_rejects_symlinks_loose_permissions_and_future_timestamps() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let tmp = tempfile::tempdir().expect("tmpdir");
        let cache_dir = tmp.path().join("probe-cache");
        let bin = RemoteBinary {
            path: "/usr/local/bin/hpc-compose".to_string(),
            version: Some((9, 0, 0)),
        };

        // 1. Valid write creates 0700 dir and 0600 file, and round-trips cleanly.
        write_probe_cache_in(
            &cache_dir,
            "ssh",
            "login01",
            (1, 2),
            ProbePreference::PathFirst,
            &bin,
        );
        assert_eq!(
            fs::symlink_metadata(&cache_dir)
                .expect("dir meta")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        let cache_file = probe_cache_key_path_in(
            &cache_dir,
            "ssh",
            "login01",
            (1, 2),
            ProbePreference::PathFirst,
        );
        assert_eq!(
            fs::symlink_metadata(&cache_file)
                .expect("file meta")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            read_probe_cache_in(
                &cache_dir,
                "ssh",
                "login01",
                (1, 2),
                ProbePreference::PathFirst,
                (0, 4, 0),
            ),
            Some(bin.clone())
        );

        // 2. Reject group/world-accessible file.
        fs::set_permissions(&cache_file, fs::Permissions::from_mode(0o644)).expect("chmod 644");
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "ssh",
                "login01",
                (1, 2),
                ProbePreference::PathFirst,
                (0, 4, 0),
            )
            .is_none()
        );
        fs::set_permissions(&cache_file, fs::Permissions::from_mode(0o600)).expect("chmod 600");

        // 3. Reject future checked_at_unix (> now + 60).
        let future_entry = ProbeCacheEntry {
            path: "/evil/hpc-compose".to_string(),
            version: Some((99, 0, 0)),
            checked_at_unix: hpc_compose::time_util::unix_timestamp_now().saturating_add(3600),
        };
        fs::write(
            &cache_file,
            serde_json::to_vec(&future_entry).expect("serialize future"),
        )
        .expect("write future");
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "ssh",
                "login01",
                (1, 2),
                ProbePreference::PathFirst,
                (0, 4, 0),
            )
            .is_none()
        );

        // 4. Reject symlinked cache file and symlinked cache directory.
        let decoy = tmp.path().join("decoy.json");
        fs::write(&decoy, b"{}").expect("write decoy");
        fs::set_permissions(&decoy, fs::Permissions::from_mode(0o600)).expect("chmod decoy");
        fs::remove_file(&cache_file).expect("rm file");
        symlink(&decoy, &cache_file).expect("symlink file");
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "ssh",
                "login01",
                (1, 2),
                ProbePreference::PathFirst,
                (0, 4, 0),
            )
            .is_none()
        );
        write_probe_cache_in(
            &cache_dir,
            "ssh",
            "login01",
            (1, 2),
            ProbePreference::PathFirst,
            &bin,
        );
        assert_eq!(
            fs::read_to_string(&decoy).expect("read decoy"),
            "{}",
            "write_probe_cache_in must refuse to follow a symlinked cache entry"
        );

        let symlink_dir = tmp.path().join("symlink-cache-dir");
        symlink(&cache_dir, &symlink_dir).expect("symlink dir");
        assert!(
            read_probe_cache_in(
                &symlink_dir,
                "ssh",
                "login01",
                (1, 2),
                ProbePreference::PathFirst,
                (0, 4, 0),
            )
            .is_none()
        );
    }

    #[cfg(unix)]
    #[test]
    fn ssh_g_runs_with_explicit_ssh_bin_path_and_flags_long_controlpath() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let fake_ssh = tmp.path().join("custom-ssh");
        let long_path = format!(
            "{}/cm-{}",
            tmp.path().display(),
            "a".repeat(MAX_CONTROL_SOCKET_PATH_BYTES + 20)
        );
        fs::write(
            &fake_ssh,
            format!(
                "#!/bin/sh\nprintf 'user alice\\nhostname login.cluster.edu\\nport 2222\\ncontrolpath {long_path}\\ncontrolpersist 10m\\n'\n"
            ),
        )
        .expect("write fake ssh");
        fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");

        let info = resolve_control_socket_info(fake_ssh.to_str().expect("path"), &[], "alias-host");
        assert_eq!(info.socket_path, Some(PathBuf::from(&long_path)));
        assert!(info.socket_path_too_long);
        assert_eq!(info.control_persist_seconds, Some(600));
        assert_eq!(info.estimated_expires_in_seconds, None);
    }

    #[cfg(unix)]
    #[test]
    fn noninteractive_ssh_helpers_kill_and_reap_timed_out_children() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let slow_ssh = tmp.path().join("slow-ssh");
        fs::write(&slow_ssh, "#!/bin/sh\nexec sleep 30\n").expect("write slow ssh");
        fs::set_permissions(&slow_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");
        let ssh_path = slow_ssh.to_str().expect("path");

        let started = Instant::now();
        let check_err = check_control_master_local_with_timeout(
            ssh_path,
            &[],
            "login01",
            Duration::from_millis(150),
        )
        .expect_err("check should time out");
        assert_eq!(check_err.reason, "timeout");
        assert!(!check_err.stale_socket);
        assert!(started.elapsed() < Duration::from_secs(5));

        let started = Instant::now();
        let probe_err = probe_remote_binary_with_preference_timeout(
            ssh_path,
            &[],
            "login01",
            ProbePreference::PathFirst,
            (0, 4, 0),
            Duration::from_millis(150),
        )
        .expect_err("probe should time out");
        assert!(probe_err.to_string().contains("timed out"), "{probe_err}");
        assert!(started.elapsed() < Duration::from_secs(5));

        let started = Instant::now();
        let slow_cmd_ssh = tmp.path().join("slow-cmd-ssh");
        fs::write(
            &slow_cmd_ssh,
            format!(
                "#!/bin/sh\n\
                 case \"$*\" in\n\
                   *\"-G\"*) exit 1 ;;\n\
                   *\"--version\"*) printf '/usr/local/bin/hpc-compose\\thpc-compose {}\\n'; exit 0 ;;\n\
                 esac\n\
                 exec sleep 30\n",
                env!("CARGO_PKG_VERSION")
            ),
        )
        .expect("write slow cmd ssh");
        fs::set_permissions(&slow_cmd_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");
        let cap = run_remote_host_command_capture_with_timeout(
            slow_cmd_ssh.to_str().expect("path"),
            "login01",
            None,
            &[],
            &["jobs".into(), "list".into()],
            false,
            Duration::from_millis(150),
        );
        match cap {
            RemoteHostCaptureOutcome::Unreachable {
                reason_kind: Some(reason),
                detail,
            } => {
                assert_eq!(reason, "timeout");
                assert!(detail.contains("timed out"), "{detail}");
            }
            other => panic!("expected timeout Unreachable, got {other:?}"),
        }
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn rewrite_followup_args_strips_mux_only_flag() {
        let raw = vec![
            "jobs".to_string(),
            "list".to_string(),
            "--remote=login01".to_string(),
            "--mux-only".to_string(),
            "--with-status".to_string(),
        ];
        let rewritten = rewrite_followup_args(
            &raw,
            "compose.yaml",
            None,
            FollowupEnvDefaults::default(),
            FollowupAdjustments {
                mux_only: true,
                ..FollowupAdjustments::default()
            },
        );
        assert!(
            !rewritten.iter().any(|arg| arg == "--mux-only"),
            "{rewritten:?}"
        );
        assert!(
            rewritten.iter().any(|arg| arg == "--with-status"),
            "{rewritten:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn remote_login_and_logout_never_delete_regular_files_and_report_failures() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("compose");
        let precious_file = tmp.path().join("important.dat");
        fs::write(&precious_file, "do-not-delete").expect("precious file");

        // 1. Missing ssh binary (spawn error): remote_logout must NOT delete
        //    the regular file at ControlPath and must return a non-zero error.
        let mut settings = Settings::default();
        settings.defaults.login_host = Some("alice@login01".to_string());
        settings.defaults.binaries.ssh = Some(tmp.path().join("no-such-ssh").display().to_string());
        settings.defaults.ssh_opts = vec![
            "-o".to_string(),
            format!("ControlPath={}", precious_file.display()),
        ];
        let settings_path = tmp.path().join(".hpc-compose/settings.toml");
        write_settings(&settings_path, &settings).expect("write settings");
        let ctx = resolve(&ResolveRequest {
            cwd: tmp.path().to_path_buf(),
            profile: None,
            settings_file: Some(settings_path.clone()),
            compose_file_override: Some(compose.clone()),
            binary_overrides: Default::default(),
            huggingface_cli_bin: None,
        })
        .expect("resolve");

        let logout_err = remote_logout(&ctx, None, None, false, Some(OutputFormat::Json))
            .expect_err("spawn failure must fail remote logout");
        assert!(
            logout_err.to_string().contains("failed to close"),
            "{logout_err}"
        );
        assert!(
            precious_file.is_file(),
            "remote_logout must never unlink a non-socket regular file"
        );

        // 2. Fake ssh whose `-O check` reports stale socket and `-MNf` exits 0
        //    WITHOUT creating a live master: remote_login must neither delete
        //    the regular file nor report `authenticated: true`.
        let fake_ssh = tmp.path().join("fake-ssh-no-master");
        fs::write(
            &fake_ssh,
            "#!/bin/sh\n\
             case \"$*\" in\n\
               *\"-O check\"*) echo 'Control socket connect(/x): Connection refused' >&2; exit 255 ;;\n\
               *\"-MNf\"*) exit 0 ;;\n\
             esac\n\
             exit 0\n",
        )
        .expect("write fake ssh");
        fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");
        settings.defaults.binaries.ssh = Some(fake_ssh.display().to_string());
        write_settings(&settings_path, &settings).expect("write settings 2");
        let ctx2 = resolve(&ResolveRequest {
            cwd: tmp.path().to_path_buf(),
            profile: None,
            settings_file: Some(settings_path.clone()),
            compose_file_override: Some(compose.clone()),
            binary_overrides: Default::default(),
            huggingface_cli_bin: None,
        })
        .expect("resolve 2");

        let login_err = remote_login(&ctx2, None, Some(OutputFormat::Json), true)
            .expect_err("login must fail when post-login -O check sees no live ControlMaster");
        assert!(
            login_err
                .to_string()
                .contains("no live ControlMaster session is active"),
            "{login_err}"
        );
        assert!(
            precious_file.is_file(),
            "remote_login must never unlink a non-socket regular file"
        );

        // 3. Single-host `--mux-only` follow-up fails closed with zero remote
        //    probe/command calls when no live ControlMaster exists.
        let target = RemoteFollowupTarget::resolve(&ctx2, "").expect("target");
        let mux_err = remote_followup_to(
            &ctx2,
            &target,
            FollowupAdjustments {
                mux_only: true,
                ..FollowupAdjustments::default()
            },
            true,
        )
        .expect_err("mux-only single-host follow-up must fail closed");
        assert!(
            mux_err.to_string().contains("auth_required")
                && mux_err.to_string().contains("remote login"),
            "{mux_err}"
        );
    }
}
