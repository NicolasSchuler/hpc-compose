//! Bounded-timeout subprocess runner, `audit.jsonl` command logger with SSH
//! option redaction, and schema-versioned `hpc-compose --format json` runner.

use std::fmt;
use std::fs;
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

pub(crate) use crate::fs_lock::now_unix;
use crate::fs_lock::{ensure_private_dir, open_private_append, write_private_atomic};

/// Typed error carrier classifying why a poll subprocess or payload parse failed,
/// replacing prose-prefix matching when mapping errors to `ProjectPollState`.
#[derive(Debug)]
pub(crate) enum PollError {
    /// Tracked project configuration or root directory is invalid.
    Misconfigured(String),
    /// `hpc-compose` answered, but with JSON or schema this version cannot read.
    Unreadable(String),
    /// `hpc-compose` could not be spawned, timed out, or exited non-zero.
    Unreachable(String),
}

impl fmt::Display for PollError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Misconfigured(msg) | Self::Unreadable(msg) | Self::Unreachable(msg) => {
                f.write_str(msg)
            }
        }
    }
}

impl std::error::Error for PollError {}

const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(200);
pub(crate) const AUDIT_MAX_ENTRIES: usize = 2_000;
pub(crate) const AUDIT_KEEP_ENTRIES: usize = 1_500;
const AUDIT_ROTATE_CHECK_BYTES: u64 = 128 * 1024;

#[cfg(unix)]
unsafe extern "C" {
    fn kill(pid: std::ffi::c_int, sig: std::ffi::c_int) -> std::ffi::c_int;
}

#[cfg(unix)]
const SIGKILL: std::ffi::c_int = 9;

#[cfg(unix)]
fn kill_process_group(pgid: Option<std::ffi::c_int>) {
    if let Some(pgid) = pgid {
        // SAFETY: `child` was placed in its own process group (`process_group(0)`)
        // with `pgid > 0`. Either `child` has not been reaped yet or a descendant
        // in its process group still holds a pipe open, keeping `pgid` pinned.
        unsafe {
            kill(-pgid, SIGKILL);
        }
    }
}

fn spawn_pipe_reader<R: Read + Send + 'static>(mut pipe: R) -> mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = pipe.read_to_end(&mut buf);
        let _ = tx.send(buf);
    });
    rx
}

/// Captured exit status, stdout/stderr buffers, and timeout flag from one
/// bounded subprocess execution.
pub(crate) struct TimedOutput {
    pub status: Option<ExitStatus>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub timed_out: bool,
}

/// Spawns `cmd` in its own Unix process group, optionally writes `stdin_payload`,
/// drains stdout/stderr on background threads so full pipe buffers never
/// deadlock, bounds all pipe reader joins to `timeout`, and kills + reaps the
/// child (and its process group, including any pipe-holding grandchild) if
/// `timeout` elapses.
pub(crate) fn run_command_with_timeout(
    mut cmd: Command,
    stdin_payload: Option<&[u8]>,
    capture_output: bool,
    timeout: Duration,
) -> std::io::Result<TimedOutput> {
    if stdin_payload.is_some() {
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    if capture_output {
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    } else {
        cmd.stdout(Stdio::null()).stderr(Stdio::null());
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

    let mut child = cmd.spawn()?;
    #[cfg(unix)]
    let pgid = std::ffi::c_int::try_from(child.id())
        .ok()
        .filter(|&p| p > 0);

    let stdin_rx = if let (Some(bytes), Some(mut stdin)) = (stdin_payload, child.stdin.take()) {
        let data = bytes.to_vec();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = stdin.write_all(&data);
            drop(stdin);
            let _ = tx.send(());
        });
        Some(rx)
    } else {
        None
    };

    let stdout_rx = child.stdout.take().map(spawn_pipe_reader);
    let stderr_rx = child.stderr.take().map(spawn_pipe_reader);

    let deadline = Instant::now() + timeout;
    let mut status = None;
    let mut timed_out = false;
    let mut poll_ms = 2u64;
    loop {
        match child.try_wait()? {
            Some(s) => {
                status = Some(s);
                break;
            }
            None => {
                let now = Instant::now();
                if now >= deadline {
                    timed_out = true;
                    #[cfg(unix)]
                    kill_process_group(pgid);
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
                let remaining = deadline.saturating_duration_since(now);
                std::thread::sleep(remaining.min(Duration::from_millis(poll_ms)));
                poll_ms = (poll_ms * 2).min(20);
            }
        }
    }

    if let Some(rx) = stdin_rx {
        let wait = if timed_out {
            PIPE_DRAIN_GRACE
        } else {
            deadline
                .saturating_duration_since(Instant::now())
                .max(PIPE_DRAIN_GRACE)
        };
        let _ = rx.recv_timeout(wait);
    }

    let mut drain = |rx: Option<mpsc::Receiver<Vec<u8>>>| -> Vec<u8> {
        let Some(rx) = rx else {
            return Vec::new();
        };
        let wait = if timed_out {
            PIPE_DRAIN_GRACE
        } else {
            deadline.saturating_duration_since(Instant::now())
        };
        match rx.recv_timeout(wait) {
            Ok(bytes) => bytes,
            Err(_) => {
                if !timed_out {
                    timed_out = true;
                    #[cfg(unix)]
                    kill_process_group(pgid);
                }
                rx.recv_timeout(PIPE_DRAIN_GRACE).unwrap_or_default()
            }
        }
    };
    let stdout = drain(stdout_rx);
    let stderr = drain(stderr_rx);

    Ok(TimedOutput {
        status,
        stdout,
        stderr,
        timed_out,
    })
}

fn is_sensitive_ssh_option(key: &str) -> bool {
    [
        "IdentityFile",
        "CertificateFile",
        "ProxyCommand",
        "LocalCommand",
        "RemoteCommand",
        "SetEnv",
        "IdentityAgent",
        "PKCS11Provider",
        "UserKnownHostsFile",
    ]
    .iter()
    .any(|sensitive| key.trim().eq_ignore_ascii_case(sensitive))
}

fn redact_ssh_option_pair(pair: &str) -> String {
    if let Some((k, _)) = pair.split_once('=')
        && is_sensitive_ssh_option(k)
    {
        return format!("{k}=<redacted>");
    }
    if let Some((k, _)) = pair.split_once(' ')
        && is_sensitive_ssh_option(k)
    {
        return format!("{k} <redacted>");
    }
    pair.to_string()
}

/// Redacts sensitive SSH option values (identity files, proxy/local/remote
/// commands, `SetEnv`, agents) before persisting argv to `audit.jsonl`.
#[must_use]
pub fn redact_ssh_argv(argv: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(argv.len());
    let mut iter = argv.iter();
    while let Some(arg) = iter.next() {
        if arg == "-i" {
            out.push(arg.clone());
            if iter.next().is_some() {
                out.push("<redacted>".to_string());
            }
        } else if arg.starts_with("-i") && arg.len() > 2 {
            out.push("-i<redacted>".to_string());
        } else if arg == "-o" {
            out.push(arg.clone());
            if let Some(pair) = iter.next() {
                out.push(redact_ssh_option_pair(pair));
            }
        } else if let Some(pair) = arg.strip_prefix("-o") {
            out.push(format!("-o{}", redact_ssh_option_pair(pair)));
        } else {
            out.push(arg.clone());
        }
    }
    out
}

/// One append-only command execution record written to `<state_dir>/audit.jsonl`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditLogEntry {
    /// Unix timestamp (seconds) when the command finished.
    pub ts_unix: u64,
    /// Executable invoked (for example `hpc-compose` or `ssh`).
    pub program: String,
    /// Redacted argument vector passed to the executable.
    pub argv: Vec<String>,
    /// Exit status code, or `None` if killed by timeout/signal or spawn failed.
    pub exit_code: Option<i32>,
    /// Wall-clock duration in milliseconds.
    pub duration_ms: u64,
    /// Optional short machine-readable note (for example `mux_live` or `timeout_killed`).
    pub note: Option<String>,
}

pub(crate) fn rotate_audit_log_if_needed(state_dir: &Path, path: &Path) {
    let Ok(meta) = fs::metadata(path) else {
        return;
    };
    if meta.len() < AUDIT_ROTATE_CHECK_BYTES {
        return;
    }
    let Ok(raw) = fs::read_to_string(path) else {
        return;
    };
    let lines: Vec<&str> = raw.lines().collect();
    if lines.len() <= AUDIT_MAX_ENTRIES {
        return;
    }
    let start = lines.len().saturating_sub(AUDIT_KEEP_ENTRIES);
    let mut trimmed = lines[start..].join("\n");
    trimmed.push('\n');
    let _ = write_private_atomic(state_dir, "audit.jsonl", trimmed.as_bytes());
}

pub(crate) fn append_audit_entry(state_dir: &Path, entry: &AuditLogEntry) {
    if ensure_private_dir(state_dir).is_err() {
        return;
    }
    let path = state_dir.join("audit.jsonl");
    if let Ok(mut f) = open_private_append(&path)
        && let Ok(line) = serde_json::to_string(entry)
    {
        let _ = writeln!(f, "{line}");
        drop(f);
        rotate_audit_log_if_needed(state_dir, &path);
    }
}

/// Runs `bin` with `args` inside `cwd` under a hard wall-clock `timeout`,
/// optionally injecting fail-closed SSH mux environment variables, records the
/// invocation in `audit.jsonl`, and verifies a schema-version-1 JSON response.
pub(crate) fn run_hpc_compose_json_with_timeout(
    bin: &str,
    cwd: &Path,
    args: &[String],
    fail_closed_ssh_opts: Option<&str>,
    state_dir: &Path,
    timeout: Duration,
) -> Result<JsonValue> {
    if !cwd.is_dir() {
        return Err(PollError::Misconfigured(format!(
            "project folder not found: {}",
            cwd.display()
        ))
        .into());
    }
    let t0 = Instant::now();
    let mut cmd = Command::new(bin);
    cmd.current_dir(cwd).args(args);
    if let Some(ssh_opts) = fail_closed_ssh_opts {
        cmd.env("HPC_COMPOSE_REMOTE_MUX_ONLY", "1")
            .env("HPC_COMPOSE_REMOTE_SSH_OPTS", ssh_opts);
    }
    let out = match run_command_with_timeout(cmd, None, true, timeout) {
        Ok(out) => out,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if !cwd.is_dir() {
                return Err(PollError::Misconfigured(format!(
                    "project folder not found: {}",
                    cwd.display()
                ))
                .into());
            }
            let searched = std::env::var("PATH").unwrap_or_default();
            return Err(PollError::Unreachable(format!(
                "{bin} not found in PATH (searched: {searched}). Set hpc_compose_bin in ~/.config/hpc-compose-bar/config.toml"
            ))
            .into());
        }
        Err(err) => {
            return Err(err).with_context(|| format!("failed to spawn {bin} in {}", cwd.display()));
        }
    };
    append_audit_entry(
        state_dir,
        &AuditLogEntry {
            ts_unix: now_unix(),
            program: bin.to_string(),
            argv: args.to_vec(),
            exit_code: out.status.and_then(|s| s.code()),
            duration_ms: t0.elapsed().as_millis() as u64,
            note: out.timed_out.then(|| "timeout_killed".to_string()),
        },
    );
    if out.timed_out {
        return Err(PollError::Unreachable(format!(
            "{bin} timed out after {}s",
            timeout.as_secs()
        ))
        .into());
    }
    if !out.status.is_some_and(|s| s.success()) {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(PollError::Unreachable(format!(
            "{bin} exited with {:?}: {}",
            out.status.and_then(|s| s.code()),
            stderr.trim()
        ))
        .into());
    }
    let val: JsonValue = serde_json::from_slice(&out.stdout).map_err(|err| {
        anyhow::Error::new(PollError::Unreadable(format!(
            "failed to parse hpc-compose JSON output: {err}"
        )))
    })?;
    let schema_v = val
        .get("schema_version")
        .and_then(JsonValue::as_u64)
        .unwrap_or(0);
    if schema_v != 1 {
        return Err(PollError::Unreadable(format!(
            "unsupported hpc-compose schema_version {schema_v} (expected 1)"
        ))
        .into());
    }
    Ok(val)
}
