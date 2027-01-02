//! Host-side readiness probe description and execution used by doctor
//! workflows.

use crate::interrupt::{InterruptedError, is_interrupted};
use crate::process_probe::{self, ProbeError, ProbeOptions};
use crate::readiness_analysis::{EffectiveReadiness, effective_readiness};
use crate::spec::ReadinessSpec;
use anyhow::{Context, Result, bail};
use regex::Regex;
use serde::Serialize;
use std::fs;
use std::io::{self, Read, Seek, SeekFrom};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

const READINESS_POLL_INTERVAL: Duration = Duration::from_millis(250);
const TCP_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);
const HTTP_PROBE_POLL_INTERVAL: Duration = Duration::from_millis(500);
const HTTP_PROBE_REQUEST_TIMEOUT_SECS: u64 = 2;
const HTTP_PROBE_PROCESS_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_PROBE_MAX_OUTPUT_BYTES: usize = 16 * 1024;
const LOG_READINESS_WINDOW_BYTES: usize = 256 * 1024;
const LOG_READINESS_CHUNK_BYTES: usize = 64 * 1024;
const LOG_READINESS_MAX_BYTES_PER_POLL: u64 = 4 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ReadinessProbeTarget {
    Sleep {
        seconds: u64,
    },
    Tcp {
        host: String,
        port: u16,
    },
    Log {
        pattern: String,
        log_file: Option<PathBuf>,
    },
    Http {
        url: String,
        expected_status: u16,
    },
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ReadinessProbeDescription {
    pub(crate) probe_type: &'static str,
    pub(crate) target: ReadinessProbeTarget,
    pub(crate) timeout_seconds: u64,
    pub(crate) required_tool: Option<&'static str>,
    pub(crate) generated_behavior: String,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ReadinessProbeResult {
    pub(crate) passed: bool,
    pub(crate) elapsed_seconds: f64,
    pub(crate) diagnostics: Vec<String>,
}

pub(crate) fn describe_readiness_probe(
    readiness: &ReadinessSpec,
    timeout_override: Option<u64>,
    log_file: Option<PathBuf>,
) -> ReadinessProbeDescription {
    match effective_readiness(readiness, timeout_override) {
        EffectiveReadiness::Sleep {
            configured_seconds,
            effective_seconds,
        } => ReadinessProbeDescription {
            probe_type: "sleep",
            target: ReadinessProbeTarget::Sleep {
                seconds: effective_seconds,
            },
            timeout_seconds: effective_seconds,
            required_tool: None,
            generated_behavior: format!("wait_for_sleep \"$pid\" \"$name\" {configured_seconds}"),
        },
        EffectiveReadiness::Tcp {
            host,
            port,
            timeout_seconds,
        } => ReadinessProbeDescription {
            probe_type: "tcp",
            target: ReadinessProbeTarget::Tcp {
                host: host.to_string(),
                port,
            },
            timeout_seconds,
            required_tool: Some("bash /dev/tcp in rendered jobs"),
            generated_behavior: format!(
                "wait_for_tcp \"$pid\" \"$name\" {} {} {}",
                host, port, timeout_seconds
            ),
        },
        EffectiveReadiness::Log {
            pattern,
            timeout_seconds,
        } => ReadinessProbeDescription {
            probe_type: "log",
            target: ReadinessProbeTarget::Log {
                pattern: pattern.to_string(),
                log_file,
            },
            timeout_seconds,
            required_tool: Some("grep in rendered jobs"),
            generated_behavior: format!(
                "wait_for_log \"$pid\" \"$name\" \"$LOG_DIR/<service>.log\" <pattern> {timeout_seconds}"
            ),
        },
        EffectiveReadiness::Http {
            url,
            status_code,
            timeout_seconds,
        } => ReadinessProbeDescription {
            probe_type: "http",
            target: ReadinessProbeTarget::Http {
                url: url.to_string(),
                expected_status: status_code,
            },
            timeout_seconds,
            required_tool: Some("curl"),
            generated_behavior: format!(
                "wait_for_http \"$pid\" \"$name\" {url} {status_code} {timeout_seconds}"
            ),
        },
    }
}

pub(crate) fn run_readiness_probe(
    description: &ReadinessProbeDescription,
) -> Result<ReadinessProbeResult> {
    let started = Instant::now();
    let mut diagnostics = Vec::new();
    let timeout = Duration::from_secs(description.timeout_seconds);
    let passed = match &description.target {
        ReadinessProbeTarget::Sleep { seconds } => wait_for_sleep(*seconds, &mut diagnostics)?,
        ReadinessProbeTarget::Tcp { host, port } => {
            wait_for_tcp(host, *port, timeout, &mut diagnostics)?
        }
        ReadinessProbeTarget::Http {
            url,
            expected_status,
        } => wait_for_http(url, *expected_status, timeout, &mut diagnostics)?,
        ReadinessProbeTarget::Log { pattern, log_file } => {
            let path = log_file
                .as_ref()
                .context("log readiness --run requires --log-file")?;
            wait_for_log(pattern, path, timeout, &mut diagnostics)?
        }
    };
    Ok(ReadinessProbeResult {
        passed,
        elapsed_seconds: started.elapsed().as_secs_f64(),
        diagnostics,
    })
}

fn readiness_interrupted_error() -> anyhow::Error {
    InterruptedError::new("readiness probe", "").into()
}

fn sleep_interruptible(duration: Duration) -> Result<()> {
    if is_interrupted() {
        return Err(readiness_interrupted_error());
    }
    if duration.is_zero() {
        return Ok(());
    }
    let started = Instant::now();
    loop {
        if is_interrupted() {
            return Err(readiness_interrupted_error());
        }
        let remaining = duration.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Ok(());
        }
        thread::sleep(remaining.min(READINESS_POLL_INTERVAL));
    }
}

fn wait_for_sleep(seconds: u64, diagnostics: &mut Vec<String>) -> Result<bool> {
    sleep_interruptible(Duration::from_secs(seconds))?;
    diagnostics.push(format!("slept for {seconds}s"));
    Ok(true)
}

fn wait_for_tcp(
    host: &str,
    port: u16,
    timeout: Duration,
    diagnostics: &mut Vec<String>,
) -> Result<bool> {
    let started = Instant::now();
    let address = (host, port);
    loop {
        if is_interrupted() {
            return Err(readiness_interrupted_error());
        }
        match address.to_socket_addrs() {
            Ok(addrs) => {
                for addr in addrs {
                    if is_interrupted() {
                        return Err(readiness_interrupted_error());
                    }
                    if TcpStream::connect_timeout(&addr, TCP_CONNECT_TIMEOUT).is_ok() {
                        diagnostics.push(format!("connected to {host}:{port}"));
                        return Ok(true);
                    }
                }
            }
            Err(err) => diagnostics.push(format!("failed to resolve {host}:{port}: {err}")),
        }
        if started.elapsed() >= timeout {
            diagnostics.push(format!("timed out waiting for {host}:{port}"));
            return Ok(false);
        }
        sleep_interruptible(READINESS_POLL_INTERVAL)?;
    }
}

fn wait_for_http(
    url: &str,
    expected_status: u16,
    timeout: Duration,
    diagnostics: &mut Vec<String>,
) -> Result<bool> {
    wait_for_http_with_bin(
        "curl",
        url,
        expected_status,
        timeout,
        ProbeOptions {
            timeout: HTTP_PROBE_PROCESS_TIMEOUT,
            max_output_bytes: HTTP_PROBE_MAX_OUTPUT_BYTES,
        },
        diagnostics,
    )
}

fn wait_for_http_with_bin(
    curl_bin: &str,
    url: &str,
    expected_status: u16,
    timeout: Duration,
    probe_options: ProbeOptions,
    diagnostics: &mut Vec<String>,
) -> Result<bool> {
    let started = Instant::now();
    let expected_code = expected_status.to_string();
    let request_timeout = HTTP_PROBE_REQUEST_TIMEOUT_SECS.to_string();
    loop {
        if is_interrupted() {
            return Err(readiness_interrupted_error());
        }
        let mut command = Command::new(curl_bin);
        command
            .arg("--silent")
            .arg("--output")
            .arg("/dev/null")
            .arg("--write-out")
            .arg("%{http_code}")
            .arg("--max-time")
            .arg(&request_timeout)
            .arg(url);
        match process_probe::run(&mut command, "curl", probe_options) {
            Ok(output) => {
                if is_interrupted() {
                    return Err(readiness_interrupted_error());
                }
                let code = String::from_utf8_lossy(&output.stdout).trim().to_string();
                if code == expected_code {
                    diagnostics.push(format!("received HTTP {code} from {url}"));
                    return Ok(true);
                }
                if !code.is_empty() && code != "000" {
                    diagnostics.push(format!("received HTTP {code}; expected {expected_status}"));
                }
            }
            Err(err @ ProbeError::TimedOut { .. }) => {
                if is_interrupted() {
                    return Err(readiness_interrupted_error());
                }
                diagnostics.push(format!("curl probe timed out: {err}"));
            }
            Err(err @ ProbeError::OutputLimitExceeded { .. }) => {
                diagnostics.push(format!("curl probe output exceeded limit: {err}"));
                return Ok(false);
            }
            Err(err) => {
                diagnostics.push(format!("failed to execute curl: {err}"));
                return Ok(false);
            }
        }
        if started.elapsed() >= timeout {
            diagnostics.push(format!(
                "timed out waiting for HTTP {expected_status} from {url}"
            ));
            return Ok(false);
        }
        sleep_interruptible(HTTP_PROBE_POLL_INTERVAL)?;
    }
}

/// Appends `chunk` into `window` while keeping `window.len() <= max_bytes`.
///
/// When trimming old prefix bytes, prefers aligning the new front right after
/// a newline so line-anchored regexes (`(?m)^...`) never falsely match a
/// truncated mid-line suffix; falls back to a UTF-8 char boundary when a
/// single line exceeds the window.
fn append_to_rolling_window(window: &mut Vec<u8>, chunk: &[u8], max_bytes: usize) {
    if max_bytes == 0 {
        window.clear();
        return;
    }
    if chunk.len() >= max_bytes {
        let mut start = chunk.len() - max_bytes;
        if start > 0
            && let Some(rel) = chunk[start - 1..].iter().position(|&b| b == b'\n')
        {
            start = start - 1 + rel + 1;
        } else {
            while start < chunk.len() && (chunk[start] & 0xC0) == 0x80 {
                start += 1;
            }
        }
        window.clear();
        window.extend_from_slice(&chunk[start..]);
        return;
    }
    let overflow = window
        .len()
        .saturating_add(chunk.len())
        .saturating_sub(max_bytes);
    if overflow > 0 {
        let drain_end = if let Some(rel) = window[overflow - 1..].iter().position(|&b| b == b'\n') {
            overflow - 1 + rel + 1
        } else {
            let mut end = overflow;
            while end < window.len() && (window[end] & 0xC0) == 0x80 {
                end += 1;
            }
            end
        };
        window.drain(..drain_end);
    }
    window.extend_from_slice(chunk);
}

fn wait_for_log(
    pattern: &str,
    path: &Path,
    timeout: Duration,
    diagnostics: &mut Vec<String>,
) -> Result<bool> {
    wait_for_log_with_limits(
        pattern,
        path,
        timeout,
        LOG_READINESS_WINDOW_BYTES,
        LOG_READINESS_CHUNK_BYTES,
        LOG_READINESS_MAX_BYTES_PER_POLL,
        diagnostics,
    )
}

fn wait_for_log_with_limits(
    pattern: &str,
    path: &Path,
    timeout: Duration,
    window_bytes: usize,
    chunk_bytes: usize,
    max_bytes_per_poll: u64,
    diagnostics: &mut Vec<String>,
) -> Result<bool> {
    let regex = Regex::new(pattern)
        .with_context(|| format!("log readiness pattern '{pattern}' is not a valid regex"))?;
    let started = Instant::now();
    let window_cap = window_bytes.max(1);
    let read_cap = chunk_bytes.min(window_cap).max(1);
    let poll_budget = max_bytes_per_poll.max(read_cap as u64);
    // Keep only a bounded rolling tail window in memory so large logs never OOM
    // and each poll performs bounded chunk reads instead of an unbounded read_to_end.
    let mut window: Vec<u8> = Vec::with_capacity(window_cap.min(64 * 1024));
    let mut chunk = vec![0u8; read_cap];
    let mut offset: u64 = 0;

    loop {
        if is_interrupted() {
            return Err(readiness_interrupted_error());
        }
        let mut reached_eof = true;
        match fs::File::open(path) {
            Ok(mut file) => {
                // Restart if the file was truncated/rotated below what we consumed.
                let len = file.metadata().map(|meta| meta.len()).unwrap_or(offset);
                if len < offset {
                    window.clear();
                    offset = 0;
                }
                if file.seek(SeekFrom::Start(offset)).is_ok() {
                    let mut read_this_poll: u64 = 0;
                    let mut checked_window = false;
                    while read_this_poll < poll_budget {
                        if is_interrupted() {
                            return Err(readiness_interrupted_error());
                        }
                        let remaining_budget =
                            usize::try_from(poll_budget - read_this_poll).unwrap_or(read_cap);
                        let max_read = read_cap.min(remaining_budget);
                        let read = match file.read(&mut chunk[..max_read]) {
                            Ok(0) => {
                                reached_eof = true;
                                break;
                            }
                            Ok(n) => n,
                            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                            Err(err) => bail!(
                                "failed to read readiness log file {}: {err}",
                                path.display()
                            ),
                        };
                        offset = offset.saturating_add(read as u64);
                        read_this_poll = read_this_poll.saturating_add(read as u64);
                        append_to_rolling_window(&mut window, &chunk[..read], window_cap);
                        checked_window = true;
                        if regex.is_match(&String::from_utf8_lossy(&window)) {
                            diagnostics.push(format!("matched pattern in {}", path.display()));
                            return Ok(true);
                        }
                        if read_this_poll >= poll_budget {
                            reached_eof = false;
                        }
                    }
                    if !checked_window && regex.is_match(&String::from_utf8_lossy(&window)) {
                        diagnostics.push(format!("matched pattern in {}", path.display()));
                        return Ok(true);
                    }
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => bail!(
                "failed to read readiness log file {}: {err}",
                path.display()
            ),
        }
        if started.elapsed() >= timeout {
            diagnostics.push(format!(
                "timed out waiting for pattern in {}",
                path.display()
            ));
            return Ok(false);
        }
        if reached_eof {
            sleep_interruptible(READINESS_POLL_INTERVAL)?;
        }
    }
}

#[cfg(test)]
#[path = "readiness_util_tests.rs"]
mod tests;
