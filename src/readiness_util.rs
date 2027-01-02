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
mod tests {
    use super::*;
    use crate::spec::ReadinessSpec;
    use std::io::Write;
    use std::net::TcpListener;

    #[test]
    fn readiness_probe_descriptions_preserve_effective_values_and_json() {
        struct Case {
            label: &'static str,
            readiness: ReadinessSpec,
            timeout_override: Option<u64>,
            log_file: Option<PathBuf>,
            expected_json: &'static str,
        }

        let cases = [
            Case {
                label: "sleep default",
                readiness: ReadinessSpec::Sleep {
                    duration: crate::spec::SpecDuration(5),
                },
                timeout_override: None,
                log_file: None,
                expected_json: r#"{"probe_type":"sleep","target":{"kind":"sleep","seconds":5},"timeout_seconds":5,"required_tool":null,"generated_behavior":"wait_for_sleep \"$pid\" \"$name\" 5"}"#,
            },
            Case {
                label: "sleep override",
                readiness: ReadinessSpec::Sleep {
                    duration: crate::spec::SpecDuration(5),
                },
                timeout_override: Some(9),
                log_file: None,
                expected_json: r#"{"probe_type":"sleep","target":{"kind":"sleep","seconds":9},"timeout_seconds":9,"required_tool":null,"generated_behavior":"wait_for_sleep \"$pid\" \"$name\" 5"}"#,
            },
            Case {
                label: "tcp implicit host and default timeout",
                readiness: ReadinessSpec::Tcp {
                    host: None,
                    port: 7001,
                    timeout: None,
                },
                timeout_override: None,
                log_file: None,
                expected_json: r#"{"probe_type":"tcp","target":{"kind":"tcp","host":"127.0.0.1","port":7001},"timeout_seconds":60,"required_tool":"bash /dev/tcp in rendered jobs","generated_behavior":"wait_for_tcp \"$pid\" \"$name\" 127.0.0.1 7001 60"}"#,
            },
            Case {
                label: "tcp explicit timeout",
                readiness: ReadinessSpec::Tcp {
                    host: Some("node02".into()),
                    port: 7002,
                    timeout: Some(crate::spec::SpecDuration(17)),
                },
                timeout_override: None,
                log_file: None,
                expected_json: r#"{"probe_type":"tcp","target":{"kind":"tcp","host":"node02","port":7002},"timeout_seconds":17,"required_tool":"bash /dev/tcp in rendered jobs","generated_behavior":"wait_for_tcp \"$pid\" \"$name\" node02 7002 17"}"#,
            },
            Case {
                label: "tcp override beats explicit timeout",
                readiness: ReadinessSpec::Tcp {
                    host: Some("node03".into()),
                    port: 7003,
                    timeout: Some(crate::spec::SpecDuration(17)),
                },
                timeout_override: Some(23),
                log_file: None,
                expected_json: r#"{"probe_type":"tcp","target":{"kind":"tcp","host":"node03","port":7003},"timeout_seconds":23,"required_tool":"bash /dev/tcp in rendered jobs","generated_behavior":"wait_for_tcp \"$pid\" \"$name\" node03 7003 23"}"#,
            },
            Case {
                label: "log default timeout and file",
                readiness: ReadinessSpec::Log {
                    pattern: "ready.*now".into(),
                    timeout: None,
                },
                timeout_override: None,
                log_file: Some(PathBuf::from("/tmp/app.log")),
                expected_json: r#"{"probe_type":"log","target":{"kind":"log","pattern":"ready.*now","log_file":"/tmp/app.log"},"timeout_seconds":60,"required_tool":"grep in rendered jobs","generated_behavior":"wait_for_log \"$pid\" \"$name\" \"$LOG_DIR/<service>.log\" <pattern> 60"}"#,
            },
            Case {
                label: "log override beats explicit timeout",
                readiness: ReadinessSpec::Log {
                    pattern: "READY".into(),
                    timeout: Some(crate::spec::SpecDuration(17)),
                },
                timeout_override: Some(23),
                log_file: None,
                expected_json: r#"{"probe_type":"log","target":{"kind":"log","pattern":"READY","log_file":null},"timeout_seconds":23,"required_tool":"grep in rendered jobs","generated_behavior":"wait_for_log \"$pid\" \"$name\" \"$LOG_DIR/<service>.log\" <pattern> 23"}"#,
            },
            Case {
                label: "http default timeout",
                readiness: ReadinessSpec::Http {
                    url: "http://127.0.0.1:8080/health".into(),
                    status_code: 204,
                    timeout: None,
                },
                timeout_override: None,
                log_file: None,
                expected_json: r#"{"probe_type":"http","target":{"kind":"http","url":"http://127.0.0.1:8080/health","expected_status":204},"timeout_seconds":60,"required_tool":"curl","generated_behavior":"wait_for_http \"$pid\" \"$name\" http://127.0.0.1:8080/health 204 60"}"#,
            },
            Case {
                label: "http explicit timeout",
                readiness: ReadinessSpec::Http {
                    url: "https://node02/ready".into(),
                    status_code: 200,
                    timeout: Some(crate::spec::SpecDuration(17)),
                },
                timeout_override: None,
                log_file: None,
                expected_json: r#"{"probe_type":"http","target":{"kind":"http","url":"https://node02/ready","expected_status":200},"timeout_seconds":17,"required_tool":"curl","generated_behavior":"wait_for_http \"$pid\" \"$name\" https://node02/ready 200 17"}"#,
            },
            Case {
                label: "http override beats explicit timeout",
                readiness: ReadinessSpec::Http {
                    url: "https://node03/ready".into(),
                    status_code: 201,
                    timeout: Some(crate::spec::SpecDuration(17)),
                },
                timeout_override: Some(23),
                log_file: None,
                expected_json: r#"{"probe_type":"http","target":{"kind":"http","url":"https://node03/ready","expected_status":201},"timeout_seconds":23,"required_tool":"curl","generated_behavior":"wait_for_http \"$pid\" \"$name\" https://node03/ready 201 23"}"#,
            },
        ];

        for case in cases {
            let description =
                describe_readiness_probe(&case.readiness, case.timeout_override, case.log_file);
            assert_eq!(
                serde_json::to_string(&description).expect("serialize readiness description"),
                case.expected_json,
                "{}",
                case.label
            );
        }
    }

    #[test]
    fn host_probe_runs_tcp_and_log_checks() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
        let port = listener.local_addr().expect("addr").port();
        let handle = std::thread::spawn(move || {
            let _ = listener.accept();
        });
        let description = describe_readiness_probe(
            &ReadinessSpec::Tcp {
                host: None,
                port,
                timeout: Some(crate::spec::SpecDuration(1)),
            },
            None,
            None,
        );
        assert!(run_readiness_probe(&description).expect("probe").passed);
        handle.join().expect("join");

        let mut file = tempfile::NamedTempFile::new().expect("temp log");
        writeln!(file, "server ready").expect("write");
        let description = describe_readiness_probe(
            &ReadinessSpec::Log {
                pattern: "server ready".into(),
                timeout: Some(crate::spec::SpecDuration(1)),
            },
            None,
            Some(file.path().to_path_buf()),
        );
        assert!(run_readiness_probe(&description).expect("probe").passed);
    }

    #[test]
    fn host_probe_covers_sleep_tcp_timeout_http_and_log_edge_cases() {
        // Sleep probe with 0s runs instantaneously.
        let sleep_desc = describe_readiness_probe(
            &ReadinessSpec::Sleep {
                duration: crate::spec::SpecDuration(0),
            },
            None,
            None,
        );
        let sleep_result = run_readiness_probe(&sleep_desc).expect("sleep probe");
        assert!(sleep_result.passed);
        assert!(
            sleep_result
                .diagnostics
                .iter()
                .any(|d| d.contains("slept for 0s"))
        );

        // TCP probe against a closed ephemeral port exercises retry sleep and timeout.
        let unused_port = {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
            listener.local_addr().expect("addr").port()
        };
        let mut diag = Vec::new();
        assert!(
            !wait_for_tcp(
                "127.0.0.1",
                unused_port,
                Duration::from_millis(300),
                &mut diag,
            )
            .expect("tcp timeout should not error")
        );
        assert!(diag.iter().any(|d| d.contains("timed out waiting")));

        // TCP probe with an unresolvable host records the resolution error.
        let mut resolve_diag = Vec::new();
        assert!(
            !wait_for_tcp(
                "definitely-invalid-host-name.invalid",
                80,
                Duration::ZERO,
                &mut resolve_diag,
            )
            .expect("tcp resolve timeout should not error")
        );
        assert!(
            resolve_diag
                .iter()
                .any(|d| d.contains("failed to resolve") || d.contains("timed out"))
        );

        // HTTP probe against local ephemeral HTTP servers covers both matching and mismatched status codes.
        let ok_listener = TcpListener::bind("127.0.0.1:0").expect("http 200 listener");
        let ok_port = ok_listener.local_addr().expect("ok addr").port();
        let ok_server = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = ok_listener.accept() {
                let mut buf = [0u8; 512];
                let _ = std::io::Read::read(&mut stream, &mut buf);
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                );
            }
        });
        let http_ok_desc = describe_readiness_probe(
            &ReadinessSpec::Http {
                url: format!("http://127.0.0.1:{ok_port}/ready"),
                status_code: 200,
                timeout: Some(crate::spec::SpecDuration(2)),
            },
            None,
            None,
        );
        let http_ok = run_readiness_probe(&http_ok_desc).expect("http 200 probe");
        assert!(http_ok.passed);
        assert!(
            http_ok
                .diagnostics
                .iter()
                .any(|d| d.contains("received HTTP 200"))
        );
        ok_server.join().expect("join ok server");

        let err_listener = TcpListener::bind("127.0.0.1:0").expect("http 503 listener");
        let err_port = err_listener.local_addr().expect("err addr").port();
        let err_server = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = err_listener.accept() {
                let mut buf = [0u8; 512];
                let _ = std::io::Read::read(&mut stream, &mut buf);
                let _ = stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 3\r\nConnection: close\r\n\r\nerr");
            }
        });
        let mut http_diag = Vec::new();
        assert!(
            !wait_for_http(
                &format!("http://127.0.0.1:{err_port}/ready"),
                200,
                Duration::ZERO,
                &mut http_diag,
            )
            .expect("http status mismatch should not error")
        );
        assert!(
            http_diag
                .iter()
                .any(|d| d.contains("received HTTP 503; expected 200"))
        );
        err_server.join().expect("join err server");

        // Log probe: invalid regex returns an error.
        let dir = tempfile::tempdir().expect("tempdir");
        let missing_log = dir.path().join("missing.log");
        let mut log_diag = Vec::new();
        let regex_err = wait_for_log("[unclosed", &missing_log, Duration::ZERO, &mut log_diag)
            .expect_err("invalid regex should error");
        assert!(regex_err.to_string().contains("not a valid regex"));

        // Log probe: missing file polls once and times out cleanly.
        assert!(
            !wait_for_log(
                "READY",
                &missing_log,
                Duration::from_millis(300),
                &mut log_diag,
            )
            .expect("missing log should time out cleanly")
        );
        assert!(
            log_diag
                .iter()
                .any(|d| d.contains("timed out waiting for pattern"))
        );

        // Log probe: non-NotFound open error (path beneath a regular file) bails.
        let regular_file = dir.path().join("regular");
        fs::write(&regular_file, "x").expect("write regular file");
        let invalid_log_path = regular_file.join("child.log");
        let open_err = wait_for_log("READY", &invalid_log_path, Duration::ZERO, &mut log_diag)
            .expect_err("open under regular file should fail");
        assert!(
            open_err
                .to_string()
                .contains("failed to read readiness log file")
        );

        // Log probe: truncated/rotated log file resets read offset and matches shorter new content.
        let rotating_log = dir.path().join("rotating.log");
        fs::write(
            &rotating_log,
            "initial verbose boot log line without match\n",
        )
        .expect("write initial log");
        let rotating_path_bg = rotating_log.clone();
        let writer = std::thread::spawn(move || {
            thread::sleep(Duration::from_millis(120));
            fs::write(&rotating_path_bg, "ok\n").expect("truncate log");
        });
        let mut rotate_diag = Vec::new();
        assert!(
            wait_for_log(
                "(?m)^ok$",
                &rotating_log,
                Duration::from_secs(2),
                &mut rotate_diag
            )
            .expect("rotated log should match")
        );
        writer.join().expect("join rotator");
    }

    #[cfg(unix)]
    #[test]
    fn http_readiness_enforces_curl_timeout_and_output_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let slow_curl = dir.path().join("slow-curl");
        crate::platform::write_test_script(&slow_curl, "#!/bin/sh\nsleep 10\n");
        let mut timeout_diag = Vec::new();
        let started = Instant::now();
        let passed = wait_for_http_with_bin(
            slow_curl.to_str().expect("utf8 path"),
            "http://127.0.0.1:9/health",
            200,
            Duration::ZERO,
            ProbeOptions {
                timeout: Duration::from_millis(100),
                max_output_bytes: 1024,
            },
            &mut timeout_diag,
        )
        .expect("bounded curl timeout should return Ok(false)");
        assert!(!passed);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "hanging curl must terminate promptly at probe timeout"
        );
        assert!(
            timeout_diag
                .iter()
                .any(|d| d.contains("curl probe timed out"))
        );

        let verbose_curl = dir.path().join("verbose-curl");
        crate::platform::write_test_script(
            &verbose_curl,
            "#!/bin/sh\nprintf '0123456789abcdef0123456789abcdef'\n",
        );
        let mut limit_diag = Vec::new();
        let passed = wait_for_http_with_bin(
            verbose_curl.to_str().expect("utf8 path"),
            "http://127.0.0.1:9/health",
            200,
            Duration::from_secs(2),
            ProbeOptions {
                timeout: Duration::from_secs(5),
                max_output_bytes: 8,
            },
            &mut limit_diag,
        )
        .expect("oversized curl output should return Ok(false)");
        assert!(!passed);
        assert!(
            limit_diag
                .iter()
                .any(|d| d.contains("curl probe output exceeded limit"))
        );
    }

    #[test]
    fn readiness_loops_abort_promptly_when_interrupted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing_log = dir.path().join("never-appears.log");
        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();

        let sleep_err = wait_for_sleep(30, &mut Vec::new()).expect_err("sleep interrupted");
        assert!(sleep_err.downcast_ref::<InterruptedError>().is_some());

        let tcp_err = wait_for_tcp("127.0.0.1", 1, Duration::from_secs(30), &mut Vec::new())
            .expect_err("tcp interrupted");
        assert!(tcp_err.downcast_ref::<InterruptedError>().is_some());

        let http_err = wait_for_http(
            "http://127.0.0.1:1/health",
            200,
            Duration::from_secs(30),
            &mut Vec::new(),
        )
        .expect_err("http interrupted");
        assert!(http_err.downcast_ref::<InterruptedError>().is_some());

        let log_err = wait_for_log(
            "READY",
            &missing_log,
            Duration::from_secs(30),
            &mut Vec::new(),
        )
        .expect_err("log interrupted");
        assert!(log_err.downcast_ref::<InterruptedError>().is_some());
    }

    #[test]
    fn log_readiness_rolling_window_bounds_memory_and_preserves_boundary_matches() {
        // Rolling window stays strictly capped and aligns on newlines to avoid
        // false line-start matches from trimmed mid-line suffixes.
        let mut window = Vec::new();
        for chunk in ["prefix_ok\n", "noise_line_one\n", "noise_line_two\n"] {
            append_to_rolling_window(&mut window, chunk.as_bytes(), 24);
            assert!(window.len() <= 24, "window exceeded cap: {}", window.len());
        }
        let anchored = Regex::new("(?m)^ok$").expect("regex");
        assert!(!anchored.is_match(&String::from_utf8_lossy(&window)));

        // End-to-end wait_for_log_with_limits matches across chunk boundaries in
        // a file many times larger than the rolling window.
        let dir = tempfile::tempdir().expect("tempdir");
        let large_log = dir.path().join("large.log");
        let mut payload = String::new();
        for i in 0..200 {
            payload.push_str(&format!("boot progress line {i:04} padding_ok\n"));
        }
        payload.push_str("SERVER_READY_TOKEN\n");
        fs::write(&large_log, &payload).expect("write large log");

        let mut diag = Vec::new();
        assert!(
            wait_for_log_with_limits(
                "(?m)^SERVER_READY_TOKEN$",
                &large_log,
                Duration::from_secs(2),
                64,
                17,
                128,
                &mut diag,
            )
            .expect("match across chunk boundary")
        );
        assert!(diag.iter().any(|d| d.contains("matched pattern")));

        // Line-anchored `^ok$` must NOT falsely match `padding_ok\n` even when
        // trimmed through a small rolling window.
        let mut false_match_diag = Vec::new();
        assert!(
            !wait_for_log_with_limits(
                "(?m)^ok$",
                &large_log,
                Duration::ZERO,
                32,
                13,
                1024 * 1024,
                &mut false_match_diag,
            )
            .expect("non-matching scan should complete cleanly")
        );
    }
}
