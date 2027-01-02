//! Bounded subprocess execution with Unix process-group isolation and pipe draining.

use std::io::Read;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Default timeout in seconds for read-only `hpc-compose` CLI invocations.
pub(crate) const DEFAULT_CLI_TIMEOUT_SECS: u64 = 30;
/// Default [`Duration`] timeout for read-only `hpc-compose` CLI invocations.
pub(crate) const DEFAULT_CLI_TIMEOUT: Duration = Duration::from_secs(DEFAULT_CLI_TIMEOUT_SECS);

const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(200);
const POLL_INITIAL_MS: u64 = 2;
const POLL_MAX_MS: u64 = 20;

#[cfg(unix)]
unsafe extern "C" {
    fn kill(pid: std::ffi::c_int, sig: std::ffi::c_int) -> std::ffi::c_int;
}

#[cfg(unix)]
const SIGKILL: std::ffi::c_int = 9;

/// Captured output and termination state of a bounded child process.
pub(crate) struct BoundedCommandOutput {
    pub(crate) status: Option<ExitStatus>,
    pub(crate) stdout: Vec<u8>,
    pub(crate) stderr: Vec<u8>,
    pub(crate) timed_out: bool,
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

#[cfg(unix)]
fn kill_process_group(pgid: Option<std::ffi::c_int>) {
    if let Some(pgid) = pgid {
        // SAFETY: `child` was spawned with `process_group(0)` and `pgid > 0`.
        // Either `child` is not yet reaped or a descendant in its group still
        // holds an output pipe open, pinning `pgid` to that process group.
        unsafe {
            kill(-pgid, SIGKILL);
        }
    }
}

/// Runs `cmd` in its own Unix process group with background stdout/stderr pipe
/// draining, killing the entire process group if `timeout` elapses (including
/// if a detached grandchild holds stdout/stderr open past `timeout`).
pub(crate) fn run_command_bounded(
    mut cmd: Command,
    timeout: Duration,
) -> std::io::Result<BoundedCommandOutput> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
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
    let stdout_rx = child.stdout.take().map(spawn_pipe_reader);
    let stderr_rx = child.stderr.take().map(spawn_pipe_reader);

    let deadline = Instant::now() + timeout;
    let mut status = None;
    let mut timed_out = false;
    let mut poll_ms = POLL_INITIAL_MS;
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
                poll_ms = (poll_ms * 2).min(POLL_MAX_MS);
            }
        }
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

    Ok(BoundedCommandOutput {
        status,
        stdout,
        stderr,
        timed_out,
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn captures_stdout_stderr_and_enforces_timeout_including_grandchildren() {
        let mut ok_cmd = Command::new("/bin/sh");
        ok_cmd.args(["-c", "printf out; printf err >&2"]);
        let out = run_command_bounded(ok_cmd, Duration::from_secs(5)).unwrap();
        assert!(!out.timed_out);
        assert!(out.status.unwrap().success());
        assert_eq!(out.stdout, b"out");
        assert_eq!(out.stderr, b"err");

        let mut slow_cmd = Command::new("/bin/sh");
        slow_cmd.args(["-c", "sleep 30"]);
        let t0 = Instant::now();
        let slow = run_command_bounded(slow_cmd, Duration::from_millis(120)).unwrap();
        assert!(slow.timed_out);
        assert!(t0.elapsed() < Duration::from_secs(5));

        let mut leaky_cmd = Command::new("/bin/sh");
        leaky_cmd.args(["-c", "(sleep 30) & exit 0"]);
        let t1 = Instant::now();
        let leaky = run_command_bounded(leaky_cmd, Duration::from_millis(120)).unwrap();
        assert!(leaky.timed_out);
        assert!(t1.elapsed() < Duration::from_secs(5));
    }
}
