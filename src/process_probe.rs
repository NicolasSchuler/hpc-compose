//! Bounded execution and executable discovery for short diagnostic probes.

use std::ffi::OsStr;
use std::fmt;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_MAX_OUTPUT_BYTES: usize = 1024 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Limits applied to one short-lived diagnostic command.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ProbeOptions {
    pub(crate) timeout: Duration,
    /// Maximum bytes retained from each output stream. Excess bytes are still
    /// drained so a verbose child cannot block on a full pipe.
    pub(crate) max_output_bytes: usize,
}

impl Default for ProbeOptions {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TIMEOUT,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
        }
    }
}

/// Captured result of a diagnostic command.
#[derive(Debug)]
pub(crate) struct ProbeOutput {
    pub(crate) status: ExitStatus,
    pub(crate) stdout: Vec<u8>,
    pub(crate) stderr: Vec<u8>,
}

/// Failure to launch or finish a diagnostic command.
#[derive(Debug)]
pub(crate) enum ProbeError {
    Unavailable {
        command_name: String,
        binary: String,
        source: io::Error,
    },
    TimedOut {
        command_name: String,
        binary: String,
        timeout: Duration,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
        stdout_truncated: bool,
        stderr_truncated: bool,
    },
    OutputLimitExceeded {
        command_name: String,
        binary: String,
        max_output_bytes: usize,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
        stdout_truncated: bool,
        stderr_truncated: bool,
    },
    PostSpawnIo {
        command_name: String,
        binary: String,
        operation: &'static str,
        source: io::Error,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
        stdout_truncated: bool,
        stderr_truncated: bool,
    },
    Io(io::Error),
}

impl ProbeError {
    pub(crate) fn detail(&self) -> String {
        match self {
            Self::Unavailable {
                command_name,
                binary,
                source,
            } => command_unavailable_detail(command_name, binary, source),
            Self::TimedOut {
                command_name,
                binary,
                timeout,
                ..
            } => format!(
                "{command_name} timed out after {:.1}s at '{binary}'",
                timeout.as_secs_f64()
            ),
            Self::OutputLimitExceeded {
                command_name,
                binary,
                max_output_bytes,
                stdout_truncated,
                stderr_truncated,
                ..
            } => {
                let streams = match (*stdout_truncated, *stderr_truncated) {
                    (true, true) => "stdout and stderr",
                    (true, false) => "stdout",
                    (false, true) => "stderr",
                    (false, false) => "output",
                };
                format!(
                    "{command_name} exceeded the {max_output_bytes}-byte {streams} capture limit at '{binary}'"
                )
            }
            Self::PostSpawnIo {
                command_name,
                binary,
                operation,
                source,
                ..
            } => format!("{command_name} failed while {operation} at '{binary}': {source}"),
            Self::Io(err) => err.to_string(),
        }
    }

    pub(crate) fn captured_stdout(&self) -> &[u8] {
        match self {
            Self::TimedOut { stdout, .. }
            | Self::OutputLimitExceeded { stdout, .. }
            | Self::PostSpawnIo { stdout, .. } => stdout,
            _ => &[],
        }
    }

    pub(crate) fn captured_stderr(&self) -> &[u8] {
        match self {
            Self::TimedOut { stderr, .. }
            | Self::OutputLimitExceeded { stderr, .. }
            | Self::PostSpawnIo { stderr, .. } => stderr,
            _ => &[],
        }
    }

    pub(crate) fn captured_output_truncated(&self) -> (bool, bool) {
        match self {
            Self::TimedOut {
                stdout_truncated,
                stderr_truncated,
                ..
            }
            | Self::OutputLimitExceeded {
                stdout_truncated,
                stderr_truncated,
                ..
            }
            | Self::PostSpawnIo {
                stdout_truncated,
                stderr_truncated,
                ..
            } => (*stdout_truncated, *stderr_truncated),
            _ => (false, false),
        }
    }
}

impl fmt::Display for ProbeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.detail())
    }
}

impl std::error::Error for ProbeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Unavailable { source, .. }
            | Self::PostSpawnIo { source, .. }
            | Self::Io(source) => Some(source),
            Self::TimedOut { .. } | Self::OutputLimitExceeded { .. } => None,
        }
    }
}

/// Non-blocking status check result for a running probe child.
enum ChildPoll {
    Running,
    /// The child has exited. On Unix, `None` indicates exit was observed via
    /// `waitid(..., WNOWAIT)` so the child remains un-reaped (pinning its
    /// PID/PGID against reuse) until pipes finish or cleanup completes.
    Exited(Option<ExitStatus>),
}

/// Runs a short diagnostic command with bounded retained output.
pub(crate) fn run(
    command: &mut Command,
    command_name: &str,
    options: ProbeOptions,
) -> Result<ProbeOutput, ProbeError> {
    run_with_poller(command, command_name, options, poll_child_exited)
}

fn run_with_poller(
    command: &mut Command,
    command_name: &str,
    options: ProbeOptions,
    mut poll_child: impl FnMut(&mut std::process::Child) -> io::Result<ChildPoll>,
) -> Result<ProbeOutput, ProbeError> {
    let binary = command.get_program().to_string_lossy().into_owned();
    configure_process_group(command);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().map_err(|source| {
        if command_unavailable_error(&source) {
            ProbeError::Unavailable {
                command_name: command_name.to_string(),
                binary: binary.clone(),
                source,
            }
        } else {
            ProbeError::Io(source)
        }
    })?;

    let stdout_handle = PipeReader::start(child.stdout.take(), options.max_output_bytes);
    let stderr_handle = PipeReader::start(child.stderr.take(), options.max_output_bytes);
    let started = Instant::now();
    let mut exit_status = loop {
        match poll_child(&mut child) {
            Ok(ChildPoll::Exited(status)) => break status,
            Err(source) => {
                terminate_process_group(&mut child);
                let _ = child.wait();
                let (stdout, stderr) = finish_timed_out_pipe_readers(stdout_handle, stderr_handle);
                return Err(ProbeError::PostSpawnIo {
                    command_name: command_name.to_string(),
                    binary,
                    operation: "polling child status",
                    source,
                    stdout: stdout.bytes,
                    stderr: stderr.bytes,
                    stdout_truncated: stdout.truncated,
                    stderr_truncated: stderr.truncated,
                });
            }
            Ok(ChildPoll::Running) if started.elapsed() >= options.timeout => {
                terminate_process_group(&mut child);
                let _ = child.wait();
                let (stdout, stderr) = finish_timed_out_pipe_readers(stdout_handle, stderr_handle);
                return Err(ProbeError::TimedOut {
                    command_name: command_name.to_string(),
                    binary,
                    timeout: options.timeout,
                    stdout: stdout.bytes,
                    stderr: stderr.bytes,
                    stdout_truncated: stdout.truncated,
                    stderr_truncated: stderr.truncated,
                });
            }
            Ok(ChildPoll::Running) => std::thread::sleep(POLL_INTERVAL),
        }
    };

    while !stdout_handle.is_finished() || !stderr_handle.is_finished() {
        if started.elapsed() >= options.timeout {
            terminate_process_group(&mut child);
            let _ = child.wait();
            let (stdout, stderr) = finish_timed_out_pipe_readers(stdout_handle, stderr_handle);
            return Err(ProbeError::TimedOut {
                command_name: command_name.to_string(),
                binary,
                timeout: options.timeout,
                stdout: stdout.bytes,
                stderr: stderr.bytes,
                stdout_truncated: stdout.truncated,
                stderr_truncated: stderr.truncated,
            });
        }
        std::thread::sleep(POLL_INTERVAL);
    }

    let mut stdout_capture = join_pipe(stdout_handle, "stdout");
    let mut stderr_capture = join_pipe(stderr_handle, "stderr");
    let wait_result = match exit_status.take() {
        Some(status) => Ok(status),
        None => child.wait(),
    };
    if let Some(source) = stdout_capture
        .error
        .take()
        .or_else(|| stderr_capture.error.take())
    {
        return Err(ProbeError::PostSpawnIo {
            command_name: command_name.to_string(),
            binary,
            operation: "capturing child output",
            source,
            stdout: stdout_capture.output.bytes,
            stderr: stderr_capture.output.bytes,
            stdout_truncated: stdout_capture.output.truncated,
            stderr_truncated: stderr_capture.output.truncated,
        });
    }
    let status = match wait_result {
        Ok(status) => status,
        Err(source) => {
            return Err(ProbeError::PostSpawnIo {
                command_name: command_name.to_string(),
                binary,
                operation: "reaping child status",
                source,
                stdout: stdout_capture.output.bytes,
                stderr: stderr_capture.output.bytes,
                stdout_truncated: stdout_capture.output.truncated,
                stderr_truncated: stderr_capture.output.truncated,
            });
        }
    };
    let stdout = stdout_capture.output;
    let stderr = stderr_capture.output;
    if stdout.truncated || stderr.truncated {
        return Err(ProbeError::OutputLimitExceeded {
            command_name: command_name.to_string(),
            binary,
            max_output_bytes: options.max_output_bytes,
            stdout_truncated: stdout.truncated,
            stderr_truncated: stderr.truncated,
            stdout: stdout.bytes,
            stderr: stderr.bytes,
        });
    }
    Ok(ProbeOutput {
        status,
        stdout: stdout.bytes,
        stderr: stderr.bytes,
    })
}

#[cfg(unix)]
fn poll_child_exited(child: &mut std::process::Child) -> io::Result<ChildPoll> {
    let pid = child.id();
    let Ok(pid_i32) = i32::try_from(pid) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("child pid {pid} exceeds i32::MAX"),
        ));
    };
    if pid_i32 <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid child pid {pid}"),
        ));
    }
    loop {
        // SAFETY: `siginfo_t` is a plain C struct; zero-initialization is valid
        // and required by POSIX `waitid(..., WNOHANG)` so callers can distinguish
        // "still running" (`si_pid == 0`) from an exited child.
        let mut siginfo: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: `pid_i32 > 0` is our un-reaped child process; `WNOWAIT` leaves
        // the child in the process table so its PID/PGID cannot be recycled until
        // `child.wait()` reaps it after pipes drain or cleanup finishes.
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid_i32 as libc::id_t,
                &mut siginfo,
                libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
            )
        };
        if rc == 0 {
            // SAFETY: `siginfo` was zeroed before `waitid` and populated on
            // success; `si_pid() != 0` iff the child has entered a waitable
            // exited state.
            let exited = unsafe { siginfo.si_pid() } != 0;
            return Ok(if exited {
                ChildPoll::Exited(None)
            } else {
                ChildPoll::Running
            });
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }
}

#[cfg(not(unix))]
fn poll_child_exited(child: &mut std::process::Child) -> io::Result<ChildPoll> {
    Ok(match child.try_wait()? {
        Some(status) => ChildPoll::Exited(Some(status)),
        None => ChildPoll::Running,
    })
}

/// A process-group kill cannot guarantee EOF. A descendant can inherit the
/// pipe and outlive the group. Give both readers the same short drain window.
fn finish_timed_out_pipe_readers(
    stdout: PipeReader,
    stderr: PipeReader,
) -> (BoundedBytes, BoundedBytes) {
    let deadline = Instant::now() + Duration::from_millis(200);
    (stdout.finish_by(deadline), stderr.finish_by(deadline))
}

#[cfg(unix)]
fn configure_process_group(command: &mut Command) {
    use std::os::unix::process::CommandExt;
    command.process_group(0);
}

#[cfg(not(unix))]
fn configure_process_group(_command: &mut Command) {}

#[cfg(unix)]
fn terminate_process_group(child: &mut std::process::Child) {
    let Ok(pid) = i32::try_from(child.id()) else {
        let _ = child.kill();
        return;
    };
    if pid <= 0 {
        let _ = child.kill();
        return;
    }
    // SAFETY: `pid > 0`, and the child was placed in a new process group whose
    // pgid equals its pid and remains un-reaped until after this signal is
    // sent, so `-pid` targets only this probe group and cannot hit a reused pid.
    let killed = unsafe { libc::kill(-pid, libc::SIGKILL) } == 0;
    if !killed {
        let _ = child.kill();
    }
}

#[cfg(not(unix))]
fn terminate_process_group(child: &mut std::process::Child) {
    let _ = child.kill();
}

/// Builds and runs a short diagnostic command with the default limits.
pub(crate) fn capture(
    binary: impl AsRef<OsStr>,
    args: &[&str],
    command_name: &str,
) -> Result<ProbeOutput, ProbeError> {
    let mut command = Command::new(binary);
    command.args(args);
    run(&mut command, command_name, ProbeOptions::default())
}

#[derive(Default)]
struct BoundedBytes {
    bytes: Vec<u8>,
    truncated: bool,
}

struct PipeCapture {
    output: BoundedBytes,
    error: Option<io::Error>,
}

/// Keep captured output accessible even while the next read waits for EOF.
/// No lock is held during I/O. Once the caller has taken the buffer, a late
/// writer can wake the reader, but cannot grow the buffer again.
pub(crate) struct PipeReader {
    output: Arc<Mutex<Option<BoundedBytes>>>,
    handle: Option<std::thread::JoinHandle<io::Result<()>>>,
}

impl PipeReader {
    pub(crate) fn start(pipe: Option<impl Read + Send + 'static>, limit: usize) -> Self {
        let output = Arc::new(Mutex::new(Some(BoundedBytes::default())));
        let handle = pipe.map(|mut pipe| {
            let output = Arc::clone(&output);
            std::thread::spawn(move || {
                let mut buffer = [0_u8; 8192];
                loop {
                    let read = match pipe.read(&mut buffer) {
                        Ok(0) => break,
                        Ok(n) => n,
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(err) => return Err(err),
                    };
                    let mut guard = output.lock().unwrap_or_else(|e| e.into_inner());
                    let Some(captured) = guard.as_mut() else {
                        break;
                    };
                    let retained = read.min(limit.saturating_sub(captured.bytes.len()));
                    captured.bytes.extend_from_slice(&buffer[..retained]);
                    captured.truncated |= retained < read;
                }
                Ok(())
            })
        });
        Self { output, handle }
    }

    fn is_finished(&self) -> bool {
        self.handle
            .as_ref()
            .is_none_or(std::thread::JoinHandle::is_finished)
    }

    fn take_output(&self) -> BoundedBytes {
        self.output
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .unwrap_or_default()
    }

    fn finish_by(self, deadline: Instant) -> BoundedBytes {
        while !self.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        // Dropping a blocked join handle detaches the reader. It will exit on
        // the next read, without delaying a timeout or losing partial output.
        self.take_output()
    }

    /// Remote callers manage process status and both drain deadlines themselves.
    pub(crate) fn bytes_by(self, deadline: Instant) -> Vec<u8> {
        self.finish_by(deadline).bytes
    }
}

fn join_pipe(mut reader: PipeReader, stream: &'static str) -> PipeCapture {
    let error = reader.handle.take().and_then(|handle| match handle.join() {
        Ok(Ok(())) => None,
        Ok(Err(source)) => Some(io::Error::new(
            source.kind(),
            format!("failed to read probe {stream}: {source}"),
        )),
        Err(_) => Some(io::Error::other(format!(
            "probe {stream} reader thread panicked"
        ))),
    });
    PipeCapture {
        output: reader.take_output(),
        error,
    }
}

pub(crate) fn command_unavailable_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
    )
}

pub(crate) fn command_unavailable_detail(
    command_name: &str,
    binary: &str,
    err: &io::Error,
) -> String {
    match err.kind() {
        io::ErrorKind::NotFound => format!("{command_name} not available at '{binary}' ({err})"),
        io::ErrorKind::PermissionDenied => {
            format!("{command_name} not executable at '{binary}' ({err})")
        }
        _ => format!("{command_name} unavailable at '{binary}' ({err})"),
    }
}

/// Why a requested executable could not be resolved.
#[derive(Debug)]
pub(crate) enum ExecutableError {
    NotFound(String),
    NotAFile(PathBuf),
    NotExecutable(PathBuf),
    Metadata { path: PathBuf, source: io::Error },
}

impl fmt::Display for ExecutableError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(binary) => write!(formatter, "executable '{binary}' was not found"),
            Self::NotAFile(path) => write!(formatter, "'{}' is not a file", path.display()),
            Self::NotExecutable(path) => {
                write!(formatter, "'{}' is not executable", path.display())
            }
            Self::Metadata { path, source } => {
                write!(
                    formatter,
                    "failed to inspect '{}': {source}",
                    path.display()
                )
            }
        }
    }
}

impl std::error::Error for ExecutableError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Metadata { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// Resolves an explicit path or a command name on `PATH` to an executable file.
pub(crate) fn resolve_executable(binary: &str) -> Result<PathBuf, ExecutableError> {
    if explicit_path(binary) {
        return validate_executable(PathBuf::from(binary));
    }

    let Some(path_var) = std::env::var_os("PATH") else {
        return Err(ExecutableError::NotFound(binary.to_string()));
    };
    let mut unsuitable = None;
    for dir in std::env::split_paths(&path_var) {
        match validate_executable(dir.join(binary)) {
            Ok(path) => return Ok(path),
            Err(ExecutableError::NotFound(_)) => {}
            Err(err) => {
                unsuitable.get_or_insert(err);
            }
        }
    }
    Err(unsuitable.unwrap_or_else(|| ExecutableError::NotFound(binary.to_string())))
}

fn explicit_path(binary: &str) -> bool {
    let path = Path::new(binary);
    path.is_absolute() || binary.contains('/') || binary.contains('\\')
}

fn validate_executable(path: PathBuf) -> Result<PathBuf, ExecutableError> {
    let metadata = match fs::metadata(&path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(ExecutableError::NotFound(path.display().to_string()));
        }
        Err(source) => return Err(ExecutableError::Metadata { path, source }),
    };
    if !metadata.is_file() {
        return Err(ExecutableError::NotAFile(path));
    }
    if !metadata_is_executable(&metadata) {
        return Err(ExecutableError::NotExecutable(path));
    }
    Ok(path)
}

#[cfg(unix)]
fn metadata_is_executable(metadata: &fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    metadata.permissions().mode() & 0o111 != 0
}

#[cfg(not(unix))]
fn metadata_is_executable(_metadata: &fs::Metadata) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    fn write_script(dir: &Path, name: &str, body: &str, executable: bool) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let path = dir.join(name);
        fs::write(&path, body).expect("script");
        let mode = if executable { 0o755 } else { 0o644 };
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).expect("permissions");
        path
    }

    #[cfg(unix)]
    fn run_after_child_ready(
        command: &mut Command,
        command_name: &str,
        options: ProbeOptions,
        ready_path: &Path,
    ) -> (Result<ProbeOutput, ProbeError>, Option<Instant>) {
        let readiness_deadline = Instant::now() + Duration::from_secs(10);
        let mut ready_at = None;
        let result = run_with_poller(command, command_name, options, |child| {
            if ready_at.is_none() {
                while !ready_path.exists() {
                    if let ChildPoll::Exited(status) = poll_child_exited(child)? {
                        return Ok(ChildPoll::Exited(status));
                    }
                    if Instant::now() >= readiness_deadline {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "probe fixture did not publish output readiness",
                        ));
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                ready_at = Some(Instant::now());
            }
            poll_child_exited(child)
        });
        (result, ready_at)
    }

    #[cfg(unix)]
    #[test]
    fn probe_captures_success_and_failure() {
        let temp = tempfile::tempdir().expect("tempdir");
        let success = write_script(
            temp.path(),
            "success",
            "#!/bin/sh\nprintf 'hello'\nprintf 'note' >&2\n",
            true,
        );
        let mut command = Command::new(success);
        let output = run(&mut command, "success", ProbeOptions::default()).expect("success");
        assert!(output.status.success());
        assert_eq!(output.stdout, b"hello");
        assert_eq!(output.stderr, b"note");

        let failure = write_script(temp.path(), "failure", "#!/bin/sh\nexit 7\n", true);
        let mut command = Command::new(failure);
        let output = run(&mut command, "failure", ProbeOptions::default()).expect("capture");
        assert_eq!(output.status.code(), Some(7));
    }

    #[cfg(unix)]
    #[test]
    fn probe_timeout_returns_promptly() {
        let temp = tempfile::tempdir().expect("tempdir");
        let published = temp.path().join("published");
        let script = write_script(
            temp.path(),
            "slow",
            &format!(
                "#!/bin/sh\nprintf '123;cluster\\n'\nprintf 'accepted\\n' >&2\n: > {}\nsleep 30\n",
                crate::shell_quote::quote(&published.display().to_string())
            ),
            true,
        );
        let mut command = Command::new(script);
        let (result, ready_at) = run_after_child_ready(
            &mut command,
            "slow",
            ProbeOptions {
                timeout: Duration::from_millis(50),
                ..ProbeOptions::default()
            },
            &published,
        );
        let error = result.expect_err("timeout");
        assert!(matches!(error, ProbeError::TimedOut { .. }));
        assert_eq!(error.captured_stdout(), b"123;cluster\n");
        assert_eq!(error.captured_stderr(), b"accepted\n");
        assert_eq!(error.captured_output_truncated(), (false, false));
        let elapsed = ready_at.expect("child readiness").elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "probe did not return promptly after its child published readiness ({elapsed:?})"
        );
    }

    #[cfg(unix)]
    #[test]
    fn probe_timeout_marks_bounded_partial_output_as_truncated() {
        let temp = tempfile::tempdir().expect("tempdir");
        let published = temp.path().join("published");
        let script = write_script(
            temp.path(),
            "verbose-timeout",
            &format!(
                "#!/bin/sh\nprintf '123456'\nprintf 'abcdef' >&2\n: > {}\nsleep 10\n",
                crate::shell_quote::quote(&published.display().to_string())
            ),
            true,
        );
        let mut command = Command::new(script);
        let (result, _ready_at) = run_after_child_ready(
            &mut command,
            "verbose timeout",
            ProbeOptions {
                timeout: Duration::from_millis(50),
                max_output_bytes: 3,
            },
            &published,
        );
        let error = result.expect_err("timeout");

        assert!(
            matches!(error, ProbeError::TimedOut { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(error.captured_stdout(), b"123");
        assert_eq!(error.captured_stderr(), b"abc");
        assert_eq!(error.captured_output_truncated(), (true, true));
    }

    #[cfg(unix)]
    #[test]
    fn output_limit_error_retains_bounded_output_for_cleanup_protocols() {
        let temp = tempfile::tempdir().expect("tempdir");
        let script = write_script(
            temp.path(),
            "verbose-success",
            "#!/bin/sh\nprintf '999;cluster\\nextra'\nprintf 'stderr-data' >&2\n",
            true,
        );
        let mut command = Command::new(script);
        let error = run(
            &mut command,
            "verbose success",
            ProbeOptions {
                timeout: Duration::from_secs(10),
                max_output_bytes: 12,
            },
        )
        .expect_err("bounded output overflow");

        assert!(matches!(error, ProbeError::OutputLimitExceeded { .. }));
        assert_eq!(error.captured_stdout(), b"999;cluster\n");
        assert_eq!(error.captured_stderr(), b"stderr-data");
        assert_eq!(error.captured_output_truncated(), (true, false));
    }

    #[cfg(unix)]
    #[test]
    fn injected_post_spawn_poll_error_cleans_process_group_and_keeps_output() {
        let temp = tempfile::tempdir().expect("tempdir");
        let published = temp.path().join("published");
        let descendant_survived = temp.path().join("descendant-survived");
        let script = write_script(
            temp.path(),
            "poll-error",
            &format!(
                "#!/bin/sh\nprintf '777;cluster\\n'\n(sleep 1; : > {}) &\n: > {}\nsleep 10\n",
                crate::shell_quote::quote(&descendant_survived.display().to_string()),
                crate::shell_quote::quote(&published.display().to_string())
            ),
            true,
        );
        let mut command = Command::new(script);
        let mut ready_at = None;
        let error = run_with_poller(
            &mut command,
            "injected poll error",
            ProbeOptions {
                timeout: Duration::from_secs(10),
                max_output_bytes: 64,
            },
            |_| {
                if published.exists() {
                    ready_at = Some(Instant::now());
                    Err(io::Error::other("injected child-status poll failure"))
                } else {
                    Ok(ChildPoll::Running)
                }
            },
        )
        .expect_err("injected post-spawn failure");

        assert!(matches!(error, ProbeError::PostSpawnIo { .. }));
        assert_eq!(error.captured_stdout(), b"777;cluster\n");
        assert!(
            ready_at.expect("child readiness").elapsed() < Duration::from_secs(1),
            "post-spawn cleanup did not return promptly after child readiness"
        );
        std::thread::sleep(Duration::from_millis(1_200));
        assert!(
            !descendant_survived.exists(),
            "post-spawn I/O failure left a probe descendant alive"
        );
    }

    #[test]
    fn pipe_read_error_retains_bytes_read_before_failure() {
        struct PartialThenError {
            emitted: bool,
        }

        impl Read for PartialThenError {
            fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
                if self.emitted {
                    return Err(io::Error::other("injected pipe read failure"));
                }
                self.emitted = true;
                let bytes = b"888;cluster\n";
                buffer[..bytes.len()].copy_from_slice(bytes);
                Ok(bytes.len())
            }
        }

        let capture = join_pipe(
            PipeReader::start(Some(PartialThenError { emitted: false }), 64),
            "stdout",
        );
        assert_eq!(capture.output.bytes, b"888;cluster\n");
        assert!(capture.error.is_some());
    }

    #[test]
    fn pipe_reader_join_failure_becomes_captured_io_error() {
        struct BrokenPipe;
        impl Read for BrokenPipe {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                panic!("injected pipe reader panic");
            }
        }
        let capture = join_pipe(PipeReader::start(Some(BrokenPipe), 64), "stderr");
        assert!(capture.output.bytes.is_empty());
        assert!(
            capture
                .error
                .expect("join failure")
                .to_string()
                .contains("reader thread panicked")
        );
    }

    #[cfg(unix)]
    #[test]
    fn probe_timeout_kills_background_descendant_holding_pipes() {
        let temp = tempfile::tempdir().expect("tempdir");
        let published = temp.path().join("published");
        let script = write_script(
            temp.path(),
            "background",
            &format!(
                "#!/bin/sh\nsleep 2 &\n: > {}\nexit 0\n",
                crate::shell_quote::quote(&published.display().to_string())
            ),
            true,
        );
        let mut command = Command::new(script);
        let (result, ready_at) = run_after_child_ready(
            &mut command,
            "background",
            ProbeOptions {
                timeout: Duration::from_millis(50),
                ..ProbeOptions::default()
            },
            &published,
        );
        let error = result.expect_err("background process must not extend the probe indefinitely");
        assert!(matches!(error, ProbeError::TimedOut { .. }));
        assert!(ready_at.expect("child readiness").elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn timeout_cleanup_keeps_acknowledgement_when_a_descendant_holds_the_pipe_open() {
        use std::sync::mpsc;

        struct HeldOpen {
            ready: mpsc::Sender<()>,
            release: mpsc::Receiver<()>,
        }
        impl Read for HeldOpen {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                self.ready.send(()).unwrap();
                let _ = self.release.recv_timeout(Duration::from_secs(5));
                Ok(0)
            }
        }
        let (ready, waiting) = mpsc::channel();
        let (release, held) = mpsc::channel();
        let pipe = io::Cursor::new(b"123;cluster\nmore").chain(HeldOpen {
            ready,
            release: held,
        });
        let stdout = PipeReader::start(Some(pipe), 12);
        let stderr = PipeReader::start(Some(io::Cursor::new(b"accepted")), 128);
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        let started = Instant::now();
        let (ack, diagnostic) = finish_timed_out_pipe_readers(stdout, stderr);
        drop(release);
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(ack.bytes, b"123;cluster\n");
        assert!(ack.truncated);
        assert_eq!(diagnostic.bytes, b"accepted");
        assert!(!diagnostic.truncated);
    }

    #[cfg(unix)]
    #[test]
    fn probe_drains_but_only_retains_bounded_output() {
        let temp = tempfile::tempdir().expect("tempdir");
        let script = write_script(
            temp.path(),
            "verbose",
            "#!/bin/sh\ni=0; while [ $i -lt 10000 ]; do printf x; printf y >&2; i=$((i+1)); done\n",
            true,
        );
        let mut command = Command::new(script);
        let error = run(
            &mut command,
            "verbose",
            ProbeOptions {
                max_output_bytes: 128,
                ..ProbeOptions::default()
            },
        )
        .expect_err("oversized output");
        assert!(matches!(
            error,
            ProbeError::OutputLimitExceeded {
                stdout_truncated: true,
                stderr_truncated: true,
                ..
            }
        ));
    }

    #[cfg(unix)]
    #[test]
    fn executable_lookup_rejects_directory_and_non_executable_file() {
        let temp = tempfile::tempdir().expect("tempdir");
        assert!(matches!(
            resolve_executable(temp.path().to_str().expect("path")),
            Err(ExecutableError::NotAFile(_))
        ));
        let file = write_script(temp.path(), "plain", "#!/bin/sh\n", false);
        assert!(matches!(
            resolve_executable(file.to_str().expect("path")),
            Err(ExecutableError::NotExecutable(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn poll_child_exited_keeps_child_unreaped_until_explicit_wait() {
        let temp = tempfile::tempdir().expect("tempdir");
        let script = write_script(temp.path(), "fast-exit", "#!/bin/sh\nexit 7\n", true);
        let mut command = Command::new(script);
        configure_process_group(&mut command);
        let mut child = command.spawn().expect("spawn");
        let pid = i32::try_from(child.id()).expect("valid child pid");
        assert!(pid > 0);

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match poll_child_exited(&mut child).expect("poll child") {
                ChildPoll::Exited(None) => break,
                ChildPoll::Exited(Some(_)) => panic!("unix poll must not reap via try_wait"),
                ChildPoll::Running => {
                    assert!(Instant::now() < deadline, "child did not exit in time");
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }

        // Because `waitid(..., WNOWAIT)` does not reap the child, a second poll
        // still observes the exited zombie and the PID remains reserved in the
        // process table until `child.wait()` runs.
        assert!(matches!(
            poll_child_exited(&mut child).expect("second poll"),
            ChildPoll::Exited(None)
        ));
        assert_eq!(
            unsafe { libc::kill(pid, 0) },
            0,
            "un-reaped zombie must keep PID reserved"
        );

        let status = child.wait().expect("reap child");
        assert_eq!(status.code(), Some(7));
    }

    #[cfg(unix)]
    #[test]
    fn probe_captures_signal_terminated_child_status() {
        use std::os::unix::process::ExitStatusExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let script = write_script(temp.path(), "self-term", "#!/bin/sh\nkill -TERM $$\n", true);
        let mut command = Command::new(script);
        let output = run(&mut command, "self-term", ProbeOptions::default()).expect("capture");
        assert_eq!(output.status.signal(), Some(libc::SIGTERM));
    }
}
