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

/// Checks whether OS process `pid` currently exists (`kill(pid, 0)` on Unix).
#[must_use]
pub(crate) fn pid_is_running(pid: u32) -> bool {
    #[cfg(unix)]
    {
        if pid == 0 || pid > i32::MAX as u32 {
            return false;
        }
        // SAFETY: `pid` is checked to be in `1..=i32::MAX`; signal 0 performs
        // an existence/permission probe without delivering a signal.
        let result = unsafe { libc::kill(pid as i32, 0) };
        if result == 0 {
            return true;
        }
        let error = io::Error::last_os_error();
        matches!(error.raw_os_error(), Some(libc::EPERM))
    }

    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}

/// Returns `true` when Unix process `pid` is in zombie (`Z`) state, without
/// calling `waitpid` (so owners of a `Child` handle keep their exit status).
#[cfg(unix)]
#[must_use]
pub(crate) fn process_is_zombie(pid: u32) -> bool {
    if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat"))
        && let Some((_, rest)) = stat.rsplit_once(')')
    {
        return rest.trim_start().starts_with('Z');
    }
    let pid_arg = pid.to_string();
    if let Ok(output) = capture("ps", &["-p", &pid_arg, "-o", "stat="], "ps")
        && output.status.success()
    {
        return String::from_utf8_lossy(&output.stdout)
            .trim()
            .starts_with('Z');
    }
    false
}

/// Returns whether `pid` is alive and not an unreaped zombie.
#[must_use]
pub(crate) fn process_is_alive_non_zombie(pid: u32) -> bool {
    #[cfg(unix)]
    if pid > 0 && pid <= i32::MAX as u32 && process_is_zombie(pid) {
        return false;
    }
    pid_is_running(pid)
}

/// Returns the approximate Unix start timestamp (seconds) of `pid` from Linux
/// procfs (`/proc/{pid}/stat` field 22 + `/proc/stat` `btime`), or `None` when
/// procfs is unavailable.
#[cfg(unix)]
#[must_use]
pub(crate) fn process_start_epoch(pid: u32) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (_, after_comm) = stat.rsplit_once(')')?;
    let ticks = after_comm.split_whitespace().nth(19)?.parse::<u64>().ok()?;
    let system = fs::read_to_string("/proc/stat").ok()?;
    let boot = system
        .lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .parse::<u64>()
        .ok()?;
    // SAFETY: `sysconf(_SC_CLK_TCK)` takes a constant selector with no pointers.
    let hz = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).ok()?;
    boot.checked_add(ticks.checked_div(hz)?)
}

#[cfg(not(unix))]
#[must_use]
pub(crate) fn process_start_epoch(_pid: u32) -> Option<u64> {
    None
}

/// Raw OS command line read for PID-reuse verification.
pub(crate) enum ProcessCommandLine {
    /// Process exited or could not be inspected.
    Unavailable,
    /// Raw bytes from `/proc/{pid}/cmdline` (NUL-separated) or `ps` output.
    #[cfg(unix)]
    Bytes(Vec<u8>),
    /// UTF-8 command line on non-Unix platforms.
    #[cfg(not(unix))]
    Line(String),
}

/// Reads the command line of `pid` while preserving argv NUL boundaries from
/// `/proc/{pid}/cmdline` when present, falling back to a bounded `ps` probe.
#[must_use]
pub(crate) fn read_process_command_line(pid: u32) -> ProcessCommandLine {
    let pid_arg = pid.to_string();
    #[cfg(unix)]
    {
        if let Ok(raw) = fs::read(format!("/proc/{pid}/cmdline")) {
            return if raw.is_empty() {
                ProcessCommandLine::Unavailable
            } else {
                ProcessCommandLine::Bytes(raw)
            };
        }
        match capture("ps", &["-p", &pid_arg, "-o", "command="], "ps") {
            Ok(output) if output.status.success() => {
                let mut raw = output.stdout;
                while raw.last() == Some(&b'\n') {
                    raw.pop();
                }
                if raw.iter().any(|b| !b.is_ascii_whitespace()) {
                    ProcessCommandLine::Bytes(raw)
                } else {
                    ProcessCommandLine::Unavailable
                }
            }
            _ => ProcessCommandLine::Unavailable,
        }
    }
    #[cfg(not(unix))]
    {
        if let Ok(raw) = fs::read(format!("/proc/{pid}/cmdline")) {
            return match String::from_utf8(raw) {
                Ok(line) if !line.is_empty() => ProcessCommandLine::Line(line),
                _ => ProcessCommandLine::Unavailable,
            };
        }
        match capture("ps", &["-p", &pid_arg, "-o", "command="], "ps") {
            Ok(output) if output.status.success() => match String::from_utf8(output.stdout) {
                Ok(line) if !line.trim().is_empty() => {
                    ProcessCommandLine::Line(line.trim_end_matches('\n').to_owned())
                }
                _ => ProcessCommandLine::Unavailable,
            },
            _ => ProcessCommandLine::Unavailable,
        }
    }
}

/// Returns `true` when `command_line` invokes exactly `bash <script_path>`
/// with an absolute `script_path`, matching raw OS bytes on Unix so non-UTF-8
/// paths and argv entries are handled accurately.
#[cfg(unix)]
#[must_use]
pub(crate) fn command_line_bytes_runs_script(command_line: &[u8], script_path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;

    if !script_path.is_absolute() {
        return false;
    }
    let script = script_path.as_os_str().as_bytes();
    let invocation = if command_line.contains(&0) {
        let trimmed = command_line.strip_suffix(b"\0").unwrap_or(command_line);
        let mut parts = trimmed.split(|&b| b == 0);
        match (parts.next(), parts.next(), parts.next()) {
            (Some(program), Some(argument), None) => Some((program, argument)),
            _ => None,
        }
    } else {
        command_line
            .iter()
            .position(|&b| b == b' ')
            .map(|idx| (&command_line[..idx], &command_line[idx + 1..]))
    };
    invocation.is_some_and(|(program, argument)| {
        Path::new(OsStr::from_bytes(program))
            .file_name()
            .is_some_and(|name| name == OsStr::new("bash"))
            && argument == script
    })
}

/// String wrapper around [`command_line_bytes_runs_script`] on Unix, and the
/// primary matcher on non-Unix platforms.
#[cfg(any(not(unix), test))]
#[must_use]
pub(crate) fn command_line_runs_script(command_line: &str, script_path: &Path) -> bool {
    #[cfg(unix)]
    {
        command_line_bytes_runs_script(command_line.as_bytes(), script_path)
    }
    #[cfg(not(unix))]
    {
        let Some(script) = script_path.to_str().filter(|_| script_path.is_absolute()) else {
            return false;
        };
        let invocation = if command_line.contains('\0') {
            command_line
                .strip_suffix('\0')
                .and_then(|line| line.split_once('\0'))
        } else {
            command_line.split_once(' ')
        };
        invocation.is_some_and(|(program, argument)| {
            Path::new(program)
                .file_name()
                .is_some_and(|name| name == "bash")
                && argument == script
        })
    }
}

/// Sends `SIGTERM` to `pid`, returning `Ok(true)` if delivered, `Ok(false)` if
/// the process already exited (`ESRCH`), or an error message if signaling failed.
pub(crate) fn send_sigterm_if_running(pid: u32) -> Result<bool, String> {
    #[cfg(unix)]
    {
        if pid == 0 || pid > i32::MAX as u32 {
            return Err(format!("failed to signal pid {pid}"));
        }
        // SAFETY: `pid` is validated in `1..=i32::MAX`; `libc::kill` delivers
        // `SIGTERM` directly without invoking `/bin/kill`.
        let status = unsafe { libc::kill(pid as i32, libc::SIGTERM) };
        if status == 0 {
            return Ok(true);
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Ok(false);
        }
        let detail = err.to_string();
        if detail.is_empty() {
            Err(format!("failed to signal pid {pid}"))
        } else {
            Err(format!("failed to signal pid {pid}: {detail}"))
        }
    }

    #[cfg(not(unix))]
    {
        let pid_arg = pid.to_string();
        let output = capture("kill", &["-TERM", &pid_arg], "kill")
            .map_err(|err| format!("failed to execute 'kill': {err}"))?;
        if output.status.success() {
            return Ok(true);
        }
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        if detail.contains("No such process") {
            return Ok(false);
        }
        if detail.is_empty() {
            Err(format!("failed to signal pid {pid}"))
        } else {
            Err(format!("failed to signal pid {pid}: {detail}"))
        }
    }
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

    #[test]
    fn probe_and_executable_error_formatting_and_sources() {
        use std::error::Error;

        let both = ProbeError::OutputLimitExceeded {
            command_name: "probe".to_string(),
            binary: "/bin/probe".to_string(),
            max_output_bytes: 16,
            stdout: vec![],
            stderr: vec![],
            stdout_truncated: true,
            stderr_truncated: true,
        };
        assert!(both.detail().contains("stdout and stderr"));
        assert!(both.source().is_none());

        let stderr_only = ProbeError::OutputLimitExceeded {
            command_name: "probe".to_string(),
            binary: "/bin/probe".to_string(),
            max_output_bytes: 16,
            stdout: vec![],
            stderr: vec![],
            stdout_truncated: false,
            stderr_truncated: true,
        };
        assert!(stderr_only.detail().contains("16-byte stderr"));

        let neither = ProbeError::OutputLimitExceeded {
            command_name: "probe".to_string(),
            binary: "/bin/probe".to_string(),
            max_output_bytes: 16,
            stdout: vec![],
            stderr: vec![],
            stdout_truncated: false,
            stderr_truncated: false,
        };
        assert!(neither.detail().contains("16-byte output"));

        let post_spawn = ProbeError::PostSpawnIo {
            command_name: "probe".to_string(),
            binary: "/bin/probe".to_string(),
            operation: "reading status",
            source: io::Error::other("boom"),
            stdout: b"out".to_vec(),
            stderr: b"err".to_vec(),
            stdout_truncated: false,
            stderr_truncated: false,
        };
        assert!(
            post_spawn
                .to_string()
                .contains("failed while reading status")
        );
        assert!(post_spawn.source().is_some());

        let io_err = ProbeError::Io(io::Error::other("raw io"));
        assert_eq!(io_err.to_string(), "raw io");
        assert!(io_err.captured_stdout().is_empty());
        assert!(io_err.captured_stderr().is_empty());
        assert_eq!(io_err.captured_output_truncated(), (false, false));
        assert!(io_err.source().is_some());

        let unavail = ProbeError::Unavailable {
            command_name: "tool".to_string(),
            binary: "/bin/tool".to_string(),
            source: io::Error::other("other cause"),
        };
        assert!(unavail.detail().contains("tool unavailable at '/bin/tool'"));
        assert!(unavail.source().is_some());

        let timed_out = ProbeError::TimedOut {
            command_name: "tool".to_string(),
            binary: "/bin/tool".to_string(),
            timeout: Duration::from_secs(1),
            stdout: vec![],
            stderr: vec![],
            stdout_truncated: false,
            stderr_truncated: false,
        };
        assert!(timed_out.source().is_none());
        assert!(
            timed_out
                .detail()
                .contains("tool timed out after 1.0s at '/bin/tool'"),
            "{}",
            timed_out.detail()
        );

        let stdout_only = ProbeError::OutputLimitExceeded {
            command_name: "probe".to_string(),
            binary: "/bin/probe".to_string(),
            max_output_bytes: 16,
            stdout: vec![],
            stderr: vec![],
            stdout_truncated: true,
            stderr_truncated: false,
        };
        assert!(
            stdout_only
                .detail()
                .contains("16-byte stdout capture limit"),
            "{}",
            stdout_only.detail()
        );

        assert!(
            command_unavailable_detail(
                "tool",
                "/bin/tool",
                &io::Error::new(io::ErrorKind::PermissionDenied, "denied")
            )
            .contains("tool not executable at '/bin/tool'")
        );
        assert!(
            command_unavailable_detail(
                "tool",
                "/bin/tool",
                &io::Error::new(io::ErrorKind::NotFound, "missing")
            )
            .contains("tool not available at '/bin/tool'")
        );

        let nf = ExecutableError::NotFound("sbatch".to_string());
        assert!(nf.to_string().contains("was not found"));
        assert!(nf.source().is_none());

        let naf = ExecutableError::NotAFile(PathBuf::from("/tmp"));
        assert!(naf.to_string().contains("is not a file"));
        assert!(naf.source().is_none());

        let ne = ExecutableError::NotExecutable(PathBuf::from("/tmp/plain"));
        assert!(ne.to_string().contains("is not executable"));
        assert!(ne.source().is_none());

        let meta = ExecutableError::Metadata {
            path: PathBuf::from("/tmp/x/y"),
            source: io::Error::other("enotdir"),
        };
        assert!(meta.to_string().contains("failed to inspect"));
        assert!(meta.source().is_some());

        // Path beneath a regular file surfaces ExecutableError::Metadata and ProbeError::Io.
        let temp = tempfile::tempdir().expect("tempdir");
        let regular = temp.path().join("regular");
        fs::write(&regular, "x").expect("write regular");
        let under_regular = regular.join("bin");
        assert!(matches!(
            resolve_executable(under_regular.to_str().expect("utf8")),
            Err(ExecutableError::Metadata { .. })
        ));
        let mut cmd = Command::new(&under_regular);
        assert!(matches!(
            run(&mut cmd, "under-regular", ProbeOptions::default()),
            Err(ProbeError::Io(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn poll_reap_and_late_pipe_edge_cases() {
        use std::sync::mpsc;

        let temp = tempfile::tempdir().expect("tempdir");
        let script = temp.path().join("ok-exit");
        crate::platform::write_test_script(&script, "#!/bin/sh\nprintf ok\n");

        // Poller returning Exited(Some(status)) hits the pre-reaped branch.
        let mut cmd = Command::new(&script);
        let output = run_with_poller(&mut cmd, "ok-exit", ProbeOptions::default(), |child| {
            Ok(ChildPoll::Exited(Some(child.wait()?)))
        })
        .expect("pre-reaped child");
        assert!(output.status.success());
        assert_eq!(output.stdout, b"ok");

        // Polling or terminating an already-reaped child exercises error/fallback branches.
        let mut reaped = Command::new(&script)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn");
        let _ = reaped.wait().expect("wait");
        assert!(poll_child_exited(&mut reaped).is_err());
        terminate_process_group(&mut reaped);

        // If the child is externally reaped before `run_with_poller` calls `child.wait()`,
        // reaping fails and returns `PostSpawnIo { operation: "reaping child status", .. }`.
        let mut cmd2 = Command::new(&script);
        let reap_err = run_with_poller(&mut cmd2, "reap-fail", ProbeOptions::default(), |child| {
            let pid = i32::try_from(child.id()).expect("pid");
            let mut status: libc::c_int = 0;
            loop {
                let rc = unsafe { libc::waitpid(pid, &mut status, 0) };
                if rc == pid {
                    break;
                }
                let err = io::Error::last_os_error();
                if err.kind() != io::ErrorKind::Interrupted {
                    return Err(err);
                }
            }
            Ok(ChildPoll::Exited(None))
        })
        .expect_err("reaping already-reaped child should fail");
        assert!(matches!(
            reap_err,
            ProbeError::PostSpawnIo {
                operation: "reaping child status",
                ..
            }
        ));

        // Late bytes arriving after `take_output` cause the reader loop to break cleanly.
        struct LateWriter {
            ready: mpsc::Sender<()>,
            release: mpsc::Receiver<()>,
            step: u8,
        }
        impl Read for LateWriter {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                match self.step {
                    0 => {
                        self.step = 1;
                        self.ready.send(()).unwrap();
                        let _ = self.release.recv_timeout(Duration::from_secs(5));
                        buf[0] = b'z';
                        Ok(1)
                    }
                    _ => Ok(0),
                }
            }
        }
        let (ready_tx, ready_rx) = mpsc::channel();
        let (rel_tx, rel_rx) = mpsc::channel();
        let reader = PipeReader::start(
            Some(LateWriter {
                ready: ready_tx,
                release: rel_rx,
                step: 0,
            }),
            16,
        );
        ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let taken = reader.take_output();
        assert!(taken.bytes.is_empty());
        let _ = rel_tx.send(());
        if let Some(handle) = reader.handle {
            handle.join().expect("join").expect("ok");
        }
    }

    #[cfg(unix)]
    #[test]
    fn capture_pipe_reader_bytes_by_and_resolve_executable_paths() {
        let temp = tempfile::tempdir().expect("tempdir");
        let echo_script = temp.path().join("echo-arg");
        crate::platform::write_test_script(&echo_script, "#!/bin/sh\nprintf '%s\\n' \"$1\"\n");

        let out = capture(&echo_script, &["hello"], "echo-arg").expect("capture");
        assert!(out.status.success());
        assert_eq!(out.stdout, b"hello\n");

        // PipeReader retries on EINTR and bytes_by returns collected bytes.
        struct InterruptOnce {
            step: u8,
        }
        impl Read for InterruptOnce {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                match self.step {
                    0 => {
                        self.step = 1;
                        Err(io::Error::new(io::ErrorKind::Interrupted, "eintr"))
                    }
                    1 => {
                        self.step = 2;
                        buf[..2].copy_from_slice(b"ok");
                        Ok(2)
                    }
                    _ => Ok(0),
                }
            }
        }
        let bytes = PipeReader::start(Some(InterruptOnce { step: 0 }), 32)
            .bytes_by(Instant::now() + Duration::from_secs(1));
        assert_eq!(bytes, b"ok");

        // Explicit executable path succeeds; explicit missing path returns NotFound.
        assert_eq!(
            resolve_executable(echo_script.to_str().expect("utf8")).expect("resolve explicit"),
            echo_script
        );
        let missing = temp.path().join("does-not-exist");
        assert!(matches!(
            resolve_executable(missing.to_str().expect("utf8")),
            Err(ExecutableError::NotFound(_))
        ));

        // PATH-based resolution skips NotFound, remembers unsuitable entries, and handles unset PATH.
        struct PathRestore(Option<std::ffi::OsString>);
        impl Drop for PathRestore {
            fn drop(&mut self) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match self.0.take() {
                        Some(val) => std::env::set_var("PATH", val),
                        None => std::env::remove_var("PATH"),
                    }
                }
            }
        }

        let dir_empty = temp.path().join("path-empty");
        let dir_bad = temp.path().join("path-bad");
        let dir_good = temp.path().join("path-good");
        fs::create_dir_all(&dir_empty).expect("mkdir empty");
        fs::create_dir_all(&dir_bad).expect("mkdir bad");
        fs::create_dir_all(&dir_good).expect("mkdir good");
        let _bad_tool = write_script(&dir_bad, "myprobe", "#!/bin/sh\n", false);
        let good_tool = dir_good.join("myprobe");
        crate::platform::write_test_script(&good_tool, "#!/bin/sh\nexit 0\n");

        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = PathRestore(std::env::var_os("PATH"));

        // Non-executable entry in dir_bad is bypassed when dir_good provides an executable.
        let joined_both =
            std::env::join_paths([&dir_empty, &dir_bad, &dir_good]).expect("join_paths");
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("PATH", &joined_both);
        }
        assert_eq!(
            resolve_executable("myprobe").expect("resolve via PATH"),
            good_tool
        );
        assert!(matches!(
            resolve_executable("definitely-missing-probe-tool-xyz"),
            Err(ExecutableError::NotFound(_))
        ));

        // When only an unsuitable entry exists on PATH, its error is surfaced.
        let joined_bad = std::env::join_paths([&dir_empty, &dir_bad]).expect("join_paths");
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("PATH", &joined_bad);
        }
        assert!(matches!(
            resolve_executable("myprobe"),
            Err(ExecutableError::NotExecutable(_))
        ));

        // Unset PATH returns NotFound.
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::remove_var("PATH");
        }
        assert!(matches!(
            resolve_executable("myprobe"),
            Err(ExecutableError::NotFound(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn probe_timeout_during_post_exit_pipe_drain_kills_descendant() {
        let temp = tempfile::tempdir().expect("tempdir");
        let script = temp.path().join("bg-holder");
        crate::platform::write_test_script(&script, "#!/bin/sh\nsleep 10 &\nexit 0\n");

        // Wait until the direct child exits before timing out so execution deterministically
        // enters the post-exit pipe-drain timeout loop.
        let mut command = Command::new(&script);
        let err = run_with_poller(
            &mut command,
            "bg-holder",
            ProbeOptions {
                timeout: Duration::from_millis(120),
                ..ProbeOptions::default()
            },
            |child| {
                let wait_deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    match poll_child_exited(child)? {
                        ChildPoll::Exited(status) => return Ok(ChildPoll::Exited(status)),
                        ChildPoll::Running => {
                            if Instant::now() >= wait_deadline {
                                return Ok(ChildPoll::Running);
                            }
                            std::thread::sleep(Duration::from_millis(2));
                        }
                    }
                }
            },
        )
        .expect_err("descendant holding pipe open must time out");
        assert!(matches!(err, ProbeError::TimedOut { .. }), "{err}");
        assert!(err.detail().contains("timed out"), "{}", err.detail());
    }

    #[test]
    fn process_inspection_helpers_check_live_invalid_and_script_command_lines() {
        assert!(pid_is_running(std::process::id()));
        assert!(!pid_is_running(0));
        assert!(!pid_is_running(u32::MAX));
        assert!(process_is_alive_non_zombie(std::process::id()));
        assert!(!process_is_alive_non_zombie(0));
        assert!(send_sigterm_if_running(0).is_err());
        assert!(send_sigterm_if_running(u32::MAX).is_err());
        let _ = process_start_epoch(std::process::id());
        assert!(matches!(
            read_process_command_line(std::process::id()),
            ProcessCommandLine::Bytes(_)
        ));
        assert!(matches!(
            read_process_command_line(u32::MAX),
            ProcessCommandLine::Unavailable
        ));

        let script = Path::new("/work/.hpc-compose/jobs/local-1.sbatch");
        assert!(command_line_runs_script(
            "/bin/bash /work/.hpc-compose/jobs/local-1.sbatch",
            script
        ));
        assert!(!command_line_runs_script(
            "bash .hpc-compose/jobs/local-1.sbatch",
            script
        ));
        assert!(!command_line_runs_script(
            "tail -f /work/.hpc-compose/jobs/local-1.sbatch",
            script
        ));
        let spaced = Path::new("/work/with spaces/script.sh");
        assert!(command_line_runs_script(
            "bash\0/work/with spaces/script.sh\0",
            spaced
        ));
        assert!(!command_line_runs_script(
            "bash\0/work/with\0spaces/script.sh\0",
            spaced
        ));
    }

    #[cfg(unix)]
    #[test]
    fn process_inspection_handles_zombie_non_utf8_and_sigterm() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::process::ExitStatusExt;

        let non_utf8 = Path::new(OsStr::from_bytes(b"/work/dir-\xff/local-1.sbatch"));
        assert!(command_line_bytes_runs_script(
            b"/bin/bash\0/work/dir-\xff/local-1.sbatch\0",
            non_utf8
        ));
        assert!(!command_line_bytes_runs_script(
            b"/bin/bash\0/work/dir-\xfe/local-1.sbatch\0",
            non_utf8
        ));

        let mut sleeper = Command::new("sh")
            .args(["-c", "sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sleeper");
        let pid = sleeper.id();
        assert!(send_sigterm_if_running(pid).expect("send SIGTERM"));
        let status = sleeper.wait().expect("reap sleeper");
        assert_eq!(status.signal(), Some(libc::SIGTERM));
        assert!(!send_sigterm_if_running(pid).expect("reaped pid returns false"));

        let mut zombie = Command::new("sh")
            .args(["-c", "exit 0"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn zombie");
        let zpid = zombie.id();
        let deadline = Instant::now() + Duration::from_secs(2);
        while !process_is_zombie(zpid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(process_is_zombie(zpid));
        assert!(!process_is_alive_non_zombie(zpid));
        let _ = zombie.wait();
    }
}
