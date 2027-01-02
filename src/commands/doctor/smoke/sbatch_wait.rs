//! Bounded `sbatch --wait` subprocess execution, timeout/interrupt cleanup,
//! temporary smoke script lifecycle, and service log retrieval.

use std::env;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use hpc_compose::process_probe;

use crate::domain::{SbatchAckMode, parse_sbatch_ack};
use crate::interrupt::InterruptedError;
use crate::output::doctor::MpiSmokeSubmitResult;
use crate::progress::WaitProgress;
use crate::tracked_paths::log_file_name_for_service;

static SMOKE_SCRIPT_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Maximum bytes retained per stream from `sbatch --wait` smoke probes.
const DOCTOR_PIPE_MAX_BYTES: usize = 1024 * 1024;

/// How long the interrupt and timeout paths wait for the stdout/stderr reader
/// threads after killing sbatch. A grandchild that inherited the pipes can keep
/// them open indefinitely, so the join is bounded; only complete lines read by
/// then are trusted for the job id.
const PIPE_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) fn write_script(path: &Path, script: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    crate::secure_io::write_atomic(path, script, true)
        .with_context(|| format!("failed to write {}", path.display()))
}

pub(super) enum SmokeScriptFile {
    Explicit(PathBuf),
    Temporary(PathBuf),
}

impl SmokeScriptFile {
    pub(super) fn temporary(kind: &str, script: &str) -> Result<Self> {
        let temp_dir = env::temp_dir();
        let mut last_collision = None;
        for _ in 0..16 {
            let counter = SMOKE_SCRIPT_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = crate::time_util::unix_timestamp_nanos();
            let path = temp_dir.join(format!(
                "hpc-compose-{kind}-smoke-{}-{nanos}-{counter}.sbatch",
                std::process::id()
            ));
            match crate::secure_io::write_exclusive(&path, script, true) {
                Ok(()) => return Ok(Self::Temporary(path)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    last_collision = Some(error);
                }
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("failed to write {}", path.display()));
                }
            }
        }
        Err(last_collision.unwrap_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "could not create a unique temporary smoke script",
            )
        }))
        .context("failed to create a temporary smoke script")
    }

    pub(super) fn path(&self) -> &Path {
        match self {
            Self::Explicit(path) | Self::Temporary(path) => path,
        }
    }
}

impl Drop for SmokeScriptFile {
    fn drop(&mut self) {
        if let Self::Temporary(path) = self {
            let _ = fs::remove_file(path);
        }
    }
}

/// How an `sbatch --wait` probe stopped.
enum SbatchWaitEnd {
    Exited(std::process::ExitStatus),
    TimedOut(std::process::ExitStatus),
    Interrupted,
}

/// `Read` wrapper feeding [`process_probe::PipeReader`] so `run_sbatch_wait`
/// can peek at acknowledged job IDs while `sbatch --wait` runs and know whether
/// the stream reached EOF, while delegating thread management, byte limits, and
/// EINTR-safe reads to [`process_probe::PipeReader`].
struct ObservingRead<R> {
    inner: R,
    peek: Arc<Mutex<Vec<u8>>>,
    eof: Arc<AtomicBool>,
    limit: usize,
}

impl<R: Read> Read for ObservingRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n == 0 {
            self.eof.store(true, Ordering::Release);
            return Ok(0);
        }
        let mut peek = self
            .peek
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let retained = n.min(self.limit.saturating_sub(peek.len()));
        if retained > 0 {
            peek.extend_from_slice(&buf[..retained]);
        }
        Ok(n)
    }
}

struct LiveStdoutCapture {
    reader: process_probe::PipeReader,
    peek: Arc<Mutex<Vec<u8>>>,
    eof: Arc<AtomicBool>,
}

impl LiveStdoutCapture {
    fn start(pipe: Option<impl Read + Send + 'static>) -> Self {
        let peek = Arc::new(Mutex::new(Vec::new()));
        let eof = Arc::new(AtomicBool::new(pipe.is_none()));
        let observed = pipe.map(|inner| ObservingRead {
            inner,
            peek: Arc::clone(&peek),
            eof: Arc::clone(&eof),
            limit: DOCTOR_PIPE_MAX_BYTES,
        });
        let reader = process_probe::PipeReader::start(observed, DOCTOR_PIPE_MAX_BYTES);
        Self { reader, peek, eof }
    }

    fn snapshot(&self) -> String {
        let buffer = self
            .peek
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        String::from_utf8_lossy(&buffer).into_owned()
    }

    fn finish_by(self, deadline: Instant) -> (String, bool) {
        let bytes = self.reader.bytes_by(deadline);
        let complete = self.eof.load(Ordering::Acquire);
        (String::from_utf8_lossy(&bytes).into_owned(), complete)
    }
}

/// Runs `sbatch --wait` for a probe job, reporting the job id as soon as
/// sbatch prints it and a countdown to `timeout`. stdout/stderr are drained on
/// bounded [`process_probe::PipeReader`] threads. On timeout or Ctrl-C the
/// waiting sbatch is killed and reaped, the readers are drained (bounded by
/// [`PIPE_DRAIN_TIMEOUT`]), and only then is the probe job cancelled, so the id
/// is read from the most complete output available. Ctrl-C returns an
/// interrupted error naming what was cleaned up, including when sbatch itself
/// already exited from the same Ctrl-C.
pub(super) fn run_sbatch_wait(
    sbatch_bin: &str,
    scancel_bin: &str,
    script_path: &Path,
    timeout: Duration,
    progress: &WaitProgress,
) -> Result<MpiSmokeSubmitResult> {
    run_sbatch_wait_until(
        sbatch_bin,
        scancel_bin,
        script_path,
        timeout,
        progress,
        crate::interrupt::is_interrupted,
    )
}

/// [`run_sbatch_wait`] with the Ctrl-C check injected, so tests can fire the
/// interrupt at a precise point of the fake sbatch's output.
pub(super) fn run_sbatch_wait_until(
    sbatch_bin: &str,
    scancel_bin: &str,
    script_path: &Path,
    timeout: Duration,
    progress: &WaitProgress,
    interrupted: impl Fn() -> bool,
) -> Result<MpiSmokeSubmitResult> {
    run_sbatch_wait_until_with_drain(
        sbatch_bin,
        scancel_bin,
        script_path,
        timeout,
        PIPE_DRAIN_TIMEOUT,
        progress,
        interrupted,
    )
}

/// [`run_sbatch_wait_until`] with a configurable post-exit pipe-drain bound so
/// tests can verify bounded draining quickly without sleeping for seconds.
pub(super) fn run_sbatch_wait_until_with_drain(
    sbatch_bin: &str,
    scancel_bin: &str,
    script_path: &Path,
    timeout: Duration,
    pipe_drain_timeout: Duration,
    progress: &WaitProgress,
    interrupted: impl Fn() -> bool,
) -> Result<MpiSmokeSubmitResult> {
    let mut child = spawn_sbatch_wait(sbatch_bin, script_path)?;
    let stdout = LiveStdoutCapture::start(child.stdout.take());
    let stderr = process_probe::PipeReader::start(child.stderr.take(), DOCTOR_PIPE_MAX_BYTES);
    let start = Instant::now();
    let mut reported_job = false;
    progress.set_phase("submitting");
    let mut poll_sleep = Duration::from_millis(2);
    const MAX_POLL_SLEEP: Duration = Duration::from_millis(100);
    let end = loop {
        if let Some(status) = child.try_wait()? {
            // sbatch shares the terminal's process group, so the same Ctrl-C
            // that set the flag usually kills it first.
            if interrupted() {
                break SbatchWaitEnd::Interrupted;
            }
            break SbatchWaitEnd::Exited(status);
        }
        if !reported_job && let Some(job_id) = parse_submitted_job_id(&stdout.snapshot(), false) {
            progress.println(&format!("    submitted probe job {job_id}"));
            progress.set_phase(format!("job {job_id} running"));
            reported_job = true;
        }
        if interrupted() {
            let _ = child.kill();
            let _ = child.wait();
            break SbatchWaitEnd::Interrupted;
        }
        if start.elapsed() >= timeout {
            let _ = child.kill();
            break SbatchWaitEnd::TimedOut(child.wait()?);
        }
        progress.tick();
        std::thread::sleep(poll_sleep);
        poll_sleep = (poll_sleep * 2).min(MAX_POLL_SLEEP);
    };
    let (status, timed_out) = match end {
        SbatchWaitEnd::Exited(status) => (status, false),
        SbatchWaitEnd::Interrupted => {
            let deadline = Instant::now() + pipe_drain_timeout;
            let (stdout, stdout_complete) = stdout.finish_by(deadline);
            let _ = stderr.bytes_by(deadline);
            let note = cancel_timed_out_probe(scancel_bin, &stdout, stdout_complete, "interrupted");
            progress.finish(false);
            return Err(InterruptedError::new("doctor probe", note).into());
        }
        SbatchWaitEnd::TimedOut(status) => (status, true),
    };
    let (stdout, stderr) = if timed_out {
        let deadline = Instant::now() + pipe_drain_timeout;
        let (stdout, stdout_complete) = stdout.finish_by(deadline);
        let mut stderr = String::from_utf8_lossy(&stderr.bytes_by(deadline)).into_owned();
        let note = cancel_timed_out_probe(scancel_bin, &stdout, stdout_complete, "timed out");
        if !stderr.is_empty() && !stderr.ends_with('\n') {
            stderr.push('\n');
        }
        stderr.push_str(&note);
        stderr.push('\n');
        (stdout, stderr)
    } else {
        // Bound pipe draining on normal completion too so an inherited
        // grandchild holding stdout/stderr open cannot hang `doctor`.
        let deadline = Instant::now() + pipe_drain_timeout;
        let (stdout, _) = stdout.finish_by(deadline);
        let stderr = String::from_utf8_lossy(&stderr.bytes_by(deadline)).into_owned();
        (stdout, stderr)
    };
    Ok(MpiSmokeSubmitResult {
        success: !timed_out && status.success(),
        status: status.code(),
        stdout,
        stderr,
        service_log: None,
        checks: Vec::new(),
        timed_out,
    })
}

/// Cancels the probe job of an `sbatch --wait` that `reason` ("timed out",
/// "interrupted") stopped, returning a note for the result's stderr. Best
/// effort: a missing job id or a failed `scancel` is reported, never raised, so
/// the timeout or interruption itself stays the error. Without a confirmed job
/// id nothing is cancelled: guessing could hit an unrelated job.
pub(super) fn cancel_timed_out_probe(
    scancel_bin: &str,
    sbatch_stdout: &str,
    stdout_complete: bool,
    reason: &str,
) -> String {
    let Some(job_id) = parse_submitted_job_id(sbatch_stdout, stdout_complete) else {
        return format!(
            "{reason} before sbatch reported a job id; nothing was cancelled. Check `squeue --me` for a leftover probe job and cancel it with `scancel <id>`"
        );
    };
    match Command::new(scancel_bin)
        .arg(job_id)
        .stdin(Stdio::null())
        .output()
    {
        Ok(output) if output.status.success() => {
            format!("{reason}; cancelled probe job {job_id} with {scancel_bin}")
        }
        Ok(output) => format!(
            "{reason}; failed to cancel probe job {job_id} with {scancel_bin}: {}; cancel it manually with `scancel {job_id}`",
            String::from_utf8_lossy(&output.stderr).trim()
        ),
        Err(err) => format!(
            "{reason}; failed to run {scancel_bin} for probe job {job_id}: {err}; cancel it manually with `scancel {job_id}`"
        ),
    }
}

pub(super) fn spawn_sbatch_wait(sbatch_bin: &str, script_path: &Path) -> Result<Child> {
    for attempt in 0..5 {
        match Command::new(sbatch_bin)
            .arg("--wait")
            .arg(script_path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
        {
            Ok(child) => return Ok(child),
            Err(err) if err.kind() == std::io::ErrorKind::ExecutableFileBusy && attempt < 4 => {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to run '{sbatch_bin} --wait {}'",
                        script_path.display()
                    )
                });
            }
        }
    }
    unreachable!("spawn loop returns on success or final error")
}

pub(super) fn read_smoke_service_log(
    cwd: &Path,
    sbatch_stdout: &str,
    service_name: &str,
) -> Result<Option<String>> {
    let Some(job_id) = parse_submitted_job_id(sbatch_stdout, true) else {
        return Ok(None);
    };
    let path =
        crate::tracked_paths::latest_logs_dir(&crate::tracked_paths::runtime_job_root(cwd, job_id))
            .join(log_file_name_for_service(service_name));
    match fs::read_to_string(&path) {
        Ok(contents) => Ok(Some(contents)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("failed to read {}", path.display())),
    }
}

pub(super) fn parse_submitted_job_id(output: &str, complete_stream: bool) -> Option<&str> {
    parse_sbatch_ack(output, SbatchAckMode::AnyCompleteLine { complete_stream })
}
