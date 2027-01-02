//! Active Slurm-backed shared-filesystem probe protocol.

use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use crate::process_probe;
use crate::runtime_plan::RuntimePlan;
use crate::spec::ScratchScope;

const DEFAULT_FS_PROBE_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_FS_PROBE_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);
const FS_PROBE_TIMEOUT_ENV: &str = "HPC_COMPOSE_FS_PROBE_TIMEOUT_MS";
const FS_PROBE_MAX_OUTPUT_BYTES: usize = 1024 * 1024;
const FS_PROBE_CANCEL_TIMEOUT: Duration = Duration::from_secs(10);
const FS_PROBE_POLL_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SharedFsProbeTarget {
    pub(super) label: &'static str,
    pub(super) path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SharedFsProbeOutcome {
    pub(super) available_bytes: Option<u64>,
}

/// Observes active filesystem probes so the command layer can render
/// progress (`crate::progress::FsProbeProgress`) without `preflight`
/// depending on terminal output. Every method defaults to a no-op.
pub(crate) trait FsProbeReporter {
    /// Probe `index` (1-based) of `total` started for `label` at `path`.
    fn probe_started(&self, _index: usize, _total: usize, _label: &str, _path: &Path) {}
    /// Slurm accepted the probe job.
    fn probe_submitted(&self, _job_id: &str) {}
    /// Called on every poll while the probe waits for its compute-side result.
    fn probe_waiting(&self) {}
}

/// Reporter used when nobody renders probe progress.
pub(crate) struct NoopFsProbeReporter;

impl FsProbeReporter for NoopFsProbeReporter {}

#[derive(Debug)]
struct SharedFsProbeSubmitError {
    detail: String,
    submitted_job_id: Option<String>,
}

pub(super) fn fs_probe_timeout_from_env() -> Duration {
    env::var(FS_PROBE_TIMEOUT_ENV)
        .ok()
        .as_deref()
        .and_then(parse_fs_probe_timeout_ms)
        .unwrap_or(DEFAULT_FS_PROBE_TIMEOUT)
}

fn parse_fs_probe_timeout_ms(raw: &str) -> Option<Duration> {
    let millis = raw.trim().parse::<u64>().ok()?;
    validate_fs_probe_timeout(Duration::from_millis(millis))
}

fn validate_fs_probe_timeout(timeout: Duration) -> Option<Duration> {
    (!timeout.is_zero() && timeout <= MAX_FS_PROBE_TIMEOUT).then_some(timeout)
}

pub(super) fn shared_fs_probe_targets(plan: &RuntimePlan) -> Vec<SharedFsProbeTarget> {
    let cwd = env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut seen = BTreeSet::new();
    let mut targets = Vec::new();

    push_shared_fs_probe_target(
        &mut targets,
        &mut seen,
        "cache directory",
        plan.cache_dir.clone(),
    );

    if let Some(raw) = plan.slurm.runtime_root.as_deref() {
        push_shared_fs_probe_target(
            &mut targets,
            &mut seen,
            "runtime root",
            crate::path_util::absolute_path(Path::new(raw), &cwd),
        );
    }

    if let Some(raw) = plan.slurm.resume_dir() {
        push_shared_fs_probe_target(
            &mut targets,
            &mut seen,
            "resume directory",
            crate::path_util::absolute_path(Path::new(raw), &cwd),
        );
    }

    if let Some(scratch) = &plan.slurm.scratch
        && scratch.scope == ScratchScope::Shared
    {
        push_shared_fs_probe_target(
            &mut targets,
            &mut seen,
            "shared scratch",
            crate::path_util::absolute_path(Path::new(&scratch.base), &cwd),
        );
    }

    targets
}

fn push_shared_fs_probe_target(
    targets: &mut Vec<SharedFsProbeTarget>,
    seen: &mut BTreeSet<PathBuf>,
    label: &'static str,
    path: PathBuf,
) {
    if seen.insert(path.clone()) {
        targets.push(SharedFsProbeTarget { label, path });
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct SharedFsProbeSlurmArgs<'a> {
    pub(super) partition: Option<&'a str>,
    pub(super) account: Option<&'a str>,
    pub(super) qos: Option<&'a str>,
    pub(super) reservation: Option<&'a str>,
}

impl SharedFsProbeSlurmArgs<'_> {
    fn cli_args(&self) -> Vec<String> {
        let mut args = Vec::new();
        for (flag, value) in [
            ("--partition", self.partition),
            ("--account", self.account),
            ("--qos", self.qos),
            ("--reservation", self.reservation),
        ] {
            if let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) {
                args.push(format!("{flag}={value}"));
            }
        }
        args
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SharedFsProbeError {
    pub(super) message: String,
    pub(super) submitted_job_id: Option<String>,
}

impl SharedFsProbeError {
    fn without_job(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            submitted_job_id: None,
        }
    }

    fn with_job(message: impl Into<String>, job_id: Option<String>) -> Self {
        Self {
            message: message.into(),
            submitted_job_id: job_id,
        }
    }
}

pub(super) fn run_shared_fs_probe(
    target: &SharedFsProbeTarget,
    sbatch_bin: &str,
    scancel_bin: &str,
    timeout: Duration,
    slurm_args: &SharedFsProbeSlurmArgs<'_>,
    reporter: &dyn FsProbeReporter,
) -> std::result::Result<SharedFsProbeOutcome, SharedFsProbeError> {
    fs::create_dir_all(&target.path).map_err(|err| {
        SharedFsProbeError::without_job(format!(
            "failed to create probe parent directory {}: {err}",
            target.path.display()
        ))
    })?;

    let probe_id = shared_fs_probe_id();
    let probe_root = target
        .path
        .join(format!(".hpc-compose-fs-probe-{probe_id}"));
    fs::create_dir_all(&probe_root).map_err(|err| {
        SharedFsProbeError::without_job(format!(
            "failed to create probe directory {}: {err}",
            probe_root.display()
        ))
    })?;

    let login_token = format!("login:{probe_id}");
    fs::write(
        probe_root.join("login-sentinel"),
        format!("{login_token}\n"),
    )
    .map_err(|err| {
        SharedFsProbeError::without_job(format!(
            "failed to write login sentinel in {}: {err}",
            probe_root.display()
        ))
    })?;

    let script_path = probe_root.join("probe.sbatch");
    let script = render_shared_fs_probe_script(&probe_root, &login_token);
    crate::secure_io::write(&script_path, script, true).map_err(|err| {
        SharedFsProbeError::without_job(format!(
            "failed to write probe script {}: {err}",
            script_path.display()
        ))
    })?;

    let result_path = probe_root.join("result.env");
    let started = Instant::now();
    let Some(deadline) = started.checked_add(timeout) else {
        return Err(SharedFsProbeError::without_job(format!(
            "shared filesystem probe timeout is too large; probe files left at {}",
            probe_root.display()
        )));
    };
    let job_id =
        match submit_shared_fs_probe(sbatch_bin, &script_path, slurm_args, deadline, timeout) {
            Ok(job_id) => job_id,
            Err(submit_error) => {
                let mut message = submit_error.detail;
                if let Some(job_id) = submit_error.submitted_job_id.as_deref() {
                    append_probe_cancellation(&mut message, scancel_bin, job_id);
                }
                if let Some(probe_message) = read_failed_probe_message(&probe_root) {
                    message.push_str(&format!("; probe reported: {probe_message}"));
                }
                message.push_str(&format!("; probe files left at {}", probe_root.display()));
                return Err(SharedFsProbeError::with_job(
                    message,
                    submit_error.submitted_job_id,
                ));
            }
        };

    reporter.probe_submitted(&job_id);

    while !result_path.exists() {
        if crate::interrupt::is_interrupted() {
            let mut message = format!("interrupted while waiting for probe job {job_id}");
            append_probe_cancellation(&mut message, scancel_bin, &job_id);
            message.push_str(&format!("; probe files left at {}", probe_root.display()));
            return Err(SharedFsProbeError::with_job(message, Some(job_id)));
        }
        reporter.probe_waiting();
        if Instant::now() >= deadline {
            let mut message = format!(
                "shared filesystem probe job {job_id} timed out after {:.1}s",
                timeout.as_secs_f64()
            );
            append_probe_cancellation(&mut message, scancel_bin, &job_id);
            message.push_str(&format!("; probe files left at {}", probe_root.display()));
            return Err(SharedFsProbeError::with_job(message, Some(job_id)));
        }
        thread::sleep(
            FS_PROBE_POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
        );
    }

    let raw = fs::read_to_string(&result_path).map_err(|err| {
        SharedFsProbeError::with_job(
            format!(
                "failed to read probe result {}: {err}; probe files left at {}",
                result_path.display(),
                probe_root.display()
            ),
            Some(job_id.clone()),
        )
    })?;
    let outcome = parse_shared_fs_probe_result(&raw).map_err(|err| {
        SharedFsProbeError::with_job(
            format!(
                "probe reported: {err}; probe files left at {}",
                probe_root.display()
            ),
            Some(job_id.clone()),
        )
    })?;

    let compute_sentinel = probe_root.join("compute-sentinel");
    let compute_payload = fs::read_to_string(&compute_sentinel).map_err(|err| {
        SharedFsProbeError::with_job(
            format!(
                "login node could not read compute sentinel {}: {err}; probe files left at {}",
                compute_sentinel.display(),
                probe_root.display()
            ),
            Some(job_id.clone()),
        )
    })?;
    if !compute_payload.starts_with("compute:") {
        return Err(SharedFsProbeError::with_job(
            format!(
                "compute sentinel had unexpected contents in {}; probe files left at {}",
                compute_sentinel.display(),
                probe_root.display()
            ),
            Some(job_id),
        ));
    }

    let _ = fs::remove_dir_all(&probe_root);
    Ok(outcome)
}

fn submit_shared_fs_probe(
    sbatch_bin: &str,
    script_path: &Path,
    slurm_args: &SharedFsProbeSlurmArgs<'_>,
    deadline: Instant,
    timeout: Duration,
) -> std::result::Result<String, SharedFsProbeSubmitError> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(SharedFsProbeSubmitError {
            detail: format!(
                "shared filesystem sbatch probe timed out after {:.1}s at '{sbatch_bin}'",
                timeout.as_secs_f64()
            ),
            submitted_job_id: None,
        });
    }

    // Keep acceptance separate from result polling so the scheduler job ID is
    // available for bounded cleanup instead of delegating the wait to sbatch.
    // Pass routing options as distinct argv entries so whitespace cannot inject
    // extra `#SBATCH` flags into the probe script.
    let mut command = Command::new(sbatch_bin);
    command
        .arg("--parsable")
        .args(slurm_args.cli_args())
        .arg(script_path);
    match process_probe::run(
        &mut command,
        "shared filesystem sbatch probe",
        process_probe::ProbeOptions {
            timeout: remaining,
            max_output_bytes: FS_PROBE_MAX_OUTPUT_BYTES,
        },
    ) {
        Ok(output) => {
            let submitted_job_id = parse_sbatch_job_id(&output.stdout);
            if !output.status.success() {
                return Err(SharedFsProbeSubmitError {
                    detail: format!(
                        "sbatch --parsable exited with {}{}",
                        output.status,
                        format_probe_output_detail("stderr", &output.stderr)
                    ),
                    submitted_job_id,
                });
            }
            submitted_job_id.ok_or_else(|| SharedFsProbeSubmitError {
                detail: format!(
                    "sbatch --parsable did not publish a numeric job ID{}",
                    format_probe_output_detail("stdout", &output.stdout)
                ),
                submitted_job_id: None,
            })
        }
        Err(err) => {
            let submitted_job_id = parse_sbatch_job_id(err.captured_stdout());
            let mut detail = err.detail();
            let stderr = format_probe_output_detail("stderr", err.captured_stderr());
            if !stderr.is_empty() {
                detail.push_str(&stderr);
            }
            let (stdout_truncated, stderr_truncated) = err.captured_output_truncated();
            if stdout_truncated || stderr_truncated {
                detail.push_str("; captured output was truncated");
            }
            Err(SharedFsProbeSubmitError {
                detail,
                submitted_job_id,
            })
        }
    }
}

fn append_probe_cancellation(message: &mut String, scancel_bin: &str, job_id: &str) {
    let mut command = Command::new(scancel_bin);
    command.arg(job_id);
    match process_probe::run(
        &mut command,
        "shared filesystem probe cancellation",
        process_probe::ProbeOptions {
            timeout: FS_PROBE_CANCEL_TIMEOUT,
            max_output_bytes: FS_PROBE_MAX_OUTPUT_BYTES,
        },
    ) {
        Ok(output) if output.status.success() => {
            message.push_str(&format!("; canceled submitted job {job_id}"));
        }
        Ok(output) => {
            message.push_str(&format!(
                "; failed to cancel submitted job {job_id}: scancel exited with {}{}; cancel it manually with `scancel {job_id}`",
                output.status,
                format_probe_output_detail("stderr", &output.stderr)
            ));
        }
        Err(err) => {
            message.push_str(&format!(
                "; failed to cancel submitted job {job_id}: {}; cancel it manually with `scancel {job_id}`",
                err.detail()
            ));
        }
    }
}

fn format_probe_output_detail(label: &str, bytes: &[u8]) -> String {
    let detail = String::from_utf8_lossy(bytes);
    let detail = detail.trim();
    if detail.is_empty() {
        String::new()
    } else {
        format!(": {label}: {detail}")
    }
}

fn parse_sbatch_job_id(stdout: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(stdout);
    crate::domain::parse_sbatch_ack(&text, crate::domain::SbatchAckMode::Parsable)
        .map(str::to_string)
}

fn read_failed_probe_message(probe_root: &Path) -> Option<String> {
    let raw = fs::read_to_string(probe_root.join("result.env")).ok()?;
    raw.lines()
        .find_map(|line| line.strip_prefix("message="))
        .map(str::to_string)
}

fn shared_fs_probe_id() -> String {
    let millis = crate::time_util::unix_timestamp_millis();
    format!("{}-{millis}", std::process::id())
}

const SHARED_FS_PROBE_SCRIPT_TEMPLATE: &str = include_str!("../render/shell/shared_fs_probe.bash");

fn render_shared_fs_probe_script(probe_root: &Path, login_token: &str) -> String {
    let probe_root = crate::shell_quote::quote(&probe_root.display().to_string());
    let login_token = crate::shell_quote::quote(login_token);
    SHARED_FS_PROBE_SCRIPT_TEMPLATE
        .replace("@PROBE_ROOT@", &probe_root)
        .replace("@LOGIN_TOKEN@", &login_token)
}

fn parse_shared_fs_probe_result(raw: &str) -> std::result::Result<SharedFsProbeOutcome, String> {
    let mut status = None;
    let mut message = None;
    let mut available_kb = None;

    for line in raw.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key {
            "status" => status = Some(value.to_string()),
            "message" => message = Some(value.to_string()),
            "available_kb" if !value.trim().is_empty() => {
                available_kb = value.trim().parse::<u64>().ok();
            }
            _ => {}
        }
    }

    match status.as_deref() {
        Some("ok") => Ok(SharedFsProbeOutcome {
            available_bytes: available_kb.and_then(|kb| kb.checked_mul(1024)),
        }),
        Some("error") => Err(message.unwrap_or_else(|| "probe reported an unknown error".into())),
        Some(other) => Err(format!("probe reported unexpected status '{other}'")),
        None => Err("probe result did not include a status".to_string()),
    }
}

#[cfg(test)]
#[path = "shared_fs_probe_tests.rs"]
mod tests;
