//! The handoff to Slurm. Once an acknowledgement is seen, record it even
//! when the client was interrupted. Never describe a persistence error as
//! a scheduler rejection.
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::context::ResolvedContext;
use crate::domain::extract_human_sbatch_job_id;
use crate::interrupt::{InterruptGuard, InterruptedError, is_interrupted};
use crate::job::repository::{
    SubmissionRecord, SubmissionRecordBuildOptions, build_submission_record_with_options,
    jobs_dir_for, write_submission_record_with_script_bytes,
};
use crate::output;
use crate::progress::{ProgressReporter, ProgressStep};
use crate::runtime_plan::RuntimePlan;

pub(super) struct Request<'a> {
    pub file: &'a Path,
    pub submit_dir: &'a Path,
    pub script_path: &'a Path,
    pub script_bytes: &'a [u8],
    pub runtime_plan: &'a RuntimePlan,
    pub record_options: &'a SubmissionRecordBuildOptions,
}

pub(super) struct AcceptedJob {
    pub record: SubmissionRecord,
    pub persisted: bool,
}

pub(super) struct Receipt {
    pub stdout: String,
    pub job: Option<AcceptedJob>,
}

impl Receipt {
    /// Interactive clients require a durable target before following logs.
    pub(super) fn into_tracked(self, quiet: bool) -> Result<SubmissionRecord> {
        output::echo_sbatch_stdout(&self.stdout, quiet);
        let job = self.job.context(
            "sbatch output did not include a numeric Slurm job id. Check `squeue --me` before resubmitting",
        )?;
        if !job.persisted {
            bail!(
                "cannot attach to job {} because tracking metadata could not be written. Check `squeue -j {}` before resubmitting",
                job.record.job_id,
                job.record.job_id
            );
        }
        Ok(job.record)
    }
}

pub(super) fn submit(
    context: &ResolvedContext,
    prepared: Request<'_>,
    progress: &ProgressReporter,
) -> Result<Receipt> {
    let _guard = InterruptGuard::install();
    ensure_default_batch_log_dir(prepared.submit_dir, prepared.runtime_plan)?;
    super::ensure_not_interrupted("submit")?;
    let staged_script =
        StagedSubmitScript::create(prepared.file, prepared.script_path, prepared.script_bytes)?;
    let sbatch_bin = &context.binaries.sbatch.value;
    let mut command = Command::new(sbatch_bin);
    command
        .args(sbatch_cli_args(prepared.runtime_plan))
        .arg(staged_script.path());
    super::ensure_not_interrupted("submit")?;
    let step = progress.start("Submitting job to Slurm");
    let result = run_sbatch_with_slow_hint(command, sbatch_bin, &step);
    drop(staged_script);
    let output = match result {
        Ok(output) => output,
        Err(err) => {
            step.fail();
            return Err(err);
        }
    };
    let stdout = String::from_utf8_lossy(&output.stdout)
        .trim_end()
        .to_owned();
    let id = extract_human_sbatch_job_id(&stdout);
    if id.is_none() && !output.status.success() {
        step.fail();
        if is_interrupted() {
            return Err(InterruptedError::new(
                "submit",
                "sbatch was stopped before it confirmed a job. Run `squeue --me` to make sure nothing was queued",
            ).into());
        }
        bail!(
            "sbatch failed: {}",
            enrich_sbatch_failure(&String::from_utf8_lossy(&output.stderr))
        );
    }
    step.finish();
    let job = id.map(|id| persist_accepted(&prepared, id)).transpose()?;
    if is_interrupted() {
        return Err(interrupted_after_submit(context, job.as_ref()).into());
    }
    if let Some(id) = id
        && !output.status.success()
    {
        crate::diagnostics::warn(format!(
            "sbatch acknowledged job {id} before exiting with {}. Check `squeue -j {id}` before retrying.",
            output.status
        ));
    }
    Ok(Receipt { stdout, job })
}

fn persist_accepted(request: &Request<'_>, job_id: &str) -> Result<AcceptedJob> {
    let record = build_submission_record_with_options(
        request.file,
        request.submit_dir,
        request.script_path,
        request.runtime_plan,
        job_id,
        request.record_options,
    )
    .with_context(|| {
        format!(
            "sbatch already accepted job {job_id}, but its tracking record could not be built. \
             Check `squeue -j {job_id}` or cancel with `scancel {job_id}`"
        )
    })?;
    let persisted = match write_submission_record_with_script_bytes(
        &record,
        Some(request.script_bytes),
    ) {
        Ok(()) => true,
        Err(error) => {
            crate::diagnostics::warn(format!(
                "job submitted, but failed to write tracking metadata for accepted job {job_id}: {error}. \
                 Check `squeue -j {job_id}` or cancel with `scancel {job_id}` before retrying."
            ));
            false
        }
    };
    Ok(AcceptedJob { record, persisted })
}

pub(super) fn interrupted_after_submit(
    context: &ResolvedContext,
    job: Option<&AcceptedJob>,
) -> InterruptedError {
    let Some(job) = job else {
        return InterruptedError::new(
            "submit",
            "sbatch reported success but named no job id. Run `squeue --me` to check whether a job was queued",
        );
    };
    let job_id = &job.record.job_id;
    let guidance = if job.persisted {
        let target = format!(
            "{} --job-id {job_id}",
            output::command_context_args(context, &job.record.compose_file)
        );
        format!(
            "Reattach with `hpc-compose watch{target}` or cancel it with `hpc-compose cancel{target}`."
        )
    } else {
        format!(
            "Tracking metadata could not be written. Check `squeue -j {job_id}` or cancel with `scancel {job_id}`."
        )
    };
    InterruptedError::new(
        "submit",
        format!("sbatch already accepted job {job_id}, which keeps running. {guidance}"),
    )
}

fn sbatch_cli_args(plan: &RuntimePlan) -> Vec<String> {
    plan.slurm
        .dependency_cli_value()
        .map(|dependency| vec![format!("--dependency={dependency}")])
        .unwrap_or_default()
}

static STAGED_SUBMIT_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Private per-invocation `0600` script copy passed directly to `sbatch` so a
/// concurrent `up --dry-run` or `render` rewriting the public `script_path`
/// cannot desynchronize what Slurm receives from `script_sha256` and the sealed
/// per-job archive.
struct StagedSubmitScript {
    temp_dir: PathBuf,
    script_path: PathBuf,
}

impl StagedSubmitScript {
    fn create(compose_file: &Path, public_script_path: &Path, bytes: &[u8]) -> Result<Self> {
        let jobs_dir = jobs_dir_for(compose_file);
        let temp_dir = if fs::create_dir_all(&jobs_dir).is_ok() {
            Self::create_private_dir(&jobs_dir)
                .or_else(|_| Self::create_private_dir(&env::temp_dir()))
        } else {
            Self::create_private_dir(&env::temp_dir())
        }
        .context("failed to create private submission staging directory")?;
        let file_name = public_script_path
            .file_name()
            .unwrap_or_else(|| std::ffi::OsStr::new("hpc-compose.sbatch"));
        let script_path = temp_dir.join(file_name);
        let staged = Self {
            temp_dir,
            script_path,
        };
        crate::secure_io::write_atomic(&staged.script_path, bytes, true).with_context(|| {
            format!(
                "failed to stage private submission script {}",
                staged.script_path.display()
            )
        })?;
        Ok(staged)
    }

    fn create_private_dir(parent: &Path) -> std::io::Result<PathBuf> {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        for _ in 0..32 {
            let seq = STAGED_SUBMIT_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let candidate = parent.join(format!(
                ".hpc-compose-submit-{}-{seq}-{nanos}",
                std::process::id()
            ));
            match builder.create(&candidate) {
                Ok(()) => return Ok(candidate),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "exhausted attempts to create private staging directory",
        ))
    }

    fn path(&self) -> &Path {
        &self.script_path
    }
}

impl Drop for StagedSubmitScript {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.temp_dir);
    }
}

/// Pre-creates the default batch-log directory host-side before sbatch. Slurm
/// opens `--output` before the script body runs, so when the renderer emits the
/// default `<runtime_root>/logs/hpc-compose-%j.out` (i.e. the user did not pin
/// `x-slurm.output`), its job-id-free parent must already exist. User-pinned
/// outputs may point anywhere and are the user's responsibility.
fn ensure_default_batch_log_dir(submit_dir: &Path, plan: &RuntimePlan) -> Result<()> {
    if plan.slurm.output.is_some() {
        return Ok(());
    }
    let logs_dir =
        crate::tracked_paths::resolve_runtime_root(submit_dir, plan.slurm.runtime_root.as_deref())
            .join(crate::tracked_paths::LOGS_DIR_NAME);
    fs::create_dir_all(&logs_dir)
        .with_context(|| format!("failed to create {}", logs_dir.display()))
}

/// Turns a raw `sbatch` rejection into an actionable message. Slurm's account /
/// partition / QOS errors ("Invalid account or account/partition combination",
/// "Invalid qos specification", …) are cryptic and cluster-specific, so append
/// the discovery commands that reveal what the user is actually allowed to use.
/// hpc-compose deliberately does not administer Slurm associations, so this is a
/// hint rather than a preflight gate.
pub(super) fn enrich_sbatch_failure(stderr: &str) -> String {
    let stderr = stderr.trim();
    let lower = stderr.to_ascii_lowercase();
    let association_issue = lower.contains("invalid account")
        || lower.contains("account/partition")
        || lower.contains("invalid qos")
        || lower.contains("invalid partition");
    if association_issue {
        format!(
            "{stderr}\n  hint: the account, partition, or QOS in x-slurm is not a valid \
             combination for you on this cluster. List what you are allowed to use:\n    \
             sacctmgr -nP show assoc user=$USER format=Account,Partition,QOS\n    sshare -U\n    \
             sinfo -s\n  then set x-slurm.account / x-slurm.partition / x-slurm.qos (or your \
             site's settings) to a valid combination."
        )
    } else {
        stderr.to_string()
    }
}

/// How long `sbatch` may run before the user is told the controller is slow.
const SLOW_SBATCH_HINT_AFTER: Duration = Duration::from_secs(5);

/// Runs `sbatch`, printing a one-time hint when the controller takes longer
/// than [`SLOW_SBATCH_HINT_AFTER`] so a busy `slurmctld` does not look like a
/// hung CLI.
fn run_sbatch_with_slow_hint(
    mut command: Command,
    sbatch_bin: &str,
    step: &ProgressStep,
) -> Result<std::process::Output> {
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("failed to execute '{sbatch_bin}'"))?;
    std::thread::scope(|scope| {
        let waiter = scope.spawn(move || child.wait_with_output());
        let started = Instant::now();
        let mut hinted = false;
        while !waiter.is_finished() {
            if !hinted && started.elapsed() >= SLOW_SBATCH_HINT_AFTER {
                step.note(&format!(
                    "still waiting on sbatch after {}s; the Slurm controller may be busy",
                    SLOW_SBATCH_HINT_AFTER.as_secs()
                ));
                hinted = true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        waiter
            .join()
            .map_err(|_| anyhow::anyhow!("sbatch wait thread panicked"))?
            .with_context(|| format!("failed to wait for '{sbatch_bin}'"))
    })
}
