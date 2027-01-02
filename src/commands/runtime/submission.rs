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

use hpc_compose::cli::OutputFormat;
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::render::{RenderOptions, render_script_with_options};

use super::common::{
    PrepareFlags, attach_resolved_artifact_provenance, collect_submit_provenance_with_progress,
    ensure_batch_submission_supported, ensure_not_interrupted, latest_record_path,
    maybe_check_resume_diff, requested_walltime, resolve_submission_lineage,
    tracked_cached_artifacts,
};
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::context::ResolvedContext;
use crate::domain::extract_human_sbatch_job_id;
use crate::interrupt::{InterruptGuard, InterruptedError, is_interrupted};
use crate::job::repository::{
    SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
    build_submission_record_with_options, jobs_dir_for, sha256_bytes,
    write_submission_record_with_script_bytes,
};
use crate::output;
use crate::progress::{PrepareProgress, ProgressReporter, ProgressStep};
use crate::runtime_plan::RuntimePlan;

pub(super) struct PreparedSlurmSubmission {
    pub(super) file: PathBuf,
    pub(super) submit_dir: PathBuf,
    pub(super) script_path: PathBuf,
    pub(super) script_bytes: Vec<u8>,
    pub(super) runtime_plan: RuntimePlan,
    pub(super) record_options: SubmissionRecordBuildOptions,
    pub(super) output_format: OutputFormat,
}

pub(super) struct SlurmSubmitOutcome {
    pub(super) stdout: String,
    pub(super) tracked_submission: Option<AcceptedJob>,
    pub(super) submit_output: output::SubmitOutput,
}

pub(super) fn submit_prepared_slurm_submission(
    context: &ResolvedContext,
    prepared: &PreparedSlurmSubmission,
    progress: &ProgressReporter,
) -> Result<SlurmSubmitOutcome> {
    if progress.enabled() {
        output::print_allocation_summary(&prepared.runtime_plan);
    }
    let Receipt {
        stdout,
        job: tracked_submission,
    } = submit(
        context,
        Request {
            file: &prepared.file,
            submit_dir: &prepared.submit_dir,
            script_path: &prepared.script_path,
            script_bytes: &prepared.script_bytes,
            runtime_plan: &prepared.runtime_plan,
            record_options: &prepared.record_options,
        },
        progress,
    )?;
    let tracked_metadata_path = tracked_submission
        .as_ref()
        .and_then(|job| job.persisted.then(|| latest_record_path(&job.record)));
    let submit_output = output::SubmitOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        backend: SubmissionBackend::Slurm,
        compose_file: prepared.file.clone(),
        script_path: prepared.script_path.clone(),
        cache_dir: prepared.runtime_plan.cache_dir.clone(),
        dry_run: false,
        launched: false,
        submitted: true,
        sbatch_stdout: Some(stdout.clone()),
        job_id: tracked_submission
            .as_ref()
            .map(|job| job.record.job_id.clone()),
        tracking_persisted: tracked_submission.as_ref().is_some_and(|job| job.persisted),
        tracked_metadata_path,
        endpoints: Vec::new(),
        next_commands: Vec::new(),
    };
    Ok(SlurmSubmitOutcome {
        stdout,
        tracked_submission,
        submit_output,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_slurm_submission<F>(
    context: &ResolvedContext,
    script_out: Option<PathBuf>,
    time_override: Option<String>,
    wrap: &[String],
    flags: PrepareFlags,
    watch: bool,
    allow_resume_changes: bool,
    output_format: OutputFormat,
    quiet: bool,
    precheck: F,
) -> Result<PreparedSlurmSubmission>
where
    F: FnOnce(&RuntimePlan) -> Result<()>,
{
    let PrepareFlags {
        keep_failed_prep,
        skip_prepare,
        force_rebuild,
        no_preflight,
        verbose,
    } = flags;
    let file = context.compose_file.value.clone();
    let overlay_files = context.effective_compose_files()[1..].to_vec();
    let load::LoadedSubmission {
        effective_config,
        runtime_plan,
    } = load::load_submission_with_overrides(
        load::LoadRequest::from_context(context).with_wrap_overrides(wrap)?,
        |slurm| {
            if let Some(time) = time_override {
                slurm.time = Some(time);
            }
        },
    )?;
    let effective_config_yaml = crate::job::repository::effective_config_snapshot_yaml(
        &effective_config,
        &context.diagnostic_secret_values(),
    )?;
    precheck(&runtime_plan)?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    let script_path = script_out.unwrap_or_else(|| crate::path_util::default_script_path(&file));
    let mut record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Main,
        service_name: None,
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: Some(effective_config_yaml.clone()),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_submit_provenance_with_progress(
            progress,
            &context.cwd,
            &runtime_plan,
            &script_path,
        ),
        script_sha256: None,
        lineage: resolve_submission_lineage(
            &context.cwd,
            &file,
            runtime_plan.slurm.resume_dir().map(Path::new),
            None,
        )?,
        cluster_profile: context.selected_profile.clone(),
        overlay_files,
    };

    if maybe_check_resume_diff(
        &file,
        runtime_plan.slurm.resume_dir().map(Path::new),
        &effective_config_yaml,
        allow_resume_changes,
        false,
        output_format,
    )? {
        bail!("resume diff requested unexpectedly during submission");
    }
    ensure_batch_submission_supported(&runtime_plan, watch, false)?;

    let cluster_profile = load_discovered_cluster_profile(context)?;
    if !no_preflight {
        let preflight_opts =
            load::preflight_options(context, true, skip_prepare, false, cluster_profile.clone());
        let report = progress.run_checked_result(
            "Running preflight checks",
            || Ok::<_, anyhow::Error>(load::run_preflight_checks(&runtime_plan, &preflight_opts)),
            |report| report.has_errors(),
        )?;
        if output_format == OutputFormat::Text && (!quiet || report.has_errors()) {
            output::print_report("Preflight", &report, false);
        } else {
            output::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before submission",
                ),
            ));
        }
    } else {
        output::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, cluster_profile.as_ref(), true),
            !quiet,
        );
    }

    let mut prepare_summary = None;
    if !skip_prepare {
        let prepare_opts = load::prepare_options(context, keep_failed_prep, force_rebuild, verbose);
        let prepare_progress = PrepareProgress::new(
            &runtime_plan,
            !quiet && output_format == OutputFormat::Text,
            prepare_opts.effective_verbose(),
        );
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(&runtime_plan, &prepare_opts, &prepare_progress)
        })?;
        if !quiet && output_format == OutputFormat::Text {
            output::print_prepare_summary(&summary);
        }
        prepare_summary = Some(summary);
    }
    if let Some(provenance) = record_options.provenance.as_mut() {
        attach_resolved_artifact_provenance(provenance, &runtime_plan, prepare_summary.as_ref());
    }

    let script = progress.run_result("Rendering submission script", || {
        render_script_with_options(
            &runtime_plan,
            &RenderOptions {
                apptainer_bin: context.binaries.apptainer.value.clone(),
                singularity_bin: context.binaries.singularity.value.clone(),
                huggingface_cli_bin: context.huggingface_cli_bin.clone(),
                cluster_profile,
                runtime_root: Some(crate::tracked_paths::resolve_runtime_root(
                    &context.cwd,
                    runtime_plan.slurm.runtime_root.as_deref(),
                )),
                annotate: false,
            },
        )
    })?;
    let script_bytes = script.into_bytes();
    record_options.script_sha256 = Some(sha256_bytes(&script_bytes));
    crate::secure_io::write_atomic(&script_path, &script_bytes, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;

    Ok(PreparedSlurmSubmission {
        file,
        submit_dir,
        script_path,
        script_bytes,
        runtime_plan,
        record_options,
        output_format,
    })
}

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
    ensure_not_interrupted("submit")?;
    let staged_script =
        StagedSubmitScript::create(prepared.file, prepared.script_path, prepared.script_bytes)?;
    let sbatch_bin = &context.binaries.sbatch.value;
    let mut command = Command::new(sbatch_bin);
    command
        .args(sbatch_cli_args(prepared.runtime_plan))
        .arg(staged_script.path());
    ensure_not_interrupted("submit")?;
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
    // Persist the accepted job before writing the completion line to stderr so
    // a broken stderr pipe during `step.finish()` cannot kill the process
    // before the tracking record is saved.
    let job = match id.map(|id| persist_accepted(&prepared, id)).transpose() {
        Ok(job) => job,
        Err(err) => {
            step.fail();
            return Err(err);
        }
    };
    step.finish();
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
/// `slurm.output`), its job-id-free parent must already exist. User-pinned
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
            "{stderr}\n  hint: the account, partition, or QOS in slurm is not a valid \
             combination for you on this cluster. List what you are allowed to use:\n    \
             sacctmgr -nP show assoc user=$USER format=Account,Partition,QOS\n    sshare -U\n    \
             sinfo -s\n  then set slurm.account / slurm.partition / slurm.qos (or your \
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

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn staged_submit_script_uses_private_0600_file_and_0700_dir_modes() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let compose = dir.path().join("compose.yaml");
        let public_script = dir.path().join("hpc-compose.sbatch");
        let payload = b"#!/bin/bash\n#SBATCH --job-name=test\necho ok\n";

        let staged =
            StagedSubmitScript::create(&compose, &public_script, payload).expect("stage script");
        let dir_mode = fs::metadata(&staged.temp_dir)
            .expect("staging dir metadata")
            .permissions()
            .mode()
            & 0o777;
        let file_mode = fs::metadata(staged.path())
            .expect("staged script metadata")
            .permissions()
            .mode()
            & 0o777;

        assert_eq!(dir_mode, 0o700, "staging directory must be owner-only 0700");
        assert_eq!(
            file_mode, 0o600,
            "staged batch script must be owner-only 0600"
        );
        assert_eq!(
            fs::read(staged.path()).expect("read staged script"),
            payload
        );

        let staged_dir = staged.temp_dir.clone();
        drop(staged);
        assert!(
            !staged_dir.exists(),
            "dropping StagedSubmitScript must clean up its private staging directory"
        );
    }

    #[cfg(unix)]
    #[test]
    fn submit_persists_accepted_job_record_and_archived_script() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: submit-persist\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let sbatch_bin = root.join("fake-sbatch");
        fs::write(&sbatch_bin, "#!/bin/sh\necho 'Submitted batch job 70123'\n")
            .expect("write sbatch");
        fs::set_permissions(&sbatch_bin, PermissionsExt::from_mode(0o755)).expect("chmod");

        let context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: root.to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: Some(compose.clone()),
            binary_overrides: hpc_compose::context::BinaryOverrides {
                sbatch: Some(sbatch_bin.display().to_string()),
                ..Default::default()
            },
            huggingface_cli_bin: None,
        })
        .expect("resolve");
        let runtime_plan =
            crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
        let script_path = root.join("hpc-compose.sbatch");
        let script_bytes = b"#!/bin/bash\n#SBATCH --job-name=submit-persist\necho ok\n";
        let record_options = SubmissionRecordBuildOptions::default();

        let receipt = submit(
            &context,
            Request {
                file: &compose,
                submit_dir: root,
                script_path: &script_path,
                script_bytes,
                runtime_plan: &runtime_plan,
                record_options: &record_options,
            },
            &ProgressReporter::new(false),
        )
        .expect("submit succeeds");

        let job = receipt.job.expect("accepted job");
        assert!(job.persisted, "accepted job must be persisted");
        assert_eq!(job.record.job_id, "70123");
        let reloaded =
            hpc_compose::job::repository::load_submission_record(&compose, Some("70123"))
                .expect("persisted record must be readable from disk");
        assert_eq!(reloaded.job_id, "70123");
    }
}
