use std::env;
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;

#[cfg(test)]
use hpc_compose::job::repository::{
    build_submission_record_with_backend, state_path_for_record, write_submission_record,
};
use hpc_compose::job::{
    observations::{SchedulerOptions, wait_for_job_start, watch_submission_with_notify},
    repository::{
        RequestedWalltime, SubmissionBackend, SubmissionKind, SubmissionRecord,
        SubmissionRecordBuildOptions, build_submission_record_with_backend_and_options,
        find_submission_record_by_id, latest_notebook_record_path_for, latest_record_path_for,
        latest_run_record_path_for, load_latest_submission_record, load_submission_record,
        sha256_bytes, write_submission_record_with_script_bytes,
    },
};
use hpc_compose::planner::ImageSource;
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::render::{
    RenderOptions, render_local_script_with_options, render_script_with_options,
};
use hpc_compose::runtime_plan::{RuntimePlan, base_image_path_for_backend};
use hpc_compose::spec::{MetricsCollector, MetricsConfig, parse_slurm_time_limit};

use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::domain::service_token;
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::output;
use crate::progress::{
    PipelineStepper, PrepareProgress, ProgressReporter, QueueWaitProgress, StepIndex,
};
use crate::tracked_paths::{
    ALLOCATION_DIR_NAME, LEGACY_ACTIVE_ALLOCATION_NODELIST_FILE_NAME, METADATA_DIR_NAME,
};
use crate::watch_ui;
use local::{
    ensure_local_submit_supported, generate_local_job_id, local_render_options,
    print_tracked_submission, rollback_local_tracking, spawn_local_supervisor,
    warn_local_ignored_scheduler_settings, write_local_runtime_state_stub,
};
use lock::{UpInvocationLock, acquire_up_invocation_lock};

pub(crate) mod notebook;
pub(crate) mod notebook_promote;
mod resources;
mod submission;
pub(crate) use notebook::NotebookKind;
pub(crate) use resources::ResourceCliOptions;

// Command-family submodules. The launch/submit core and cross-cutting helpers
// stay in this facade for now; children import only the specific helpers they
// need, keeping their dependency boundaries visible.
pub(crate) mod debug;
mod dev;
pub(crate) mod exec;
mod inspect;
mod lifecycle;
mod local;
mod lock;
pub(crate) mod prompt;
pub(crate) mod pull;
pub(crate) mod reach;
mod remote;
mod run_receipt;
mod secrets;
mod smoke_test;
mod ssh_hint;
mod tmux;

pub(crate) use debug::*;
pub(crate) use dev::*;
pub(crate) use exec::*;
pub(crate) use inspect::*;
pub(crate) use lifecycle::*;
#[cfg(test)]
use local::*;
#[cfg(test)]
use lock::*;
pub(crate) use pull::*;
pub(crate) use reach::*;
pub(crate) use remote::*;
pub(crate) use run_receipt::EndOfRunReceipt;
pub(crate) use smoke_test::smoke_test;
#[cfg(test)]
use smoke_test::*;
pub(crate) use ssh_hint::ssh_opts_string_with_extra;
#[cfg(test)]
use tmux::tmux_tail_command;

/// Bundle of the four preparation-related flags shared across the runtime
/// launch command family (`up`, `test`, `dev`,
/// `alloc`, `run`, and the internal `launch`/prepare helpers).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PrepareFlags {
    pub keep_failed_prep: bool,
    pub skip_prepare: bool,
    pub force_rebuild: bool,
    pub no_preflight: bool,
}

/// Watch and end-of-run receipt preferences that travel together through
/// `up -> launch -> maybe_watch_slurm_submission` (`ARCH-13`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct WatchOptions {
    pub mode: WatchMode,
    pub hold_on_exit: HoldOnExit,
    pub queue_warn_after_seconds: Option<u64>,
    pub notify: hpc_compose::cli::TerminalNotificationMode,
    /// Do not print the run receipt after a watched run (`--no-receipt`).
    pub no_receipt: bool,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            mode: WatchMode::Auto,
            hold_on_exit: HoldOnExit::Failure,
            queue_warn_after_seconds: None,
            notify: hpc_compose::cli::TerminalNotificationMode::Auto,
            no_receipt: false,
        }
    }
}

/// The toggles that drive the internal `launch` core. Bundling them into a
/// named struct keeps the constructor sites self-documenting instead of an
/// unlabeled positional-bool run.
#[derive(Debug, Clone, Default)]
pub(crate) struct LaunchOptions {
    pub watch: bool,
    pub watch_queue: bool,
    pub local: bool,
    pub allow_resume_changes: bool,
    pub resume_diff_only: bool,
    pub dry_run: bool,
    pub print_endpoints: bool,
    pub quiet: bool,
    pub yes: bool,
    /// Watch, queue-warning, notification, and end-of-run receipt preferences.
    pub watch_options: WatchOptions,
    pub parent_job: Option<String>,
    pub relation: hpc_compose::job::repository::LineageRelation,
    pub wrap: Vec<String>,
}

/// The options of the public `up` command. `up` forwards to
/// `launch` and inverts `detach` into `launch`'s `watch`; naming the fields
/// makes that inversion explicit at the constructor site.
#[derive(Debug, Clone, Default)]
pub(crate) struct UpOptions {
    pub local: bool,
    pub allow_resume_changes: bool,
    pub resume_diff_only: bool,
    pub dry_run: bool,
    pub detach: bool,
    pub watch_queue: bool,
    pub print_endpoints: bool,
    pub quiet: bool,
    pub yes: bool,
    /// Watch, queue-warning, notification, and end-of-run receipt preferences.
    pub watch: WatchOptions,
    pub parent_job: Option<String>,
    pub relation: hpc_compose::job::repository::LineageRelation,
    pub wrap: Vec<String>,
}

/// Per-run overrides for runtime metrics sampling, from `up --metrics-interval`
/// / `up --no-metrics`. They override the compose's `slurm.metrics` for this
/// invocation only (and, for `up --remote`, are forwarded to the login node).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct MetricsOverrides {
    /// Disable metrics sampling for this run (`--no-metrics`).
    pub disable: bool,
    /// Override the sampling interval and enable metrics (`--metrics-interval`).
    pub interval_seconds: Option<u64>,
}

impl MetricsOverrides {
    /// Validates the requested overrides (the CLI already rejects combining the
    /// two flags; this guards the interval bound).
    pub(crate) fn validate(&self) -> Result<()> {
        if self.interval_seconds == Some(0) {
            return Err(
                crate::exit::UsageError::new("up --metrics-interval must be at least 1").into(),
            );
        }
        Ok(())
    }

    /// Apply to the resolved Slurm settings shared by execution and tracking.
    fn apply(&self, slurm: &mut crate::spec::SlurmConfig) {
        if self.disable {
            if let Some(metrics) = slurm.metrics.as_mut() {
                metrics.enabled = Some(false);
            }
            return;
        }
        if let Some(interval) = self.interval_seconds {
            let metrics = slurm.metrics.get_or_insert_with(MetricsConfig::default);
            metrics.enabled = Some(true);
            metrics.interval = Some(hpc_compose::spec::SpecDuration(interval));
            if metrics.collectors.is_empty() {
                metrics.collectors = vec![
                    MetricsCollector::Gpu,
                    MetricsCollector::Slurm,
                    MetricsCollector::Cpu,
                ];
            }
        }
    }
}

fn watch_with_fallback(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    service: Option<&str>,
    lines: usize,
    mode: WatchMode,
    hold_on_exit: HoldOnExit,
    prefs: watch_ui::WatchPrefs,
) -> Result<hpc_compose::job::observations::WatchOutcome> {
    // Ctrl-C detaches from the job (exit 130 via `output::finish_watch`)
    // instead of killing the process mid-render; nested guards are fine.
    let _interrupt_guard = InterruptGuard::install();
    let notify = prefs.notify;
    let assume_new_submission = prefs.assume_new_submission;
    match mode {
        WatchMode::Line => {
            return watch_submission_with_notify(
                record,
                service,
                options,
                lines,
                notify,
                assume_new_submission,
            );
        }
        WatchMode::Tui => {
            return match watch_ui::run_watch_ui(
                record,
                options,
                service,
                lines,
                hold_on_exit,
                prefs,
            ) {
                Ok(outcome) => Ok(outcome),
                Err(err) => {
                    if let Some(sig) = err
                        .chain()
                        .find_map(|cause| cause.downcast_ref::<watch_ui::WatchTerminatedBySignal>())
                    {
                        watch_ui::exit_for_terminal_signal(sig.signum);
                    }
                    if watch_ui::is_post_entry_watch_error(&err) {
                        Err(err)
                    } else {
                        Err(err).context(
                            "watch UI requested with --watch-mode tui but could not be started",
                        )
                    }
                }
            };
        }
        WatchMode::Auto => {}
    }
    if watch_ui::watch_ui_disabled() {
        hpc_compose::diagnostics::warn(
            "watch UI disabled by HPC_COMPOSE_DISABLE_WATCH_UI; falling back to line mode",
        );
        return watch_submission_with_notify(
            record,
            service,
            options,
            lines,
            notify,
            assume_new_submission,
        );
    }
    if watch_ui::can_use_watch_ui() {
        match watch_ui::run_watch_ui(record, options, service, lines, hold_on_exit, prefs) {
            Ok(outcome) => return Ok(outcome),
            Err(err) => {
                if let Some(sig) = err
                    .chain()
                    .find_map(|cause| cause.downcast_ref::<watch_ui::WatchTerminatedBySignal>())
                {
                    watch_ui::exit_for_terminal_signal(sig.signum);
                }
                if watch_ui::is_post_entry_watch_error(&err) {
                    return Err(err);
                }
                hpc_compose::diagnostics::warn(format!(
                    "live watch UI unavailable ({err}); falling back to line mode"
                ));
            }
        }
    }
    watch_submission_with_notify(
        record,
        service,
        options,
        lines,
        notify,
        assume_new_submission,
    )
}

fn latest_record_path(record: &SubmissionRecord) -> PathBuf {
    match record.kind {
        SubmissionKind::Main => latest_record_path_for(&record.compose_file),
        SubmissionKind::Run => latest_run_record_path_for(&record.compose_file),
        SubmissionKind::Notebook => latest_notebook_record_path_for(&record.compose_file),
    }
}

fn cancel_job_with_text_output(job_id: &str, scancel_bin: &str) -> Result<()> {
    let stdout = crate::job::lifecycle::cancel_job(job_id, scancel_bin)?;
    if !stdout.is_empty() {
        println!("{stdout}");
    }
    println!("cancelled job: {job_id}");
    Ok(())
}

fn default_run_script_path(compose_file: &Path, service_name: &str) -> PathBuf {
    let parent = compose_file.parent().unwrap_or_else(|| Path::new("."));
    parent.join(format!(
        "hpc-compose-run-{}.sbatch",
        service_token(service_name)
    ))
}

fn default_ephemeral_run_script_path(cwd: &Path, local: bool) -> PathBuf {
    if local {
        cwd.join("hpc-compose-run.local.sh")
    } else {
        cwd.join("hpc-compose-run.sbatch")
    }
}

fn tracked_cached_artifacts(plan: &RuntimePlan) -> Vec<PathBuf> {
    let mut seen = std::collections::BTreeSet::new();
    let mut artifacts = Vec::new();
    for service in &plan.ordered_services {
        // An unprepared local image remains the user's input, even when it
        // lives inside the cache. Only track images generated by preparation.
        let remote = matches!(service.source, ImageSource::Remote(_));
        if !remote && service.prepare.is_none() {
            continue;
        }
        let mut candidates = vec![service.runtime_image.clone()];
        if remote {
            candidates.push(base_image_path_for_backend(
                &plan.cache_dir,
                service,
                plan.runtime.backend,
            ));
        }
        for candidate in candidates {
            if candidate.starts_with(&plan.cache_dir) && seen.insert(candidate.clone()) {
                artifacts.push(candidate);
            }
        }
    }
    artifacts
}

/// Collects best-effort submit-time provenance (tool version, git state of the
/// repo containing the compose context, and per-service image refs) and, inside a
/// git working tree, snapshots the working-tree source into the content-addressed
/// store and pins its hash. Contacts no scheduler. Always `Some` on submit paths.
pub(crate) fn collect_submit_provenance(
    cwd: &Path,
    plan: &RuntimePlan,
    script_path: &Path,
) -> Option<hpc_compose::job::repository::JobProvenance> {
    let repo_root = crate::path_util::repo_root_or_cwd(cwd);
    let mut provenance = hpc_compose::job::repository::collect_provenance(
        &repo_root,
        env!("CARGO_PKG_VERSION"),
        image_refs_from_plan(plan),
    );
    provenance.service_wraps = service_wraps_from_plan(plan);
    let mut generated = vec![crate::path_util::absolute_path(script_path, cwd)];
    let runtime =
        crate::tracked_paths::resolve_runtime_root(cwd, plan.slurm.runtime_root.as_deref());
    // Default .hpc-compose contains authored project settings too. The source
    // walker filters only the generated portions of that shared directory.
    if runtime != crate::tracked_paths::runtime_root_for(cwd) {
        generated.push(runtime);
    }
    Some(attach_submit_source_snapshot(
        provenance,
        &repo_root,
        &plan.cache_dir,
        &generated,
    ))
}

/// Pins the working-tree source snapshot's content hash into `provenance` when it
/// describes a git working tree (mirroring `provenance.git`: a non-git tree has
/// no reproducible source identity to pin). Reuses the content-addressed store
/// ([`hpc_compose::cache::source::stage_source`]); identical source dedups across
/// submissions. Best-effort: a staging failure is reported and
/// leaves the hash unset rather than failing the submit.
pub(crate) fn attach_submit_source_snapshot(
    mut provenance: hpc_compose::job::repository::JobProvenance,
    repo_root: &Path,
    cache_dir: &Path,
    generated: &[PathBuf],
) -> hpc_compose::job::repository::JobProvenance {
    if provenance.git.is_none() {
        return provenance;
    }
    match hpc_compose::cache::source::stage_source_excluding(repo_root, cache_dir, generated) {
        Ok(snapshot) => provenance.source_content_hash = Some(snapshot.content_hash),
        Err(err) => hpc_compose::diagnostics::warn(format!(
            "failed to snapshot source for provenance: {err:#}"
        )),
    }
    provenance
}

fn image_refs_from_plan(plan: &RuntimePlan) -> std::collections::BTreeMap<String, String> {
    plan.ordered_services
        .iter()
        .map(|service| (service.name.clone(), image_source_label(&service.source)))
        .collect()
}

fn service_wraps_from_plan(
    plan: &RuntimePlan,
) -> std::collections::BTreeMap<String, hpc_compose::job::repository::ServiceWrapProvenance> {
    plan.ordered_services
        .iter()
        .filter_map(|service| {
            service.wrap.as_deref().map(|argv| {
                (
                    service.name.clone(),
                    hpc_compose::job::repository::service_wrap_provenance(argv),
                )
            })
        })
        .collect()
}

/// Stringifies an image source as launched (remote ref or local artifact path).
fn image_source_label(source: &ImageSource) -> String {
    match source {
        ImageSource::LocalSqsh(path) | ImageSource::LocalSif(path) => path.display().to_string(),
        ImageSource::Remote(remote) => remote.clone(),
        ImageSource::Host => "host".to_string(),
    }
}

/// Enriches `provenance` with per-service resolved container image digests
/// (from `prepare` summary, committed cache manifests, or local `.sqsh`/`.sif`
/// artifacts) and staged dataset/model input provenance (`RW-09`). Contacts no
/// network or scheduler.
pub(crate) fn attach_resolved_artifact_provenance(
    provenance: &mut hpc_compose::job::repository::JobProvenance,
    plan: &RuntimePlan,
    prepare_summary: Option<&hpc_compose::prepare::PrepareSummary>,
) {
    let summary_by_service: std::collections::BTreeMap<
        &str,
        &hpc_compose::prepare::ServicePrepareResult,
    > = prepare_summary
        .map(|summary| {
            summary
                .services
                .iter()
                .map(|item| (item.service_name.as_str(), item))
                .collect()
        })
        .unwrap_or_default();

    for service in &plan.ordered_services {
        if matches!(service.source, ImageSource::Host) {
            continue;
        }
        let mut artifact_sha256 = None;
        let mut registry_digest = crate::cache::extract_inline_registry_digest(&service.source);
        let mut base_artifact_sha256 = None;
        let mut prepare_recipe_sha256 = service
            .prepare
            .as_ref()
            .map(crate::cache::compute_prepare_recipe_sha256);
        let mut base_verification = None;
        let mut runtime_verification = None;
        if let Some(entry) = summary_by_service.get(service.name.as_str()) {
            let status = &entry.runtime_image;
            artifact_sha256 = status.artifact_sha256.clone();
            if status.registry_digest.is_some() {
                registry_digest = status.registry_digest.clone();
            }
            if status.base_artifact_sha256.is_some() {
                base_artifact_sha256 = status.base_artifact_sha256.clone();
            }
            if status.prepare_recipe_sha256.is_some() {
                prepare_recipe_sha256 = status.prepare_recipe_sha256.clone();
            }
            if status.verification.is_some() {
                runtime_verification = status.verification.clone();
            }
            if let Some(base_status) = &entry.base_image
                && base_status.verification.is_some()
            {
                base_verification = base_status.verification.clone();
            }
        }
        if (artifact_sha256.is_none()
            || registry_digest.is_none()
            || runtime_verification.is_none()
            || (service.prepare.is_some() && base_artifact_sha256.is_none()))
            && let Ok(Some(manifest)) =
                hpc_compose::cache::load_manifest_if_exists(&service.runtime_image)
        {
            if artifact_sha256.is_none() {
                artifact_sha256 = manifest.content_digest;
            }
            if registry_digest.is_none() {
                registry_digest = manifest.registry_digest;
            }
            if base_artifact_sha256.is_none() {
                base_artifact_sha256 = manifest.base_content_digest;
            }
            if prepare_recipe_sha256.is_none() {
                prepare_recipe_sha256 = manifest.prepare_recipe_sha256;
            }
            if runtime_verification.is_none() {
                runtime_verification = manifest.verification;
            }
        }
        if base_verification.is_none() && matches!(service.source, ImageSource::Remote(_)) {
            let base_path = hpc_compose::runtime_plan::base_image_path_for_backend(
                &plan.cache_dir,
                service,
                plan.runtime.backend,
            );
            if let Ok(Some(manifest)) = hpc_compose::cache::load_manifest_if_exists(&base_path) {
                base_verification = manifest.verification;
            }
        }
        if artifact_sha256.is_none() && service.runtime_image.is_file() {
            artifact_sha256 = crate::cache::sha256_artifact_file(&service.runtime_image);
        }
        if artifact_sha256.is_some()
            || registry_digest.is_some()
            || base_artifact_sha256.is_some()
            || prepare_recipe_sha256.is_some()
            || base_verification.is_some()
            || runtime_verification.is_some()
        {
            provenance.image_digests.insert(
                service.name.clone(),
                hpc_compose::job::repository::ResolvedImageDigest {
                    artifact_sha256,
                    registry_digest,
                    base_artifact_sha256,
                    prepare_recipe_sha256,
                    base_verification,
                    runtime_verification,
                },
            );
        }
    }

    let mut repo_counts: std::collections::BTreeMap<&str, usize> =
        std::collections::BTreeMap::new();
    for entry in &plan.slurm.stage_in {
        if let Some(hf) = entry.hf.as_ref() {
            *repo_counts.entry(hf.repo.as_str()).or_insert(0) += 1;
        }
    }
    for entry in &plan.slurm.stage_in {
        let Some(hf) = entry.hf.as_ref() else {
            continue;
        };
        let kind = match hf.kind {
            hpc_compose::spec::HfStageKind::Model => {
                hpc_compose::cache::dataset::StagedInputKind::Model
            }
            hpc_compose::spec::HfStageKind::Dataset => {
                hpc_compose::cache::dataset::StagedInputKind::Dataset
            }
        };
        let uri = format!("hf://{}", hf.repo);
        let spec = hpc_compose::cache::dataset::StagedInputSpec::new(
            kind,
            &uri,
            Some(hf.revision.clone()),
        );
        let key = hpc_compose::cache::dataset::dataset_cache_key(&spec);
        let dir = hpc_compose::cache::dataset::staged_input_dir(&plan.cache_dir, kind, &key);
        let digest = crate::cache::dataset::read_staged_content_digest(&dir)
            .unwrap_or_else(|| format!("cas:{key}@{}", hf.revision));
        let provenance_key = if repo_counts.get(hf.repo.as_str()).copied().unwrap_or(0) > 1 {
            format!("{uri}@{}#{}", hf.revision, entry.to)
        } else {
            uri
        };
        provenance.staged_inputs.insert(provenance_key, digest);
    }
}

/// Resolves parent-child job lineage (`RW-05`) from either an explicit
/// `--parent-job` / `--relation` override or an existing `slurm.resume`
/// directory's previous job metadata.
pub(crate) fn resolve_submission_lineage(
    cwd: &Path,
    compose_file: &Path,
    resume_dir: Option<&Path>,
    explicit_parent: Option<(&str, hpc_compose::job::repository::LineageRelation)>,
) -> Result<Option<hpc_compose::job::repository::JobLineage>> {
    let lookup_parent = |parent_id: &str| -> Option<SubmissionRecord> {
        if let Some(record) = hpc_compose::job::repository::load_submission_record_optional(
            compose_file,
            Some(parent_id),
        ) {
            return Some(record);
        }
        let repo_root = crate::path_util::repo_root_or_cwd(cwd);
        hpc_compose::job::repository::find_submission_record_in_repo(&repo_root, parent_id).ok()
    };

    if let Some((parent_id, relation)) = explicit_parent {
        let parent_id = parent_id.trim();
        if parent_id.is_empty() {
            return Err(crate::exit::UsageError::new("--parent-job must not be empty").into());
        }
        let parent_record = lookup_parent(parent_id);
        if parent_record.is_none() {
            hpc_compose::diagnostics::warn(format!(
                "parent job '{parent_id}' was not found in local tracked records; recording best-effort lineage edge"
            ));
        }
        let root_job_id = parent_record
            .as_ref()
            .and_then(|record| record.lineage.as_ref().map(|l| l.root_job_id.clone()))
            .unwrap_or_else(|| parent_id.to_string());
        let parent_compose_file = parent_record
            .as_ref()
            .filter(|record| record.compose_file != compose_file)
            .map(|record| record.compose_file.clone());
        return Ok(Some(hpc_compose::job::repository::JobLineage {
            parent_job_id: parent_id.to_string(),
            root_job_id,
            relation,
            parent_compose_file,
        }));
    }

    let Some(resume_dir) = resume_dir else {
        return Ok(None);
    };

    let meta_path = resume_dir
        .join(crate::tracked_paths::RESUME_METADATA_DIR_NAME)
        .join(crate::tracked_paths::LATEST_RECORD_FILE_NAME);
    let meta_parent_id: Option<String> = fs::read_to_string(&meta_path)
        .ok()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
        .and_then(|val| {
            val.get("job_id")
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .filter(|id| !id.trim().is_empty());

    let newest_tracked_for_resume = hpc_compose::job::repository::scan_job_records(compose_file)
        .ok()
        .and_then(|records| {
            records
                .into_iter()
                .filter(|record| record.resume_dir.as_deref() == Some(resume_dir))
                .max_by(|left, right| {
                    left.submitted_at
                        .cmp(&right.submitted_at)
                        .then_with(|| left.job_id.cmp(&right.job_id))
                })
        });

    let parent_id = match (meta_parent_id, newest_tracked_for_resume) {
        (Some(meta_id), Some(tracked)) if tracked.job_id != meta_id => {
            let meta_submitted_at = lookup_parent(&meta_id).map(|r| r.submitted_at).unwrap_or(0);
            if tracked.submitted_at >= meta_submitted_at {
                Some(tracked.job_id)
            } else {
                Some(meta_id)
            }
        }
        (Some(meta_id), _) => Some(meta_id),
        (None, Some(tracked)) => Some(tracked.job_id),
        (None, None) => None,
    };

    let Some(parent_id) = parent_id else {
        return Ok(None);
    };
    let parent_record = lookup_parent(&parent_id);
    let root_job_id = parent_record
        .as_ref()
        .and_then(|record| record.lineage.as_ref().map(|l| l.root_job_id.clone()))
        .unwrap_or_else(|| parent_id.clone());
    let parent_compose_file = parent_record
        .as_ref()
        .filter(|record| record.compose_file != compose_file)
        .map(|record| record.compose_file.clone());
    Ok(Some(hpc_compose::job::repository::JobLineage {
        parent_job_id: parent_id,
        root_job_id,
        relation: hpc_compose::job::repository::LineageRelation::Resume,
        parent_compose_file,
    }))
}

fn requested_walltime(plan: &RuntimePlan) -> Option<RequestedWalltime> {
    let raw = plan.slurm.time.as_deref()?;
    let seconds = parse_slurm_time_limit(raw).ok()?;
    Some(RequestedWalltime {
        original: raw.to_string(),
        seconds,
    })
}

fn ensure_batch_submission_supported(plan: &RuntimePlan, watch: bool, local: bool) -> Result<()> {
    if local && plan.slurm.array.is_some() {
        bail!("--local does not support slurm.array");
    }
    if local && plan.slurm.has_scheduler_dependency() {
        bail!("--local does not support Slurm job dependencies");
    }
    if watch && plan.slurm.array.is_some() {
        bail!(
            "slurm.array requires --detach because live watch/log fan-out is not array-aware yet"
        );
    }
    Ok(())
}

fn active_allocation_job_id() -> Option<String> {
    let allocation = env::var("HPC_COMPOSE_ALLOCATION").ok()?;
    if allocation != "1" {
        return None;
    }
    env::var("SLURM_JOB_ID")
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn sh_quote(value: &str) -> String {
    if value
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '/' | '.' | '_' | '-' | ':' | '='))
    {
        value.to_string()
    } else {
        crate::shell_quote::quote_always_with_backslash_apostrophe(value)
    }
}

fn allocation_bootstrap_script(
    context: &ResolvedContext,
    runtime_plan: &RuntimePlan,
    submit_dir: &Path,
) -> String {
    let compose_file = context.compose_file.value.display().to_string();
    let cache_dir = runtime_plan.cache_dir.display().to_string();
    let project_dir = context
        .compose_file
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .display()
        .to_string();
    let scontrol = context.binaries.scontrol.value.as_str();
    format!(
        r#"set -euo pipefail
submit_dir={submit_dir}
cd "$submit_dir"
job_id="${{SLURM_JOB_ID:?SLURM_JOB_ID is required inside salloc}}"
allocation_dir="$submit_dir/{metadata_dir_name}/$job_id/{allocation_dir_name}"
mkdir -p "$allocation_dir"
nodelist_file="$allocation_dir/{legacy_active_allocation_nodelist_file_name}"
raw_nodelist="${{SLURM_JOB_NODELIST:-${{SLURM_NODELIST:-}}}}"
if [ -n "$raw_nodelist" ] && {scontrol} show hostnames "$raw_nodelist" > "$nodelist_file" 2>/dev/null; then
  :
elif [ -n "$raw_nodelist" ]; then
  printf '%s\n' "$raw_nodelist" > "$nodelist_file"
else
  : > "$nodelist_file"
fi
primary_node="$(head -n 1 "$nodelist_file" 2>/dev/null || true)"
node_count="$(wc -l < "$nodelist_file" 2>/dev/null | tr -d '[:space:]' || true)"
if [ -z "$node_count" ] || [ "$node_count" = "0" ]; then
  node_count="${{SLURM_JOB_NUM_NODES:-${{SLURM_NNODES:-1}}}}"
fi
if [ -z "$primary_node" ]; then
  primary_node="${{HOSTNAME:-}}"
fi
export HPC_COMPOSE_ALLOCATION=1
export HPC_COMPOSE_COMPOSE_FILE={compose_file}
export HPC_COMPOSE_CACHE_DIR={cache_dir}
export HPC_COMPOSE_PROJECT_DIR={project_dir}
export HPC_COMPOSE_RUNTIME_BACKEND={runtime_backend}
export HPC_COMPOSE_PRIMARY_NODE="$primary_node"
export HPC_COMPOSE_NODE_COUNT="$node_count"
export HPC_COMPOSE_NODELIST="$raw_nodelist"
export HPC_COMPOSE_NODELIST_FILE="$nodelist_file"
printf 'hpc-compose allocation %s ready on %s node(s)\n' "$job_id" "$node_count"
if [ "$#" -gt 0 ]; then
  exec "$@"
fi
exec "${{SHELL:-/bin/bash}}" -l
"#,
        submit_dir = sh_quote(&submit_dir.display().to_string()),
        scontrol = sh_quote(scontrol),
        compose_file = sh_quote(&compose_file),
        cache_dir = sh_quote(&cache_dir),
        project_dir = sh_quote(&project_dir),
        runtime_backend = sh_quote(runtime_plan.runtime.backend.as_str()),
        metadata_dir_name = METADATA_DIR_NAME,
        allocation_dir_name = ALLOCATION_DIR_NAME,
        legacy_active_allocation_nodelist_file_name = LEGACY_ACTIVE_ALLOCATION_NODELIST_FILE_NAME,
    )
}

fn diff_lines(previous: &str, current: &str) -> Option<String> {
    if previous == current {
        return None;
    }
    let previous_lines = previous.lines().collect::<Vec<_>>();
    let current_lines = current.lines().collect::<Vec<_>>();
    let max_len = previous_lines.len().max(current_lines.len());
    let mut out = String::from("--- previous\n+++ current\n");
    for index in 0..max_len {
        match (previous_lines.get(index), current_lines.get(index)) {
            (Some(left), Some(right)) if left == right => {
                out.push(' ');
                out.push_str(left);
                out.push('\n');
            }
            (Some(left), Some(right)) => {
                out.push('-');
                out.push_str(left);
                out.push('\n');
                out.push('+');
                out.push_str(right);
                out.push('\n');
            }
            (Some(left), None) => {
                out.push('-');
                out.push_str(left);
                out.push('\n');
            }
            (None, Some(right)) => {
                out.push('+');
                out.push_str(right);
                out.push('\n');
            }
            (None, None) => {}
        }
    }
    Some(out)
}

fn compare_submission_recency(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
) -> std::cmp::Ordering {
    left.submitted_at.cmp(&right.submitted_at).then_with(|| {
        match (left.job_id.parse::<u64>(), right.job_id.parse::<u64>()) {
            (Ok(a), Ok(b)) => a.cmp(&b),
            _ => left.job_id.cmp(&right.job_id),
        }
    })
}

fn legacy_snapshot_has_resume(record: &SubmissionRecord) -> bool {
    record
        .config_snapshot_yaml
        .as_deref()
        .is_some_and(|yaml| yaml.contains("\n  resume:") || yaml.contains("\nresume:"))
}

fn previous_resume_main_submission(
    compose_file: &Path,
    resume_dir: &Path,
) -> Option<SubmissionRecord> {
    let is_exact = |record: &SubmissionRecord| {
        record.kind == SubmissionKind::Main && record.resume_dir.as_deref() == Some(resume_dir)
    };
    let is_legacy_match = |record: &SubmissionRecord| {
        record.kind == SubmissionKind::Main
            && record.resume_dir.is_none()
            && record.compose_file == compose_file
            && legacy_snapshot_has_resume(record)
    };
    if let Ok(records) = hpc_compose::job::repository::scan_job_records(compose_file) {
        if let Some(exact) = records
            .iter()
            .filter(|record| is_exact(record))
            .max_by(|left, right| compare_submission_recency(left, right))
            .cloned()
        {
            return Some(exact);
        }
        if let Some(legacy) = records
            .into_iter()
            .filter(is_legacy_match)
            .max_by(compare_submission_recency)
        {
            return Some(legacy);
        }
    }
    load_submission_record(compose_file, None)
        .ok()
        .filter(|record| is_exact(record) || is_legacy_match(record))
}

fn maybe_check_resume_diff(
    compose_file: &Path,
    resume_dir: Option<&Path>,
    effective_config_yaml: &str,
    allow_resume_changes: bool,
    resume_diff_only: bool,
    output_format: OutputFormat,
) -> Result<bool> {
    if resume_diff_only && output_format == OutputFormat::Json {
        bail!("--resume-diff-only does not support --format json");
    }

    let Some(resume_dir) = resume_dir else {
        if resume_diff_only {
            println!("resume diff: slurm.resume is not configured");
            return Ok(true);
        }
        return Ok(false);
    };

    let Some(previous) = previous_resume_main_submission(compose_file, resume_dir) else {
        if resume_diff_only {
            println!("resume diff: no prior tracked main submission exists");
            return Ok(true);
        }
        return Ok(false);
    };
    let Some(previous_yaml) = previous.config_snapshot_yaml.as_deref() else {
        let note = "resume diff unavailable because the previous tracked submission has no config snapshot";
        if resume_diff_only {
            println!("{note}");
            return Ok(true);
        }
        hpc_compose::diagnostics::warn(note);
        return Ok(false);
    };
    let Some(diff) = diff_lines(previous_yaml, effective_config_yaml) else {
        if resume_diff_only {
            println!("resume diff: no changes");
            return Ok(true);
        }
        return Ok(false);
    };

    if output_format == OutputFormat::Text {
        println!("{diff}");
    }
    if resume_diff_only {
        return Ok(true);
    }
    if !allow_resume_changes {
        bail!("resume config drift detected; rerun with --allow-resume-changes to run anyway");
    }
    Ok(false)
}

fn resolve_tracked_record(
    context: &ResolvedContext,
    job_id: Option<&str>,
) -> Result<Option<SubmissionRecord>> {
    match job_id {
        Some(job_id) => {
            find_submission_record_by_id(&context.compose_file.value, &context.cwd, job_id)
        }
        None => load_latest_submission_record(&context.compose_file.value, None).map(Some),
    }
}

fn purge_record(record: Option<&SubmissionRecord>) -> Result<&SubmissionRecord> {
    let record = record.context(
        "--purge-cache requires tracked submission metadata with cached artifact snapshots",
    )?;
    if record.cached_artifacts.is_empty() {
        bail!(
            "tracked submission metadata for job '{}' does not contain cached artifact snapshots; refusing --purge-cache",
            record.job_id
        );
    }
    Ok(record)
}

struct PreparedSlurmSubmission {
    file: PathBuf,
    submit_dir: PathBuf,
    script_path: PathBuf,
    script_bytes: Vec<u8>,
    runtime_plan: RuntimePlan,
    record_options: SubmissionRecordBuildOptions,
    output_format: OutputFormat,
}

struct SlurmSubmitOutcome {
    stdout: String,
    tracked_submission: Option<submission::AcceptedJob>,
    submit_output: output::SubmitOutput,
}

/// Exports a job's collected artifacts under a progress step, then reports what
/// was copied (`2 bundles, 14 files, 1.2 GiB`) so a large export is visibly
/// working and its result is summarized.
pub(super) fn export_artifacts_with_progress(
    show_progress: bool,
    compose_file: &Path,
    job_id: Option<&str>,
    options: &hpc_compose::job::archives::ArtifactExportOptions,
) -> Result<hpc_compose::job::archives::ArtifactExportReport> {
    let label = match job_id {
        Some(job_id) => format!("Exporting artifacts for job {job_id}"),
        None => "Exporting artifacts".to_string(),
    };
    let step = ProgressReporter::new(show_progress).start(label);
    match hpc_compose::job::archives::export_artifacts(compose_file, job_id, options) {
        Ok(report) => {
            step.println(
                &crate::term::StyleContext::stderr()
                    .muted(&format!("    {}", artifact_export_summary(&report))),
            );
            step.finish();
            Ok(report)
        }
        Err(err) => {
            step.fail();
            Err(err)
        }
    }
}

/// One-line count of what an artifact export copied.
fn artifact_export_summary(report: &hpc_compose::job::archives::ArtifactExportReport) -> String {
    let files = report
        .bundles
        .iter()
        .flat_map(|bundle| &bundle.files)
        .filter(|file| file.entry_type == "file")
        .collect::<Vec<_>>();
    let bytes = files.iter().filter_map(|file| file.size_bytes).sum::<u64>();
    let plural =
        |count: usize, noun: &str| format!("{count} {noun}{}", if count == 1 { "" } else { "s" });
    format!(
        "{}, {}, {} {} {}",
        plural(report.bundles.len(), "bundle"),
        plural(files.len(), "file"),
        crate::memory::format_binary_bytes(bytes),
        crate::term::StyleContext::stderr().glyph_arrow(),
        report.export_dir.display()
    )
}

/// Stops a submission pipeline at a phase boundary once Ctrl-C was pressed.
/// Used only before `sbatch` runs, so nothing is left on the cluster.
fn ensure_not_interrupted(phase: &'static str) -> Result<()> {
    if crate::interrupt::is_interrupted() {
        return Err(InterruptedError::new(phase, "no job was submitted").into());
    }
    Ok(())
}

/// The numbered `up` pipeline, listing only the phases this invocation runs.
fn submission_stepper(
    enabled: bool,
    plan: &RuntimePlan,
    preflight: bool,
    prepare: bool,
    local: bool,
    watch: bool,
) -> PipelineStepper {
    let mut steps = Vec::new();
    if preflight {
        steps.push(("preflight", "preflight".to_string()));
    }
    if prepare {
        let label = match crate::progress::image_work_count(plan) {
            0 => "prepare".to_string(),
            1 => "prepare (1 image)".to_string(),
            images => format!("prepare ({images} images)"),
        };
        steps.push(("prepare", label));
    }
    steps.push(("render", "render".to_string()));
    steps.push((
        "submit",
        if local { "launch" } else { "submit" }.to_string(),
    ));
    if watch {
        steps.push(("watch", "watch".to_string()));
    }
    PipelineStepper::new(enabled, steps)
}

/// Collects submit provenance under a visible progress step: snapshotting the
/// working tree into the source store can take a while on large repositories.
fn collect_submit_provenance_with_progress(
    progress: ProgressReporter,
    cwd: &Path,
    plan: &RuntimePlan,
    script_path: &Path,
) -> Option<hpc_compose::job::repository::JobProvenance> {
    let step = progress.start("Recording source provenance");
    let provenance = collect_submit_provenance(cwd, plan, script_path);
    step.finish();
    provenance
}

fn submit_prepared_slurm_submission(
    context: &ResolvedContext,
    prepared: &PreparedSlurmSubmission,
    progress: &ProgressReporter,
) -> Result<SlurmSubmitOutcome> {
    if progress.enabled() {
        output::print_allocation_summary(&prepared.runtime_plan);
    }
    let submission::Receipt {
        stdout,
        job: tracked_submission,
    } = submission::submit(
        context,
        submission::Request {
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

fn print_slurm_submit_outcome(
    context: &ResolvedContext,
    prepared: &PreparedSlurmSubmission,
    outcome: &SlurmSubmitOutcome,
    quiet: bool,
) -> Result<()> {
    match prepared.output_format {
        OutputFormat::Text => {
            // The parsed job id is the stdout result; raw sbatch chatter goes
            // to stderr so `job=$(hpc-compose up --detach --quiet)` works.
            output::echo_sbatch_stdout(&outcome.stdout, quiet);
            let record = outcome.tracked_submission.as_ref().map(|job| &job.record);
            let tracked_metadata_path = outcome
                .tracked_submission
                .as_ref()
                .and_then(|job| job.persisted.then(|| latest_record_path(&job.record)));
            match outcome.tracked_submission.as_ref() {
                Some(job) if job.persisted => {}
                Some(_) => hpc_compose::diagnostics::notice(
                    "tracking metadata could not be written, so later status/logs commands will not auto-discover this submission",
                ),
                None => hpc_compose::diagnostics::warn(
                    "sbatch output did not include a numeric Slurm job id, so status/logs/watch are not trackable for this submission",
                ),
            }
            let command_context = record
                .map(|record| output::command_context_args(context, &record.compose_file))
                .unwrap_or_default();
            output::print_submit_result(
                &output::SubmitResult {
                    plan: &prepared.runtime_plan,
                    script_path: &prepared.script_path,
                    record,
                    tracked_metadata_path: tracked_metadata_path.as_deref(),
                    verb: "submitted",
                    command_context: &command_context,
                },
                quiet,
            )
            .context("failed to write up output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&outcome.submit_output)
                    .context("failed to serialize up output")?
            );
        }
    }
    Ok(())
}

fn watch_slurm_submission(
    context: &ResolvedContext,
    outcome: &SlurmSubmitOutcome,
    watch_queue: bool,
    watch_options: &WatchOptions,
    emit_progress: bool,
    receipt: &run_receipt::EndOfRunReceiptOptions,
    watch_step: Option<StepIndex>,
) -> Result<()> {
    let Some(record) = outcome
        .tracked_submission
        .as_ref()
        .filter(|job| job.persisted)
        .map(|job| &job.record)
    else {
        hpc_compose::diagnostics::notice("skipping watch because the submission is not trackable");
        return Ok(());
    };
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    if watch_queue {
        let _interrupt_guard = InterruptGuard::install();
        let queue_progress = QueueWaitProgress::new(emit_progress, watch_step);
        let waited = wait_for_job_start(
            record,
            &scheduler_options,
            watch_options.queue_warn_after_seconds,
            &queue_progress,
        );
        if let Err(err) = waited {
            let state = queue_progress.last_state();
            drop(queue_progress);
            return Err(detach_after_interrupted_queue_wait(
                record,
                &state,
                &output::command_context_args(context, &record.compose_file),
                err,
            ));
        }
    }
    let mut watch_prefs = watch_ui::WatchPrefs::from_context(context);
    watch_prefs.notify = watch_options.notify;
    watch_prefs.assume_new_submission = true;
    run_receipt::finish_watch_with_receipt(
        context,
        record,
        watch_with_fallback(
            record,
            &scheduler_options,
            None,
            100,
            watch_options.mode,
            watch_options.hold_on_exit,
            watch_prefs,
        )?,
        receipt,
    )
}

/// After Ctrl-C during the queue wait, prints how to reattach to or cancel the
/// still-queued job (keeping the caller's `command_context` arguments) and
/// returns a concise interrupted error (exit 130). Any other queue-wait error
/// passes through unchanged.
fn detach_after_interrupted_queue_wait(
    record: &SubmissionRecord,
    state: &str,
    command_context: &str,
    err: anyhow::Error,
) -> anyhow::Error {
    if err.downcast_ref::<InterruptedError>().is_none() {
        return err;
    }
    output::print_detach_summary(record, state, command_context);
    InterruptedError::new("queue wait", "").into()
}

#[allow(clippy::too_many_arguments)]
fn prepare_slurm_submission<F>(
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
        &crate::redaction::diagnostic_secret_values(context),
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
            crate::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before submission",
                ),
            ));
        }
    } else {
        crate::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, cluster_profile.as_ref(), true),
            !quiet,
        );
    }

    let mut prepare_summary = None;
    if !skip_prepare {
        let prepare_progress =
            PrepareProgress::new(&runtime_plan, !quiet && output_format == OutputFormat::Text);
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(
                &runtime_plan,
                &load::prepare_options(context, keep_failed_prep, force_rebuild),
                &prepare_progress,
            )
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

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn launch(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    mut options: LaunchOptions,
    queue_warn_after_seconds: Option<u64>,
    format: Option<OutputFormat>,
    watch_mode: WatchMode,
    hold_on_exit: HoldOnExit,
    metrics_overrides: MetricsOverrides,
) -> Result<()> {
    options.watch_options.queue_warn_after_seconds = queue_warn_after_seconds;
    options.watch_options.mode = watch_mode;
    options.watch_options.hold_on_exit = hold_on_exit;
    launch_with_options(
        context,
        script_out,
        flags,
        options,
        format,
        metrics_overrides,
    )
}

#[cfg(test)]
pub(crate) fn launch_with_options(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    options: LaunchOptions,
    format: Option<OutputFormat>,
    metrics_overrides: MetricsOverrides,
) -> Result<()> {
    launch_with_options_and_lock(
        context,
        script_out,
        flags,
        options,
        format,
        metrics_overrides,
        None,
    )
}

fn launch_with_options_and_lock(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    options: LaunchOptions,
    format: Option<OutputFormat>,
    metrics_overrides: MetricsOverrides,
    up_lock: Option<UpInvocationLock>,
) -> Result<()> {
    let PrepareFlags {
        keep_failed_prep,
        skip_prepare,
        force_rebuild,
        no_preflight,
    } = flags;
    let LaunchOptions {
        watch,
        watch_queue,
        local,
        allow_resume_changes,
        resume_diff_only,
        dry_run,
        print_endpoints,
        quiet,
        yes,
        watch_options,
        parent_job,
        relation,
        wrap,
    } = options;
    let file = context.compose_file.value.clone();
    let overlay_files = context.effective_compose_files()[1..].to_vec();
    let load::LoadedSubmission {
        effective_config,
        runtime_plan,
    } = load::load_submission_with_overrides(
        load::LoadRequest::from_context(&context).with_wrap_overrides(&wrap)?,
        |slurm| {
            metrics_overrides.apply(slurm);
        },
    )?;
    let effective_config_yaml = crate::job::repository::effective_config_snapshot_yaml(
        &effective_config,
        &crate::redaction::diagnostic_secret_values(&context),
    )?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let output_format = output::resolve_output_format(format);
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    // Ctrl-C during a real submission unwinds cleanly (locks, staging files)
    // and exits 130 with guidance; a dry run has nothing to protect.
    let _interrupt_guard = (!dry_run).then(InterruptGuard::install);
    let backend = if local {
        SubmissionBackend::Local
    } else {
        SubmissionBackend::Slurm
    };
    let local_job_id = local.then(generate_local_job_id);

    if maybe_check_resume_diff(
        &file,
        runtime_plan.slurm.resume_dir().map(Path::new),
        &effective_config_yaml,
        allow_resume_changes,
        resume_diff_only,
        output_format,
    )? {
        return Ok(());
    }

    if !dry_run {
        ensure_batch_submission_supported(&runtime_plan, watch, local)?;
    } else if local {
        ensure_batch_submission_supported(&runtime_plan, false, true)?;
    }

    if local {
        ensure_local_submit_supported(&runtime_plan)?;
        warn_local_ignored_scheduler_settings(&runtime_plan);
    }
    if !local && !quiet {
        for advice in crate::job::diagnosis::submission_history_advice(
            &file,
            &runtime_plan,
            &effective_config_yaml,
        ) {
            hpc_compose::diagnostics::warn(&advice);
        }
    }

    // Warn (or confirm on an interactive TTY unless `--yes`) before running
    // preflight/prepare, writing the rendered script, or staging provenance so
    // declining leaves disk and cache untouched.
    if !dry_run && !local && !resume_diff_only {
        guard_against_active_duplicate_submission(&context, &file, output_format, quiet, yes)?;
    }

    let cluster_profile = if local {
        None
    } else {
        load_discovered_cluster_profile(&context)?
    };

    let stepper = submission_stepper(
        progress.enabled() && !dry_run,
        &runtime_plan,
        !dry_run && !no_preflight,
        !dry_run && !skip_prepare,
        local,
        watch,
    );
    stepper.print_overview();

    if !dry_run && !no_preflight {
        let preflight_opts = load::preflight_options(
            &context,
            !local,
            skip_prepare,
            false,
            cluster_profile.clone(),
        );
        let report = progress
            .with_step(stepper.step("preflight"))
            .run_checked_result(
                "Running preflight checks",
                || {
                    Ok::<_, anyhow::Error>(load::run_preflight_checks(
                        &runtime_plan,
                        &preflight_opts,
                    ))
                },
                |report| report.has_errors(),
            )?;
        if output_format == OutputFormat::Text && (!quiet || report.has_errors()) {
            output::print_report("Preflight", &report, false);
        } else {
            crate::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before submitting",
                ),
            ));
        }
        ensure_not_interrupted("preflight")?;
    } else {
        crate::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, cluster_profile.as_ref(), !local),
            !quiet,
        );
    }

    let mut prepare_summary = None;
    if !dry_run && !skip_prepare {
        let prepare_progress = PrepareProgress::new_with_step(
            &runtime_plan,
            !quiet && output_format == OutputFormat::Text,
            stepper.step("prepare"),
        );
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(
                &runtime_plan,
                &load::prepare_options(&context, keep_failed_prep, force_rebuild),
                &prepare_progress,
            )
        })?;
        drop(prepare_progress);
        if !quiet && output_format == OutputFormat::Text {
            output::print_prepare_summary(&summary);
        }
        prepare_summary = Some(summary);
        ensure_not_interrupted("prepare")?;
    }

    let script = progress.with_step(stepper.step("render")).run_result(
        "Rendering submission script",
        || {
            if let Some(job_id) = local_job_id.as_deref() {
                render_local_script_with_options(
                    &runtime_plan,
                    job_id,
                    &context.binaries.enroot.value,
                    &local_render_options(&context, &runtime_plan, false),
                )
            } else {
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
            }
        },
    )?;
    let script_path = script_out.unwrap_or_else(|| {
        if local {
            crate::path_util::default_local_script_path(&file)
        } else {
            crate::path_util::default_script_path(&file)
        }
    });
    let script_bytes = script.into_bytes();
    let script_sha256 = sha256_bytes(&script_bytes);
    crate::secure_io::write_atomic(&script_path, &script_bytes, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;

    if dry_run {
        match output_format {
            OutputFormat::Text => {
                output::print_dry_run_result(
                    &runtime_plan,
                    &script_path,
                    local,
                    quiet,
                    crate::diagnostics::verbose(),
                )
                .context("failed to write up output")?;
            }
            OutputFormat::Json => {
                let (endpoints, next_commands) = if print_endpoints {
                    (
                        output::build_submit_endpoints(&runtime_plan),
                        output::submit_next_commands(
                            None,
                            output::artifact_export_configured(&runtime_plan),
                            &output::command_context_args(&context, &file),
                        ),
                    )
                } else {
                    (Vec::new(), Vec::new())
                };
                println!(
                    "{}",
                    crate::output::to_pretty_json(&output::SubmitOutput {
                        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                        backend,
                        compose_file: file,
                        script_path,
                        cache_dir: runtime_plan.cache_dir,
                        dry_run: true,
                        launched: false,
                        submitted: false,
                        sbatch_stdout: None,
                        job_id: None,
                        tracking_persisted: false,
                        tracked_metadata_path: None,
                        endpoints,
                        next_commands,
                    })
                    .context("failed to serialize up output")?
                );
            }
        }
        return Ok(());
    }

    // Provenance snapshots stage source into the shared cache. A dry-run is a
    // render-only preview, so defer every tracking-only input until after its
    // early return and keep the preview free of provenance/cache side effects.
    let mut provenance = collect_submit_provenance_with_progress(
        progress.with_step(stepper.step("submit")),
        &context.cwd,
        &runtime_plan,
        &script_path,
    );
    if let Some(prov) = provenance.as_mut() {
        attach_resolved_artifact_provenance(prov, &runtime_plan, prepare_summary.as_ref());
    }
    let lineage = resolve_submission_lineage(
        &context.cwd,
        &file,
        runtime_plan.slurm.resume_dir().map(Path::new),
        parent_job.as_deref().map(|id| (id, relation)),
    )?;
    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Main,
        service_name: None,
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: Some(effective_config_yaml.clone()),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance,
        script_sha256: Some(script_sha256),
        lineage,
        cluster_profile: context.selected_profile.clone(),
        overlay_files,
    };
    ensure_not_interrupted("render")?;

    if local {
        let record = build_submission_record_with_backend_and_options(
            &file,
            &submit_dir,
            &script_path,
            &runtime_plan,
            local_job_id
                .as_deref()
                .context("missing synthetic local job id")?,
            SubmissionBackend::Local,
            &record_options,
        )?;
        write_submission_record_with_script_bytes(&record, Some(&script_bytes))
            .context("failed to persist tracking metadata for local launch")?;
        let launch_script = record
            .archived_script_path
            .as_deref()
            .unwrap_or(&script_path);
        let supervisor_pid =
            match spawn_local_supervisor(&submit_dir, launch_script, &record.batch_log) {
                Ok(pid) => pid,
                Err(err) => {
                    rollback_local_tracking(&record, None);
                    return Err(err);
                }
            };
        if let Err(err) = write_local_runtime_state_stub(&record, &runtime_plan, supervisor_pid) {
            rollback_local_tracking(&record, Some(supervisor_pid));
            return Err(err);
        }
        // Release the invocation lock once the local launch and tracking record
        // are durable so piping stdout or holding `watch` never leaks `.up.lock`.
        drop(up_lock);

        match output_format {
            OutputFormat::Text => {
                print_tracked_submission(
                    &context,
                    &runtime_plan,
                    &script_path,
                    &record,
                    "launched locally",
                    quiet,
                )?;
            }
            OutputFormat::Json => {
                let (endpoints, next_commands) = if print_endpoints {
                    (
                        output::build_submit_endpoints(&runtime_plan),
                        output::submit_next_commands(
                            Some(&record.job_id),
                            output::artifact_export_configured(&runtime_plan),
                            &output::command_context_args(&context, &file),
                        ),
                    )
                } else {
                    (Vec::new(), Vec::new())
                };
                println!(
                    "{}",
                    crate::output::to_pretty_json(&output::SubmitOutput {
                        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                        backend: SubmissionBackend::Local,
                        compose_file: file.clone(),
                        script_path: script_path.clone(),
                        cache_dir: runtime_plan.cache_dir.clone(),
                        dry_run: false,
                        launched: true,
                        submitted: false,
                        sbatch_stdout: None,
                        job_id: Some(record.job_id.clone()),
                        tracking_persisted: true,
                        tracked_metadata_path: Some(latest_record_path(&record)),
                        endpoints,
                        next_commands,
                    })
                    .context("failed to serialize up output")?
                );
            }
        }

        if watch {
            let mut watch_prefs = watch_ui::WatchPrefs::from_context(&context);
            watch_prefs.notify = watch_options.notify;
            watch_prefs.assume_new_submission = true;
            run_receipt::finish_watch_with_receipt(
                &context,
                &record,
                watch_with_fallback(
                    &record,
                    &SchedulerOptions {
                        squeue_bin: context.binaries.squeue.value.clone(),
                        sacct_bin: context.binaries.sacct.value.clone(),
                    },
                    None,
                    100,
                    watch_options.mode,
                    watch_options.hold_on_exit,
                    watch_prefs,
                )?,
                &run_receipt::EndOfRunReceiptOptions::for_up(quiet, watch_options.no_receipt),
            )?;
        }
        return Ok(());
    }

    let prepared = PreparedSlurmSubmission {
        file,
        submit_dir,
        script_path,
        script_bytes,
        runtime_plan,
        record_options,
        output_format,
    };
    let mut outcome = submit_prepared_slurm_submission(
        &context,
        &prepared,
        &progress.with_step(stepper.step("submit")),
    )?;
    // Release the invocation lock immediately after submission persistence so
    // piping stdout or entering `watch` never leaks or holds `.up.lock`.
    drop(up_lock);
    if print_endpoints {
        outcome.submit_output.endpoints = output::build_submit_endpoints(&prepared.runtime_plan);
        outcome.submit_output.next_commands = output::submit_next_commands(
            outcome.submit_output.job_id.as_deref(),
            output::artifact_export_configured(&prepared.runtime_plan),
            &output::command_context_args(&context, &prepared.file),
        );
    }
    print_slurm_submit_outcome(&context, &prepared, &outcome, quiet)?;
    if crate::interrupt::is_interrupted() {
        return Err(submission::interrupted_after_submit(
            &context,
            outcome.tracked_submission.as_ref(),
        )
        .into());
    }
    if !watch {
        return Ok(());
    }
    watch_slurm_submission(
        &context,
        &outcome,
        watch_queue,
        &watch_options,
        !quiet,
        &run_receipt::EndOfRunReceiptOptions::for_up(quiet, watch_options.no_receipt),
        stepper.step("watch"),
    )
}

/// Warns or prompts before submitting another Slurm job when the latest tracked
/// submission for `compose_file` is still active in Slurm.
fn guard_against_active_duplicate_submission(
    context: &ResolvedContext,
    compose_file: &Path,
    output_format: OutputFormat,
    quiet: bool,
    yes: bool,
) -> Result<()> {
    let interactive = io::stdin().is_terminal() && io::stderr().is_terminal();
    guard_against_active_duplicate_submission_with_prompt(
        context,
        compose_file,
        output_format,
        quiet,
        yes,
        interactive,
        |prompt| {
            eprint!("{prompt}");
            let _ = io::stderr().flush();
            let mut answer = String::new();
            io::stdin()
                .read_line(&mut answer)
                .context("failed to read duplicate-submission confirmation")?;
            let trimmed = answer.trim();
            Ok(trimmed.eq_ignore_ascii_case("y") || trimmed.eq_ignore_ascii_case("yes"))
        },
        hpc_compose::diagnostics::warn,
    )
}

#[allow(clippy::too_many_arguments)]
fn guard_against_active_duplicate_submission_with_prompt(
    context: &ResolvedContext,
    compose_file: &Path,
    output_format: OutputFormat,
    quiet: bool,
    yes: bool,
    interactive: bool,
    confirm: impl FnOnce(&str) -> Result<bool>,
    warn: impl FnOnce(String),
) -> Result<()> {
    let Some(latest) =
        hpc_compose::job::repository::load_submission_record_optional(compose_file, None)
    else {
        return Ok(());
    };
    if latest.backend != SubmissionBackend::Slurm {
        return Ok(());
    }
    // Always query Slurm rather than trusting local `state.json`: a requeued
    // job or job array can still be PENDING or RUNNING in Slurm after an
    // earlier attempt wrote a terminal local state file.
    let status = hpc_compose::job::observations::probe_scheduler_status(
        &latest.job_id,
        &SchedulerOptions {
            squeue_bin: context.binaries.squeue.value.clone(),
            sacct_bin: context.binaries.sacct.value.clone(),
        },
    );
    let state = hpc_compose::job::observations::JobState::parse(&status.state);
    if !matches!(
        state,
        hpc_compose::job::observations::JobState::Pending
            | hpc_compose::job::observations::JobState::Running
            | hpc_compose::job::observations::JobState::Configuring
            | hpc_compose::job::observations::JobState::Requeued
            | hpc_compose::job::observations::JobState::RequeueHold
            | hpc_compose::job::observations::JobState::RequeueFed
    ) {
        return Ok(());
    }
    let now = crate::time_util::unix_timestamp_now();
    let age_secs = now.saturating_sub(latest.submitted_at);
    let age = crate::time_util::format_duration_human(age_secs);
    let verb = if matches!(state, hpc_compose::job::observations::JobState::Running) {
        "started"
    } else {
        "queued"
    };
    let watch_hint = format!(
        "hpc-compose watch{}",
        output::command_context_args(context, compose_file)
    );
    let summary = format!(
        "Job {} for this spec is still {} ({verb} {age} ago)",
        latest.job_id, status.state
    );

    if !yes && !quiet && output_format == OutputFormat::Text && interactive {
        let prompt = format!("{summary}. Submit another? [y/N]  (watch it: {watch_hint}) ");
        if !confirm(&prompt)? {
            return Err(crate::exit::already_reported(crate::exit::UsageError::new(
                format!(
                    "aborted duplicate submission while job {} is still {}",
                    latest.job_id, status.state
                ),
            )));
        }
        return Ok(());
    }

    if !quiet {
        warn(format!("{summary} (watch it: {watch_hint})"));
    }
    Ok(())
}

pub(crate) fn up(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    options: UpOptions,
    format: Option<OutputFormat>,
    metrics_overrides: MetricsOverrides,
) -> Result<()> {
    let UpOptions {
        local,
        allow_resume_changes,
        resume_diff_only,
        dry_run,
        detach,
        watch_queue,
        print_endpoints,
        quiet,
        yes,
        watch,
        parent_job,
        relation,
        wrap,
    } = options;
    let up_lock = if dry_run || resume_diff_only {
        None
    } else {
        Some(acquire_up_invocation_lock(&context.compose_file.value)?)
    };
    launch_with_options_and_lock(
        context,
        script_out,
        flags,
        LaunchOptions {
            watch: !detach,
            watch_queue,
            local,
            allow_resume_changes,
            resume_diff_only,
            dry_run,
            print_endpoints,
            quiet,
            yes,
            watch_options: watch,
            parent_job,
            relation,
            wrap,
        },
        format.or(Some(OutputFormat::Text)),
        metrics_overrides,
        up_lock,
    )
}

#[cfg(test)]
mod tests;
