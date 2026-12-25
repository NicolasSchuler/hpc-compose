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

#[cfg(test)]
mod mod_tests {
    use std::cell::RefCell;
    use std::fs;
    use std::path::{Path, PathBuf};

    use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
    use hpc_compose::context::{ResolveRequest, ResolvedContext, resolve};
    use hpc_compose::job::observations::SchedulerOptions;
    use hpc_compose::job::repository::{
        JobProvenance, LineageRelation, SubmissionBackend, SubmissionKind,
        SubmissionRecordBuildOptions, build_submission_record_with_backend_and_options,
        write_submission_record,
    };
    use hpc_compose::prepare::{
        ArtifactAction, ArtifactStatus, PrepareSummary, ServicePrepareResult,
    };
    use hpc_compose::spec::{HfStageKind, HfStageSource, StageInConfig, StageMode};

    use super::{
        attach_resolved_artifact_provenance, diff_lines,
        guard_against_active_duplicate_submission_with_prompt, maybe_check_resume_diff,
        resolve_submission_lineage, watch_with_fallback,
    };

    fn write_test_compose(root: &Path, name: &str, body: &str) -> PathBuf {
        let path = root.join(name);
        fs::write(&path, body).expect("write compose");
        path
    }

    fn resolve_test_context(
        root: &Path,
        compose: &Path,
        squeue_bin: Option<String>,
        sacct_bin: Option<String>,
    ) -> ResolvedContext {
        let overrides = hpc_compose::context::BinaryOverrides {
            squeue: squeue_bin,
            sacct: sacct_bin,
            ..Default::default()
        };
        resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: Some(compose.to_path_buf()),
            binary_overrides: overrides,
            huggingface_cli_bin: None,
        })
        .expect("resolve context")
    }

    #[test]
    fn guard_against_active_duplicate_submission_covers_decline_confirm_non_interactive_quiet_and_terminal()
     {
        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "name: dup-guard\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '10']\n",
                root.join("cache").display(),
                img.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        let squeue_state = root.join("squeue.state");
        let squeue_bin = root.join("fake-squeue");
        let sacct_bin = root.join("fake-sacct");
        crate::platform::write_test_script(
            &squeue_bin,
            &format!(
                "#!/bin/sh\ncat '{}' 2>/dev/null || true\n",
                squeue_state.display()
            ),
        );
        crate::platform::write_test_script(&sacct_bin, "#!/bin/sh\necho 'COMPLETED|0:0|0|None'\n");

        let ctx = resolve_test_context(
            root,
            &compose,
            Some(squeue_bin.display().to_string()),
            Some(sacct_bin.display().to_string()),
        );

        // No prior tracked submission -> Ok without prompt or warning.
        let warned = RefCell::new(Vec::new());
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |_| panic!("should not prompt without prior record"),
            |msg| warned.borrow_mut().push(msg),
        )
        .expect("no prior record");
        assert!(warned.borrow().is_empty());

        // Seed a tracked Slurm submission.
        let record = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("job.sbatch"),
            &plan,
            "50101",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions::default(),
        )
        .expect("record");
        write_submission_record(&record).expect("write record");

        // Active RUNNING job + interactive decline -> UsageError.
        fs::write(&squeue_state, "RUNNING|None\n").expect("squeue running");
        let prompt_seen = RefCell::new(String::new());
        let decline_err = guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |prompt| {
                *prompt_seen.borrow_mut() = prompt.to_string();
                Ok(false)
            },
            |_| panic!("should not warn on interactive prompt"),
        )
        .expect_err("declining must abort");
        assert!(
            decline_err
                .to_string()
                .contains("aborted duplicate submission while job 50101 is still RUNNING"),
            "{decline_err:#}"
        );
        assert!(
            prompt_seen.borrow().contains("started")
                && prompt_seen.borrow().contains("Submit another?"),
            "{}",
            prompt_seen.borrow()
        );

        // Active PENDING job + interactive confirm -> Ok(()).
        fs::write(&squeue_state, "PENDING|Resources\n").expect("squeue pending");
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |prompt| {
                assert!(prompt.contains("queued"), "{prompt}");
                Ok(true)
            },
            |_| panic!("should not warn when confirmed interactively"),
        )
        .expect("confirming must succeed");

        // Non-interactive -> emits warning with watch hint and returns Ok.
        warned.borrow_mut().clear();
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            false,
            |_| panic!("should not prompt non-interactively"),
            |msg| warned.borrow_mut().push(msg),
        )
        .expect("non-interactive warns and proceeds");
        assert_eq!(warned.borrow().len(), 1);
        assert!(
            warned.borrow()[0].contains("hpc-compose watch"),
            "{}",
            warned.borrow()[0]
        );

        // Quiet -> neither prompts nor warns.
        warned.borrow_mut().clear();
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            true,
            false,
            true,
            |_| panic!("quiet must not prompt"),
            |msg| warned.borrow_mut().push(msg),
        )
        .expect("quiet skips prompt and warning");
        assert!(warned.borrow().is_empty());

        // Terminal scheduler state (squeue empty -> sacct COMPLETED) -> Ok without prompt or warn.
        fs::write(&squeue_state, "").expect("squeue empty");
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |_| panic!("terminal job must not prompt"),
            |_| panic!("terminal job must not warn"),
        )
        .expect("terminal job passes cleanly");
    }

    #[test]
    fn diff_lines_and_maybe_check_resume_diff_cover_all_branches() {
        assert_eq!(diff_lines("a\nb\n", "a\nb\n"), None);
        let diff = diff_lines("same\nold\nremoved\n", "same\nnew\n").expect("diff");
        assert!(diff.contains(" same\n"), "{diff}");
        assert!(diff.contains("-old\n+new\n"), "{diff}");
        assert!(diff.contains("-removed\n"), "{diff}");
        let added = diff_lines("a\n", "a\nb\n").expect("added");
        assert!(added.contains("+b\n"), "{added}");

        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let resume_dir = root.join("resume");
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "name: resume-diff\nslurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
                root.join("cache").display(),
                resume_dir.display(),
                img.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // --resume-diff-only + JSON is rejected.
        let json_err = maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "name: resume-diff\n",
            false,
            true,
            OutputFormat::Json,
        )
        .expect_err("resume-diff-only + json");
        assert!(
            json_err.to_string().contains("--format json"),
            "{json_err:#}"
        );

        // No resume_dir configured.
        assert!(
            maybe_check_resume_diff(&compose, None, "a\n", false, true, OutputFormat::Text)
                .expect("diff-only without resume_dir")
        );
        assert!(
            !maybe_check_resume_diff(&compose, None, "a\n", false, false, OutputFormat::Text)
                .expect("submit without resume_dir")
        );

        // No prior tracked submission for resume_dir.
        assert!(
            maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "a\n",
                false,
                true,
                OutputFormat::Text
            )
            .expect("diff-only without prior submission")
        );
        assert!(
            !maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "a\n",
                false,
                false,
                OutputFormat::Text
            )
            .expect("submit without prior submission")
        );

        // Prior submission without config_snapshot_yaml.
        let rec_no_snap = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("job1.sbatch"),
            &plan,
            "60001",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions {
                kind: SubmissionKind::Main,
                config_snapshot_yaml: None,
                ..SubmissionRecordBuildOptions::default()
            },
        )
        .expect("record 1");
        write_submission_record(&rec_no_snap).expect("write rec 1");
        assert!(
            maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "version: 1\n",
                false,
                true,
                OutputFormat::Text
            )
            .expect("diff-only without snapshot")
        );
        assert!(
            !maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "version: 1\n",
                false,
                false,
                OutputFormat::Text
            )
            .expect("submit without snapshot")
        );

        // Prior submission with config_snapshot_yaml: matching vs drifted.
        let rec_with_snap = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("job2.sbatch"),
            &plan,
            "60002",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions {
                kind: SubmissionKind::Main,
                config_snapshot_yaml: Some("name: resume-diff\nmode: v1\n".to_string()),
                ..SubmissionRecordBuildOptions::default()
            },
        )
        .expect("record 2");
        write_submission_record(&rec_with_snap).expect("write rec 2");

        // No changes.
        assert!(
            maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "name: resume-diff\nmode: v1\n",
                false,
                true,
                OutputFormat::Text
            )
            .expect("diff-only unchanged")
        );
        assert!(
            !maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "name: resume-diff\nmode: v1\n",
                false,
                false,
                OutputFormat::Text
            )
            .expect("submit unchanged")
        );

        // Drifted: --resume-diff-only returns Ok(true).
        assert!(
            maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "name: resume-diff\nmode: v2\n",
                false,
                true,
                OutputFormat::Text
            )
            .expect("diff-only drifted")
        );

        // Drifted without --allow-resume-changes refuses.
        let drift_err = maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "name: resume-diff\nmode: v2\n",
            false,
            false,
            OutputFormat::Text,
        )
        .expect_err("drift must refuse");
        assert!(
            drift_err.to_string().contains("--allow-resume-changes"),
            "{drift_err:#}"
        );

        // Drifted with --allow-resume-changes proceeds (returns Ok(false)).
        assert!(
            !maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "name: resume-diff\nmode: v2\n",
                true,
                false,
                OutputFormat::Text
            )
            .expect("allow-resume-changes proceeds")
        );
    }

    #[test]
    fn attach_resolved_artifact_provenance_populates_prepare_local_and_staged_inputs() {
        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let cache_dir = root.join("cache");
        fs::create_dir_all(&cache_dir).expect("cache");
        let local_img = root.join("local.sqsh");
        fs::write(&local_img, b"local-sqsh-bytes").expect("local img");

        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                r#"
version: "2"
name: prov-demo
slurm:
  cache_dir: {cache}
services:
  prepared:
    image: alpine:3.20
    command: [echo, p]
  local_svc:
    image: {local}
    command: [echo, l]
"#,
                cache = cache_dir.display(),
                local = local_img.display(),
            ),
        );
        let mut plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        // Add a Host service (must be skipped) and duplicate HF stage_in entries.
        let mut host_svc = plan.ordered_services[1].clone();
        host_svc.name = "host_svc".to_string();
        host_svc.source = hpc_compose::planner::ImageSource::Host;
        plan.ordered_services.push(host_svc);

        plan.slurm.stage_in.push(StageInConfig {
            from: None,
            to: "/data/model-a".to_string(),
            mode: StageMode::Copy,
            hf: Some(HfStageSource {
                repo: "org/shared-repo".to_string(),
                revision: "rev1".to_string(),
                kind: HfStageKind::Model,
            }),
        });
        plan.slurm.stage_in.push(StageInConfig {
            from: None,
            to: "/data/model-b".to_string(),
            mode: StageMode::Copy,
            hf: Some(HfStageSource {
                repo: "org/shared-repo".to_string(),
                revision: "rev2".to_string(),
                kind: HfStageKind::Dataset,
            }),
        });
        plan.slurm.stage_in.push(StageInConfig {
            from: None,
            to: "/data/unique".to_string(),
            mode: StageMode::Copy,
            hf: Some(HfStageSource {
                repo: "org/unique-ds".to_string(),
                revision: "main-sha".to_string(),
                kind: HfStageKind::Dataset,
            }),
        });

        let receipt = crate::trust::ContainerVerificationReceipt {
            backend: crate::trust::VerificationBackendKind::SshSig,
            verified_artifact_sha256: "aaaa".to_string(),
            verified_artifact_size_bytes: 12,
            verified_at_unix: 1_700_000_000,
            principal: "ci@example.org".to_string(),
            key_fingerprint: "SHA256:test".to_string(),
            namespace: "hpc-compose:container:v1".to_string(),
            trust_root_sha256: None,
            offline: true,
        };
        let summary = PrepareSummary {
            services: vec![ServicePrepareResult {
                service_name: "prepared".to_string(),
                base_image: Some(ArtifactStatus {
                    path: cache_dir.join("base.sqsh"),
                    action: ArtifactAction::Reused,
                    note: None,
                    artifact_sha256: Some("base-sha".to_string()),
                    registry_digest: None,
                    base_artifact_sha256: None,
                    prepare_recipe_sha256: None,
                    verification: Some(receipt.clone()),
                }),
                runtime_image: ArtifactStatus {
                    path: cache_dir.join("runtime.sqsh"),
                    action: ArtifactAction::Built,
                    note: None,
                    artifact_sha256: Some("rt-sha".to_string()),
                    registry_digest: Some("sha256:reg123".to_string()),
                    base_artifact_sha256: Some("base-sha".to_string()),
                    prepare_recipe_sha256: Some("recipe-sha".to_string()),
                    verification: Some(receipt),
                },
            }],
        };

        let mut prov = JobProvenance {
            tool_version: "0.5.4".to_string(),
            git: None,
            image_refs: Default::default(),
            image_digests: Default::default(),
            staged_inputs: Default::default(),
            source_content_hash: None,
            service_wraps: Default::default(),
        };
        attach_resolved_artifact_provenance(&mut prov, &plan, Some(&summary));

        assert!(!prov.image_digests.contains_key("host_svc"));
        let prep_digest = prov.image_digests.get("prepared").expect("prepared digest");
        assert_eq!(prep_digest.artifact_sha256.as_deref(), Some("rt-sha"));
        assert_eq!(
            prep_digest.registry_digest.as_deref(),
            Some("sha256:reg123")
        );
        assert_eq!(
            prep_digest.base_artifact_sha256.as_deref(),
            Some("base-sha")
        );
        assert_eq!(
            prep_digest.prepare_recipe_sha256.as_deref(),
            Some("recipe-sha")
        );
        assert!(prep_digest.base_verification.is_some());
        assert!(prep_digest.runtime_verification.is_some());

        let local_digest = prov
            .image_digests
            .get("local_svc")
            .expect("local_svc digest");
        assert!(local_digest.artifact_sha256.is_some());

        // Unique repo uses bare hf:// key; duplicate repos disambiguate with @rev#to.
        assert!(prov.staged_inputs.contains_key("hf://org/unique-ds"));
        assert!(
            prov.staged_inputs
                .contains_key("hf://org/shared-repo@rev1#/data/model-a")
        );
        assert!(
            prov.staged_inputs
                .contains_key("hf://org/shared-repo@rev2#/data/model-b")
        );
    }

    #[test]
    fn resolve_submission_lineage_handles_explicit_parent_and_resume_dir_precedence() {
        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let resume_dir = root.join("resume");
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "name: lineage-demo\nslurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
                root.join("cache").display(),
                resume_dir.display(),
                img.display()
            ),
        );
        let other_compose = write_test_compose(
            root,
            "other.yaml",
            &format!(
                "name: other-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
                root.join("cache").display(),
                img.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // Empty explicit parent -> UsageError.
        let empty_err =
            resolve_submission_lineage(root, &compose, None, Some(("   ", LineageRelation::Rerun)))
                .expect_err("empty parent job");
        assert!(
            empty_err
                .downcast_ref::<crate::exit::UsageError>()
                .is_some()
        );

        // Missing parent -> best-effort edge with root_job_id == parent_id.
        let missing = resolve_submission_lineage(
            root,
            &compose,
            None,
            Some(("99999", LineageRelation::Derived)),
        )
        .expect("best-effort lineage")
        .expect("Some lineage");
        assert_eq!(missing.parent_job_id, "99999");
        assert_eq!(missing.root_job_id, "99999");
        assert_eq!(missing.relation, LineageRelation::Derived);
        assert!(missing.parent_compose_file.is_none());

        // Neither explicit parent nor resume_dir -> None.
        assert!(
            resolve_submission_lineage(root, &compose, None, None)
                .expect("none lineage")
                .is_none()
        );

        // Seed parent record with existing root_job_id and older timestamp.
        let mut parent_rec = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("p.sbatch"),
            &plan,
            "70001",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions {
                lineage: Some(hpc_compose::job::repository::JobLineage {
                    parent_job_id: "70000".to_string(),
                    root_job_id: "70000".to_string(),
                    relation: LineageRelation::Resume,
                    parent_compose_file: None,
                }),
                ..SubmissionRecordBuildOptions::default()
            },
        )
        .expect("parent rec");
        parent_rec.submitted_at = 1_700_000_100;
        write_submission_record(&parent_rec).expect("write parent");

        // Explicit parent inherits root_job_id and records parent_compose_file when compose differs.
        let cross = resolve_submission_lineage(
            root,
            &other_compose,
            None,
            Some(("70001", LineageRelation::Rerun)),
        )
        .expect("cross compose lineage")
        .expect("Some");
        assert_eq!(cross.parent_job_id, "70001");
        assert_eq!(cross.root_job_id, "70000");
        assert_eq!(
            cross.parent_compose_file.as_deref(),
            Some(compose.as_path())
        );

        // Resume dir with latest.json pointing to 70001 resolves Resume lineage.
        let meta_dir = resume_dir.join(crate::tracked_paths::RESUME_METADATA_DIR_NAME);
        fs::create_dir_all(&meta_dir).expect("meta dir");
        fs::write(
            meta_dir.join(crate::tracked_paths::LATEST_RECORD_FILE_NAME),
            r#"{"job_id":"70001"}"#,
        )
        .expect("write latest meta");
        let resumed = resolve_submission_lineage(root, &compose, Some(&resume_dir), None)
            .expect("resume lineage")
            .expect("Some");
        assert_eq!(resumed.parent_job_id, "70001");
        assert_eq!(resumed.root_job_id, "70000");
        assert_eq!(resumed.relation, LineageRelation::Resume);

        // Newer tracked record for same resume_dir supersedes older meta_parent_id.
        let mut newer_rec = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("p2.sbatch"),
            &plan,
            "70002",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions::default(),
        )
        .expect("newer rec");
        newer_rec.submitted_at = 1_700_000_200;
        write_submission_record(&newer_rec).expect("write newer");
        let resumed_newer = resolve_submission_lineage(root, &compose, Some(&resume_dir), None)
            .expect("newer resume lineage")
            .expect("Some");
        assert_eq!(resumed_newer.parent_job_id, "70002");
    }

    #[test]
    fn watch_with_fallback_errors_on_tui_non_tty_and_falls_back_in_auto_mode() {
        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "name: watch-fb\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
                root.join("cache").display(),
                img.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let record = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("w.sbatch"),
            &plan,
            "80101",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions::default(),
        )
        .expect("record");
        write_submission_record(&record).expect("write record");

        let squeue_bin = root.join("fake-squeue");
        let sacct_bin = root.join("fake-sacct");
        crate::platform::write_test_script(&squeue_bin, "#!/bin/sh\nexit 0\n");
        crate::platform::write_test_script(&sacct_bin, "#!/bin/sh\necho 'COMPLETED|0:0|0|None'\n");
        let sched = SchedulerOptions {
            squeue_bin: squeue_bin.display().to_string(),
            sacct_bin: sacct_bin.display().to_string(),
        };

        // TUI mode wraps pre-entry startup failures with `--watch-mode tui` guidance.
        let mut failing_prefs = crate::watch_ui::WatchPrefs::default();
        failing_prefs.archive_mode = true;
        failing_prefs.archive_root = None;
        let tui_err = watch_with_fallback(
            &record,
            &sched,
            None,
            20,
            WatchMode::Tui,
            HoldOnExit::Never,
            failing_prefs,
        )
        .expect_err("WatchMode::Tui must fail when watch UI cannot start");
        assert!(
            tui_err
                .to_string()
                .contains("watch UI requested with --watch-mode tui but could not be started"),
            "{tui_err:#}"
        );

        // Line mode runs directly and returns Completed.
        let line_outcome = watch_with_fallback(
            &record,
            &sched,
            None,
            20,
            WatchMode::Line,
            HoldOnExit::Never,
            crate::watch_ui::WatchPrefs::default(),
        )
        .expect("WatchMode::Line completes");
        assert!(matches!(
            line_outcome,
            hpc_compose::job::observations::WatchOutcome::Completed(ref s)
                if s.terminal && s.state == "COMPLETED"
        ));

        // Auto mode falls back to line mode and completes cleanly for a terminal job.
        let outcome = watch_with_fallback(
            &record,
            &sched,
            None,
            20,
            WatchMode::Auto,
            HoldOnExit::Never,
            crate::watch_ui::WatchPrefs::default(),
        )
        .expect("WatchMode::Auto should fall back to line mode");
        assert!(
            matches!(
                outcome,
                hpc_compose::job::observations::WatchOutcome::Completed(ref s)
                    if s.terminal && s.state == "COMPLETED"
            ),
            "unexpected watch outcome: {outcome:?}"
        );
    }

    #[test]
    fn submission_helpers_cover_metrics_provenance_lineage_resume_legacy_and_prepare_submission() {
        use super::{
            MetricsOverrides, PrepareFlags, active_allocation_job_id,
            attach_submit_source_snapshot, collect_submit_provenance_with_progress,
            compare_submission_recency, default_ephemeral_run_script_path,
            detach_after_interrupted_queue_wait, legacy_snapshot_has_resume,
            prepare_slurm_submission, previous_resume_main_submission, tracked_cached_artifacts,
        };
        use crate::progress::ProgressReporter;

        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let cache_dir = root.join("cache");
        let runtime_root = root.join("custom-runtime");
        fs::create_dir_all(&cache_dir).expect("cache");
        fs::create_dir_all(&runtime_root).expect("runtime");

        // 1. MetricsOverrides::apply (disable + interval_seconds default collectors)
        let mut slurm_cfg = hpc_compose::spec::SlurmConfig::default();
        MetricsOverrides {
            disable: false,
            interval_seconds: Some(15),
        }
        .apply(&mut slurm_cfg);
        let metrics = slurm_cfg.metrics.as_ref().expect("metrics enabled");
        assert_eq!(metrics.interval.as_ref().map(|d| d.0), Some(15));
        assert_eq!(metrics.collectors.len(), 3);

        MetricsOverrides {
            disable: true,
            interval_seconds: None,
        }
        .apply(&mut slurm_cfg);
        assert_eq!(
            slurm_cfg.metrics.as_ref().and_then(|m| m.enabled),
            Some(false)
        );

        // 2. default_ephemeral_run_script_path(local = true)
        assert_eq!(
            default_ephemeral_run_script_path(root, true),
            root.join("hpc-compose-run.local.sh")
        );

        // 3. active_allocation_job_id returns None when HPC_COMPOSE_ALLOCATION != "1"
        {
            let _lock = crate::test_support::env_lock().lock().expect("env lock");
            let prev = std::env::var_os("HPC_COMPOSE_ALLOCATION");
            unsafe {
                std::env::set_var("HPC_COMPOSE_ALLOCATION", "0");
            }
            assert_eq!(active_allocation_job_id(), None);
            match prev {
                Some(v) => unsafe { std::env::set_var("HPC_COMPOSE_ALLOCATION", v) },
                None => unsafe { std::env::remove_var("HPC_COMPOSE_ALLOCATION") },
            }
        }

        // 4. Provenance with custom runtime_root, service.wrap, source snapshot failure, and artifact manifest digests
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let digest = "1".repeat(64);
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "version: \"2\"\nname: prov-unit\nslurm:\n  cache_dir: {}\n  runtime_root: {}\nservices:\n  app:\n    image: docker://ubuntu@sha256:{digest}\n    wrap: [nsys, profile]\n    prepare:\n      commands: [echo hi]\n    command: [echo, hi]\n",
                cache_dir.display(),
                runtime_root.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let tracked = tracked_cached_artifacts(&plan);
        assert!(
            !tracked.is_empty(),
            "prepared service should track base + runtime artifacts"
        );

        let progress = ProgressReporter::new(false);
        let mut prov = collect_submit_provenance_with_progress(
            progress,
            root,
            &plan,
            &root.join("job.sbatch"),
        )
        .expect("provenance");
        assert!(prov.service_wraps.contains_key("app"));

        // Seed a committed runtime manifest with registry_digest & verification receipt so attach_resolved_artifact_provenance reads it.
        let svc = &plan.ordered_services[0];
        let runtime_img = &svc.runtime_image;
        fs::create_dir_all(runtime_img.parent().expect("parent")).expect("mkdir");
        fs::write(runtime_img, b"prepared-bytes").expect("runtime img");
        let receipt = crate::trust::ContainerVerificationReceipt {
            backend: crate::trust::VerificationBackendKind::DigestOnly,
            verified_artifact_sha256: "a".repeat(64),
            verified_artifact_size_bytes: 14,
            verified_at_unix: 1,
            principal: "ci@example.org".into(),
            key_fingerprint: "SHA256:abc".into(),
            namespace: "hpc-compose:container:v1".into(),
            trust_root_sha256: None,
            offline: true,
        };
        hpc_compose::cache::upsert_prepared_manifest_with_digest(
            runtime_img,
            &svc.name,
            &svc.source,
            "test-key",
            svc.prepare.as_ref().expect("prepare"),
            Some(&"c".repeat(64)),
            true,
        )
        .expect("manifest");
        hpc_compose::cache::record_manifest_verification(runtime_img, receipt)
            .expect("verification");
        attach_resolved_artifact_provenance(&mut prov, &plan, None);
        let app_art = prov
            .image_digests
            .get("app")
            .expect("app artifact provenance");
        assert_eq!(
            app_art.registry_digest.as_deref(),
            Some(format!("sha256:{digest}").as_str())
        );
        assert!(app_art.runtime_verification.is_some());

        // attach_submit_source_snapshot error path (cache_dir is a regular file)
        let file_cache = root.join("file-cache");
        fs::write(&file_cache, b"not-a-dir").expect("file cache");
        let _ = attach_submit_source_snapshot(prov.clone(), root, &file_cache, &[]);

        // 5. Lineage & resume recency tie-breakers and legacy snapshot matching
        let other_compose = write_test_compose(
            root,
            "other.yaml",
            &format!(
                "version: \"2\"\nname: other-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
                cache_dir.display(),
                img.display()
            ),
        );
        let other_plan =
            crate::commands::load::load_runtime_plan_from_path(&other_compose).expect("other plan");
        let mut rec_a = build_submission_record_with_backend_and_options(
            &other_compose,
            root,
            &root.join("other.sbatch"),
            &other_plan,
            "local-alpha",
            SubmissionBackend::Local,
            &SubmissionRecordBuildOptions {
                kind: SubmissionKind::Main,
                config_snapshot_yaml: Some(
                    "name: other-unit\nslurm:\n  resume:\n    path: /r\n".into(),
                ),
                ..Default::default()
            },
        )
        .expect("rec_a");
        rec_a.submitted_at = 1_700_000_010;
        let mut rec_b = build_submission_record_with_backend_and_options(
            &other_compose,
            root,
            &root.join("other.sbatch"),
            &other_plan,
            "local-beta",
            SubmissionBackend::Local,
            &SubmissionRecordBuildOptions {
                kind: SubmissionKind::Main,
                config_snapshot_yaml: Some(
                    "name: other-unit\nslurm:\n  resume:\n    path: /r\n".into(),
                ),
                ..Default::default()
            },
        )
        .expect("rec_b");
        rec_b.submitted_at = 1_700_000_010;
        assert_eq!(
            compare_submission_recency(&rec_a, &rec_b),
            std::cmp::Ordering::Less
        );
        assert!(legacy_snapshot_has_resume(&rec_a));

        write_submission_record(&rec_a).expect("write rec_a");
        write_submission_record(&rec_b).expect("write rec_b");

        let legacy_found = previous_resume_main_submission(&other_compose, Path::new("/r"))
            .expect("legacy resume record");
        assert_eq!(legacy_found.job_id, "local-beta");

        // Explicit parent from a different compose file populates parent_compose_file
        let lineage = resolve_submission_lineage(
            root,
            &compose,
            None,
            Some(("local-alpha", LineageRelation::Rerun)),
        )
        .expect("lineage")
        .expect("some lineage");
        assert_eq!(lineage.parent_compose_file, Some(other_compose.clone()));

        // Local latest record is skipped by guard_against_active_duplicate_submission_with_prompt
        let ctx_other = resolve_test_context(root, &other_compose, None, None);
        guard_against_active_duplicate_submission_with_prompt(
            &ctx_other,
            &other_compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |_| panic!("local backend must not prompt"),
            |_| panic!("local backend must not warn"),
        )
        .expect("local latest skips duplicate guard");

        // detach_after_interrupted_queue_wait passes through non-interrupt errors unchanged
        let passed = detach_after_interrupted_queue_wait(
            &rec_a,
            "PENDING",
            "",
            anyhow::anyhow!("not an interrupt"),
        );
        assert!(passed.to_string().contains("not an interrupt"));

        // 6. prepare_slurm_submission: preflight failure (Text + Json), full success with prepare + time_override, and script write failure
        let simple_compose = write_test_compose(
            root,
            "simple.yaml",
            &format!(
                "version: \"2\"\nname: prep-sub\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
                cache_dir.display(),
                img.display()
            ),
        );
        let mut ctx = resolve_test_context(root, &simple_compose, None, None);
        // Missing binaries trigger preflight errors in both Text and JSON modes
        ctx.binaries.sbatch.value = root.join("missing-sbatch").display().to_string();
        ctx.binaries.srun.value = root.join("missing-srun").display().to_string();
        ctx.binaries.enroot.value = root.join("missing-enroot").display().to_string();
        for fmt in [OutputFormat::Text, OutputFormat::Json] {
            let err = prepare_slurm_submission(
                &ctx,
                None,
                Some("00:05:00".into()),
                &[],
                PrepareFlags {
                    keep_failed_prep: false,
                    skip_prepare: true,
                    force_rebuild: false,
                    no_preflight: false,
                },
                false,
                false,
                fmt,
                false,
                |_| Ok(()),
            )
            .err()
            .expect("preflight must fail when binaries missing");
            assert!(
                err.to_string().contains("preflight failed"),
                "fmt={fmt:?}: {err:#}"
            );
        }

        // Now provide passing fake binaries so preflight + prepare + render + script write all succeed
        let fake_sbatch = root.join("fake-sbatch");
        let fake_srun = root.join("fake-srun");
        let fake_enroot = root.join("fake-enroot");
        crate::platform::write_test_script(&fake_sbatch, "#!/bin/sh\necho 'slurm 24.05'\n");
        crate::platform::write_test_script(
            &fake_srun,
            "#!/bin/sh\necho '--container-image --container-mounts --container-workdir'\n",
        );
        crate::platform::write_test_script(&fake_enroot, "#!/bin/sh\necho 'enroot 3.4'\n");
        ctx.binaries.sbatch.value = fake_sbatch.display().to_string();
        ctx.binaries.srun.value = fake_srun.display().to_string();
        ctx.binaries.enroot.value = fake_enroot.display().to_string();

        let prepared = prepare_slurm_submission(
            &ctx,
            Some(root.join("out.sbatch")),
            Some("00:10:00".into()),
            &[],
            PrepareFlags {
                keep_failed_prep: false,
                skip_prepare: false,
                force_rebuild: false,
                no_preflight: false,
            },
            false,
            false,
            OutputFormat::Text,
            false,
            |_| Ok(()),
        )
        .expect("prepare_slurm_submission succeeds");
        assert!(prepared.script_path.is_file());
        assert_eq!(
            prepared.runtime_plan.slurm.time.as_deref(),
            Some("00:10:00")
        );

        // Script write error when script_out is an existing directory
        let dir_script = root.join("script-is-dir");
        fs::create_dir_all(&dir_script).expect("dir script");
        let write_err = prepare_slurm_submission(
            &ctx,
            Some(dir_script),
            None,
            &[],
            PrepareFlags {
                keep_failed_prep: false,
                skip_prepare: true,
                force_rebuild: false,
                no_preflight: true,
            },
            false,
            false,
            OutputFormat::Text,
            true,
            |_| Ok(()),
        )
        .err()
        .expect("writing script over directory must fail");
        assert!(
            write_err
                .to_string()
                .contains("failed to write rendered script"),
            "{write_err:#}"
        );
    }
}
