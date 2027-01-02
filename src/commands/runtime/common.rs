//! Shared runtime-command options, tracked-record lookup, provenance capture,
//! lineage resolution, resume-diff helpers, and line-mode/TUI watch dispatch.
//!
//! Kept as a sibling-free leaf under `commands::runtime` so command submodules
//! can depend on it directly without routing back through the `mod.rs` facade.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    observations::SchedulerOptions,
    repository::{
        RequestedWalltime, SubmissionKind, SubmissionRecord, find_submission_record_by_id,
        latest_notebook_record_path_for, latest_record_path_for, latest_run_record_path_for,
        load_latest_submission_record, load_submission_record,
    },
};
use hpc_compose::planner::ImageSource;
use hpc_compose::runtime_plan::{RuntimePlan, base_image_path_for_backend};
use hpc_compose::spec::{MetricsCollector, MetricsConfig, parse_slurm_time_limit};

use crate::domain::service_token;
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::output;
use crate::progress::ProgressReporter;
use crate::watch_ui;

/// Bundle of the five preparation-related flags shared across the runtime
/// launch command family (`up`, `test`, `dev`, `alloc`, `run`, and the
/// internal `launch`/prepare helpers).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PrepareFlags {
    pub keep_failed_prep: bool,
    pub skip_prepare: bool,
    pub force_rebuild: bool,
    pub no_preflight: bool,
    pub verbose: bool,
}

/// Output formats accepted by pairwise `diff` and `diff --against-spec`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum DiffOutputFormat {
    Text,
    Json,
    Markdown,
}

/// CLI options for `hpc-compose jobs export`.
pub(crate) struct JobsExportCliOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) jobs: Vec<String>,
    pub(crate) out: Option<PathBuf>,
    pub(crate) tarball: bool,
    pub(crate) include_logs: bool,
    pub(crate) include_artifacts: bool,
    pub(crate) include_annotations: bool,
    pub(crate) ro_crate: bool,
    pub(crate) report: bool,
    pub(crate) badge: bool,
    pub(crate) sign: bool,
    pub(crate) sign_key: Option<PathBuf>,
    pub(crate) verify: Option<PathBuf>,
    pub(crate) verify_key: Option<String>,
    pub(crate) allowed_signers: Option<PathBuf>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) format: Option<OutputFormat>,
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
    pub(super) fn apply(&self, slurm: &mut crate::spec::SlurmConfig) {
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

pub(crate) fn tracked_job_hint(job_id: Option<&str>) -> String {
    match job_id {
        Some(job_id) => format!(
            "no tracked job '{job_id}' in this project; `hpc-compose jobs list` shows the tracked jobs"
        ),
        None => {
            "no tracked job for this compose file; `hpc-compose jobs list` shows the tracked jobs"
                .to_string()
        }
    }
}

pub(super) fn watch_with_fallback(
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
            return output::logs::watch_submission_with_notify(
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
        return output::logs::watch_submission_with_notify(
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
    output::logs::watch_submission_with_notify(
        record,
        service,
        options,
        lines,
        notify,
        assume_new_submission,
    )
}

pub(super) fn latest_record_path(record: &SubmissionRecord) -> PathBuf {
    match record.kind {
        SubmissionKind::Main => latest_record_path_for(&record.compose_file),
        SubmissionKind::Run => latest_run_record_path_for(&record.compose_file),
        SubmissionKind::Notebook => latest_notebook_record_path_for(&record.compose_file),
    }
}

pub(super) fn cancel_job_with_text_output(job_id: &str, scancel_bin: &str) -> Result<()> {
    let stdout = crate::job::lifecycle::cancel_job(job_id, scancel_bin)?;
    if !stdout.is_empty() {
        println!("{stdout}");
    }
    println!("cancelled job: {job_id}");
    Ok(())
}

pub(super) fn default_run_script_path(compose_file: &Path, service_name: &str) -> PathBuf {
    let parent = compose_file.parent().unwrap_or_else(|| Path::new("."));
    parent.join(format!(
        "hpc-compose-run-{}.sbatch",
        service_token(service_name)
    ))
}

pub(super) fn default_ephemeral_run_script_path(cwd: &Path, local: bool) -> PathBuf {
    if local {
        cwd.join("hpc-compose-run.local.sh")
    } else {
        cwd.join("hpc-compose-run.sbatch")
    }
}

pub(super) fn tracked_cached_artifacts(plan: &RuntimePlan) -> Vec<PathBuf> {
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
        image_refs_from_plan_inner(plan),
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

#[cfg(test)]
pub(super) fn image_refs_from_plan(
    plan: &RuntimePlan,
) -> std::collections::BTreeMap<String, String> {
    image_refs_from_plan_inner(plan)
}

fn image_refs_from_plan_inner(plan: &RuntimePlan) -> std::collections::BTreeMap<String, String> {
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
/// artifacts) and staged dataset/model input provenance. Contacts no network
/// or scheduler.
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

/// Resolves parent-child job lineage from either an explicit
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

pub(super) fn requested_walltime(plan: &RuntimePlan) -> Option<RequestedWalltime> {
    let raw = plan.slurm.time.as_deref()?;
    let seconds = parse_slurm_time_limit(raw).ok()?;
    Some(RequestedWalltime {
        original: raw.to_string(),
        seconds,
    })
}

pub(super) fn ensure_batch_submission_supported(
    plan: &RuntimePlan,
    watch: bool,
    local: bool,
) -> Result<()> {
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

pub(super) fn active_allocation_job_id() -> Option<String> {
    let allocation = env::var("HPC_COMPOSE_ALLOCATION").ok()?;
    if allocation != "1" {
        return None;
    }
    env::var("SLURM_JOB_ID")
        .ok()
        .filter(|value| !value.trim().is_empty())
}

pub(super) fn allocation_bootstrap_script(
    context: &ResolvedContext,
    runtime_plan: &RuntimePlan,
    submit_dir: &Path,
) -> String {
    let project_dir = context
        .compose_file
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."));
    crate::render::render_allocation_bootstrap_script(&crate::render::AllocationBootstrapOptions {
        submit_dir,
        scontrol_bin: context.binaries.scontrol.value.as_str(),
        compose_file: &context.compose_file.value,
        cache_dir: &runtime_plan.cache_dir,
        project_dir,
        runtime_backend: runtime_plan.runtime.backend.as_str(),
    })
}

pub(super) fn diff_lines(previous: &str, current: &str) -> Option<String> {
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

pub(super) fn compare_submission_recency(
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

pub(super) fn legacy_snapshot_has_resume(record: &SubmissionRecord) -> bool {
    record.config_snapshot_yaml.as_deref().is_some_and(|yaml| {
        hpc_compose::job::repository::TypedConfigSnapshot::from_yaml_str(yaml)
            .ok()
            .is_some_and(|snapshot| snapshot.has_resume())
    })
}

pub(super) fn previous_resume_main_submission(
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

pub(super) fn maybe_check_resume_diff(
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

pub(super) fn resolve_tracked_record(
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

pub(super) fn purge_record(record: Option<&SubmissionRecord>) -> Result<&SubmissionRecord> {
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
pub(super) fn ensure_not_interrupted(phase: &'static str) -> Result<()> {
    if crate::interrupt::is_interrupted() {
        return Err(InterruptedError::new(phase, "no job was submitted").into());
    }
    Ok(())
}

/// Collects submit provenance under a visible progress step: snapshotting the
/// working tree into the source store can take a while on large repositories.
pub(super) fn collect_submit_provenance_with_progress(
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
