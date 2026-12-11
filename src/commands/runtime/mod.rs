use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;

use hpc_compose::job::{
    RequestedWalltime, SchedulerOptions, SubmissionBackend, SubmissionKind, SubmissionRecord,
    SubmissionRecordBuildOptions, build_submission_record_with_backend_and_options,
    build_submission_record_with_options, find_submission_record_in_repo, jobs_dir_for,
    latest_notebook_record_path_for, latest_record_path_for, latest_run_record_path_for,
    load_submission_record, scan_job_records, sha256_bytes, wait_for_job_start, watch_submission,
    write_submission_record_with_script_bytes,
};
#[cfg(test)]
use hpc_compose::job::{
    build_submission_record_with_backend, state_path_for_record, write_submission_record,
};
use hpc_compose::planner::ImageSource;
use hpc_compose::preflight::Options as PreflightOptions;
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::render::{
    RenderOptions, render_local_script_with_options, render_script_with_options,
};
use hpc_compose::runtime_plan::{RuntimePlan, base_image_path_for_backend};
use hpc_compose::spec::{MetricsCollector, MetricsConfig, parse_slurm_time_limit};

use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::domain::{extract_human_sbatch_job_id, service_token};
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::output;
use crate::progress::{
    PipelineStepper, PrepareProgress, ProgressReporter, ProgressStep, QueueWaitProgress, StepIndex,
};
use crate::tracked_paths::{
    ALLOCATION_DIR_NAME, LEGACY_ACTIVE_ALLOCATION_NODELIST_FILE_NAME, METADATA_DIR_NAME,
};
use crate::watch_ui;
#[cfg(test)]
use local::read_local_supervisor_pid;
use local::{
    ensure_local_submit_supported, generate_local_job_id, local_render_options,
    print_tracked_submission, rollback_local_tracking, spawn_local_supervisor,
    warn_local_ignored_scheduler_settings, write_local_runtime_state_stub,
};
use lock::acquire_up_invocation_lock;

pub(crate) mod notebook;
pub(crate) mod notebook_promote;
mod resources;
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
pub(crate) mod pull;
pub(crate) mod reach;
mod remote;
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

/// The eight boolean toggles that drive the internal `launch` core. Bundling
/// them into a named struct keeps the constructor sites self-documenting instead
/// of an unlabeled positional-bool run.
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
    pub parent_job: Option<String>,
    pub relation: hpc_compose::job::LineageRelation,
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
    pub parent_job: Option<String>,
    pub relation: hpc_compose::job::LineageRelation,
}

/// Per-run overrides for runtime metrics sampling, from `up --metrics-interval`
/// / `up --no-metrics`. They override the compose's `x-slurm.metrics` for this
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
            bail!("up --metrics-interval must be at least 1");
        }
        Ok(())
    }

    /// Applies the overrides to a runtime plan's metrics configuration.
    pub(crate) fn apply(&self, plan: &mut RuntimePlan) {
        if self.disable {
            if let Some(metrics) = plan.slurm.metrics.as_mut() {
                metrics.enabled = Some(false);
            }
            return;
        }
        if let Some(interval) = self.interval_seconds {
            let metrics = plan
                .slurm
                .metrics
                .get_or_insert_with(MetricsConfig::default);
            metrics.enabled = Some(true);
            metrics.interval_seconds = Some(interval);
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
) -> Result<hpc_compose::job::WatchOutcome> {
    // Ctrl-C detaches from the job (exit 130 via `output::finish_watch`)
    // instead of killing the process mid-render; nested guards are fine.
    let _interrupt_guard = InterruptGuard::install();
    match mode {
        WatchMode::Line => return watch_submission(record, service, options, lines),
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
        return watch_submission(record, service, options, lines);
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
    watch_submission(record, service, options, lines)
}

fn latest_record_path(record: &SubmissionRecord) -> PathBuf {
    match record.kind {
        SubmissionKind::Main => latest_record_path_for(&record.compose_file),
        SubmissionKind::Run => latest_run_record_path_for(&record.compose_file),
        SubmissionKind::Notebook => latest_notebook_record_path_for(&record.compose_file),
    }
}

fn cancel_job_with_text_output(job_id: &str, scancel_bin: &str) -> Result<()> {
    let stdout = crate::job::cancel_job(job_id, scancel_bin)?;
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
        let mut candidates = vec![service.runtime_image.clone()];
        if matches!(service.source, ImageSource::Remote(_)) {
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
) -> Option<hpc_compose::job::JobProvenance> {
    let repo_root = crate::path_util::repo_root_or_cwd(cwd);
    let provenance = hpc_compose::job::collect_provenance(
        &repo_root,
        env!("CARGO_PKG_VERSION"),
        image_refs_from_plan(plan),
    );
    Some(attach_submit_source_snapshot(
        provenance,
        &repo_root,
        &plan.cache_dir,
    ))
}

/// Pins the working-tree source snapshot's content hash into `provenance` when it
/// describes a git working tree (mirroring `provenance.git`: a non-git tree has
/// no reproducible source identity to pin). Reuses the content-addressed store
/// ([`hpc_compose::cache::source::stage_source`]); identical source dedups across
/// submissions. Best-effort: a staging failure is reported and
/// leaves the hash unset rather than failing the submit.
pub(crate) fn attach_submit_source_snapshot(
    mut provenance: hpc_compose::job::JobProvenance,
    repo_root: &Path,
    cache_dir: &Path,
) -> hpc_compose::job::JobProvenance {
    if provenance.git.is_none() {
        return provenance;
    }
    match hpc_compose::cache::source::stage_source(repo_root, cache_dir) {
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
    provenance: &mut hpc_compose::job::JobProvenance,
    plan: &RuntimePlan,
    prepare_summary: Option<&hpc_compose::prepare::PrepareSummary>,
) {
    let summary_by_service: std::collections::BTreeMap<
        &str,
        &hpc_compose::prepare::ArtifactStatus,
    > = prepare_summary
        .map(|summary| {
            summary
                .services
                .iter()
                .map(|item| (item.service_name.as_str(), &item.runtime_image))
                .collect()
        })
        .unwrap_or_default();

    for service in &plan.ordered_services {
        if matches!(service.source, ImageSource::Host) {
            continue;
        }
        let mut artifact_sha256 = None;
        let mut registry_digest = crate::cache::extract_inline_registry_digest(&service.source);
        if let Some(status) = summary_by_service.get(service.name.as_str()) {
            artifact_sha256 = status.artifact_sha256.clone();
            if status.registry_digest.is_some() {
                registry_digest = status.registry_digest.clone();
            }
        }
        if (artifact_sha256.is_none() || registry_digest.is_none())
            && let Ok(Some(manifest)) =
                hpc_compose::cache::load_manifest_if_exists(&service.runtime_image)
        {
            if artifact_sha256.is_none() {
                artifact_sha256 = manifest.content_digest;
            }
            if registry_digest.is_none() {
                registry_digest = manifest.registry_digest;
            }
        }
        if artifact_sha256.is_none() && service.runtime_image.is_file() {
            artifact_sha256 = crate::cache::sha256_artifact_file(&service.runtime_image);
        }
        if artifact_sha256.is_some() || registry_digest.is_some() {
            provenance.image_digests.insert(
                service.name.clone(),
                hpc_compose::job::ResolvedImageDigest {
                    artifact_sha256,
                    registry_digest,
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
/// `--parent-job` / `--relation` override or an existing `x-slurm.resume`
/// directory's previous job metadata.
pub(crate) fn resolve_submission_lineage(
    cwd: &Path,
    compose_file: &Path,
    resume_dir: Option<&Path>,
    explicit_parent: Option<(&str, hpc_compose::job::LineageRelation)>,
) -> Result<Option<hpc_compose::job::JobLineage>> {
    let lookup_parent = |parent_id: &str| -> Option<SubmissionRecord> {
        if let Some(record) =
            hpc_compose::job::load_submission_record_optional(compose_file, Some(parent_id))
        {
            return Some(record);
        }
        let repo_root = crate::path_util::repo_root_or_cwd(cwd);
        hpc_compose::job::find_submission_record_in_repo(&repo_root, parent_id).ok()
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
        return Ok(Some(hpc_compose::job::JobLineage {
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

    let newest_tracked_for_resume = hpc_compose::job::scan_job_records(compose_file)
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
    Ok(Some(hpc_compose::job::JobLineage {
        parent_job_id: parent_id,
        root_job_id,
        relation: hpc_compose::job::LineageRelation::Resume,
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

fn sbatch_cli_args(plan: &RuntimePlan) -> Vec<String> {
    plan.slurm
        .dependency_cli_value()
        .map(|dependency| vec![format!("--dependency={dependency}")])
        .unwrap_or_default()
}

fn ensure_batch_submission_supported(plan: &RuntimePlan, watch: bool, local: bool) -> Result<()> {
    if local && plan.slurm.array.is_some() {
        bail!("--local does not support x-slurm.array");
    }
    if local && plan.slurm.has_scheduler_dependency() {
        bail!("--local does not support Slurm job dependencies");
    }
    if watch && plan.slurm.array.is_some() {
        bail!(
            "x-slurm.array requires --detach because live watch/log fan-out is not array-aware yet"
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
    if let Ok(records) = hpc_compose::job::scan_job_records(compose_file) {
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
            println!("resume diff: x-slurm.resume is not configured");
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
            let direct_record_path =
                jobs_dir_for(&context.compose_file.value).join(format!("{job_id}.json"));
            if direct_record_path.exists() {
                return load_submission_record(&context.compose_file.value, Some(job_id)).map(Some);
            }
            match find_submission_record_in_repo(&context.cwd, job_id) {
                Ok(record) => Ok(Some(record)),
                Err(err) if is_missing_tracked_record_error(&err) => Ok(None),
                Err(err) => Err(err),
            }
        }
        None => {
            let latest = scan_job_records(&context.compose_file.value)?
                .into_iter()
                .max_by(|left, right| {
                    left.submitted_at
                        .cmp(&right.submitted_at)
                        .then_with(|| left.job_id.cmp(&right.job_id))
                });
            match latest {
                Some(record) => Ok(Some(record)),
                None => Ok(Some(load_submission_record(
                    &context.compose_file.value,
                    None,
                )?)),
            }
        }
    }
}

fn is_missing_tracked_record_error(err: &anyhow::Error) -> bool {
    err.to_string()
        .contains("no tracked submission metadata exists")
}

fn purge_cached_artifacts(paths: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut removed = Vec::new();
    for path in paths {
        if !path.exists() {
            continue;
        }
        if path.is_dir() {
            fs::remove_dir_all(path)
                .with_context(|| format!("failed to remove {}", path.display()))?;
        } else {
            fs::remove_file(path)
                .with_context(|| format!("failed to remove {}", path.display()))?;
        }
        removed.push(path.clone());
    }
    Ok(removed)
}

fn cached_artifacts_for_teardown(record: Option<&SubmissionRecord>) -> Result<Vec<PathBuf>> {
    let record = record.context(
        "--purge-cache requires tracked submission metadata with cached artifact snapshots",
    )?;
    if record.cached_artifacts.is_empty() {
        bail!(
            "tracked submission metadata for job '{}' does not contain cached artifact snapshots; refusing --purge-cache",
            record.job_id
        );
    }
    Ok(record.cached_artifacts.clone())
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

static STAGED_SUBMIT_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Private per-invocation `0600` script copy passed directly to `sbatch` so a
/// concurrent `up --dry-run` or `render` rewriting the public `script_path`
/// cannot desynchronize what Slurm receives from `script_sha256` and the sealed
/// per-job archive.
pub(super) struct StagedSubmitScript {
    temp_dir: PathBuf,
    script_path: PathBuf,
}

impl StagedSubmitScript {
    pub(super) fn create(
        compose_file: &Path,
        public_script_path: &Path,
        bytes: &[u8],
    ) -> Result<Self> {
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
        crate::secure_io::write_atomic(&script_path, bytes, true).with_context(|| {
            format!(
                "failed to stage private submission script {}",
                script_path.display()
            )
        })?;
        Ok(Self {
            temp_dir,
            script_path,
        })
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

    pub(super) fn path(&self) -> &Path {
        &self.script_path
    }
}

impl Drop for StagedSubmitScript {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.temp_dir);
    }
}

struct SlurmSubmitOutcome {
    stdout: String,
    tracked_submission: Option<(SubmissionRecord, bool)>,
    submit_output: output::SubmitOutput,
}

/// Pre-creates the default batch-log directory host-side before sbatch. Slurm
/// opens `--output` before the script body runs, so when the renderer emits the
/// default `<runtime_root>/logs/hpc-compose-%j.out` (i.e. the user did not pin
/// `x-slurm.output`), its job-id-free parent must already exist. User-pinned
/// outputs may point anywhere and are the user's responsibility.
pub(super) fn ensure_default_batch_log_dir(submit_dir: &Path, plan: &RuntimePlan) -> Result<()> {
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
pub(crate) fn enrich_sbatch_failure(stderr: &str) -> String {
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

/// Exports a job's collected artifacts under a progress step, then reports what
/// was copied (`2 bundles, 14 files, 1.2 GiB`) so a large export is visibly
/// working and its result is summarized.
pub(super) fn export_artifacts_with_progress(
    show_progress: bool,
    compose_file: &Path,
    job_id: Option<&str>,
    options: &hpc_compose::job::ArtifactExportOptions,
) -> Result<hpc_compose::job::ArtifactExportReport> {
    let label = match job_id {
        Some(job_id) => format!("Exporting artifacts for job {job_id}"),
        None => "Exporting artifacts".to_string(),
    };
    let step = ProgressReporter::new(show_progress).start(label);
    match hpc_compose::job::export_artifacts(compose_file, job_id, options) {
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
fn artifact_export_summary(report: &hpc_compose::job::ArtifactExportReport) -> String {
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
) -> Option<hpc_compose::job::JobProvenance> {
    let step = progress.start("Recording source provenance");
    let provenance = collect_submit_provenance(cwd, plan);
    step.finish();
    provenance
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

fn submit_prepared_slurm_submission(
    context: &ResolvedContext,
    prepared: &PreparedSlurmSubmission,
    progress: &ProgressReporter,
) -> Result<SlurmSubmitOutcome> {
    ensure_default_batch_log_dir(&prepared.submit_dir, &prepared.runtime_plan)?;
    ensure_not_interrupted("submit")?;
    let staged_script = StagedSubmitScript::create(
        &prepared.file,
        &prepared.script_path,
        &prepared.script_bytes,
    )?;
    let sbatch_bin = &context.binaries.sbatch.value;
    let mut command = Command::new(sbatch_bin);
    command
        .args(sbatch_cli_args(&prepared.runtime_plan))
        .arg(staged_script.path());
    // The progress reporter is enabled exactly for text output without --quiet.
    if progress.enabled() {
        output::print_allocation_summary(&prepared.runtime_plan);
    }
    let step = progress.start("Submitting job to Slurm");
    let output_result = match run_sbatch_with_slow_hint(command, sbatch_bin, &step) {
        Ok(output) if output.status.success() => {
            step.finish();
            output
        }
        // Ctrl-C stopped sbatch only after it acknowledged the job: the job is
        // queued, so track it like a normal submission. The caller then
        // reports the interruption with reattach/cancel guidance.
        Ok(output)
            if crate::interrupt::is_interrupted()
                && extract_human_sbatch_job_id(
                    String::from_utf8_lossy(&output.stdout).trim_end(),
                )
                .is_some() =>
        {
            step.finish();
            output
        }
        Ok(output) => {
            step.fail();
            // Ctrl-C reaches sbatch too (same process group); report the
            // interruption rather than sbatch's own failure text.
            if crate::interrupt::is_interrupted() {
                return Err(InterruptedError::new(
                    "submit",
                    "sbatch was stopped before it confirmed a job; run `squeue --me` to make sure nothing was queued",
                )
                .into());
            }
            bail!(
                "sbatch failed: {}",
                enrich_sbatch_failure(&String::from_utf8_lossy(&output.stderr))
            );
        }
        Err(err) => {
            step.fail();
            return Err(err);
        }
    };

    let stdout = String::from_utf8_lossy(&output_result.stdout)
        .trim_end()
        .to_string();
    let tracked_submission = if let Some(job_id) = extract_human_sbatch_job_id(&stdout) {
        let record = build_submission_record_with_options(
            &prepared.file,
            &prepared.submit_dir,
            &prepared.script_path,
            &prepared.runtime_plan,
            job_id,
            &prepared.record_options,
        )?;
        let persisted = match write_submission_record_with_script_bytes(
            &record,
            Some(&prepared.script_bytes),
        ) {
            Ok(()) => true,
            Err(err) => {
                hpc_compose::diagnostics::warn(format!(
                    "job submitted, but failed to write tracking metadata: {err}"
                ));
                false
            }
        };
        Some((record, persisted))
    } else {
        None
    };
    let tracked_metadata_path = tracked_submission
        .as_ref()
        .and_then(|(record, persisted)| persisted.then(|| latest_record_path(record)));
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
            .map(|(record, _)| record.job_id.clone()),
        tracking_persisted: tracked_submission
            .as_ref()
            .is_some_and(|(_, persisted)| *persisted),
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
            let record = outcome
                .tracked_submission
                .as_ref()
                .map(|(record, _)| record);
            let tracked_metadata_path = outcome
                .tracked_submission
                .as_ref()
                .and_then(|(record, persisted)| persisted.then(|| latest_record_path(record)));
            match outcome.tracked_submission.as_ref() {
                Some((_, true)) => {}
                Some((_, false)) => hpc_compose::diagnostics::notice(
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

#[allow(clippy::too_many_arguments)]
fn maybe_watch_slurm_submission(
    context: &ResolvedContext,
    outcome: &SlurmSubmitOutcome,
    watch: bool,
    watch_queue: bool,
    queue_warn_after_seconds: Option<u64>,
    watch_mode: WatchMode,
    hold_on_exit: HoldOnExit,
    emit_progress: bool,
    watch_step: Option<StepIndex>,
) -> Result<()> {
    if !watch {
        return Ok(());
    }
    let Some((record, _)) = outcome.tracked_submission.as_ref() else {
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
            queue_warn_after_seconds,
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
    output::finish_watch(
        record,
        watch_with_fallback(
            record,
            &scheduler_options,
            None,
            100,
            watch_mode,
            hold_on_exit,
            watch_ui::WatchPrefs::from_context(context),
        )?,
        &output::command_context_args(context, &record.compose_file),
    )
}

/// The error for a Ctrl-C that arrived while sbatch was running but after it
/// accepted the job: the (already persisted) job keeps running, so name it and
/// the commands that reattach to or cancel it.
fn interrupted_after_submit(
    context: &ResolvedContext,
    outcome: &SlurmSubmitOutcome,
) -> InterruptedError {
    let Some((record, persisted)) = outcome.tracked_submission.as_ref() else {
        return InterruptedError::new(
            "submit",
            "sbatch reported success but named no job id; run `squeue --me` to check whether a job was queued",
        );
    };
    let job_id = &record.job_id;
    let target = format!(
        "{} --job-id {job_id}",
        output::command_context_args(context, &record.compose_file)
    );
    let tracking = if *persisted {
        String::new()
    } else {
        format!(" Tracking metadata could not be written, so cancel it with `scancel {job_id}`.")
    };
    InterruptedError::new(
        "submit",
        format!(
            "sbatch already accepted job {job_id}, which keeps running. Reattach with `hpc-compose watch{target}` or cancel it with `hpc-compose cancel{target}`.{tracking}"
        ),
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
        mut runtime_plan,
    } = load::load_submission_inputs(load::LoadRequest::from_context(context))?;
    let effective_config_yaml =
        crate::job::effective_config_snapshot_yaml(&effective_config, &context.secret_values())?;
    if let Some(time) = time_override {
        runtime_plan.slurm.time = Some(time);
    }
    precheck(&runtime_plan)?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    let mut record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Main,
        service_name: None,
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: Some(effective_config_yaml.clone()),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_submit_provenance_with_progress(progress, &context.cwd, &runtime_plan),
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
        let report = progress.run_checked_result(
            "Running preflight checks",
            || {
                Ok::<_, anyhow::Error>(load::run_preflight_checks(
                    &runtime_plan,
                    &PreflightOptions {
                        enroot_bin: context.binaries.enroot.value.clone(),
                        apptainer_bin: context.binaries.apptainer.value.clone(),
                        singularity_bin: context.binaries.singularity.value.clone(),
                        sbatch_bin: context.binaries.sbatch.value.clone(),
                        scancel_bin: context.binaries.scancel.value.clone(),
                        srun_bin: context.binaries.srun.value.clone(),
                        scontrol_bin: context.binaries.scontrol.value.clone(),
                        require_submit_tools: true,
                        skip_prepare,
                        fs_probes: false,
                        fs_probe_timeout: PreflightOptions::default().fs_probe_timeout,
                        cluster_profile: cluster_profile.clone(),
                    },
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
    let script_path = script_out.unwrap_or_else(|| crate::path_util::default_script_path(&file));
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

#[allow(clippy::too_many_arguments)]
pub(crate) fn launch(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    options: LaunchOptions,
    queue_warn_after_seconds: Option<u64>,
    format: Option<OutputFormat>,
    watch_mode: WatchMode,
    hold_on_exit: HoldOnExit,
    metrics_overrides: MetricsOverrides,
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
        parent_job,
        relation,
    } = options;
    let file = context.compose_file.value.clone();
    let overlay_files = context.effective_compose_files()[1..].to_vec();
    let load::LoadedSubmission {
        effective_config,
        mut runtime_plan,
    } = load::load_submission_inputs(load::LoadRequest::from_context(&context))?;
    let effective_config_yaml =
        crate::job::effective_config_snapshot_yaml(&effective_config, &context.secret_values())?;
    // Apply per-run metrics overrides (`up --metrics-interval` / `--no-metrics`)
    // before preflight/prepare/render so they take effect for this invocation.
    metrics_overrides.apply(&mut runtime_plan);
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
        for advice in
            crate::job::submission_history_advice(&file, &runtime_plan, &effective_config_yaml)
        {
            hpc_compose::diagnostics::warn(&advice);
        }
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
        let report = progress
            .with_step(stepper.step("preflight"))
            .run_checked_result(
                "Running preflight checks",
                || {
                    Ok::<_, anyhow::Error>(load::run_preflight_checks(
                        &runtime_plan,
                        &PreflightOptions {
                            enroot_bin: context.binaries.enroot.value.clone(),
                            apptainer_bin: context.binaries.apptainer.value.clone(),
                            singularity_bin: context.binaries.singularity.value.clone(),
                            sbatch_bin: context.binaries.sbatch.value.clone(),
                            scancel_bin: context.binaries.scancel.value.clone(),
                            srun_bin: context.binaries.srun.value.clone(),
                            scontrol_bin: context.binaries.scontrol.value.clone(),
                            require_submit_tools: !local,
                            skip_prepare,
                            fs_probes: false,
                            fs_probe_timeout: PreflightOptions::default().fs_probe_timeout,
                            cluster_profile: cluster_profile.clone(),
                        },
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
                output::print_dry_run_result(&runtime_plan, &script_path, local, quiet)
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
            output::finish_watch(
                &record,
                watch_with_fallback(
                    &record,
                    &SchedulerOptions {
                        squeue_bin: context.binaries.squeue.value.clone(),
                        sacct_bin: context.binaries.sacct.value.clone(),
                    },
                    None,
                    100,
                    watch_mode,
                    hold_on_exit,
                    watch_ui::WatchPrefs::from_context(&context),
                )?,
                &output::command_context_args(&context, &record.compose_file),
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
        return Err(interrupted_after_submit(&context, &outcome).into());
    }
    maybe_watch_slurm_submission(
        &context,
        &outcome,
        watch,
        watch_queue,
        queue_warn_after_seconds,
        watch_mode,
        hold_on_exit,
        !quiet,
        stepper.step("watch"),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn up(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    options: UpOptions,
    queue_warn_after_seconds: Option<u64>,
    watch_mode: WatchMode,
    hold_on_exit: HoldOnExit,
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
        parent_job,
        relation,
    } = options;
    let _up_lock = if dry_run {
        None
    } else {
        Some(acquire_up_invocation_lock(&context.compose_file.value)?)
    };
    launch(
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
            parent_job,
            relation,
        },
        queue_warn_after_seconds,
        format.or(Some(OutputFormat::Text)),
        watch_mode,
        hold_on_exit,
        metrics_overrides,
    )
}

#[cfg(test)]
mod tests;
