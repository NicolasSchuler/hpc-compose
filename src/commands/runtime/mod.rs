use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;

use hpc_compose::job::{
    RequestedWalltime, SchedulerOptions, SubmissionBackend, SubmissionKind, SubmissionRecord,
    SubmissionRecordBuildOptions, build_submission_record_with_backend_and_options,
    build_submission_record_with_options, find_submission_record_in_repo, jobs_dir_for,
    latest_notebook_record_path_for, latest_record_path_for, latest_run_record_path_for,
    load_submission_record, scan_job_records, wait_for_job_start, watch_submission,
    write_submission_record,
};
#[cfg(test)]
use hpc_compose::job::{build_submission_record_with_backend, state_path_for_record};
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
use crate::output;
use crate::progress::{PrepareProgress, ProgressReporter};
use crate::tracked_paths::{
    ALLOCATION_DIR_NAME, LEGACY_ACTIVE_ALLOCATION_NODELIST_FILE_NAME, METADATA_DIR_NAME,
};
use crate::watch_ui;
use local::{
    ensure_local_submit_supported, generate_local_job_id, kill_pid_if_running,
    local_render_options, print_local_launch_details, read_local_supervisor_pid,
    rollback_local_tracking, spawn_local_supervisor, warn_local_ignored_scheduler_settings,
    write_local_runtime_state_stub,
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
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct LaunchOptions {
    pub watch: bool,
    pub watch_queue: bool,
    pub local: bool,
    pub allow_resume_changes: bool,
    pub resume_diff_only: bool,
    pub dry_run: bool,
    pub print_endpoints: bool,
    pub quiet: bool,
}

/// The eight boolean toggles of the public `up` command. `up` forwards to
/// `launch` and inverts `detach` into `launch`'s `watch`; naming the fields
/// makes that inversion explicit at the constructor site.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct UpOptions {
    pub local: bool,
    pub allow_resume_changes: bool,
    pub resume_diff_only: bool,
    pub dry_run: bool,
    pub detach: bool,
    pub watch_queue: bool,
    pub print_endpoints: bool,
    pub quiet: bool,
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
    match mode {
        WatchMode::Line => return watch_submission(record, service, options, lines),
        WatchMode::Tui => {
            return watch_ui::run_watch_ui(record, options, service, lines, hold_on_exit, prefs)
                .context("watch UI requested with --watch-mode tui but could not be started");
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

fn maybe_check_resume_diff(
    compose_file: &Path,
    resume_enabled: bool,
    effective_config_yaml: &str,
    allow_resume_changes: bool,
    resume_diff_only: bool,
    output_format: OutputFormat,
) -> Result<bool> {
    if resume_diff_only && output_format == OutputFormat::Json {
        bail!("--resume-diff-only does not support --format json");
    }

    if !resume_enabled {
        if resume_diff_only {
            println!("resume diff: x-slurm.resume is not configured");
            return Ok(true);
        }
        return Ok(false);
    }

    let previous = match load_submission_record(compose_file, None) {
        Ok(record) if record.kind == SubmissionKind::Main => record,
        Ok(_) => return Ok(false),
        Err(_) => {
            if resume_diff_only {
                println!("resume diff: no prior tracked main submission exists");
                return Ok(true);
            }
            return Ok(false);
        }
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
    runtime_plan: RuntimePlan,
    record_options: SubmissionRecordBuildOptions,
    output_format: OutputFormat,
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

fn submit_prepared_slurm_submission(
    context: &ResolvedContext,
    prepared: &PreparedSlurmSubmission,
    progress: &ProgressReporter,
) -> Result<SlurmSubmitOutcome> {
    ensure_default_batch_log_dir(&prepared.submit_dir, &prepared.runtime_plan)?;
    let output_result = progress.run_result("Submitting job to Slurm", || {
        Command::new(&context.binaries.sbatch.value)
            .args(sbatch_cli_args(&prepared.runtime_plan))
            .arg(&prepared.script_path)
            .output()
            .with_context(|| format!("failed to execute '{}'", context.binaries.sbatch.value))
    })?;
    if !output_result.status.success() {
        bail!(
            "sbatch failed: {}",
            enrich_sbatch_failure(&String::from_utf8_lossy(&output_result.stderr))
        );
    }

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
        let persisted = match write_submission_record(&record) {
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
) -> Result<()> {
    match prepared.output_format {
        OutputFormat::Text => {
            if !outcome.stdout.is_empty() {
                println!("{}", outcome.stdout);
            }
            output::print_submit_details(
                &prepared.runtime_plan,
                &prepared.script_path,
                &outcome.stdout,
            )?;
            if let Some((record, persisted)) = outcome.tracked_submission.as_ref() {
                if *persisted {
                    let meta_path = latest_record_path(record);
                    output::print_submit_summary_box(
                        &prepared.runtime_plan,
                        &record.job_id,
                        &prepared.script_path,
                        Some(&meta_path),
                        &output::command_context_args(context, &record.compose_file),
                    );
                } else {
                    println!(
                        "note: tracking metadata could not be written, so later status/logs commands will not auto-discover this submission"
                    );
                }
            } else {
                println!(
                    "note: sbatch output did not include a numeric Slurm job id, so status/logs/watch are not trackable for this submission"
                );
            }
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

fn maybe_watch_slurm_submission(
    context: &ResolvedContext,
    outcome: &SlurmSubmitOutcome,
    watch: bool,
    watch_queue: bool,
    queue_warn_after_seconds: Option<u64>,
    watch_mode: WatchMode,
    hold_on_exit: HoldOnExit,
) -> Result<()> {
    if !watch {
        return Ok(());
    }
    let Some((record, _)) = outcome.tracked_submission.as_ref() else {
        println!("note: skipping watch because the submission is not trackable");
        return Ok(());
    };
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    if watch_queue {
        let _ = wait_for_job_start(record, &scheduler_options, queue_warn_after_seconds)?;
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
    )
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
    let load::LoadedSubmission {
        effective_config,
        mut runtime_plan,
    } = load::load_submission_inputs(load::LoadRequest::from_context(context).with_path(&file))?;
    let effective_config_yaml =
        crate::job::effective_config_snapshot_yaml(&effective_config, &context.secret_values())?;
    if let Some(time) = time_override {
        runtime_plan.slurm.time = Some(time);
    }
    precheck(&runtime_plan)?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Main,
        service_name: None,
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: Some(effective_config_yaml.clone()),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_submit_provenance(&context.cwd, &runtime_plan),
    };

    if maybe_check_resume_diff(
        &file,
        runtime_plan.slurm.resume_dir().is_some(),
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
            output::print_report(&report, false);
        } else {
            crate::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::EnvironmentError::new(
                "preflight failed; fix the reported errors before submission",
            )
            .into());
        }
    } else {
        crate::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, cluster_profile.as_ref(), true),
            !quiet,
        );
    }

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
        prepare_progress.finish_from_summary(&summary);
        if !quiet && output_format == OutputFormat::Text {
            output::print_prepare_summary(&summary);
        }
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
    crate::secure_io::write(&script_path, script, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;

    Ok(PreparedSlurmSubmission {
        file,
        submit_dir,
        script_path,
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
    } = options;
    let file = context.compose_file.value.clone();
    let load::LoadedSubmission {
        effective_config,
        mut runtime_plan,
    } = load::load_submission_inputs(load::LoadRequest::from_context(&context).with_path(&file))?;
    let effective_config_yaml =
        crate::job::effective_config_snapshot_yaml(&effective_config, &context.secret_values())?;
    // Apply per-run metrics overrides (`up --metrics-interval` / `--no-metrics`)
    // before preflight/prepare/render so they take effect for this invocation.
    metrics_overrides.apply(&mut runtime_plan);
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let output_format = output::resolve_output_format(format);
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    let backend = if local {
        SubmissionBackend::Local
    } else {
        SubmissionBackend::Slurm
    };
    let local_job_id = local.then(generate_local_job_id);

    if maybe_check_resume_diff(
        &file,
        runtime_plan.slurm.resume_dir().is_some(),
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

    if !dry_run && !no_preflight {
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
            output::print_report(&report, false);
        } else {
            crate::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::EnvironmentError::new(
                "preflight failed; fix the reported errors before submitting",
            )
            .into());
        }
    } else {
        crate::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, cluster_profile.as_ref(), !local),
            !quiet,
        );
    }

    if !dry_run && !skip_prepare {
        let prepare_progress =
            PrepareProgress::new(&runtime_plan, !quiet && output_format == OutputFormat::Text);
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(
                &runtime_plan,
                &load::prepare_options(&context, keep_failed_prep, force_rebuild),
                &prepare_progress,
            )
        })?;
        prepare_progress.finish_from_summary(&summary);
        if !quiet && output_format == OutputFormat::Text {
            output::print_prepare_summary(&summary);
        }
    }

    let script = progress.run_result("Rendering submission script", || {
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
    })?;
    let script_path = script_out.unwrap_or_else(|| {
        if local {
            crate::path_util::default_local_script_path(&file)
        } else {
            crate::path_util::default_script_path(&file)
        }
    });
    crate::secure_io::write(&script_path, script, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;

    if dry_run {
        match output_format {
            OutputFormat::Text => {
                println!("  script: {}", script_path.display());
                println!("  cache:  {}", runtime_plan.cache_dir.display());
                if local {
                    println!("dry run: skipping local launch");
                } else {
                    println!("dry run: skipping sbatch submission");
                }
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
    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Main,
        service_name: None,
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: Some(effective_config_yaml.clone()),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_submit_provenance(&context.cwd, &runtime_plan),
    };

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
        write_submission_record(&record)
            .context("failed to persist tracking metadata for local launch")?;
        let supervisor_pid =
            match spawn_local_supervisor(&submit_dir, &script_path, &record.batch_log) {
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
                print_local_launch_details(&record, &runtime_plan, &script_path);
                output::print_submit_summary_box(
                    &runtime_plan,
                    &record.job_id,
                    &script_path,
                    Some(&latest_record_path(&record)),
                    &output::command_context_args(&context, &record.compose_file),
                );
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
            )?;
        }
        return Ok(());
    }

    let prepared = PreparedSlurmSubmission {
        file,
        submit_dir,
        script_path,
        runtime_plan,
        record_options,
        output_format,
    };
    let mut outcome = submit_prepared_slurm_submission(&context, &prepared, &progress)?;
    if print_endpoints {
        outcome.submit_output.endpoints = output::build_submit_endpoints(&prepared.runtime_plan);
        outcome.submit_output.next_commands = output::submit_next_commands(
            outcome.submit_output.job_id.as_deref(),
            output::artifact_export_configured(&prepared.runtime_plan),
            &output::command_context_args(&context, &prepared.file),
        );
    }
    print_slurm_submit_outcome(&context, &prepared, &outcome)?;
    maybe_watch_slurm_submission(
        &context,
        &outcome,
        watch,
        watch_queue,
        queue_warn_after_seconds,
        watch_mode,
        hold_on_exit,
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
