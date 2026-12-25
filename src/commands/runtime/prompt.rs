//! Ultra-fast, strictly local, read-only shell prompt / Starship / tmux segment
//! (`hpc-compose prompt`).
//!
//! Never spawns SSH, `squeue`, `sacct`, or `sstat`. Reads only:
//! 1. Local `.hpc-compose/latest.json` (by walking up from `cwd`, or explicit `-f`),
//!    its `state.json`, and bounded trailing bytes of `metrics/gpu.jsonl`,
//!    `metrics/cpu.jsonl`, and `events.jsonl`.
//! 2. `hpc-compose-bar`'s cached `snapshot.json` under `--bar-state-dir`,
//!    `$HPC_COMPOSE_BAR_STATE_DIR`, `$XDG_STATE_HOME/hpc-compose-bar`, or
//!    `~/.local/state/hpc-compose-bar`.

use std::collections::BTreeMap;
use std::env;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use anyhow::Result;
use hpc_compose::cli::{ColorPolicy, PromptFormat, PromptSource};
use hpc_compose::job::observations::ServiceRuntimeStateFile;
use hpc_compose::job::repository::{
    SubmissionRecord, latest_record_path_for, runtime_job_root_for_record,
};
use serde::Deserialize;

use crate::output::contract::{PromptOutput, PromptStateKind};
use crate::term::current_color_policy;
use crate::time_util::{format_duration_human, unix_timestamp_now};
use crate::tracked_paths;

const BAR_STATE_DIR_ENV: &str = "HPC_COMPOSE_BAR_STATE_DIR";
const BAR_PROMPT_DIGEST_FILE: &str = "prompt.json";
const BAR_SNAPSHOT_FILE: &str = "snapshot.json";
const MAX_ANCESTOR_SCAN_DEPTH: usize = 12;
const MAX_JSON_READ_BYTES: u64 = 1024 * 1024;
const MAX_PROMPT_DIGEST_BYTES: u64 = 256 * 1024;
const MAX_BAR_SNAPSHOT_FALLBACK_BYTES: u64 = 8 * 1024 * 1024;
const METRICS_TAIL_READ_BYTES: u64 = 16 * 1024;
const EVENTS_TAIL_READ_BYTES: u64 = 8 * 1024;
const DEFAULT_STALE_FLOOR_SECONDS: u64 = 180;

/// CLI options for `hpc-compose prompt`.
#[derive(Debug, Clone)]
pub(crate) struct PromptOptions {
    pub(crate) compose_file: Option<PathBuf>,
    pub(crate) format: PromptFormat,
    pub(crate) source: PromptSource,
    pub(crate) bar_state_dir: Option<PathBuf>,
    pub(crate) show_completed: bool,
    pub(crate) ascii: bool,
    pub(crate) max_age_seconds: u64,
}

#[derive(Debug, Clone, Deserialize, Default)]
struct CachedBarSnapshot {
    #[serde(default)]
    schema_version: u32,
    #[serde(default)]
    generated_at_unix: u64,
    #[serde(default)]
    poll_interval_seconds: u64,
    #[serde(default)]
    fleet_freshness: String,
    #[serde(default)]
    last_success_unix: Option<u64>,
    #[serde(default)]
    active_jobs: Option<usize>,
    #[serde(default)]
    failed_unseen_jobs: Option<usize>,
    #[serde(default)]
    total_jobs: Option<usize>,
    #[serde(default)]
    jobs: Vec<CachedBarJob>,
    #[serde(default)]
    sessions: Vec<CachedBarSession>,
}

#[derive(Debug, Clone, Deserialize, Default)]
struct CachedBarJob {
    #[serde(default)]
    job_id: String,
    #[serde(default)]
    display_name: String,
    #[serde(default)]
    project_root: String,
    #[serde(default)]
    profile: Option<String>,
    #[serde(default)]
    remote: Option<String>,
    #[serde(default)]
    scheduler_state: String,
    #[serde(default)]
    terminal: bool,
    #[serde(default)]
    ended_in_failure: Option<bool>,
    #[serde(default)]
    attention: String,
    #[serde(default)]
    freshness: String,
    #[serde(default)]
    observed_at_unix: Option<u64>,
    #[serde(default)]
    active_phase: Option<String>,
    #[serde(default)]
    wall_elapsed_seconds: Option<u64>,
    #[serde(default)]
    gpu_util_pct: Option<f64>,
    #[serde(default)]
    cpu_util_pct: Option<f64>,
    #[serde(default)]
    seen: bool,
    #[serde(default)]
    telemetry: Option<CachedBarTelemetry>,
}

#[derive(Debug, Clone, Deserialize, Default)]
struct CachedBarTelemetry {
    #[serde(default)]
    gpu_util_pct: Option<f64>,
    #[serde(default)]
    cpu_util_pct: Option<f64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
struct CachedBarSession {
    #[serde(default)]
    profile: String,
    #[serde(default)]
    login_host: String,
    #[serde(default)]
    freshness: String,
}

pub(crate) fn prompt(options: PromptOptions) -> Result<()> {
    let cwd = env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let now = unix_timestamp_now();
    let payload = build_prompt_output(&cwd, now, &options);
    match options.format {
        PromptFormat::Json => {
            println!("{}", crate::output::to_pretty_json(&payload)?);
        }
        PromptFormat::Text | PromptFormat::Starship | PromptFormat::Tmux => {
            if let Some(rendered) = render_prompt_segment(&payload, options.format, options.ascii) {
                println!("{rendered}");
            }
        }
    }
    Ok(())
}

pub(crate) fn build_prompt_output(cwd: &Path, now: u64, options: &PromptOptions) -> PromptOutput {
    let local_candidate = if matches!(options.source, PromptSource::Auto | PromptSource::Local) {
        load_local_prompt(cwd, now, options)
    } else {
        None
    };

    if let Some(local) = local_candidate.as_ref()
        && (local.active || options.source == PromptSource::Local)
    {
        return local.clone();
    }

    if matches!(options.source, PromptSource::Auto | PromptSource::Bar)
        && let Some(bar) = load_bar_prompt(cwd, now, options)
        && (bar.active || options.source == PromptSource::Bar)
    {
        return bar;
    }

    local_candidate.unwrap_or_else(PromptOutput::idle)
}

fn read_bounded_regular_file(path: &Path, max_bytes: u64) -> Option<String> {
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() || meta.len() > max_bytes {
        return None;
    }
    let file = File::open(path).ok()?;
    let mut buf = Vec::with_capacity((meta.len() as usize).min(max_bytes as usize));
    file.take(max_bytes + 1).read_to_end(&mut buf).ok()?;
    if buf.len() as u64 > max_bytes {
        return None;
    }
    String::from_utf8(buf).ok()
}

fn file_mtime_unix(path: &Path) -> Option<u64> {
    fs::symlink_metadata(path)
        .ok()
        .filter(|m| m.file_type().is_file())
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
}

fn is_safe_prompt_job_id(job_id: &str) -> bool {
    let trimmed = job_id.trim();
    job_id == trimmed
        && !trimmed.is_empty()
        && trimmed.len() <= 64
        && trimmed != "."
        && trimmed != ".."
        && !trimmed.contains(['/', '\\'])
        && !trimmed.chars().any(char::is_control)
}

fn sanitize_prompt_token(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut last_space = false;
    for ch in text.chars() {
        if ch.is_control() {
            if matches!(ch, '\n' | '\r' | '\t') && !last_space && !out.is_empty() {
                out.push(' ');
                last_space = true;
            }
            continue;
        }
        if ch.is_whitespace() {
            if !last_space && !out.is_empty() {
                out.push(' ');
                last_space = true;
            }
        } else {
            out.push(ch);
            last_space = false;
        }
    }
    out.trim().to_string()
}

fn sanitize_optional_token(opt: Option<String>) -> Option<String> {
    opt.map(|s| sanitize_prompt_token(&s))
        .filter(|s| !s.is_empty())
}

fn strip_remote_user(raw: &str) -> String {
    let host = raw.rsplit_once('@').map_or(raw, |(_, h)| h);
    sanitize_prompt_token(host)
}

/// Resolves `relative` beneath `canonical_root`, allowing symlinks (such as
/// `state.json -> attempts/0/state.json` or `metrics -> attempts/0/metrics`)
/// only when their canonical target is a regular file inside `canonical_root`.
fn bounded_meta_child(canonical_root: &Path, relative: &Path) -> Option<PathBuf> {
    let candidate = canonical_root.join(relative);
    let canonical = candidate.canonicalize().ok()?;
    if !canonical.starts_with(canonical_root) {
        return None;
    }
    let meta = fs::symlink_metadata(&canonical).ok()?;
    meta.file_type().is_file().then_some(canonical)
}

fn find_local_latest_record_path(cwd: &Path, explicit_file: Option<&Path>) -> Option<PathBuf> {
    if let Some(file) = explicit_file {
        let candidate = latest_record_path_for(file);
        let meta = fs::symlink_metadata(&candidate).ok()?;
        return meta.file_type().is_file().then_some(candidate);
    }
    let mut dir = Some(cwd);
    for _ in 0..MAX_ANCESTOR_SCAN_DEPTH {
        let Some(current) = dir else {
            break;
        };
        let candidate = current
            .join(tracked_paths::METADATA_DIR_NAME)
            .join(tracked_paths::LATEST_RECORD_FILE_NAME);
        if fs::symlink_metadata(&candidate)
            .ok()
            .is_some_and(|m| m.file_type().is_file())
        {
            return Some(candidate);
        }
        dir = current.parent();
    }
    None
}

fn load_local_prompt(cwd: &Path, now: u64, options: &PromptOptions) -> Option<PromptOutput> {
    let record_path = find_local_latest_record_path(cwd, options.compose_file.as_deref())?;
    let raw = read_bounded_regular_file(&record_path, MAX_JSON_READ_BYTES)?;
    let record: SubmissionRecord = serde_json::from_str(&raw).ok()?;
    if !is_safe_prompt_job_id(&record.job_id) {
        return None;
    }
    let canonical_job_root = runtime_job_root_for_record(&record).canonicalize().ok();
    let child = |relative: &str| {
        canonical_job_root
            .as_deref()
            .and_then(|root| bounded_meta_child(root, Path::new(relative)))
    };
    let state_path = child("state.json");
    let state: Option<ServiceRuntimeStateFile> = state_path
        .as_deref()
        .and_then(|p| read_bounded_regular_file(p, MAX_JSON_READ_BYTES))
        .and_then(|s| serde_json::from_str(&s).ok());
    let state_mtime = state_path.as_deref().and_then(file_mtime_unix);

    let gpu_path = child("metrics/gpu.jsonl");
    let cpu_path = child("metrics/cpu.jsonl");
    let events_path = child("events.jsonl");

    let gpu_sample = gpu_path.as_deref().and_then(read_latest_gpu_util_pct);
    let gpu_util_pct = gpu_sample.map(|(_, util)| util);
    let cpu_sample = if gpu_util_pct.is_none() {
        cpu_path.as_deref().and_then(read_latest_cpu_util_pct)
    } else {
        None
    };
    let cpu_util_pct = cpu_sample.map(|(_, util)| util);
    let latest_sample_ts = gpu_sample
        .map(|(ts, _)| ts)
        .or(cpu_sample.map(|(ts, _)| ts));

    let (kind, scheduler_state, elapsed_seconds, failed) = if let Some(state) = state.as_ref() {
        let status_raw = state
            .job_status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let any_svc_failed = state.services.iter().any(|svc| {
            svc.stop_reason.is_none()
                && (svc.last_exit_code.is_some_and(|c| c != 0) || svc.first_failure_at.is_some())
        });
        let terminal = state.job_finished_at.is_some()
            || state.lifecycle.as_ref().is_some_and(|l| l.is_terminal())
            || status_raw.is_some_and(scheduler_state_is_terminal);
        let failed = state.job_exit_code.is_some_and(|code| code != 0)
            || any_svc_failed
            || (terminal
                && status_raw.is_some_and(|s| {
                    scheduler_state_is_terminal(s) && terminal_scheduler_state_is_failure(s)
                }));
        let start = state.job_started_at.unwrap_or(record.submitted_at);
        if options.max_age_seconds > 0 {
            let last_activity = if terminal {
                state
                    .job_finished_at
                    .or_else(|| state_mtime.filter(|&m| m <= now))
                    .unwrap_or(start)
            } else {
                let mut ts = start.max(latest_sample_ts.unwrap_or(0));
                if let Some(mtime) = state_mtime.filter(|&m| m <= now) {
                    ts = ts.max(mtime);
                }
                ts
            };
            if now.saturating_sub(last_activity) > options.max_age_seconds {
                return None;
            }
        }
        let elapsed = if terminal {
            state.job_finished_at.map(|end| end.saturating_sub(start))
        } else {
            Some(now.saturating_sub(start))
        };
        let (kind, label) = if terminal && failed {
            (
                PromptStateKind::Failed,
                status_raw
                    .map(str::to_ascii_uppercase)
                    .unwrap_or_else(|| "FAILED".to_string()),
            )
        } else if terminal {
            (
                PromptStateKind::Completed,
                status_raw
                    .map(str::to_ascii_uppercase)
                    .unwrap_or_else(|| "COMPLETED".to_string()),
            )
        } else if any_svc_failed {
            (PromptStateKind::Degraded, "DEGRADED".to_string())
        } else {
            (
                PromptStateKind::Running,
                status_raw
                    .map(str::to_ascii_uppercase)
                    .unwrap_or_else(|| "RUNNING".to_string()),
            )
        };
        (kind, label, elapsed, failed)
    } else {
        // No state.json yet: recently submitted and waiting in queue.
        let age = now.saturating_sub(record.submitted_at);
        if options.max_age_seconds > 0 && age > options.max_age_seconds {
            return None;
        }
        (
            PromptStateKind::Queued,
            "PENDING".to_string(),
            Some(age),
            false,
        )
    };

    if kind == PromptStateKind::Completed && !options.show_completed {
        return None;
    }

    let active_phase = if matches!(kind, PromptStateKind::Running | PromptStateKind::Degraded) {
        events_path
            .as_deref()
            .and_then(read_active_phase)
            .and_then(|p| sanitize_optional_token(Some(p)))
    } else {
        None
    };

    let display_name = sanitize_optional_token(
        record
            .compose_file
            .file_stem()
            .and_then(|s| s.to_str())
            .map(str::to_string),
    );

    let mut out = PromptOutput::idle();
    out.active = true;
    out.source = Some("local".to_string());
    out.state = kind;
    out.job_id = Some(sanitize_prompt_token(&record.job_id));
    out.display_name = display_name;
    out.scheduler_state = sanitize_optional_token(Some(scheduler_state));
    out.gpu_util_pct = gpu_util_pct;
    out.cpu_util_pct = cpu_util_pct;
    out.elapsed_seconds = elapsed_seconds;
    out.active_phase = active_phase;
    out.failed = failed;
    out.rendered = render_prompt_segment(&out, PromptFormat::Text, options.ascii);
    Some(out)
}

fn resolve_bar_state_dir(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(dir) = explicit {
        return Some(dir.to_path_buf());
    }
    if let Some(env_dir) = env::var_os(BAR_STATE_DIR_ENV).filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(env_dir));
    }
    if let Some(xdg) = env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(xdg).join("hpc-compose-bar"));
    }
    let home = env::var_os("HOME").filter(|v| !v.is_empty())?;
    Some(PathBuf::from(home).join(".local/state/hpc-compose-bar"))
}

fn scheduler_state_word(state: &str) -> &str {
    let word = state.split_whitespace().next().unwrap_or_default();
    let end = word
        .find(|c: char| !(c.is_alphabetic() || c == '_'))
        .unwrap_or(word.len());
    &word[..end]
}

fn scheduler_state_is_terminal(state: &str) -> bool {
    matches!(
        scheduler_state_word(state).to_ascii_uppercase().as_str(),
        "COMPLETED"
            | "CD"
            | "FAILED"
            | "F"
            | "CANCELLED"
            | "CA"
            | "TIMEOUT"
            | "TO"
            | "OUT_OF_MEMORY"
            | "OOM"
            | "NODE_FAIL"
            | "NF"
            | "BOOT_FAIL"
            | "BF"
            | "PREEMPTED"
            | "PR"
            | "DEADLINE"
            | "DL"
            | "LAUNCH_FAILED"
            | "RECONFIG_FAIL"
            | "REVOKED"
    )
}

/// Shared terminal-failure classifier used by both local `prompt` and bar
/// snapshot fallback so states like `PREEMPTED` classify identically.
fn terminal_scheduler_state_is_failure(state: &str) -> bool {
    !matches!(
        scheduler_state_word(state).to_ascii_uppercase().as_str(),
        "COMPLETED" | "CD" | "CANCELLED" | "CA"
    )
}

fn bar_job_is_terminal_failure(job: &CachedBarJob) -> bool {
    if !job.terminal {
        return false;
    }
    if let Some(ended_in_failure) = job.ended_in_failure {
        return ended_in_failure;
    }
    job.attention == "action_required" || terminal_scheduler_state_is_failure(&job.scheduler_state)
}

fn bar_job_is_needs_action(job: &CachedBarJob) -> bool {
    !job.terminal && job.attention == "action_required"
}

fn bar_job_rank(job: &CachedBarJob) -> u8 {
    // Unseen terminal failures ALWAYS outrank running jobs (INT-5).
    if bar_job_is_terminal_failure(job) && !job.seen {
        return 6;
    }
    if bar_job_is_needs_action(job) {
        return 5;
    }
    match job.attention.as_str() {
        "degraded" => 4,
        "progressing" => 3,
        "healthy" => 2,
        "completed" => 1,
        _ => {
            if !job.terminal {
                2
            } else if bar_job_is_terminal_failure(job) {
                1
            } else {
                0
            }
        }
    }
}

fn bar_job_is_queued(job: &CachedBarJob) -> bool {
    !job.terminal
        && matches!(
            scheduler_state_word(&job.scheduler_state)
                .to_ascii_uppercase()
                .as_str(),
            "PENDING" | "PD" | "CONFIGURING" | "CF" | "RESIZING"
        )
}

fn bar_job_relevant(job: &CachedBarJob, show_completed: bool) -> bool {
    if job.job_id.trim().is_empty() {
        return false;
    }
    if !job.terminal {
        return true;
    }
    if bar_job_is_terminal_failure(job) && !job.seen {
        return true;
    }
    show_completed
}

fn is_stale_bar_freshness(freshness: &str) -> bool {
    matches!(freshness, "stale" | "offline" | "auth_required")
}

fn read_bar_cached_state(state_dir: &Path) -> Option<CachedBarSnapshot> {
    // Prefer the compact `prompt.json` digest written by `hpc-compose-bar` (PERF-12).
    let digest_path = state_dir.join(BAR_PROMPT_DIGEST_FILE);
    if let Some(raw) = read_bounded_regular_file(&digest_path, MAX_PROMPT_DIGEST_BYTES)
        && let Ok(digest) = serde_json::from_str::<CachedBarSnapshot>(&raw)
        && (digest.schema_version == 0 || digest.schema_version == 1)
    {
        return Some(digest);
    }

    // Fall back to `snapshot.json` with a higher cap and explicit warning if oversized.
    let snapshot_path = state_dir.join(BAR_SNAPSHOT_FILE);
    if let Ok(meta) = fs::symlink_metadata(&snapshot_path)
        && meta.file_type().is_file()
        && meta.len() > MAX_BAR_SNAPSHOT_FALLBACK_BYTES
    {
        eprintln!(
            "hpc-compose prompt: warning: {} ({} bytes) exceeds {} byte read limit; run `hpc-compose-bar poll` to refresh compact {}",
            snapshot_path.display(),
            meta.len(),
            MAX_BAR_SNAPSHOT_FALLBACK_BYTES,
            BAR_PROMPT_DIGEST_FILE
        );
        return None;
    }
    let raw = read_bounded_regular_file(&snapshot_path, MAX_BAR_SNAPSHOT_FALLBACK_BYTES)?;
    serde_json::from_str(&raw).ok()
}

fn load_bar_prompt(cwd: &Path, now: u64, options: &PromptOptions) -> Option<PromptOutput> {
    let state_dir = resolve_bar_state_dir(options.bar_state_dir.as_deref())?;
    let snap = read_bar_cached_state(&state_dir)?;

    let poll_age_seconds = now.saturating_sub(snap.generated_at_unix);
    if options.max_age_seconds > 0
        && (snap.generated_at_unix == 0 || poll_age_seconds > options.max_age_seconds)
    {
        return None;
    }

    let stale_threshold = snap
        .poll_interval_seconds
        .saturating_mul(3)
        .max(DEFAULT_STALE_FLOOR_SECONDS);
    let snapshot_stale = (snap.generated_at_unix == 0 || poll_age_seconds > stale_threshold)
        || is_stale_bar_freshness(snap.fleet_freshness.as_str());

    let relevant: Vec<&CachedBarJob> = snap
        .jobs
        .iter()
        .filter(|job| bar_job_relevant(job, options.show_completed))
        .collect();

    if let Some(best) = relevant.iter().copied().max_by_key(|job| {
        let project = Path::new(job.project_root.as_str());
        let cwd_match = !job.project_root.is_empty()
            && ((project == Path::new("/") && cwd == Path::new("/"))
                || (project != Path::new("/") && cwd.starts_with(project)));
        let active_bonus = u8::from(!job.terminal);
        (cwd_match, bar_job_rank(job), active_bonus)
    }) {
        let failed = bar_job_is_terminal_failure(best);
        let kind = if failed {
            PromptStateKind::Failed
        } else if bar_job_is_needs_action(best) {
            PromptStateKind::NeedsAction
        } else if best.attention == "degraded" {
            PromptStateKind::Degraded
        } else if bar_job_is_queued(best) {
            PromptStateKind::Queued
        } else if !best.terminal {
            PromptStateKind::Running
        } else {
            PromptStateKind::Completed
        };
        let gpu_util_pct = best
            .gpu_util_pct
            .or_else(|| best.telemetry.as_ref().and_then(|t| t.gpu_util_pct))
            .filter(|v| v.is_finite());
        let cpu_util_pct = if gpu_util_pct.is_none() {
            best.cpu_util_pct
                .or_else(|| best.telemetry.as_ref().and_then(|t| t.cpu_util_pct))
                .filter(|v| v.is_finite())
        } else {
            None
        };
        let data_age_seconds = best
            .observed_at_unix
            .filter(|&ts| ts > 0)
            .or_else(|| snap.last_success_unix.filter(|&ts| ts > 0))
            .map_or(poll_age_seconds, |ts| now.saturating_sub(ts));
        let stale = snapshot_stale
            || data_age_seconds > stale_threshold
            || is_stale_bar_freshness(best.freshness.as_str());
        let effective_freshness =
            if best.freshness == "auth_required" || snap.fleet_freshness == "auth_required" {
                "auth_required"
            } else if best.freshness == "offline" || snap.fleet_freshness == "offline" {
                "offline"
            } else if stale {
                "stale"
            } else {
                "live"
            };
        let relevant_total = if options.show_completed {
            snap.total_jobs
                .unwrap_or(relevant.len())
                .max(relevant.len())
        } else if let (Some(active), Some(failed_unseen)) =
            (snap.active_jobs, snap.failed_unseen_jobs)
        {
            active.saturating_add(failed_unseen).max(relevant.len())
        } else {
            relevant.len()
        };
        let extra_jobs = relevant_total.saturating_sub(1);

        let cluster = sanitize_optional_token(best.profile.clone()).or_else(|| {
            best.remote
                .as_deref()
                .map(strip_remote_user)
                .filter(|s| !s.is_empty())
        });

        let mut out = PromptOutput::idle();
        out.active = true;
        out.source = Some("bar".to_string());
        out.state = kind;
        out.job_id = sanitize_optional_token(Some(best.job_id.clone()));
        out.display_name = sanitize_optional_token(Some(best.display_name.clone()));
        out.cluster = cluster;
        out.scheduler_state = sanitize_optional_token(
            (!best.scheduler_state.is_empty()).then(|| best.scheduler_state.to_ascii_uppercase()),
        );
        out.gpu_util_pct = gpu_util_pct;
        out.cpu_util_pct = cpu_util_pct;
        out.elapsed_seconds = best.wall_elapsed_seconds;
        out.active_phase = sanitize_optional_token(best.active_phase.clone());
        out.extra_jobs = extra_jobs;
        out.stale = stale;
        out.failed = failed;
        out.freshness = Some(effective_freshness.to_string());
        out.age_seconds = stale.then_some(data_age_seconds);
        out.rendered = render_prompt_segment(&out, PromptFormat::Text, options.ascii);
        return Some(out);
    }

    // No active/failed job, but check if any cluster session needs 2FA sign-in.
    if let Some(session) = snap
        .sessions
        .iter()
        .find(|s| s.freshness == "auth_required")
    {
        let label = if !session.profile.is_empty() {
            strip_remote_user(&session.profile)
        } else {
            strip_remote_user(&session.login_host)
        };
        let mut out = PromptOutput::idle();
        out.active = true;
        out.source = Some("bar".to_string());
        out.state = PromptStateKind::AuthRequired;
        out.cluster = (!label.is_empty()).then_some(label);
        out.stale = true;
        out.freshness = Some("auth_required".to_string());
        out.age_seconds = Some(poll_age_seconds);
        out.rendered = render_prompt_segment(&out, PromptFormat::Text, options.ascii);
        return Some(out);
    }

    None
}

fn read_tail_string(path: &Path, max_bytes: u64) -> Option<String> {
    let sym = fs::symlink_metadata(path).ok()?;
    if !sym.file_type().is_file() {
        return None;
    }
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(max_bytes);
    if start > 0 {
        file.seek(SeekFrom::Start(start)).ok()?;
    }
    let mut buf = Vec::with_capacity(len.saturating_sub(start).min(max_bytes) as usize);
    file.take(max_bytes).read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    if start > 0 {
        // Discard partial first line after mid-file seek.
        text.split_once('\n').map(|(_, rest)| rest.to_string())
    } else {
        Some(text.into_owned())
    }
}

fn parse_tail_timestamp(sampled_at: Option<&str>, ts: Option<u64>) -> Option<u64> {
    if let Some(raw) = sampled_at {
        let trimmed = raw.trim();
        if let Some(unix) = crate::time_util::parse_rfc3339_utc_unix(trimmed) {
            return Some(unix);
        }
        if let Ok(unix) = trimmed.parse::<u64>() {
            return Some(unix);
        }
    }
    ts
}

fn parse_tail_f64(value: Option<&serde_json::Value>) -> Option<f64> {
    match value? {
        serde_json::Value::Number(n) => n.as_f64().filter(|v| v.is_finite() && *v >= 0.0),
        serde_json::Value::String(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v >= 0.0),
        _ => None,
    }
}

#[derive(Deserialize)]
struct GpuTailRow {
    #[serde(default)]
    sampled_at: Option<String>,
    #[serde(default)]
    ts: Option<u64>,
    #[serde(default)]
    utilization_gpu: Option<serde_json::Value>,
}

fn read_latest_gpu_util_pct(path: &Path) -> Option<(u64, f64)> {
    let tail = read_tail_string(path, METRICS_TAIL_READ_BYTES)?;
    let mut by_ts: BTreeMap<u64, Vec<f64>> = BTreeMap::new();
    for line in tail.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(row) = serde_json::from_str::<GpuTailRow>(trimmed)
            && let (Some(ts), Some(util)) = (
                parse_tail_timestamp(row.sampled_at.as_deref(), row.ts),
                parse_tail_f64(row.utilization_gpu.as_ref()),
            )
        {
            by_ts.entry(ts).or_default().push(util);
        }
    }
    let (&latest_ts, latest_vals) = by_ts.iter().next_back()?;
    if latest_vals.is_empty() {
        return None;
    }
    Some((
        latest_ts,
        latest_vals.iter().sum::<f64>() / latest_vals.len() as f64,
    ))
}

#[derive(Deserialize)]
struct CpuTailRow {
    #[serde(default)]
    sampled_at: Option<String>,
    #[serde(default)]
    ts: Option<u64>,
    #[serde(default)]
    utilization_cpu: Option<serde_json::Value>,
    #[serde(default)]
    cpu_util_pct: Option<serde_json::Value>,
}

fn read_latest_cpu_util_pct(path: &Path) -> Option<(u64, f64)> {
    let tail = read_tail_string(path, METRICS_TAIL_READ_BYTES)?;
    let mut by_ts: BTreeMap<u64, Vec<f64>> = BTreeMap::new();
    for line in tail.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(row) = serde_json::from_str::<CpuTailRow>(trimmed)
            && let (Some(ts), Some(util)) = (
                parse_tail_timestamp(row.sampled_at.as_deref(), row.ts),
                parse_tail_f64(row.utilization_cpu.as_ref())
                    .or_else(|| parse_tail_f64(row.cpu_util_pct.as_ref())),
            )
        {
            by_ts.entry(ts).or_default().push(util);
        }
    }
    let (&latest_ts, latest_vals) = by_ts.iter().next_back()?;
    if latest_vals.is_empty() {
        return None;
    }
    Some((
        latest_ts,
        latest_vals.iter().sum::<f64>() / latest_vals.len() as f64,
    ))
}

#[derive(Deserialize)]
struct EventTailRow {
    #[serde(default)]
    kind: String,
    #[serde(default)]
    phase: Option<String>,
}

fn read_active_phase(path: &Path) -> Option<String> {
    let tail = read_tail_string(path, EVENTS_TAIL_READ_BYTES)?;
    let mut active: Option<String> = None;
    for line in tail.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(row) = serde_json::from_str::<EventTailRow>(trimmed) else {
            continue;
        };
        match row.kind.as_str() {
            "phase.entered" => {
                if let Some(name) = row.phase.filter(|p| !p.trim().is_empty()) {
                    active = Some(name);
                }
            }
            "phase.exited" => {
                if active.as_deref() == row.phase.as_deref() {
                    active = None;
                }
            }
            "job.finished" => {
                active = None;
            }
            _ => {}
        }
    }
    active
}

fn format_short_prompt_age(seconds: u64) -> String {
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m", seconds / 60)
    } else if seconds < 172_800 {
        format!("{}h", seconds / 3600)
    } else {
        format!("{}d", seconds / 86_400)
    }
}

pub(crate) fn render_prompt_segment(
    out: &PromptOutput,
    format: PromptFormat,
    ascii: bool,
) -> Option<String> {
    if !out.active {
        return None;
    }

    let glyph = match (out.state, out.stale, ascii) {
        (PromptStateKind::Failed, _, false) => "✗",
        (PromptStateKind::Failed, _, true) => "x",
        (PromptStateKind::NeedsAction, _, _) => "!",
        (PromptStateKind::Degraded, false, false) => "▲",
        (PromptStateKind::Degraded, true, false) => "△",
        (PromptStateKind::Degraded, _, true) => "!",
        (PromptStateKind::Running, false, false) => "●",
        (PromptStateKind::Running, true, false) => "○",
        (PromptStateKind::Running, false, true) => "*",
        (PromptStateKind::Running, true, true) => "o",
        (PromptStateKind::Queued, false, false) => "◐",
        (PromptStateKind::Queued, true, false) => "○",
        (PromptStateKind::Queued, false, true) => "~",
        (PromptStateKind::Queued, true, true) => "o",
        (PromptStateKind::Completed, _, false) => "✓",
        (PromptStateKind::Completed, _, true) => "+",
        (PromptStateKind::AuthRequired, _, false) => "⚿",
        (PromptStateKind::AuthRequired, _, true) => "K",
        (PromptStateKind::Idle, _, _) => return None,
    };

    let body = if out.state == PromptStateKind::AuthRequired {
        match out
            .cluster
            .as_deref()
            .map(sanitize_prompt_token)
            .filter(|s| !s.is_empty())
        {
            Some(cluster) => format!("{glyph} 2FA {cluster}"),
            None => format!("{glyph} 2FA login"),
        }
    } else {
        let mut parts: Vec<String> = Vec::new();
        if let Some(job_id) = out
            .job_id
            .as_deref()
            .map(sanitize_prompt_token)
            .filter(|s| !s.is_empty())
        {
            parts.push(format!("{glyph} #{job_id}"));
        } else {
            parts.push(glyph.to_string());
        }
        match out.state {
            PromptStateKind::Failed => {
                parts.push(
                    out.scheduler_state
                        .as_deref()
                        .map(sanitize_prompt_token)
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "FAILED".to_string()),
                );
            }
            PromptStateKind::Queued => {
                parts.push("PENDING".to_string());
            }
            PromptStateKind::Completed => {
                parts.push("DONE".to_string());
            }
            PromptStateKind::NeedsAction | PromptStateKind::Running | PromptStateKind::Degraded => {
                if out.state == PromptStateKind::NeedsAction {
                    parts.push("NEEDS ACTION".to_string());
                } else if out.state == PromptStateKind::Degraded {
                    parts.push("DEGRADED".to_string());
                }
                if let Some(gpu) = out.gpu_util_pct.filter(|v| v.is_finite()) {
                    parts.push(format!("{gpu:.0}% GPU"));
                } else if let Some(cpu) = out.cpu_util_pct.filter(|v| v.is_finite()) {
                    parts.push(format!("{cpu:.0}% CPU"));
                } else if out.state == PromptStateKind::Running {
                    parts.push("RUNNING".to_string());
                }
                if let Some(phase) = out
                    .active_phase
                    .as_deref()
                    .map(sanitize_prompt_token)
                    .filter(|s| !s.is_empty())
                {
                    parts.push(phase);
                }
            }
            PromptStateKind::AuthRequired | PromptStateKind::Idle => {}
        }
        if let Some(elapsed) = out.elapsed_seconds
            && out.state != PromptStateKind::Queued
        {
            parts.push(format_duration_human(elapsed));
        }
        if out.stale {
            let tag = if out.freshness.as_deref() == Some("auth_required") {
                "(sign-in)".to_string()
            } else if let Some(age) = out.age_seconds.filter(|&s| s >= 60) {
                format!("({} old)", format_short_prompt_age(age))
            } else if out.freshness.as_deref() == Some("offline") {
                "(offline)".to_string()
            } else {
                "(stale)".to_string()
            };
            parts.push(tag);
        }
        if out.extra_jobs > 0 {
            parts.push(format!("(+{})", out.extra_jobs));
        }
        parts.join(" ")
    };

    match format {
        PromptFormat::Text | PromptFormat::Json => Some(body),
        PromptFormat::Starship => {
            let color_enabled = match current_color_policy() {
                ColorPolicy::Never => false,
                ColorPolicy::Always => true,
                ColorPolicy::Auto => env::var_os("NO_COLOR").is_none_or(|v| v.is_empty()),
            };
            if !color_enabled {
                return Some(body);
            }
            let ansi = match (out.state, out.stale) {
                (PromptStateKind::Failed, _) => "\x1b[1;31m",
                (PromptStateKind::NeedsAction, false) => "\x1b[1;33m",
                (PromptStateKind::NeedsAction, true) => "\x1b[33m",
                (PromptStateKind::Degraded, _) => "\x1b[33m",
                (PromptStateKind::AuthRequired, _) => "\x1b[34m",
                (PromptStateKind::Queued, _) => "\x1b[36m",
                (_, true) => "\x1b[2m",
                (PromptStateKind::Running, false) => "\x1b[32m",
                (PromptStateKind::Completed, false) => "\x1b[2;32m",
                (PromptStateKind::Idle, _) => "",
            };
            Some(format!("{ansi}{body}\x1b[0m"))
        }
        PromptFormat::Tmux => {
            let color = match (out.state, out.stale) {
                (PromptStateKind::Failed, _) => "red,bold",
                (PromptStateKind::NeedsAction, false) => "yellow,bold",
                (PromptStateKind::NeedsAction, true) => "yellow",
                (PromptStateKind::Degraded, _) => "yellow",
                (PromptStateKind::AuthRequired, _) => "blue",
                (PromptStateKind::Queued, _) => "cyan",
                (_, true) => "colour245",
                (PromptStateKind::Running, false) => "green",
                (PromptStateKind::Completed, false) => "colour245",
                (PromptStateKind::Idle, _) => "default",
            };
            let escaped = body.replace('#', "##");
            Some(format!("#[fg={color}]{escaped}#[default]"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hpc_compose::job::repository::{SubmissionBackend, SubmissionKind};

    fn write_local_job(root: &Path, job_id: &str, running: bool, failed: bool) {
        let meta = root.join(".hpc-compose");
        let job_dir = meta.join(job_id);
        let metrics_dir = job_dir.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("create metrics dir");
        let compose = root.join("compose.yaml");
        fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
        let record = SubmissionRecord {
            schema_version: 2,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.to_string(),
            compose_file: compose.clone(),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("hpc-compose.sbatch"),
            archived_script_path: None,
            script_sha256: None,
            cache_dir: root.join("cache"),
            runtime_root: Some(meta.clone()),
            batch_log: job_dir.join("logs/batch.log"),
            batch_log_managed: true,
            submitted_at: 1_700_000_000,
            service_name: None,
            command_override: None,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            cluster_profile: None,
            provenance: None,
            lineage: None,
        };
        fs::write(
            meta.join("latest.json"),
            serde_json::to_string_pretty(&record).expect("json"),
        )
        .expect("write latest.json");
        let state = serde_json::json!({
            "job_status": if running { "running" } else if failed { "failed" } else { "completed" },
            "lifecycle": if running { "running" } else { "terminal" },
            "job_started_at": 1_700_000_010u64,
            "job_finished_at": if running { serde_json::Value::Null } else { serde_json::json!(1_700_000_730u64) },
            "job_exit_code": if running { serde_json::Value::Null } else if failed { serde_json::json!(1) } else { serde_json::json!(0) },
            "services": []
        });
        fs::write(job_dir.join("state.json"), state.to_string()).expect("state");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            format!(
                "{{\"sampled_at\":\"{}\",\"utilization_gpu\":\"80\"}}\n{{\"sampled_at\":\"{}\",\"utilization_gpu\":\"88.0\"}}\n",
                crate::time_util::format_unix_rfc3339_utc(1_700_000_100),
                crate::time_util::format_unix_rfc3339_utc(1_700_000_100),
            ),
        )
        .expect("gpu.jsonl");
        fs::write(
            job_dir.join("events.jsonl"),
            "{\"seq\":1,\"ts\":1700000020,\"kind\":\"phase.entered\",\"phase\":\"train\"}\n",
        )
        .expect("events.jsonl");
    }

    #[test]
    fn prompt_reads_local_active_job_gpu_util_and_phase_without_scheduler_forks() {
        let tmp = tempfile::tempdir().expect("tempdir");
        write_local_job(tmp.path(), "4201", true, false);
        let sub = tmp.path().join("src/nested");
        fs::create_dir_all(&sub).expect("nested");

        let opts = PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Local,
            bar_state_dir: None,
            show_completed: false,
            ascii: false,
            max_age_seconds: 1800,
        };
        let out = build_prompt_output(&sub, 1_700_000_730, &opts);
        assert!(out.active);
        assert_eq!(out.source.as_deref(), Some("local"));
        assert_eq!(out.state, PromptStateKind::Running);
        assert_eq!(out.job_id.as_deref(), Some("4201"));
        assert_eq!(out.gpu_util_pct, Some(84.0));
        assert_eq!(out.active_phase.as_deref(), Some("train"));
        let text = render_prompt_segment(&out, PromptFormat::Text, false).expect("segment");
        assert_eq!(text, "● #4201 84% GPU train 12m");
        let tmux = render_prompt_segment(&out, PromptFormat::Tmux, true).expect("tmux");
        assert_eq!(tmux, "#[fg=green]* ##4201 84% GPU train 12m#[default]");
    }

    #[test]
    fn prompt_stays_silent_for_clean_completed_job_unless_show_completed_set() {
        let tmp = tempfile::tempdir().expect("tempdir");
        write_local_job(tmp.path(), "4202", false, false);
        let mut opts = PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Local,
            bar_state_dir: None,
            show_completed: false,
            ascii: false,
            max_age_seconds: 1800,
        };
        let hidden = build_prompt_output(tmp.path(), 1_700_000_800, &opts);
        assert!(!hidden.active);
        assert!(render_prompt_segment(&hidden, PromptFormat::Text, false).is_none());

        opts.show_completed = true;
        let shown = build_prompt_output(tmp.path(), 1_700_000_800, &opts);
        assert!(shown.active);
        assert_eq!(shown.state, PromptStateKind::Completed);
        assert_eq!(
            render_prompt_segment(&shown, PromptFormat::Text, false).as_deref(),
            Some("✓ #4202 DONE 12m")
        );
    }

    #[test]
    fn prompt_reads_hpc_compose_bar_snapshot_and_handles_staleness_and_2fa() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let bar_dir = tmp.path().join("bar-state");
        fs::create_dir_all(&bar_dir).expect("bar dir");
        fs::write(
            bar_dir.join("snapshot.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_000_500u64,
                "poll_interval_seconds": 30u64,
                "fleet_freshness": "live",
                "jobs": [
                    {
                        "job_id": "9901",
                        "display_name": "vllm-bench",
                        "project_root": "/work/vllm",
                        "profile": "gpu",
                        "scheduler_state": "RUNNING",
                        "terminal": false,
                        "attention": "healthy",
                        "freshness": "live",
                        "wall_elapsed_seconds": 600u64,
                        "gpu_util_pct": 91.4
                    },
                    {
                        "job_id": "9902",
                        "display_name": "eval",
                        "project_root": "/work/eval",
                        "scheduler_state": "PENDING",
                        "terminal": false,
                        "attention": "progressing",
                        "freshness": "live"
                    }
                ],
                "sessions": []
            })
            .to_string(),
        )
        .expect("snapshot");

        let opts = PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Bar,
            bar_state_dir: Some(bar_dir.clone()),
            show_completed: false,
            ascii: false,
            max_age_seconds: 1800,
        };
        // Pick matching project_root when inside /work/vllm, showing (+1) for the second active job.
        let out = build_prompt_output(Path::new("/work/vllm/sub"), 1_700_000_520, &opts);
        assert!(out.active);
        assert_eq!(out.job_id.as_deref(), Some("9901"));
        assert_eq!(out.extra_jobs, 1);
        assert!(!out.stale);
        assert_eq!(
            render_prompt_segment(&out, PromptFormat::Text, false).as_deref(),
            Some("● #9901 91% GPU 10m (+1)")
        );

        // Stale snapshot (400s old > 180s floor) flips glyph to hollow ○ and tags (6m old).
        let stale_out = build_prompt_output(Path::new("/work/vllm"), 1_700_000_900, &opts);
        assert!(stale_out.stale);
        assert_eq!(stale_out.freshness.as_deref(), Some("stale"));
        assert_eq!(stale_out.age_seconds, Some(400));
        assert_eq!(
            render_prompt_segment(&stale_out, PromptFormat::Text, false).as_deref(),
            Some("○ #9901 91% GPU 10m (6m old) (+1)")
        );

        // Auth-required session with no active jobs shows 2FA glyph.
        fs::write(
            bar_dir.join("snapshot.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_000_500u64,
                "poll_interval_seconds": 30u64,
                "fleet_freshness": "auth_required",
                "jobs": [],
                "sessions": [{
                    "profile": "haicore",
                    "login_host": "user@login.cluster",
                    "freshness": "auth_required"
                }]
            })
            .to_string(),
        )
        .expect("auth snapshot");
        let auth_out = build_prompt_output(tmp.path(), 1_700_000_510, &opts);
        assert_eq!(auth_out.state, PromptStateKind::AuthRequired);
        assert_eq!(
            render_prompt_segment(&auth_out, PromptFormat::Text, false).as_deref(),
            Some("⚿ 2FA haicore")
        );
    }

    #[test]
    fn prompt_sanitizes_control_chars_escapes_tmux_hashes_and_expires_stale_local_jobs() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let bar_dir = tmp.path().join("bar-state");
        fs::create_dir_all(&bar_dir).expect("bar dir");
        fs::write(
            bar_dir.join("snapshot.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_000_500u64,
                "poll_interval_seconds": 30u64,
                "fleet_freshness": "live",
                "jobs": [{
                    "job_id": "777#(id)\x1b]0;pwn\x07",
                    "display_name": "evil#S",
                    "project_root": tmp.path(),
                    "profile": "gpu\x1b[31m",
                    "scheduler_state": "RUNNING",
                    "terminal": false,
                    "attention": "healthy",
                    "freshness": "live",
                    "wall_elapsed_seconds": 60u64,
                    "gpu_util_pct": 50.0
                }],
                "sessions": []
            })
            .to_string(),
        )
        .expect("snapshot");

        let opts = PromptOptions {
            compose_file: None,
            format: PromptFormat::Tmux,
            source: PromptSource::Bar,
            bar_state_dir: Some(bar_dir.clone()),
            show_completed: false,
            ascii: true,
            max_age_seconds: 1800,
        };
        let out = build_prompt_output(tmp.path(), 1_700_000_510, &opts);
        assert!(out.active);
        let tmux = render_prompt_segment(&out, PromptFormat::Tmux, true).expect("tmux");
        assert!(!tmux.contains('\x1b') && !tmux.contains('\x07'), "{tmux:?}");
        assert!(
            tmux.contains("##777##(id)"),
            "every '#' inside tmux body must be escaped as '##': {tmux}"
        );

        // Auth-required fallback without profile strips user@ from login_host.
        fs::write(
            bar_dir.join("snapshot.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_000_500u64,
                "poll_interval_seconds": 30u64,
                "fleet_freshness": "auth_required",
                "jobs": [],
                "sessions": [{
                    "profile": "",
                    "login_host": "secretuser@login.cluster",
                    "freshness": "auth_required"
                }]
            })
            .to_string(),
        )
        .expect("auth snapshot");
        let auth_out = build_prompt_output(tmp.path(), 1_700_000_510, &opts);
        assert_eq!(auth_out.cluster.as_deref(), Some("login.cluster"));

        // Local running job whose samples and start time are older than max_age_seconds expires.
        let local_root = tmp.path().join("local-stale");
        fs::create_dir_all(&local_root).expect("local root");
        write_local_job(&local_root, "4205", true, false);
        let local_opts = PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Local,
            bar_state_dir: None,
            show_completed: false,
            ascii: false,
            max_age_seconds: 300,
        };
        let expired = build_prompt_output(&local_root, 1_700_002_000, &local_opts);
        assert!(
            !expired.active,
            "local running job with stale telemetry/start must expire under max_age_seconds"
        );

        // Terminal failed job without job_finished_at does not keep ticking elapsed_seconds.
        let term_root = tmp.path().join("local-term-no-end");
        fs::create_dir_all(&term_root).expect("term root");
        write_local_job(&term_root, "4206", false, true);
        fs::write(
            term_root.join(".hpc-compose/4206/state.json"),
            serde_json::json!({
                "job_status": "failed",
                "lifecycle": "terminal",
                "job_started_at": 1_700_000_010u64,
                "job_exit_code": 1,
                "services": []
            })
            .to_string(),
        )
        .expect("rewrite state");
        let failed = build_prompt_output(&term_root, 1_700_000_100, &local_opts);
        assert!(failed.active);
        assert_eq!(failed.elapsed_seconds, None);

        // Old failed local job expires once older than max_age_seconds.
        let expired_failed = build_prompt_output(&term_root, 1_700_002_000, &local_opts);
        assert!(
            !expired_failed.active,
            "stale terminal failed local job must expire under max_age_seconds"
        );

        // NODE_FAIL without job_finished_at/lifecycle classifies as terminal Failed, not Running.
        let nf_root = tmp.path().join("local-node-fail");
        fs::create_dir_all(&nf_root).expect("nf root");
        write_local_job(&nf_root, "4208", false, true);
        fs::write(
            nf_root.join(".hpc-compose/4208/state.json"),
            serde_json::json!({
                "job_status": "NODE_FAIL",
                "job_started_at": 1_700_000_010u64,
                "services": []
            })
            .to_string(),
        )
        .expect("write node_fail state");
        let nf_out = build_prompt_output(&nf_root, 1_700_000_100, &local_opts);
        assert_eq!(nf_out.state, PromptStateKind::Failed);
        assert!(nf_out.failed);

        // Auth-required session whose profile fell back to user@host strips user@.
        fs::write(
            bar_dir.join("snapshot.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_000_500u64,
                "poll_interval_seconds": 30u64,
                "fleet_freshness": "auth_required",
                "jobs": [],
                "sessions": [{
                    "profile": "secretuser@login.cluster",
                    "login_host": "secretuser@login.cluster",
                    "freshness": "auth_required"
                }]
            })
            .to_string(),
        )
        .expect("auth profile fallback snapshot");
        let auth_fallback = build_prompt_output(tmp.path(), 1_700_000_510, &opts);
        assert_eq!(auth_fallback.cluster.as_deref(), Some("login.cluster"));

        // Path-traversal job_id in latest.json is rejected.
        let bad_id_root = tmp.path().join("bad-id");
        fs::create_dir_all(bad_id_root.join(".hpc-compose")).expect("meta");
        write_local_job(&bad_id_root, "4207", true, false);
        let latest =
            fs::read_to_string(bad_id_root.join(".hpc-compose/latest.json")).expect("read");
        fs::write(
            bad_id_root.join(".hpc-compose/latest.json"),
            latest.replace("\"4207\"", "\"../../etc\""),
        )
        .expect("tamper job_id");
        assert!(
            !build_prompt_output(&bad_id_root, 1_700_000_200, &local_opts).active,
            "path-traversal job_id must be rejected"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let sym_root = tmp.path().join("sym-latest");
            fs::create_dir_all(sym_root.join(".hpc-compose")).expect("sym meta");
            symlink(
                local_root.join(".hpc-compose/latest.json"),
                sym_root.join(".hpc-compose/latest.json"),
            )
            .expect("symlink latest.json");
            assert!(
                !build_prompt_output(&sym_root, 1_700_000_200, &local_opts).active,
                "symlinked latest.json must be rejected"
            );
        }
    }

    #[test]
    fn prompt_ranks_terminal_failures_above_running_maps_live_action_to_needs_action_and_flags_auth_stale()
     {
        let tmp = tempfile::tempdir().expect("tempdir");
        let bar_dir = tmp.path().join("bar-state");
        fs::create_dir_all(&bar_dir).expect("bar dir");

        let opts = PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Bar,
            bar_state_dir: Some(bar_dir.clone()),
            show_completed: false,
            ascii: false,
            max_age_seconds: 1800,
        };

        // 1. Terminal OOM failure beats a running job with action_required (walltime low).
        fs::write(
            bar_dir.join("prompt.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_000_500u64,
                "poll_interval_seconds": 30u64,
                "worst_attention": "action_required",
                "fleet_freshness": "live",
                "active_jobs": 1,
                "failed_unseen_jobs": 1,
                "total_jobs": 2,
                "jobs": [
                    {
                        "job_id": "4242149",
                        "display_name": "esm2-walltime",
                        "project_root": "/work/proj",
                        "scheduler_state": "RUNNING",
                        "terminal": false,
                        "ended_in_failure": false,
                        "attention": "action_required",
                        "freshness": "live",
                        "wall_elapsed_seconds": 13_380u64,
                        "seen": false
                    },
                    {
                        "job_id": "4242137",
                        "display_name": "vllm-oom",
                        "project_root": "/work/proj",
                        "scheduler_state": "OUT_OF_MEMORY",
                        "terminal": true,
                        "ended_in_failure": true,
                        "attention": "action_required",
                        "freshness": "live",
                        "wall_elapsed_seconds": 372u64,
                        "seen": false
                    }
                ],
                "sessions": []
            })
            .to_string(),
        )
        .expect("write prompt.json");

        let out = build_prompt_output(Path::new("/work/other"), 1_700_000_510, &opts);
        assert!(out.active);
        assert_eq!(out.job_id.as_deref(), Some("4242137"));
        assert_eq!(out.state, PromptStateKind::Failed);
        assert!(out.failed);
        assert_eq!(out.extra_jobs, 1);

        // 2. Running job with action_required alone maps to state="needs_action", failed=false (never red failed).
        fs::write(
            bar_dir.join("prompt.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_000_500u64,
                "poll_interval_seconds": 30u64,
                "worst_attention": "action_required",
                "fleet_freshness": "live",
                "active_jobs": 1,
                "failed_unseen_jobs": 0,
                "total_jobs": 1,
                "jobs": [{
                    "job_id": "4242149",
                    "display_name": "esm2-walltime",
                    "project_root": "/work/proj",
                    "scheduler_state": "RUNNING",
                    "terminal": false,
                    "ended_in_failure": false,
                    "attention": "action_required",
                    "freshness": "live",
                    "wall_elapsed_seconds": 13_380u64,
                    "seen": false
                }],
                "sessions": []
            })
            .to_string(),
        )
        .expect("write live needs_action prompt.json");

        let needs = build_prompt_output(Path::new("/work/proj"), 1_700_000_510, &opts);
        assert_eq!(needs.state, PromptStateKind::NeedsAction);
        assert!(!needs.failed);
        let serialized = serde_json::to_value(&needs).expect("serialize");
        assert_eq!(serialized["state"], "needs_action");
        assert_eq!(serialized["failed"], false);
        assert_eq!(
            render_prompt_segment(&needs, PromptFormat::Text, false).as_deref(),
            Some("! #4242149 NEEDS ACTION 3h 43m")
        );

        // 3. auth_required freshness (42m old carried-forward job) sets stale=true and renders (sign-in) with hollow glyph.
        fs::write(
            bar_dir.join("prompt.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_003_000u64,
                "poll_interval_seconds": 30u64,
                "worst_attention": "healthy",
                "fleet_freshness": "auth_required",
                "last_success_unix": 1_700_000_480u64,
                "active_jobs": 1,
                "failed_unseen_jobs": 0,
                "total_jobs": 1,
                "jobs": [{
                    "job_id": "3187219",
                    "display_name": "train",
                    "project_root": "/work/proj",
                    "scheduler_state": "RUNNING",
                    "terminal": false,
                    "ended_in_failure": false,
                    "attention": "healthy",
                    "freshness": "auth_required",
                    "observed_at_unix": 1_700_000_480u64,
                    "active_phase": "warmup",
                    "wall_elapsed_seconds": 180u64,
                    "gpu_util_pct": 4.0,
                    "seen": false
                }],
                "sessions": []
            })
            .to_string(),
        )
        .expect("write auth_required prompt.json");

        let auth_stale = build_prompt_output(Path::new("/work/proj"), 1_700_003_010, &opts);
        assert!(auth_stale.stale);
        assert_eq!(auth_stale.freshness.as_deref(), Some("auth_required"));
        assert_eq!(
            render_prompt_segment(&auth_stale, PromptFormat::Text, false).as_deref(),
            Some("○ #3187219 4% GPU warmup 3m (sign-in)")
        );
        let tmux_auth =
            render_prompt_segment(&auth_stale, PromptFormat::Tmux, false).expect("tmux");
        assert!(
            tmux_auth.starts_with("#[fg=colour245]"),
            "stale auth_required running job must not render green: {tmux_auth}"
        );
    }

    #[test]
    fn prompt_reads_compact_digest_even_when_snapshot_json_exceeds_one_mib() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let bar_dir = tmp.path().join("bar-state");
        fs::create_dir_all(&bar_dir).expect("bar dir");

        // Write a >1.2 MiB legacy snapshot.json alongside compact prompt.json.
        let big_pad = "x".repeat(1_300_000);
        fs::write(
            bar_dir.join("snapshot.json"),
            format!(
                "{{\"schema_version\":1,\"generated_at_unix\":1700000500,\"poll_interval_seconds\":30,\"fleet_freshness\":\"live\",\"pad\":\"{big_pad}\",\"jobs\":[{{\"job_id\":\"8801\",\"display_name\":\"big-fallback\",\"project_root\":\"/work/big\",\"scheduler_state\":\"RUNNING\",\"terminal\":false,\"attention\":\"healthy\",\"freshness\":\"live\",\"wall_elapsed_seconds\":120}}],\"sessions\":[]}}"
            ),
        )
        .expect("big snapshot");

        let opts = PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Bar,
            bar_state_dir: Some(bar_dir.clone()),
            show_completed: false,
            ascii: false,
            max_age_seconds: 1800,
        };

        // Fallback reads >1 MiB snapshot.json cleanly up to the 8 MiB safety limit instead of silently showing idle!
        let fallback_out = build_prompt_output(Path::new("/work/big"), 1_700_000_510, &opts);
        assert!(fallback_out.active);
        assert_eq!(fallback_out.job_id.as_deref(), Some("8801"));

        // When prompt.json is present, it takes precedence over snapshot.json.
        fs::write(
            bar_dir.join("prompt.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_000_500u64,
                "poll_interval_seconds": 30u64,
                "worst_attention": "healthy",
                "fleet_freshness": "live",
                "active_jobs": 35,
                "failed_unseen_jobs": 0,
                "total_jobs": 1000,
                "jobs": [{
                    "job_id": "8802",
                    "display_name": "from-digest",
                    "project_root": "/work/big",
                    "scheduler_state": "RUNNING",
                    "terminal": false,
                    "ended_in_failure": false,
                    "attention": "healthy",
                    "freshness": "live",
                    "wall_elapsed_seconds": 60u64,
                    "gpu_util_pct": 88.0,
                    "seen": false
                }],
                "sessions": []
            })
            .to_string(),
        )
        .expect("prompt.json");

        let digest_out = build_prompt_output(Path::new("/work/big"), 1_700_000_510, &opts);
        assert!(digest_out.active);
        assert_eq!(digest_out.job_id.as_deref(), Some("8802"));
        assert_eq!(
            digest_out.extra_jobs, 34,
            "extra_jobs reflects active_jobs count from digest"
        );
    }

    #[cfg(unix)]
    #[test]
    fn local_prompt_follows_runtime_root_and_in_root_symlinks_while_rejecting_escapes() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().expect("tempdir");
        let project = tmp.path().join("project");
        let custom_runtime_root = tmp.path().join("shared-runtime");
        let job_id = "61234";
        let job_root = custom_runtime_root.join(job_id);
        let attempt0 = job_root.join("attempts/0");
        fs::create_dir_all(project.join(".hpc-compose")).expect("meta dir");
        fs::create_dir_all(attempt0.join("metrics")).expect("attempt metrics dir");

        let compose = project.join("compose.yaml");
        fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("compose");
        fs::write(
            project.join(".hpc-compose/latest.json"),
            serde_json::json!({
                "schema_version": 3,
                "backend": "slurm",
                "kind": "main",
                "job_id": job_id,
                "submitted_at": 1_700_000_000u64,
                "compose_file": compose,
                "submit_dir": project,
                "script_path": project.join("hpc-compose.sbatch"),
                "cache_dir": tmp.path().join("cache"),
                "runtime_root": custom_runtime_root,
                "batch_log": job_root.join("batch.out"),
                "service_logs": {}
            })
            .to_string(),
        )
        .expect("latest.json");

        fs::write(
            attempt0.join("state.json"),
            serde_json::json!({
                "job_status": "RUNNING",
                "job_started_at": 1_700_000_010u64,
                "services": []
            })
            .to_string(),
        )
        .expect("attempt state.json");
        fs::write(
            attempt0.join("metrics/gpu.jsonl"),
            "{\"ts\":1700000100,\"utilization_gpu\":77}\n",
        )
        .expect("gpu.jsonl");
        fs::write(
            attempt0.join("events.jsonl"),
            "{\"kind\":\"phase.entered\",\"phase\":\"train\"}\n",
        )
        .expect("events.jsonl");

        // Mirror live supervisor layout: symlinks inside job_root pointing into attempts/0.
        symlink("attempts/0/state.json", job_root.join("state.json")).expect("symlink state");
        symlink("attempts/0/metrics", job_root.join("metrics")).expect("symlink metrics");
        symlink("attempts/0/events.jsonl", job_root.join("events.jsonl")).expect("symlink events");

        let opts = PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Local,
            bar_state_dir: None,
            show_completed: true,
            ascii: false,
            max_age_seconds: 1800,
        };
        let out = build_prompt_output(&project, 1_700_000_200, &opts);
        assert!(out.active);
        assert_eq!(out.state, PromptStateKind::Running);
        assert_eq!(out.gpu_util_pct, Some(77.0));
        assert_eq!(out.active_phase.as_deref(), Some("train"));

        // Replacing state.json with a symlink escaping job_root must be rejected
        // (falling back to no state.json -> Queued/PENDING rather than reading outside).
        let outside = tmp.path().join("outside-state.json");
        fs::write(
            &outside,
            r#"{"job_status":"FAILED","job_exit_code":1,"job_started_at":1700000010,"services":[]}"#,
        )
        .expect("write outside");
        fs::remove_file(job_root.join("state.json")).expect("rm state symlink");
        symlink(&outside, job_root.join("state.json")).expect("escape symlink");

        let escaped = build_prompt_output(&project, 1_700_000_200, &opts);
        assert_eq!(
            escaped.state,
            PromptStateKind::Queued,
            "escaping symlink must be rejected rather than parsed as state.json"
        );
        assert!(!escaped.failed);
    }

    #[test]
    fn local_and_bar_prompt_classify_preempted_identically() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let local_root = tmp.path().join("local-preempt");
        let job_root = local_root.join(".hpc-compose/61235");
        fs::create_dir_all(&job_root).expect("job root");
        let compose = local_root.join("compose.yaml");
        fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("compose");
        fs::write(
            local_root.join(".hpc-compose/latest.json"),
            serde_json::json!({
                "schema_version": 3,
                "backend": "slurm",
                "kind": "main",
                "job_id": "61235",
                "submitted_at": 1_700_000_000u64,
                "compose_file": compose,
                "submit_dir": local_root,
                "script_path": local_root.join("hpc-compose.sbatch"),
                "cache_dir": tmp.path().join("cache"),
                "batch_log": job_root.join("batch.out"),
                "service_logs": {}
            })
            .to_string(),
        )
        .expect("latest.json");
        fs::write(
            job_root.join("state.json"),
            serde_json::json!({
                "job_status": "PREEMPTED",
                "job_started_at": 1_700_000_010u64,
                "job_finished_at": 1_700_000_120u64,
                "services": []
            })
            .to_string(),
        )
        .expect("state.json");

        let local_out = build_prompt_output(
            &local_root,
            1_700_000_200,
            &PromptOptions {
                compose_file: None,
                format: PromptFormat::Text,
                source: PromptSource::Local,
                bar_state_dir: None,
                show_completed: false,
                ascii: false,
                max_age_seconds: 1800,
            },
        );

        let bar_dir = tmp.path().join("bar-preempt");
        fs::create_dir_all(&bar_dir).expect("bar dir");
        fs::write(
            bar_dir.join("snapshot.json"),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": 1_700_000_190u64,
                "poll_interval_seconds": 30u64,
                "fleet_freshness": "live",
                "jobs": [{
                    "job_id": "61235",
                    "display_name": "compose",
                    "project_root": local_root,
                    "scheduler_state": "PREEMPTED",
                    "terminal": true,
                    "attention": "completed",
                    "freshness": "live",
                    "wall_elapsed_seconds": 110u64,
                    "seen": false
                }],
                "sessions": []
            })
            .to_string(),
        )
        .expect("snapshot.json");

        let bar_out = build_prompt_output(
            &local_root,
            1_700_000_200,
            &PromptOptions {
                compose_file: None,
                format: PromptFormat::Text,
                source: PromptSource::Bar,
                bar_state_dir: Some(bar_dir),
                show_completed: false,
                ascii: false,
                max_age_seconds: 1800,
            },
        );

        assert!(local_out.active);
        assert!(bar_out.active);
        assert_eq!(local_out.state, PromptStateKind::Failed);
        assert_eq!(bar_out.state, PromptStateKind::Failed);
        assert!(local_out.failed);
        assert!(bar_out.failed);
    }

    #[test]
    fn load_bar_prompt_covers_all_state_kinds_auth_fallback_staleness_cpu_and_extra_jobs() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let cwd = tmp.path().join("proj");
        fs::create_dir_all(&cwd).expect("proj");
        let now = 1_700_000_500u64;

        let write_bar = |dir: &Path, value: serde_json::Value| {
            fs::create_dir_all(dir).expect("bar dir");
            fs::write(dir.join("prompt.json"), value.to_string()).expect("write prompt.json");
        };
        let opts_for = |dir: PathBuf, show_completed: bool, max_age_seconds: u64| PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Bar,
            bar_state_dir: Some(dir),
            show_completed,
            ascii: false,
            max_age_seconds,
        };

        // 1. Expired snapshot returns None when exceeding max_age_seconds.
        let expired_dir = tmp.path().join("bar-expired");
        write_bar(
            &expired_dir,
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": now - 500,
                "poll_interval_seconds": 30,
                "fleet_freshness": "live",
                "jobs": [{ "job_id": "1", "scheduler_state": "RUNNING", "terminal": false }]
            }),
        );
        assert!(load_bar_prompt(&cwd, now, &opts_for(expired_dir, false, 120)).is_none());

        // 2. NeedsAction, Degraded, Queued, Running (with CPU fallback & extra_jobs), Completed (show_completed), Failed.
        let cases: &[(&str, serde_json::Value, PromptStateKind, bool)] = &[
            (
                "failed",
                serde_json::json!({
                    "job_id": "101", "scheduler_state": "FAILED", "terminal": true,
                    "ended_in_failure": true, "attention": "action_required", "seen": false
                }),
                PromptStateKind::Failed,
                false,
            ),
            (
                "needs_action",
                serde_json::json!({
                    "job_id": "102", "scheduler_state": "RUNNING", "terminal": false,
                    "attention": "action_required", "freshness": "live"
                }),
                PromptStateKind::NeedsAction,
                false,
            ),
            (
                "degraded",
                serde_json::json!({
                    "job_id": "103", "scheduler_state": "RUNNING", "terminal": false,
                    "attention": "degraded", "freshness": "offline"
                }),
                PromptStateKind::Degraded,
                false,
            ),
            (
                "queued",
                serde_json::json!({
                    "job_id": "104", "scheduler_state": "PENDING", "terminal": false,
                    "attention": "healthy", "freshness": "live"
                }),
                PromptStateKind::Queued,
                false,
            ),
            (
                "running_cpu",
                serde_json::json!({
                    "job_id": "105", "scheduler_state": "RUNNING", "terminal": false,
                    "attention": "healthy", "freshness": "live",
                    "telemetry": { "cpu_util_pct": 64.5 },
                    "remote": "alice@gpu-cluster.edu",
                    "observed_at_unix": now - 250
                }),
                PromptStateKind::Running,
                false,
            ),
            (
                "completed",
                serde_json::json!({
                    "job_id": "106", "scheduler_state": "COMPLETED", "terminal": true,
                    "attention": "completed", "freshness": "live", "seen": true
                }),
                PromptStateKind::Completed,
                true,
            ),
        ];

        for (label, job_json, expected_kind, show_completed) in cases {
            let dir = tmp.path().join(format!("bar-{label}"));
            write_bar(
                &dir,
                serde_json::json!({
                    "schema_version": 1,
                    "generated_at_unix": now - 10,
                    "poll_interval_seconds": 30,
                    "fleet_freshness": "live",
                    "active_jobs": 3,
                    "failed_unseen_jobs": 1,
                    "total_jobs": 5,
                    "jobs": [job_json],
                    "sessions": []
                }),
            );
            let out = load_bar_prompt(&cwd, now, &opts_for(dir.clone(), *show_completed, 1800))
                .unwrap_or_else(|| panic!("expected Some for {label}"));
            assert_eq!(out.state, *expected_kind, "case {label}");
            if *label == "running_cpu" {
                assert_eq!(out.cpu_util_pct, Some(64.5));
                assert_eq!(out.gpu_util_pct, None);
                assert_eq!(out.cluster.as_deref(), Some("gpu-cluster.edu"));
                assert!(
                    out.stale,
                    "observed_at_unix older than stale floor should mark stale"
                );
                assert_eq!(out.freshness.as_deref(), Some("stale"));
                assert_eq!(out.extra_jobs, 3);
            }
            if *label == "completed" {
                assert_eq!(out.extra_jobs, 4);
                // With show_completed=false, completed job is hidden.
                assert!(load_bar_prompt(&cwd, now, &opts_for(dir, false, 1800)).is_none());
            }
            if *label == "degraded" {
                assert!(out.stale);
                assert_eq!(out.freshness.as_deref(), Some("offline"));
            }
        }

        // 3. AuthRequired fallback when no relevant jobs exist and a session requires 2FA.
        let auth_dir = tmp.path().join("bar-auth");
        write_bar(
            &auth_dir,
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": now - 20,
                "poll_interval_seconds": 30,
                "fleet_freshness": "auth_required",
                "jobs": [],
                "sessions": [{
                    "profile": "",
                    "login_host": "bob@login.hpc.org",
                    "freshness": "auth_required"
                }]
            }),
        );
        let auth_out = load_bar_prompt(&cwd, now, &opts_for(auth_dir, false, 1800))
            .expect("auth_required session should surface");
        assert_eq!(auth_out.state, PromptStateKind::AuthRequired);
        assert_eq!(auth_out.cluster.as_deref(), Some("login.hpc.org"));
        assert!(auth_out.stale);
        assert_eq!(auth_out.freshness.as_deref(), Some("auth_required"));
    }

    #[test]
    fn read_tail_string_parse_tail_f64_and_load_local_prompt_edge_cases() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();

        // read_tail_string: missing -> None, short -> full, long -> drops partial first line.
        assert!(read_tail_string(&root.join("missing"), 64).is_none());
        let short = root.join("short.txt");
        fs::write(&short, "line1\nline2\n").expect("short");
        assert_eq!(
            read_tail_string(&short, 64).as_deref(),
            Some("line1\nline2\n")
        );
        let long = root.join("long.txt");
        fs::write(&long, "aaaaaaaaaa\nbbbbbbbbbb\ncccc\n").expect("long");
        assert_eq!(read_tail_string(&long, 15).as_deref(), Some("cccc\n"));

        // parse_tail_f64: numbers, trimmed strings, negatives, NaN, invalid types.
        assert_eq!(parse_tail_f64(Some(&serde_json::json!(42.5))), Some(42.5));
        assert_eq!(parse_tail_f64(Some(&serde_json::json!(-1.0))), None);
        assert_eq!(
            parse_tail_f64(Some(&serde_json::json!(" 88.2 "))),
            Some(88.2)
        );
        assert_eq!(parse_tail_f64(Some(&serde_json::json!("-0.5"))), None);
        assert_eq!(parse_tail_f64(Some(&serde_json::json!("NaN"))), None);
        assert_eq!(parse_tail_f64(Some(&serde_json::json!("not-a-num"))), None);
        assert_eq!(parse_tail_f64(Some(&serde_json::json!(true))), None);
        assert_eq!(parse_tail_f64(None), None);

        // load_local_prompt: degraded running job + cpu.jsonl fallback + phase tracking.
        let proj = root.join("local-degraded");
        let job_dir = proj.join(".hpc-compose/71234");
        fs::create_dir_all(job_dir.join("metrics")).expect("metrics dir");
        let compose = proj.join("compose.yaml");
        fs::write(
            &compose,
            "name: local-deg\nservices:\n  app:\n    image: alpine\n",
        )
        .expect("compose");
        fs::write(
            proj.join(".hpc-compose/latest.json"),
            serde_json::json!({
                "schema_version": 3,
                "backend": "slurm",
                "kind": "main",
                "job_id": "71234",
                "submitted_at": 1_700_000_000u64,
                "compose_file": compose,
                "submit_dir": proj,
                "script_path": proj.join("hpc-compose.sbatch"),
                "cache_dir": root.join("cache"),
                "batch_log": job_dir.join("batch.out"),
                "service_logs": {}
            })
            .to_string(),
        )
        .expect("latest.json");
        fs::write(
            job_dir.join("state.json"),
            serde_json::json!({
                "job_status": "RUNNING",
                "job_started_at": 1_700_000_010u64,
                "services": [{ "service_name": "worker", "last_exit_code": 1 }]
            })
            .to_string(),
        )
        .expect("state.json");
        fs::write(
            job_dir.join("metrics/cpu.jsonl"),
            "{\"ts\":1700000050,\"cpu_util_pct\":\"55.0\"}\n",
        )
        .expect("cpu.jsonl");
        fs::write(
            job_dir.join("events.jsonl"),
            "{\"kind\":\"phase.entered\",\"phase\":\"eval\"}\n",
        )
        .expect("events.jsonl");

        let opts = PromptOptions {
            compose_file: Some(compose),
            format: PromptFormat::Text,
            source: PromptSource::Local,
            bar_state_dir: None,
            show_completed: false,
            ascii: false,
            max_age_seconds: 1800,
        };
        let out = load_local_prompt(&proj, 1_700_000_100, &opts).expect("local prompt");
        assert_eq!(out.state, PromptStateKind::Degraded);
        assert_eq!(out.cpu_util_pct, Some(55.0));
        assert_eq!(out.active_phase.as_deref(), Some("eval"));
        assert!(out.failed);
    }

    #[test]
    fn render_prompt_segment_covers_all_formats_ascii_modes_states_and_stale_tags() {
        assert_eq!(
            render_prompt_segment(&PromptOutput::idle(), PromptFormat::Text, false),
            None
        );
        assert_eq!(format_short_prompt_age(45), "45s");
        assert_eq!(format_short_prompt_age(125), "2m");
        assert_eq!(format_short_prompt_age(7200), "2h");
        assert_eq!(format_short_prompt_age(200_000), "2d");

        let states = [
            PromptStateKind::Failed,
            PromptStateKind::NeedsAction,
            PromptStateKind::Degraded,
            PromptStateKind::Running,
            PromptStateKind::Queued,
            PromptStateKind::Completed,
            PromptStateKind::AuthRequired,
        ];
        let formats = [
            PromptFormat::Text,
            PromptFormat::Starship,
            PromptFormat::Tmux,
            PromptFormat::Json,
        ];

        for state in states {
            for ascii in [false, true] {
                for stale in [false, true] {
                    let mut out = PromptOutput::idle();
                    out.active = true;
                    out.state = state;
                    out.stale = stale;
                    out.job_id = Some("42".to_string());
                    out.cluster = Some("cluster-a".to_string());
                    out.elapsed_seconds = Some(90);
                    out.extra_jobs = 2;
                    if state == PromptStateKind::Running {
                        out.cpu_util_pct = Some(50.0);
                        out.active_phase = Some("train".to_string());
                    }
                    if stale {
                        out.freshness = Some(match state {
                            PromptStateKind::AuthRequired => "auth_required".to_string(),
                            PromptStateKind::Degraded => "offline".to_string(),
                            _ => "stale".to_string(),
                        });
                        out.age_seconds = if state == PromptStateKind::Running {
                            Some(300)
                        } else {
                            None
                        };
                    }
                    for format in formats {
                        let rendered = render_prompt_segment(&out, format, ascii)
                            .expect("active state must render");
                        assert!(!rendered.is_empty());
                        if format == PromptFormat::Tmux {
                            assert!(
                                rendered.starts_with("#[fg=") && rendered.ends_with("#[default]")
                            );
                            if state != PromptStateKind::AuthRequired {
                                assert!(rendered.contains("##42"), "tmux escapes #: {rendered}");
                            }
                        }
                        if ascii && state == PromptStateKind::AuthRequired {
                            assert!(rendered.contains("K 2FA cluster-a"), "{rendered}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn prompt_helpers_and_local_bar_edge_cases_cover_fallbacks_and_caps() {
        let tmp = tempfile::tempdir().expect("tmpdir");

        // 1. read_bounded_regular_file rejects directories, oversized files, and symlinks;
        //    read_tail_string rejects directories.
        assert!(read_bounded_regular_file(tmp.path(), 64).is_none());
        let big = tmp.path().join("big.txt");
        fs::write(&big, "1234567890").expect("write big");
        assert!(read_bounded_regular_file(&big, 5).is_none());
        assert!(read_tail_string(tmp.path(), 64).is_none());

        // 2. sanitize_prompt_token collapses control whitespace and repeated spaces.
        assert_eq!(
            sanitize_prompt_token("  foo\tbar\nbaz   qux\r\n"),
            "foo bar baz qux"
        );

        // 3. parse_tail_timestamp accepts numeric unix strings.
        assert_eq!(
            parse_tail_timestamp(Some("1700000123"), None),
            Some(1_700_000_123)
        );

        // 4. GPU/CPU/events tail readers tolerate blank lines, malformed JSON, phase exit,
        //    job.finished, and unknown event kinds.
        let gpu_file = tmp.path().join("gpu.jsonl");
        fs::write(&gpu_file, "\n  \n{\"ts\":100,\"utilization_gpu\":50}\n\n").expect("write gpu");
        assert_eq!(read_latest_gpu_util_pct(&gpu_file), Some((100, 50.0)));

        let cpu_file = tmp.path().join("cpu.jsonl");
        fs::write(&cpu_file, "\n  \n{\"ts\":200,\"cpu_util_pct\":42.5}\n\n").expect("write cpu");
        assert_eq!(read_latest_cpu_util_pct(&cpu_file), Some((200, 42.5)));

        let events_file = tmp.path().join("events.jsonl");
        fs::write(
            &events_file,
            concat!(
                "\n",
                "not-json\n",
                "{\"kind\":\"phase.entered\",\"phase\":\"prep\"}\n",
                "{\"kind\":\"phase.exited\",\"phase\":\"prep\"}\n",
                "{\"kind\":\"phase.entered\",\"phase\":\"train\"}\n",
                "{\"kind\":\"custom.note\",\"phase\":\"ignored\"}\n",
                "{\"kind\":\"job.finished\"}\n",
            ),
        )
        .expect("write events");
        assert_eq!(read_active_phase(&events_file), None);

        // 5. bar_job_rank fallback arms for unknown attention values + bar_job_relevant blank job_id.
        assert!(!bar_job_relevant(&CachedBarJob::default(), true));
        let running_unknown = CachedBarJob {
            job_id: "1".into(),
            attention: "mystery".into(),
            terminal: false,
            ..Default::default()
        };
        let failed_unknown = CachedBarJob {
            job_id: "2".into(),
            attention: "mystery".into(),
            terminal: true,
            ended_in_failure: Some(true),
            seen: true,
            ..Default::default()
        };
        let done_unknown = CachedBarJob {
            job_id: "3".into(),
            attention: "mystery".into(),
            terminal: true,
            ended_in_failure: Some(false),
            seen: true,
            ..Default::default()
        };
        assert_eq!(bar_job_rank(&running_unknown), 2);
        assert_eq!(bar_job_rank(&failed_unknown), 1);
        assert_eq!(bar_job_rank(&done_unknown), 0);

        // 6. Oversized snapshot.json (>8 MiB) warns and returns None (sparse file, zero blocks).
        let oversized_bar = tmp.path().join("oversized-bar");
        fs::create_dir_all(&oversized_bar).expect("mkdir bar");
        let sparse = File::create(oversized_bar.join(BAR_SNAPSHOT_FILE)).expect("create sparse");
        sparse
            .set_len(MAX_BAR_SNAPSHOT_FALLBACK_BYTES + 1)
            .expect("set_len");
        assert!(read_bar_cached_state(&oversized_bar).is_none());

        // 7. Local state.json default status labels (FAILED/COMPLETED/RUNNING), mtime freshness,
        //    and stale queued job without state.json.
        let local_root = tmp.path().join("local-job");
        write_local_job(&local_root, "7001", true, false);
        let state_path = local_root.join(".hpc-compose/7001/state.json");
        let base_opts = PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Local,
            bar_state_dir: None,
            show_completed: true,
            ascii: false,
            max_age_seconds: 1800,
        };

        // Running without job_status -> defaults to "RUNNING", mtime updates activity timestamp.
        let now = unix_timestamp_now() + 10;
        fs::write(
            &state_path,
            r#"{"job_started_at":1700000010,"services":[]}"#,
        )
        .expect("write running state");
        let running_out = build_prompt_output(&local_root, now, &base_opts);
        assert!(running_out.active);
        assert_eq!(running_out.scheduler_state.as_deref(), Some("RUNNING"));

        // Failed terminal without job_status -> defaults to "FAILED".
        fs::write(
            &state_path,
            format!(
                r#"{{"job_started_at":1700000010,"job_finished_at":{now},"job_exit_code":1,"services":[]}}"#
            ),
        )
        .expect("write failed state");
        let failed_out = build_prompt_output(&local_root, now, &base_opts);
        assert_eq!(failed_out.state, PromptStateKind::Failed);
        assert_eq!(failed_out.scheduler_state.as_deref(), Some("FAILED"));

        // Completed terminal without job_status -> defaults to "COMPLETED".
        fs::write(
            &state_path,
            format!(
                r#"{{"job_started_at":1700000010,"job_finished_at":{now},"job_exit_code":0,"services":[]}}"#
            ),
        )
        .expect("write completed state");
        let done_out = build_prompt_output(&local_root, now, &base_opts);
        assert_eq!(done_out.state, PromptStateKind::Completed);
        assert_eq!(done_out.scheduler_state.as_deref(), Some("COMPLETED"));

        // Missing state.json + submitted_at older than max_age_seconds -> idle.
        fs::remove_file(&state_path).expect("rm state");
        let stale_queued = build_prompt_output(&local_root, 1_700_010_000, &base_opts);
        assert!(!stale_queued.active);

        // 8. render_prompt_segment edge branches: active Idle -> None, AuthRequired without cluster,
        //    Running without job_id, and Starship with ColorPolicy::Never / Always.
        let mut active_idle = PromptOutput::idle();
        active_idle.active = true;
        assert_eq!(
            render_prompt_segment(&active_idle, PromptFormat::Text, false),
            None
        );

        let mut auth_no_cluster = PromptOutput::idle();
        auth_no_cluster.active = true;
        auth_no_cluster.state = PromptStateKind::AuthRequired;
        assert_eq!(
            render_prompt_segment(&auth_no_cluster, PromptFormat::Text, true).as_deref(),
            Some("K 2FA login")
        );

        let mut no_job_id = PromptOutput::idle();
        no_job_id.active = true;
        no_job_id.state = PromptStateKind::Running;
        assert_eq!(
            render_prompt_segment(&no_job_id, PromptFormat::Text, true).as_deref(),
            Some("* RUNNING")
        );

        let plain_starship = crate::term::with_test_color_policy(ColorPolicy::Never, || {
            render_prompt_segment(&no_job_id, PromptFormat::Starship, true)
        });
        assert_eq!(plain_starship.as_deref(), Some("* RUNNING"));
        let colored_starship = crate::term::with_test_color_policy(ColorPolicy::Always, || {
            render_prompt_segment(&no_job_id, PromptFormat::Starship, true)
        });
        assert_eq!(
            colored_starship.as_deref(),
            Some("\x1b[32m* RUNNING\x1b[0m")
        );

        // 9. prompt() entrypoint in Json and Text formats using isolated bar_state_dir.
        let bar_dir = tmp.path().join("bar-entry");
        fs::create_dir_all(&bar_dir).expect("mkdir bar entry");
        let bar_now = unix_timestamp_now();
        fs::write(
            bar_dir.join(BAR_PROMPT_DIGEST_FILE),
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": bar_now,
                "poll_interval_seconds": 30,
                "jobs": [{
                    "job_id": "8801",
                    "scheduler_state": "RUNNING",
                    "terminal": false,
                    "attention": "healthy"
                }]
            })
            .to_string(),
        )
        .expect("write digest");
        prompt(PromptOptions {
            compose_file: None,
            format: PromptFormat::Json,
            source: PromptSource::Bar,
            bar_state_dir: Some(bar_dir.clone()),
            show_completed: false,
            ascii: true,
            max_age_seconds: 1800,
        })
        .expect("prompt json");
        prompt(PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Bar,
            bar_state_dir: Some(bar_dir),
            show_completed: false,
            ascii: true,
            max_age_seconds: 1800,
        })
        .expect("prompt text");
    }

    #[test]
    fn resolve_bar_state_dir_respects_env_xdg_and_home_precedence() {
        struct EnvRestore {
            bar: Option<std::ffi::OsString>,
            xdg: Option<std::ffi::OsString>,
            home: Option<std::ffi::OsString>,
        }
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match self.bar.take() {
                        Some(v) => env::set_var(BAR_STATE_DIR_ENV, v),
                        None => env::remove_var(BAR_STATE_DIR_ENV),
                    }
                    match self.xdg.take() {
                        Some(v) => env::set_var("XDG_STATE_HOME", v),
                        None => env::remove_var("XDG_STATE_HOME"),
                    }
                    match self.home.take() {
                        Some(v) => env::set_var("HOME", v),
                        None => env::remove_var("HOME"),
                    }
                }
            }
        }

        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = EnvRestore {
            bar: env::var_os(BAR_STATE_DIR_ENV),
            xdg: env::var_os("XDG_STATE_HOME"),
            home: env::var_os("HOME"),
        };

        // SAFETY: serialized via `env_lock()`.
        unsafe {
            env::set_var(BAR_STATE_DIR_ENV, "/custom/bar-state");
            env::set_var("XDG_STATE_HOME", "/custom/xdg");
            env::set_var("HOME", "/custom/home");
        }
        assert_eq!(
            resolve_bar_state_dir(None),
            Some(PathBuf::from("/custom/bar-state"))
        );

        // SAFETY: serialized via `env_lock()`.
        unsafe {
            env::remove_var(BAR_STATE_DIR_ENV);
        }
        assert_eq!(
            resolve_bar_state_dir(None),
            Some(PathBuf::from("/custom/xdg/hpc-compose-bar"))
        );

        // SAFETY: serialized via `env_lock()`.
        unsafe {
            env::remove_var("XDG_STATE_HOME");
        }
        assert_eq!(
            resolve_bar_state_dir(None),
            Some(PathBuf::from("/custom/home/.local/state/hpc-compose-bar"))
        );
    }
}
