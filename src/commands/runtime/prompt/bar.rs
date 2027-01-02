//! `hpc-compose-bar` cached digest (`prompt.json` / `snapshot.json`) prompt
//! loader and job prioritization rules.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use crate::cli::PromptFormat;
use crate::output::contract::{PromptOutput, PromptStateKind};

use super::render::render_prompt_segment;
use super::{
    CachedBarJob, CachedBarSnapshot, PromptOptions, read_bounded_regular_file,
    sanitize_optional_token, scheduler_state_word, strip_remote_user,
    terminal_scheduler_state_is_failure,
};

pub(super) const BAR_STATE_DIR_ENV: &str = "HPC_COMPOSE_BAR_STATE_DIR";
pub(super) const BAR_PROMPT_DIGEST_FILE: &str = "prompt.json";
pub(super) const BAR_SNAPSHOT_FILE: &str = "snapshot.json";
const MAX_PROMPT_DIGEST_BYTES: u64 = 256 * 1024;
pub(super) const MAX_BAR_SNAPSHOT_FALLBACK_BYTES: u64 = 8 * 1024 * 1024;
const DEFAULT_STALE_FLOOR_SECONDS: u64 = 180;

pub(super) fn resolve_bar_state_dir(explicit: Option<&Path>) -> Option<PathBuf> {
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

pub(super) fn bar_job_rank(job: &CachedBarJob) -> u8 {
    // Unseen terminal failures always outrank running jobs.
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

pub(super) fn bar_job_relevant(job: &CachedBarJob, show_completed: bool) -> bool {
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

pub(super) fn read_bar_cached_state(state_dir: &Path) -> Option<CachedBarSnapshot> {
    // Prefer the compact `prompt.json` digest written by `hpc-compose-bar`.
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

pub(super) fn load_bar_prompt(
    cwd: &Path,
    now: u64,
    options: &PromptOptions,
) -> Option<PromptOutput> {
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
