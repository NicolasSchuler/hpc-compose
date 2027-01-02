//! Ultra-fast, strictly local, read-only shell prompt / Starship / tmux segment
//! (`hpc-compose prompt`).
//!
//! Never spawns SSH, `squeue`, `sacct`, or `sstat`. Reads only:
//! 1. Local `.hpc-compose/latest.json` (by walking up from `cwd`, or explicit `-f`),
//!    its `state.json`, and bounded trailing bytes of `metrics/gpu.jsonl`,
//!    `metrics/cpu.jsonl`, and `events.jsonl`.
//! 2. `hpc-compose-bar`'s cached `prompt.json` / `snapshot.json` under
//!    `--bar-state-dir`, `$HPC_COMPOSE_BAR_STATE_DIR`,
//!    `$XDG_STATE_HOME/hpc-compose-bar`, or `~/.local/state/hpc-compose-bar`.

mod bar;
mod local;
mod render;
mod tail;

#[cfg(test)]
mod tests;

use std::env;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::Deserialize;

use crate::cli::{PromptFormat, PromptSource};
use crate::output::contract::PromptOutput;
use crate::time_util::unix_timestamp_now;

pub(crate) use render::render_prompt_segment;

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
        local::load_local_prompt(cwd, now, options)
    } else {
        None
    };

    if let Some(local) = local_candidate.as_ref()
        && (local.active || options.source == PromptSource::Local)
    {
        return local.clone();
    }

    if matches!(options.source, PromptSource::Auto | PromptSource::Bar)
        && let Some(bar) = bar::load_bar_prompt(cwd, now, options)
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
