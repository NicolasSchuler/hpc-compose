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
use hpc_compose::job::repository::{SubmissionRecord, latest_record_path_for};
use serde::Deserialize;

use crate::output::contract::{PromptOutput, PromptStateKind};
use crate::term::current_color_policy;
use crate::time_util::{format_duration_human, unix_timestamp_now};
use crate::tracked_paths;

const BAR_STATE_DIR_ENV: &str = "HPC_COMPOSE_BAR_STATE_DIR";
const MAX_ANCESTOR_SCAN_DEPTH: usize = 12;
const MAX_JSON_READ_BYTES: u64 = 1024 * 1024;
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
    generated_at_unix: u64,
    #[serde(default)]
    poll_interval_seconds: u64,
    #[serde(default)]
    fleet_freshness: String,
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
    attention: String,
    #[serde(default)]
    freshness: String,
    #[serde(default)]
    active_phase: Option<String>,
    #[serde(default)]
    wall_elapsed_seconds: Option<u64>,
    #[serde(default)]
    gpu_util_pct: Option<f64>,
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

fn bounded_meta_child(canonical_meta: &Path, relative: &Path) -> Option<PathBuf> {
    let candidate = canonical_meta.join(relative);
    let sym = fs::symlink_metadata(&candidate).ok()?;
    if !sym.file_type().is_file() {
        return None;
    }
    let canonical = candidate.canonicalize().ok()?;
    canonical.starts_with(canonical_meta).then_some(canonical)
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
    let canonical_meta = record_path.parent()?.canonicalize().ok()?;
    let job_rel = PathBuf::from(&record.job_id);
    let state_path = bounded_meta_child(&canonical_meta, &job_rel.join("state.json"));
    let state: Option<ServiceRuntimeStateFile> = state_path
        .as_deref()
        .and_then(|p| read_bounded_regular_file(p, MAX_JSON_READ_BYTES))
        .and_then(|s| serde_json::from_str(&s).ok());
    let state_mtime = state_path.as_deref().and_then(file_mtime_unix);

    let gpu_path = bounded_meta_child(&canonical_meta, &job_rel.join("metrics/gpu.jsonl"));
    let cpu_path = bounded_meta_child(&canonical_meta, &job_rel.join("metrics/cpu.jsonl"));
    let events_path = bounded_meta_child(&canonical_meta, &job_rel.join("events.jsonl"));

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
            || status_raw.is_some_and(|s| {
                matches!(
                    s.to_ascii_uppercase().as_str(),
                    "COMPLETED"
                        | "FAILED"
                        | "CANCELLED"
                        | "TIMEOUT"
                        | "OUT_OF_MEMORY"
                        | "NODE_FAIL"
                        | "BOOT_FAIL"
                        | "PREEMPTED"
                        | "DEADLINE"
                )
            });
        let failed = state.job_exit_code.is_some_and(|code| code != 0)
            || any_svc_failed
            || status_raw.is_some_and(|s| {
                matches!(
                    s.to_ascii_uppercase().as_str(),
                    "FAILED" | "TIMEOUT" | "OUT_OF_MEMORY" | "NODE_FAIL" | "BOOT_FAIL" | "DEADLINE"
                )
            });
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

fn bar_job_rank(job: &CachedBarJob) -> u8 {
    match job.attention.as_str() {
        "action_required" => 5,
        "degraded" => 4,
        "progressing" => 3,
        "healthy" => 2,
        "completed" => 1,
        _ => {
            if !job.terminal {
                2
            } else {
                0
            }
        }
    }
}

fn bar_job_is_queued(job: &CachedBarJob) -> bool {
    !job.terminal
        && matches!(
            job.scheduler_state
                .split_whitespace()
                .next()
                .unwrap_or("")
                .to_ascii_uppercase()
                .as_str(),
            "PENDING" | "PD" | "CONFIGURING" | "CF" | "RESIZING"
        )
}

fn bar_job_is_failed(job: &CachedBarJob) -> bool {
    job.attention == "action_required"
        || (job.terminal
            && !matches!(
                job.scheduler_state
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_ascii_uppercase()
                    .as_str(),
                "COMPLETED" | "CD" | "CANCELLED" | "CA"
            ))
}

fn bar_job_relevant(job: &CachedBarJob, show_completed: bool) -> bool {
    if job.job_id.trim().is_empty() {
        return false;
    }
    if !job.terminal {
        return true;
    }
    if bar_job_is_failed(job) && !job.seen {
        return true;
    }
    show_completed
}

fn load_bar_prompt(cwd: &Path, now: u64, options: &PromptOptions) -> Option<PromptOutput> {
    let state_dir = resolve_bar_state_dir(options.bar_state_dir.as_deref())?;
    let snapshot_path = state_dir.join("snapshot.json");
    let raw = read_bounded_regular_file(&snapshot_path, MAX_JSON_READ_BYTES)?;
    let snap: CachedBarSnapshot = serde_json::from_str(&raw).ok()?;

    let age_seconds = now.saturating_sub(snap.generated_at_unix);
    if options.max_age_seconds > 0
        && (snap.generated_at_unix == 0 || age_seconds > options.max_age_seconds)
    {
        return None;
    }

    let stale_threshold = snap
        .poll_interval_seconds
        .saturating_mul(3)
        .max(DEFAULT_STALE_FLOOR_SECONDS);
    let snapshot_stale = (snap.generated_at_unix == 0 || age_seconds > stale_threshold)
        || matches!(snap.fleet_freshness.as_str(), "stale" | "offline");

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
        let failed = bar_job_is_failed(best);
        let kind = if failed {
            PromptStateKind::Failed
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
            best.telemetry
                .as_ref()
                .and_then(|t| t.cpu_util_pct)
                .filter(|v| v.is_finite())
        } else {
            None
        };
        let stale = snapshot_stale || matches!(best.freshness.as_str(), "stale" | "offline");
        let extra_jobs = relevant.len().saturating_sub(1);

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
        out.stale = snapshot_stale;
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
            PromptStateKind::Running | PromptStateKind::Degraded => {
                if out.state == PromptStateKind::Degraded {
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
            parts.push("(stale)".to_string());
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

        // Stale snapshot (400s old > 180s floor) flips glyph to hollow ○ and tags (stale).
        let stale_out = build_prompt_output(Path::new("/work/vllm"), 1_700_000_900, &opts);
        assert!(stale_out.stale);
        assert_eq!(
            render_prompt_segment(&stale_out, PromptFormat::Text, false).as_deref(),
            Some("○ #9901 91% GPU 10m (stale) (+1)")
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
}
