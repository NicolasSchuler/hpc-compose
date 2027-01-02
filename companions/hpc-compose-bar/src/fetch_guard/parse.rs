//! Typed normalization from `hpc-compose jobs list --with-status --format json`
//! wire DTOs into sanitized [`JobCardSnapshot`] cards and [`PolledJobCard`]
//! ownership metadata.

use std::path::{Component, Path, PathBuf};

use anyhow::Result;
use serde_json::Value as JsonValue;

use crate::config::TrackedProject;
use crate::keys::JobCardKey;
use crate::process::PollError;
use crate::sanitize::{
    middle_ellipsis, sanitize_remote_text, validate_job_id, validate_safe_ident,
};
use crate::shell::{mapped_compose_file, resolved_fix_command};
use crate::snapshot::{
    GPU_UTIL_HISTORY_MAX, JobCardSnapshot, PATTERN_FINDINGS_MAX, PatternFindingBrief,
    PostMortemEventRow, PostMortemSnapshot, SeenState, ServiceBrief, TelemetryBrief, cluster_label,
    format_exit_status, job_actions, map_wire_attention, map_wire_freshness,
    plain_failure_headline,
};

use super::next_command::safe_next_command;
use super::wire::{
    WireFailure, WireFirstFailure, WireJobEntry, WirePatternFinding, WireServiceRow, WireTelemetry,
    WireTimelineRow,
};

/// Specificity rank describing how closely a tracked project owns a job card
/// returned by `hpc-compose jobs list`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ProjectMatchRank {
    /// Entry carries no paths to compare against the tracked project.
    Unverified = 0,
    /// Job's Compose file lies elsewhere under the tracked project root.
    Root = 1,
    /// Job's Compose file lies in the same directory as the project's Compose file.
    Directory = 2,
    /// Job's Compose file matches the project's configured Compose file exactly.
    File = 3,
}

/// Internal poll wrapper pairing a persisted [`JobCardSnapshot`] with
/// poll-only ownership metadata (`match_rank`, `carried_forward`) that is
/// never written to `snapshot.json`.
#[derive(Debug, Clone)]
pub(super) struct PolledJobCard {
    pub(super) card: JobCardSnapshot,
    pub(super) match_rank: ProjectMatchRank,
    pub(super) carried_forward: bool,
}

/// Unmet dependencies kept per service (`services[].waiting_on`).
const WAITING_ON_MAX: usize = 8;
/// Characters kept of a finding's `title` and `short_summary`, which share
/// the one-line insight row.
pub(super) const FINDING_LINE_MAX_CHARS: usize = 60;
/// Characters kept of a finding's `summary`.
pub(super) const FINDING_SUMMARY_MAX_CHARS: usize = 400;
/// Newest verbatim `failure.event_chain` lines kept per job.
const EVENT_CHAIN_MAX: usize = 8;
/// Outcome of a fallback post-mortem for a job that is still running: its
/// scheduler state (`RUNNING`) is not the outcome of the service failure.
const LIVE_FAILURE_OUTCOME: &str = "service failed · job still running";

fn positive_u64(val: Option<u64>) -> Option<u64> {
    val.filter(|&n| n > 0)
}

fn gpu_count(val: Option<u64>) -> Option<u32> {
    positive_u64(val).and_then(|n| u32::try_from(n).ok())
}

fn clean_text(raw: Option<&str>) -> Option<String> {
    raw.map(sanitize_remote_text).filter(|s| !s.is_empty())
}

fn first_clean_text(primary: Option<&str>, fallback: Option<&str>) -> Option<String> {
    clean_text(primary).or_else(|| clean_text(fallback))
}

fn parse_services(rows: &[WireServiceRow]) -> Vec<ServiceBrief> {
    rows.iter()
        .filter_map(|row| {
            let name = first_clean_text(row.name.as_deref(), row.service_name.as_deref())?;
            let status = clean_text(row.status.as_deref())
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_else(|| "unknown".to_string());
            let ready = row.ready.or(row.healthy).unwrap_or(status == "ready");
            let depends_on = row
                .depends_on
                .iter()
                .map(|dep| sanitize_remote_text(dep))
                .collect();
            let waiting_on = row
                .waiting_on
                .iter()
                .map(|name| sanitize_remote_text(name))
                .filter(|name| !name.is_empty())
                .take(WAITING_ON_MAX)
                .collect();
            Some(ServiceBrief {
                name,
                ready,
                readiness_label: clean_text(row.readiness_label.as_deref()),
                node: first_clean_text(row.node.as_deref(), row.nodelist.as_deref()),
                depends_on,
                restarts: row
                    .restarts
                    .or(row.restart_count)
                    .map_or(0, |n| u32::try_from(n).unwrap_or(u32::MAX)),
                exit_code: row.exit_code.or(row.last_exit_code),
                completes_job: row.completes_job.unwrap_or(false),
                // A negative share is no reading; one above 100 % is capped.
                gpu_util_pct: row
                    .gpu_util_pct
                    .filter(|&pct| pct >= 0.0)
                    .map(|pct| pct.min(100.0)),
                gpu_count: gpu_count(row.gpu_count),
                waiting_on,
                status,
            })
        })
        .collect()
}

/// Whether `value` is a finding identifier or severity: `^[a-z0-9_]+$`, at
/// most 64 characters.
fn is_finding_ident(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn finding_text(raw: Option<&str>, max_chars: usize) -> String {
    raw.map(|text| middle_ellipsis(text, max_chars, false))
        .unwrap_or_default()
}

/// Maps wire `pattern_findings` into the [`PATTERN_FINDINGS_MAX`] most severe
/// findings, preserving payload order among equals. Findings whose `id` or
/// `severity` is not a plain identifier, or that carry no text, are dropped.
fn map_pattern_findings(rows: &[WirePatternFinding]) -> Vec<PatternFindingBrief> {
    let mut findings: Vec<PatternFindingBrief> = rows
        .iter()
        .filter_map(|row| {
            let id = row
                .id
                .as_deref()
                .filter(|v| is_finding_ident(v))?
                .to_string();
            let severity = row
                .severity
                .as_deref()
                .filter(|v| is_finding_ident(v))?
                .to_string();
            let finding = PatternFindingBrief {
                id,
                severity,
                title: finding_text(row.title.as_deref(), FINDING_LINE_MAX_CHARS),
                short_summary: finding_text(row.short_summary.as_deref(), FINDING_LINE_MAX_CHARS),
                summary: finding_text(row.summary.as_deref(), FINDING_SUMMARY_MAX_CHARS),
            };
            (!finding.headline().is_empty()).then_some(finding)
        })
        .collect();
    // Stable, so payload order is kept within one severity.
    findings.sort_by_key(PatternFindingBrief::severity_rank);
    findings.truncate(PATTERN_FINDINGS_MAX);
    findings
}

#[cfg(test)]
pub(super) fn parse_pattern_findings(telemetry: &JsonValue) -> Vec<PatternFindingBrief> {
    serde_json::from_value::<WireTelemetry>(telemetry.clone())
        .map(|t| map_pattern_findings(&t.pattern_findings))
        .unwrap_or_default()
}

fn map_util_history(samples: &[Option<f64>]) -> Vec<Option<u8>> {
    let skip = samples.len().saturating_sub(GPU_UTIL_HISTORY_MAX);
    samples
        .iter()
        .skip(skip)
        .map(|sample| sample.map(|pct| pct.clamp(0.0, 100.0).round() as u8))
        .collect()
}

fn parse_telemetry(t: &WireTelemetry) -> TelemetryBrief {
    TelemetryBrief {
        gpu_util_pct: t.gpu_util_pct,
        vram_used_gib: t
            .vram_used_gib
            .or_else(|| t.vram_used_mib.map(|m| m / 1024.0)),
        vram_total_gib: t
            .vram_total_gib
            .or_else(|| t.vram_total_mib.map(|m| m / 1024.0)),
        power_w: t.power_w,
        power_limit_w: t.power_limit_w,
        cpu_util_pct: t.cpu_util_pct,
        gpu_util_history: map_util_history(&t.gpu_util_history),
        telemetry_uptime_pct: t.telemetry_uptime_pct,
        gpu_count: gpu_count(t.gpu_count),
        history_interval_seconds: positive_u64(t.history_interval_seconds),
        history_end_unix: positive_u64(t.history_end_unix),
        cpu_util_history: map_util_history(&t.cpu_util_history),
        pattern_findings: map_pattern_findings(&t.pattern_findings),
        pattern_window_seconds: positive_u64(t.pattern_window_seconds),
        gpu_sampled_at_unix: positive_u64(t.gpu_sampled_at_unix),
        cpu_sampled_at_unix: positive_u64(t.cpu_sampled_at_unix),
    }
}

fn failure_outcome(scheduler_state: &str, exit_code: Option<i32>, signal: Option<&str>) -> String {
    match (exit_code, signal) {
        (Some(code), _) => format!("{scheduler_state} · {}", format_exit_status(code)),
        (None, Some(signal)) => format!("{scheduler_state} · {signal}"),
        (None, None) => scheduler_state.to_string(),
    }
}

/// The first failing service as a timeline row: the checked-in
/// `attention.first_failure` (which carries its timestamp) when present,
/// otherwise the `failure` object's `first_failure_service`/`_node` with the job
/// exit code and an unknown (`0`) timestamp rather than an invented one.
fn first_failure_row(
    first: Option<&WireFirstFailure>,
    failure: Option<&WireFailure>,
) -> Option<PostMortemEventRow> {
    if let Some(first) = first
        && let Some(service) = clean_text(first.service.as_deref())
    {
        return Some(PostMortemEventRow {
            seq: 0,
            ts_unix: first.at_unix.unwrap_or(0),
            service,
            exit_code: first.exit_code,
            stop_reason: None,
            node: clean_text(first.node.as_deref()),
            collateral: false,
        });
    }
    let failure = failure?;
    Some(PostMortemEventRow {
        seq: 0,
        ts_unix: 0,
        service: clean_text(failure.first_failure_service.as_deref())?,
        exit_code: failure.exit_code,
        stop_reason: None,
        node: clean_text(failure.first_failure_node.as_deref()),
        collateral: false,
    })
}

fn parse_timeline(rows: Option<&[WireTimelineRow]>) -> Vec<PostMortemEventRow> {
    let Some(rows) = rows else {
        return Vec::new();
    };
    rows.iter()
        .zip(0u64..)
        .filter_map(|(row, idx)| {
            Some(PostMortemEventRow {
                seq: row.seq.unwrap_or(idx),
                ts_unix: row.ts_unix.or(row.at_unix).unwrap_or(0),
                service: clean_text(row.service.as_deref())?,
                exit_code: row.exit_code,
                stop_reason: clean_text(row.stop_reason.as_deref()),
                node: clean_text(row.node.as_deref()),
                collateral: row.collateral.unwrap_or(false),
            })
        })
        .collect()
}

/// Maps hpc-compose failure evidence into a [`PostMortemSnapshot`] without
/// inventing causes or advice: the additive `failure` object when present
/// (hpc-compose's `InventoryFailureBrief`, emitted for finished jobs),
/// otherwise (for failed / action-required jobs) the checked-in
/// `attention.first_failure` plus the top attention reason's `evidence` and
/// `next_command`.
fn parse_failure(
    item: &WireJobEntry,
    scheduler_state: &str,
    terminal: bool,
    wire_attention: &str,
) -> Option<PostMortemSnapshot> {
    let first_failure = item
        .attention
        .as_ref()
        .and_then(|a| a.first_failure.as_ref());
    if let Some(failure) = item.failure.as_ref() {
        let exit_code = failure.exit_code;
        let signal = clean_text(failure.signal.as_deref());
        let timeline_rows = failure.timeline.as_deref().or(failure.events.as_deref());
        let structured = parse_timeline(timeline_rows);
        let timeline = if structured.is_empty() {
            first_failure_row(first_failure, Some(failure))
                .into_iter()
                .collect()
        } else {
            structured
        };
        // The heuristic cause and the log line it was read from are both
        // evidence; keep both instead of picking one.
        let evidence: Vec<String> = [
            first_clean_text(failure.evidence.as_deref(), failure.likely_cause.as_deref()),
            clean_text(failure.error_log_line.as_deref()),
        ]
        .into_iter()
        .flatten()
        .collect();
        let skip = failure.event_chain.len().saturating_sub(EVENT_CHAIN_MAX);
        let event_chain = failure
            .event_chain
            .iter()
            .skip(skip)
            .map(|line| sanitize_remote_text(line))
            .filter(|line| !line.is_empty())
            .collect();
        return Some(PostMortemSnapshot {
            outcome: clean_text(failure.outcome.as_deref())
                .unwrap_or_else(|| failure_outcome(scheduler_state, exit_code, signal.as_deref())),
            exit_code,
            likely_cause: (!evidence.is_empty()).then(|| evidence.join(" · ")),
            fix: failure
                .next_command
                .as_deref()
                .or(failure.fix.as_deref())
                .and_then(safe_next_command),
            phase_at_failure: first_clean_text(
                failure.phase_at_failure.as_deref(),
                failure.phase.as_deref(),
            ),
            verify_verdict: clean_text(failure.verify_verdict.as_deref()),
            recommendation: clean_text(failure.recommendation.as_deref()),
            timeline,
            event_chain,
            // Resolved against the card's target by the caller.
            fix_command: None,
            next_command: None,
        });
    }
    if !matches!(wire_attention, "failed" | "action_required") {
        return None;
    }
    let first = first_failure_row(first_failure, None)?;
    let top_reason = item.attention.as_ref().and_then(|a| a.reasons.first());
    Some(PostMortemSnapshot {
        outcome: if terminal {
            failure_outcome(scheduler_state, first.exit_code, None)
        } else {
            LIVE_FAILURE_OUTCOME.to_string()
        },
        exit_code: first.exit_code,
        likely_cause: top_reason.and_then(|r| clean_text(r.evidence.as_deref())),
        fix: top_reason
            .and_then(|r| r.next_command.as_deref())
            .and_then(safe_next_command),
        phase_at_failure: None,
        verify_verdict: None,
        recommendation: None,
        timeline: vec![first],
        event_chain: Vec::new(),
        // Resolved against the card's target by the caller.
        fix_command: None,
        next_command: None,
    })
}

/// Upstream `attention.reasons[].kind` when it is a plain rule identifier
/// (`[A-Za-z0-9_.-]{1,64}`), otherwise `""`, so `reason_kinds` stays
/// parallel to `reasons`.
fn reason_kind(kind: Option<&str>) -> String {
    kind.filter(|k| k.len() <= 64 && validate_safe_ident("reason kind", k).is_ok())
        .map_or_else(String::new, str::to_string)
}

/// Lexical form of `path`: `.` components dropped and `..` applied without
/// dropping leading parent traversal on relative paths.
pub(super) fn lexically_normal(path: &Path) -> PathBuf {
    let mut parts: Vec<Component<'_>> = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => match parts.last() {
                Some(Component::Normal(_)) => {
                    parts.pop();
                }
                Some(Component::RootDir | Component::Prefix(_)) => {}
                None | Some(Component::ParentDir) => parts.push(Component::ParentDir),
                Some(Component::CurDir) => unreachable!(),
            },
            other => parts.push(other),
        }
    }
    parts.into_iter().collect()
}

/// `path` with symlinks resolved as far as it exists (its parent directory
/// when the file itself is gone), else its lexical form.
fn resolved_path(path: &Path) -> PathBuf {
    if let Ok(canonical) = path.canonicalize() {
        return canonical;
    }
    let normal = lexically_normal(path);
    match (normal.parent(), normal.file_name()) {
        (Some(parent), Some(name)) => parent
            .canonicalize()
            .map_or_else(|_| normal.clone(), |dir| dir.join(name)),
        _ => normal,
    }
}

/// How specifically a `jobs list` entry matches the project that listed it.
/// `None` drops the entry: it was submitted from outside the project.
fn project_match_paths(
    compose_file: Option<&str>,
    submit_dir: Option<&str>,
    project: &TrackedProject,
) -> Option<ProjectMatchRank> {
    let Some(file) = compose_file else {
        return Some(ProjectMatchRank::Unverified);
    };
    let file = Path::new(file);
    let submit_dir = submit_dir.map(Path::new);
    let root = &project.project_root;
    let configured = project.configured_compose_file().map(Path::new);
    if project.remote.is_some() {
        let Some(relative) = submit_dir.and_then(|dir| file.strip_prefix(dir).ok()) else {
            return Some(ProjectMatchRank::Unverified);
        };
        let relative = lexically_normal(relative);
        let Some(configured) = configured else {
            return Some(match relative.parent() {
                Some(dir) if dir.as_os_str().is_empty() => ProjectMatchRank::Directory,
                _ => ProjectMatchRank::Root,
            });
        };
        let configured_relative = if configured.is_absolute() {
            match configured.strip_prefix(root) {
                Ok(rel) => lexically_normal(rel),
                Err(_) => return Some(ProjectMatchRank::Unverified),
            }
        } else {
            lexically_normal(configured)
        };
        return if configured_relative == relative {
            Some(ProjectMatchRank::File)
        } else if configured_relative.parent() == relative.parent() {
            Some(ProjectMatchRank::Directory)
        } else {
            None
        };
    }
    if !file.is_absolute() {
        return Some(ProjectMatchRank::Unverified);
    }
    let root_resolved = resolved_path(root);
    let under = |path: &Path| {
        lexically_normal(path).starts_with(lexically_normal(root))
            || resolved_path(path).starts_with(&root_resolved)
    };
    if !under(file) && !submit_dir.is_some_and(under) {
        return None;
    }
    let same = |a: &Path, b: &Path| {
        lexically_normal(a) == lexically_normal(b) || resolved_path(a) == resolved_path(b)
    };
    let expected = configured.map(|c| root.join(c));
    if expected
        .as_deref()
        .is_some_and(|expected| same(expected, file))
    {
        return Some(ProjectMatchRank::File);
    }
    let records_dir = expected
        .as_deref()
        .and_then(Path::parent)
        .unwrap_or(root.as_path());
    Some(match lexically_normal(file).parent() {
        Some(dir) if same(dir, records_dir) => ProjectMatchRank::Directory,
        _ => ProjectMatchRank::Root,
    })
}

#[cfg(test)]
pub(super) fn project_match(
    item: &JsonValue,
    project: &TrackedProject,
) -> Option<ProjectMatchRank> {
    project_match_paths(
        item.get("compose_file").and_then(JsonValue::as_str),
        item.get("submit_dir").and_then(JsonValue::as_str),
        project,
    )
}

/// Parses a `jobs list --with-status --format json` payload into internal
/// [`PolledJobCard`] records carrying poll-only ownership ranks.
pub(super) fn parse_jobs_list_polled(
    payload: &JsonValue,
    project: &TrackedProject,
    seen: &SeenState,
    observed_at_unix: u64,
    jobs_out: &mut Vec<PolledJobCard>,
) -> Result<()> {
    let raw_entries = payload
        .get("jobs")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| {
            PollError::Unreadable("invalid jobs list response: expected an array of jobs".into())
        })?;

    // Deserialize and validate the entire batch before emitting any card. A
    // damaged item must not turn a failed poll into a partial result.
    let mut entries = Vec::with_capacity(raw_entries.len());
    for raw in raw_entries {
        if !raw.is_object() {
            return Err(PollError::Unreadable(
                "invalid jobs list response: missing or invalid job ID".into(),
            )
            .into());
        }
        let item: WireJobEntry = serde_json::from_value(raw.clone()).map_err(|_| {
            PollError::Unreadable("invalid jobs list response: missing or invalid job ID".into())
        })?;
        if !item
            .job_id
            .as_deref()
            .is_some_and(|id| validate_job_id(id).is_ok())
        {
            return Err(PollError::Unreadable(
                "invalid jobs list response: missing or invalid job ID".into(),
            )
            .into());
        }
        entries.push(item);
    }

    for item in entries {
        let Some(match_rank) = project_match_paths(
            item.compose_file.as_deref(),
            item.submit_dir.as_deref(),
            project,
        ) else {
            continue;
        };
        let job_id = item.job_id.clone().expect("validated job ID");
        let display_name = clean_text(item.display_name.as_deref()).unwrap_or_else(|| {
            let compose_file = item.compose_file.as_deref().unwrap_or("compose.yaml");
            let stem = Path::new(compose_file)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or(&project.alias);
            sanitize_remote_text(if stem == "compose" {
                &project.alias
            } else {
                stem
            })
        });
        let scheduler_state =
            clean_text(item.scheduler_state.as_deref()).unwrap_or_else(|| "UNKNOWN".to_string());
        let terminal = item.scheduler_terminal.unwrap_or(false);
        let key = JobCardKey::new(
            project.profile.as_deref(),
            project.remote.as_deref(),
            &job_id,
        );
        let is_seen = seen.is_job_seen(key);
        let snoozed_until_unix = (!terminal)
            .then(|| seen.snooze_until(key, observed_at_unix))
            .flatten();
        let wire_attn = item
            .attention
            .as_ref()
            .and_then(|a| a.level.as_deref())
            .unwrap_or("running");
        let headline = item
            .attention
            .as_ref()
            .and_then(|a| a.headline.as_deref())
            .map(sanitize_remote_text)
            .unwrap_or_else(|| scheduler_state.clone());
        let (reasons, reason_kinds): (Vec<String>, Vec<String>) = item
            .attention
            .as_ref()
            .map(|a| {
                a.reasons
                    .iter()
                    .filter_map(|r| {
                        let summary = r.summary.as_deref()?;
                        Some((
                            sanitize_remote_text(summary),
                            reason_kind(r.kind.as_deref()),
                        ))
                    })
                    .unzip()
            })
            .unwrap_or_default();
        let wire_fresh = item
            .freshness
            .as_ref()
            .and_then(|f| f.state.as_deref())
            .unwrap_or("live");
        let telemetry = item.telemetry.as_ref().map(parse_telemetry);
        let observed_nodes = item
            .observed_nodes
            .or_else(|| item.telemetry.as_ref().and_then(|t| t.observed_nodes))
            .map_or(0, |n| usize::try_from(n).unwrap_or(usize::MAX));
        let expected_nodes = item
            .expected_nodes
            .or_else(|| item.telemetry.as_ref().and_then(|t| t.expected_nodes))
            .map_or(0, |n| usize::try_from(n).unwrap_or(usize::MAX));
        let supports_allocation_conclusions = item
            .supports_allocation_conclusions
            .or_else(|| {
                item.telemetry
                    .as_ref()
                    .and_then(|t| t.supports_allocation_conclusions)
            })
            .unwrap_or(false);

        let rerun_file = if terminal && item.kind.as_deref() == Some("main") {
            item.compose_file
                .as_deref()
                .zip(item.submit_dir.as_deref())
                .and_then(|(file, dir)| {
                    mapped_compose_file(
                        Path::new(file),
                        Path::new(dir),
                        &project.project_root,
                        project.remote.is_some(),
                    )
                })
        } else {
            None
        };
        let project_root = project.project_root.display().to_string();
        let post_mortem =
            parse_failure(&item, &scheduler_state, terminal, wire_attn).map(|mut post_mortem| {
                let resolved = post_mortem.fix.as_deref().and_then(|fix| {
                    resolved_fix_command(
                        fix,
                        &project_root,
                        project.profile.as_deref(),
                        project.remote.as_deref(),
                    )
                });
                post_mortem.fix_command = resolved.clone();
                post_mortem.next_command = resolved;
                post_mortem
            });
        let card_cluster_label =
            cluster_label(project.profile.as_deref(), project.remote.as_deref());
        let mut card = JobCardSnapshot {
            job_id,
            display_name,
            project_alias: project.alias.clone(),
            project_root,
            project_compose_file: project.configured_compose_file().map(str::to_string),
            target_ambiguous: false,
            notify_email_configured: project.notify_email_configured,
            actions: Vec::new(),
            rerun_file,
            profile: project.profile.clone(),
            remote: project.remote.clone(),
            cluster_label: Some(card_cluster_label),
            failure_headline: None,
            post_mortem,
            scheduler_state,
            terminal,
            attention: map_wire_attention(wire_attn, terminal, is_seen),
            freshness: map_wire_freshness(wire_fresh),
            headline,
            reasons,
            reason_kinds,
            observed_at_unix: Some(observed_at_unix),
            submitted_at_unix: positive_u64(item.submitted_at.or(item.submitted_at_unix)),
            finished_at_unix: positive_u64(
                item.finished_at_unix
                    .or(item.finished_at)
                    .or(item.job_finished_at),
            ),
            active_phase: clean_text(item.active_phase.as_deref()),
            wall_elapsed_seconds: item.wall_elapsed_seconds,
            wall_limit_seconds: item.wall_limit_seconds,
            gpu_util_pct: telemetry.as_ref().and_then(|t| t.gpu_util_pct),
            observed_nodes,
            expected_nodes,
            supports_allocation_conclusions,
            array_summary: None,
            seen: is_seen,
            snoozed_until_unix,
            services: parse_services(&item.services),
            telemetry,
        };
        card.failure_headline = plain_failure_headline(&card);
        card.actions = job_actions(&card);
        jobs_out.push(PolledJobCard {
            card,
            match_rank,
            carried_forward: false,
        });
    }
    Ok(())
}

/// Parses a `jobs list --with-status --format json` payload into
/// [`JobCardSnapshot`]s observed at `observed_at_unix` (the poll time).
/// Entries submitted from outside the project are left out by project-match
/// filtering.
/// Additive fields (`display_name`, walltime, `active_phase`, `services`,
/// `telemetry`, `failure`, node coverage) are read when present; older
/// binaries that omit them yield empty services, no telemetry, and `0/0`
/// nodes instead of fabricated coverage. Remote text is stored as neutral
/// display text (see [`sanitize_remote_text`]).
pub fn parse_jobs_list_payload(
    payload: &JsonValue,
    project: &TrackedProject,
    seen: &SeenState,
    observed_at_unix: u64,
    jobs_out: &mut Vec<JobCardSnapshot>,
) -> Result<()> {
    let mut polled = Vec::new();
    parse_jobs_list_polled(payload, project, seen, observed_at_unix, &mut polled)?;
    jobs_out.extend(polled.into_iter().map(|entry| entry.card));
    Ok(())
}
