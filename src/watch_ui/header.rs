//! Status, resource evidence, alerts and phase strips.

use super::charts::{floor_uptime_percent, job_is_cpu_only, sampler_interval_seconds, whole};
use super::footer::{last_known_state, queued_banner};
use super::input::BandMode;
use super::jobs::{ListedJob, same_job};
use super::liveness::{LivenessBadge, LivenessState};
use super::model::{WatchFrameModel, job_is_queued};
use super::sampler::DEFAULT_SAMPLER_INTERVAL_SECONDS;
use super::selection::service_matches_failure;
use super::services::{service_display_label, waiting_for};
use super::telemetry::{
    TelemetryTickSample, WatchTelemetry, WatchTerminalSummary, format_bytes_compact,
};
use super::text::{fit_line, pad_line, sanitize_plain_text, visible_width, wrap_words};
use super::widgets::{
    Glyphs, Tint, compose_left_right, ellipsize, fit_segments, format_compact_duration, gauge_bar,
    memory_usage_text, mib_to_gib,
};
use crate::insight::run_telemetry::{
    RunHealthInput, RunHealthTone, RunTelemetryHeadline, derive_run_health,
};
use crate::insight::service_graph::service_was_launched;
use crate::job::measurements::{AllocationEvidence, CollectorCoverageScope, UtilizationSummary};
use crate::job::observations::{
    JobState, PsServiceRow, format_walltime_duration, walltime_progress_percent,
};
use crate::term::StyleContext;
use crate::time_util::{format_duration_human, format_gpu_time};
use std::path::Path;

/// Scheduler data older than this shows the header badge as delayed. It sits
/// above the slowest explicit refresh (60 s) so a slow cadence never flickers.
const DATA_DELAYED_AFTER_SECONDS: u64 = 90;
/// A running job whose newest sampler row is this old has stale metrics.
const METRICS_STALE_AFTER_SECONDS: u64 = 60;

fn compose_file_label(path: &Path) -> String {
    let file = path
        .file_name()
        .map(|name| sanitize_plain_text(&name.to_string_lossy()).into_owned())
        .unwrap_or_else(|| sanitize_plain_text(&path.display().to_string()).into_owned());
    match path
        .parent()
        .and_then(Path::file_name)
        .map(|name| sanitize_plain_text(&name.to_string_lossy()).into_owned())
    {
        Some(parent) if !parent.is_empty() => format!("{parent}/{file}"),
        _ => file,
    }
}

/// Seconds shown next to the scheduler state in the header, when meaningful.
///
/// Once the job has started this is the time since the snapshot's resolved
/// job start ([`PsSnapshot::job_started_at_unix`]), the same start the
/// walltime gauge counts from, so queue time is never included. It is never
/// clamped to the walltime limit: a job still running past its limit shows
/// how long it has really run. A job that has not started yet (queued, or
/// submitted and not visible to the scheduler or the local runtime yet)
/// shows the time since submission instead. A job in any other state whose
/// start is not known shows nothing rather than a number that silently
/// includes its queue time.
fn job_elapsed_seconds(m: &WatchFrameModel<'_>) -> Option<u64> {
    if m.snapshot.scheduler.terminal {
        return None;
    }
    let started = match m.snapshot.job_started_at_unix {
        Some(started) => started,
        // The gauge's progress counts from the same resolved start.
        None if m.walltime_progress.is_some() => {
            return m.walltime_progress.map(|progress| progress.elapsed_seconds);
        }
        None => {
            let state = JobState::parse(&m.snapshot.scheduler.state);
            let waiting_to_start = state.is_queued()
                || matches!(
                    state,
                    JobState::WaitingForScheduler | JobState::WaitingForLocalRuntime
                );
            if !waiting_to_start {
                return None;
            }
            m.snapshot.record.submitted_at
        }
    };
    (started > 0 && m.now >= started).then(|| m.now - started)
}

pub(super) fn header_title_row(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    height: usize,
) -> String {
    let style = &m.style;
    let sep = style.muted(g.vbar);
    let state = sanitize_plain_text(&m.snapshot.scheduler.state);
    let job_id = sanitize_plain_text(&m.snapshot.record.job_id);
    let chip = match job_elapsed_seconds(m).filter(|_| !m.archive_mode || m.replay_badge.is_some())
    {
        Some(seconds) => format!("[{state} {}]", format_walltime_duration(seconds)),
        None => format!("[{state}]"),
    };
    let mut tail = format!("job {job_id} {sep} {}", style.scheduler_state(&chip),);
    if m.readonly && !m.archive_mode {
        tail.push_str(&format!(" {}", style.muted("[RO]")));
    }
    if height < 9 {
        let alerts = collect_attention_alert_count(m);
        if alerts > 0 {
            tail.push_str(&format!(
                " {}",
                style.warning(&format!("{}{alerts}", g.warn))
            ));
        }
    }
    let compose_label = compose_file_label(&m.snapshot.record.compose_file);
    let full_left = format!(
        "{} {sep} {} {sep} {tail}",
        style.heading("hpc-compose"),
        compose_label,
    );
    let right = data_state_badge(m, g);
    let right_w = visible_width(&right);
    let tail_w = visible_width(&tail);
    let full_w = visible_width(&full_left);
    if right_w > 0 && full_w + 1 + right_w <= width {
        return compose_left_right(&full_left, &right, width);
    }
    if right_w > 0 && tail_w + 1 + right_w <= width {
        // Shrink compose_file / drop heading before dropping right badges or truncating job ID.
        let left_budget = width - right_w - 1;
        let compact = format!("{compose_label} {sep} {tail}");
        if visible_width(&compact) <= left_budget {
            return compose_left_right(&compact, &right, width);
        }
        return compose_left_right(&tail, &right, width);
    }
    if full_w <= width {
        return fit_line(&full_left, width);
    }
    let compact = format!("{compose_label} {sep} {tail}");
    if visible_width(&compact) <= width {
        return fit_line(&compact, width);
    }
    fit_line(&tail, width)
}

/// Plain text of a scheduler liveness badge, such as `squeue ✓ 2s`.
pub(super) fn liveness_text(badge: &LivenessBadge, g: &Glyphs) -> String {
    match &badge.state {
        LivenessState::Ok { age_seconds } => format!("{} {} {age_seconds}s", badge.label, g.ok),
        LivenessState::Busy { seconds } => format!("{} {} {seconds}s", badge.label, g.busy),
        LivenessState::Failed { reason } => format!("{} {} {reason}", badge.label, g.fail),
        LivenessState::Waiting => format!("{} {}", badge.label, g.busy),
    }
}

/// Header badge saying how current the shown data is: live, delayed (with
/// the reason when a refresh failed), final once the job ended, or an
/// offline archive replay.
pub(super) fn data_state_badge(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let style = &m.style;
    if m.archive_mode {
        if let Some(replay) = m.replay_badge.as_ref() {
            let icon = if replay.playing { g.replay } else { "||" };
            let label = if replay.playing { "REPLAY" } else { "PAUSED" };
            return style.info(&format!(
                "{icon} {label} {} {}",
                g.dot,
                replay.summary_text(g.dot)
            ));
        }
        return style.info(&format!("{} ARCHIVE {} offline replay", g.replay, g.dot));
    }
    let delayed =
        |detail: String| style.warning(&format!("{} DELAYED {} {detail}", g.delayed, g.dot));
    let age = m.liveness.and_then(|badge| badge.data_age_seconds);
    if let Some(badge) = m
        .liveness
        .filter(|badge| matches!(badge.state, LivenessState::Failed { .. }))
    {
        let mut detail = age
            .map(|age| format!("{} {} ", format_compact_duration(age), g.dot))
            .unwrap_or_default();
        detail.push_str(&liveness_text(badge, g));
        return delayed(detail);
    }
    // The newest runtime-state read failed: the services shown are older.
    if let Some(age) = m.state_age_seconds {
        return delayed(format!(
            "state {} old {} read failed",
            format_compact_duration(age),
            g.dot
        ));
    }
    if m.snapshot.scheduler.terminal {
        let outcome = if m.snapshot.scheduler.failed {
            "failed"
        } else {
            "completed"
        };
        return style.muted(&format!("{} FINAL {} {outcome}", g.final_state, g.dot));
    }
    let age = match m.liveness.map(|badge| &badge.state) {
        Some(LivenessState::Waiting) | None => {
            return delayed(format!(
                "waiting for {}",
                m.liveness.map_or("state", |badge| badge.label)
            ));
        }
        Some(LivenessState::Ok { age_seconds }) => Some(*age_seconds),
        // A probe in flight: judge by the age of the last good refresh.
        Some(_) => age,
    };
    match age {
        Some(age) if age < DATA_DELAYED_AFTER_SECONDS => {
            let metrics = metrics_age_seconds(m);
            if let Some(stale) = metrics.filter(|age| *age >= METRICS_STALE_AFTER_SECONDS) {
                return delayed(format!("metrics {}", format_compact_duration(stale)));
            }
            // The scheduler can be current while the collector lags: state
            // both ages instead of calling the readings current.
            if let Some(behind) = metrics.filter(|age| *age > metrics_current_limit(m)) {
                return style.warning(&format!(
                    "{} LIVE {} state {} ago {} metrics {} old",
                    g.live,
                    g.dot,
                    format_compact_duration(age),
                    g.dot,
                    format_compact_duration(behind)
                ));
            }
            style.success(&format!(
                "{} LIVE {} updated {} ago",
                g.live,
                g.dot,
                format_compact_duration(age)
            ))
        }
        Some(age) => delayed(format_compact_duration(age)),
        None => delayed(g.busy.to_string()),
    }
}

/// Seconds since the newest telemetry reading (a stats refresh or a sampler
/// tick) of a running job; `None` without one or once the job ended.
pub(super) fn metrics_age_seconds(m: &WatchFrameModel<'_>) -> Option<u64> {
    if m.archive_mode || m.finished.is_some() || m.snapshot.scheduler.terminal {
        return None;
    }
    let refresh = m.telemetry.and_then(|telemetry| {
        telemetry
            .sampled_at
            .map(|at| m.now.saturating_sub(at))
            .or(telemetry.sample_age_seconds)
    });
    let tick = m
        .telemetry_recent
        .iter()
        .rev()
        .filter(|tick| !tick.is_gap())
        .find_map(TelemetryTickSample::newest_at)
        .map(|at| m.now.saturating_sub(at));
    match (refresh, tick) {
        (Some(refresh), Some(tick)) => Some(refresh.min(tick)),
        (refresh, tick) => refresh.or(tick),
    }
}

/// Readings at most this old are current: two sampler intervals, the rule
/// the charts' `now` column uses, so header and plot agree.
pub(super) fn metrics_current_limit(m: &WatchFrameModel<'_>) -> u64 {
    sampler_interval_seconds(m)
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1)
        .saturating_mul(2)
}

/// Threshold color for gauges where high is bad (walltime, memory).
fn gauge_tone(percent: u64) -> Tint {
    if percent >= 90 {
        StyleContext::danger
    } else if percent >= 75 {
        StyleContext::warning
    } else {
        StyleContext::success
    }
}

pub(super) fn format_energy_compact(wh: f64) -> String {
    if wh >= 1000.0 {
        format!("{:.2} kWh", wh / 1000.0)
    } else if wh >= 100.0 {
        format!("{wh:.0} Wh")
    } else if wh >= 10.0 {
        format!("{wh:.1} Wh")
    } else {
        format!("{wh:.2} Wh")
    }
}

/// An allocation-wide total in the report's words: the plain value when the
/// telemetry supports it, `≥` and the value for a lower bound, and `—` (not
/// stated) when the allocation was only partly observed.
pub(super) fn evidence_value(
    value: Option<String>,
    evidence: AllocationEvidence,
    g: &Glyphs,
) -> Option<String> {
    match evidence {
        AllocationEvidence::Complete => value,
        AllocationEvidence::LowerBound => value.map(|value| format!("{}{value}", g.ge)),
        AllocationEvidence::PartialNodeScope => Some(g.none.to_string()),
    }
}

/// Why a total carries its evidence class, in the report's words.
pub(super) fn evidence_note(
    evidence: AllocationEvidence,
    uptime_pct: Option<f64>,
    unobserved_seconds: f64,
    g: &Glyphs,
) -> String {
    match evidence {
        AllocationEvidence::Complete => "every node observed for the whole run".to_string(),
        AllocationEvidence::LowerBound => match uptime_pct {
            Some(pct) => format!(
                "lower bound {} telemetry uptime {}%",
                g.dot,
                floor_uptime_percent(pct, unobserved_seconds)
            ),
            None => "lower bound".to_string(),
        },
        AllocationEvidence::PartialNodeScope => {
            format!("not stated {} allocation only partly observed", g.dot)
        }
    }
}

/// `telemetry uptime 97%`, `largest gap 1m 30s`, `1m 53s unobserved`, and
/// `nodes 2/2` of a finished run, in the HTML report's forms: the percent
/// floored via [`format_uptime_pct_floor`], durations rounded to whole seconds.
pub(super) fn headline_segments(headline: &RunTelemetryHeadline, g: &Glyphs) -> Vec<String> {
    let mut segments = Vec::new();
    let unobserved_raw = headline.unobserved_seconds.unwrap_or(0.0);
    match headline.telemetry_uptime_pct {
        Some(pct) => segments.push(format!(
            "telemetry uptime {}%",
            floor_uptime_percent(pct, unobserved_raw)
        )),
        None => segments.push(format!("telemetry uptime {}", g.none)),
    }
    let gap = headline.largest_gap_s.round() as u64;
    if gap > 0 {
        segments.push(format!("largest gap {}", format_duration_human(gap)));
    }
    // `no gaps` only when nothing is missing: stretches where part of the
    // fleet reported are unobserved node-time, too.
    match headline
        .unobserved_seconds
        .map(|seconds| seconds.round() as u64)
        .filter(|seconds| *seconds > 0)
    {
        Some(unobserved) => {
            segments.push(format!("{} unobserved", format_duration_human(unobserved)));
        }
        None if unobserved_raw > 0.0 => {
            segments.push("<1s unobserved".to_string());
        }
        None if gap == 0
            && unobserved_raw <= 0.0
            && headline
                .telemetry_uptime_pct
                .is_some_and(|pct| pct >= 100.0) =>
        {
            segments.push("no gaps".to_string());
        }
        None => {}
    }
    if headline.expected_nodes > 0 {
        segments.push(format!(
            "nodes {}/{}",
            headline.observed_nodes, headline.expected_nodes
        ));
    }
    segments
}

/// Derives `(energy_evidence, idle_evidence)` for a fallback
/// [`WatchTerminalSummary`] when `m.finished` is absent.
pub(super) fn fallback_terminal_summary_evidence(
    summary: &WatchTerminalSummary,
    telemetry: &WatchTelemetry,
) -> (AllocationEvidence, AllocationEvidence) {
    if let (Some(energy), Some(idle)) = (summary.energy_evidence, summary.idle_evidence) {
        return (energy, idle);
    }
    let gpu_partial_scope = telemetry.collector_coverages.iter().any(|cov| {
        cov.collector == "gpu"
            && (cov.coverage.scope == CollectorCoverageScope::BatchNode
                || (cov.coverage.scope == CollectorCoverageScope::Unknown
                    && cov.coverage.expected_nodes.max(1) > 1))
    });
    let lower_bound = summary.supports_allocation_conclusions == Some(false)
        || summary.gap_seconds.is_some_and(|gap| gap > 0)
        || telemetry.has_partial_gpu_coverage_now()
        || telemetry
            .collector_coverages
            .iter()
            .any(|cov| cov.collector == "gpu" && cov.coverage.degraded);
    let default_ev = if gpu_partial_scope {
        AllocationEvidence::PartialNodeScope
    } else if lower_bound {
        AllocationEvidence::LowerBound
    } else {
        AllocationEvidence::Complete
    };
    (
        summary.energy_evidence.unwrap_or(default_ev),
        summary.idle_evidence.unwrap_or(default_ev),
    )
}

/// `mean 71% · peak 98%` of a run-level utilization summary.
fn mean_peak_text(summary: &UtilizationSummary, g: &Glyphs) -> Option<String> {
    let mean = summary.mean?;
    Some(match summary.max {
        Some(peak) => format!("mean {}% {} peak {}%", whole(mean), g.dot, whole(peak)),
        None => format!("mean {}%", whole(mean)),
    })
}

/// The header's gauge row: walltime, then GPU, power, CPU, energy, idle GPU
/// time, and peak memory. A finished or archived run states its run means
/// and peaks and its totals with their evidence class, never the last tick.
pub(super) fn header_gauge_row(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    let mut segments = Vec::new();
    match m.walltime_progress {
        Some(progress) => {
            let percent = walltime_progress_percent(progress);
            // The progress stops at the limit; the true elapsed time does not.
            let over = job_elapsed_seconds(m)
                .filter(|elapsed| *elapsed > progress.total_seconds)
                .map(|elapsed| elapsed - progress.total_seconds);
            let tail = match over {
                Some(over) => format!("over by {}", format_duration_human(over)),
                None => format!("{} left", format_duration_human(progress.remaining_seconds)),
            };
            segments.push(format!(
                "WALL {} {percent}% {} {tail}",
                gauge_bar(percent, 8, g, style, gauge_tone(percent)),
                g.dot,
            ));
        }
        None => {
            // A finished or non-playing archived job has no wall clock left to watch.
            let settled =
                (m.archive_mode && m.replay_badge.is_none()) || m.snapshot.scheduler.terminal;
            let label = match &m.snapshot.record.requested_walltime {
                None if settled => None,
                // No limit was recorded with the job, and none came from the
                // scheduler: a partition default may still apply.
                None => Some("WALL limit unknown".to_string()),
                Some(requested) if job_is_queued(&m.snapshot.scheduler) => Some(format!(
                    "WALL {} requested",
                    sanitize_plain_text(&requested.original)
                )),
                // The run's own duration is on the summary line; here only
                // the limit, so it cannot be read as the time the job took.
                Some(requested) if settled => Some(format!(
                    "WALL limit {}",
                    format_duration_human(requested.seconds)
                )),
                Some(requested) => {
                    Some(format!("WALL {}", sanitize_plain_text(&requested.original)))
                }
            };
            if let Some(label) = label {
                segments.push(style.muted(&label));
            }
        }
    }
    if let Some(run) = m.finished {
        if let Some(text) = run.gpu_util.as_ref().and_then(|gpu| {
            let mean = gpu.mean?;
            let bar = gauge_bar(mean.round() as u64, 8, g, style, StyleContext::metric_gpu);
            mean_peak_text(gpu, g).map(|text| format!("GPU {bar} {text}"))
        }) {
            segments.push(text);
        }
        if let Some(text) = run.cpu_util.as_ref().and_then(|cpu| mean_peak_text(cpu, g)) {
            segments.push(format!("CPU {text}"));
        }
        if !job_is_cpu_only(m) {
            if let Some(energy) = evidence_value(
                run.energy_wh.map(format_energy_compact),
                run.energy_evidence,
                g,
            ) {
                segments.push(format!("ENERGY {energy}"));
            }
            let idle = run
                .idle_gpu_seconds
                .filter(|seconds| *seconds > 0.0)
                .map(format_gpu_time);
            if let Some(idle) = evidence_value(idle, run.idle_evidence, g) {
                segments.push(format!("IDLE {idle}"));
            }
        }
        if let Some(rss) = m.telemetry.and_then(|telemetry| telemetry.max_rss_bytes) {
            segments.push(format!("RSS {}", format_bytes_compact(rss)));
        }
        let sep = format!(" {} ", style.muted(g.vbar));
        return fit_segments(&segments, &sep, width, g, style);
    }
    if let Some(telemetry) = m.telemetry {
        // Readings older than the sampler cadence are not current: say how
        // old they are before stating them (the chart's `now` is empty then).
        if let Some(age) = metrics_age_seconds(m).filter(|age| *age > metrics_current_limit(m)) {
            segments.push(style.warning(&format!("as of {} ago", format_compact_duration(age))));
        }
        // Use *current* partial coverage for live instantaneous sums (VRAM and
        // POWER), never sticky historical gaps that have already recovered.
        let partial_gpu_now = telemetry.has_partial_gpu_coverage_now();
        let live_prefix = if partial_gpu_now { g.ge } else { "" };
        if let Some(fleet) = telemetry.fleet_gpu_summary() {
            let util = fleet.avg_utilization_gpu.map(|value| value.round() as u64);
            // Devices reporting / expected: never a lower bound on a count.
            let (reporting, expected) = telemetry.gpu_device_counts();
            let mut gpu = format!("GPU {reporting}/{expected}");
            if let Some(util) = util {
                gpu.push_str(&format!(
                    " {} {util}%",
                    gauge_bar(util, 8, g, style, StyleContext::metric_gpu)
                ));
            }
            if let (Some(used), Some(total)) = (fleet.memory_used_mib, fleet.memory_total_mib) {
                let percent = (used * 100).checked_div(total).unwrap_or(0);
                gpu.push_str(&format!(
                    " {} {}",
                    g.dot,
                    memory_usage_text(
                        style,
                        percent,
                        &format!(
                            "{live_prefix}{}/{} GiB",
                            mib_to_gib(used),
                            mib_to_gib(total)
                        ),
                        g
                    )
                ));
            }
            segments.push(gpu);
            if let Some(watts) = fleet.power_draw_w {
                let power_str = match fleet.power_limit_w {
                    Some(limit) if limit > 0.0 => {
                        format!("{live_prefix}{}/{}W", whole(watts), whole(limit))
                    }
                    _ => format!("{live_prefix}{}W", whole(watts)),
                };
                segments.push(power_str);
            }
        }
        if let Some(cpu) = telemetry.cpu_util_pct {
            segments.push(format!("CPU {}%", whole(cpu)));
        }
        if !job_is_cpu_only(m)
            && let Some(summary) = telemetry.terminal_summary.as_ref()
        {
            let (energy_ev, idle_ev) = fallback_terminal_summary_evidence(summary, telemetry);
            if let Some(energy) = evidence_value(
                summary.gpu_energy_wh.map(format_energy_compact),
                energy_ev,
                g,
            ) {
                segments.push(format!("ENERGY {energy}"));
            }
            let idle = summary
                .gpu_idle_seconds
                .filter(|seconds| *seconds > 0)
                .map(|seconds| format_gpu_time(seconds as f64));
            if let Some(idle) = evidence_value(idle, idle_ev, g) {
                segments.push(format!("IDLE {idle}"));
            }
        }
        if let Some(rss) = telemetry.max_rss_bytes {
            segments.push(format!("RSS {}", format_bytes_compact(rss)));
        }
    }
    let sep = format!(" {} ", style.muted(g.vbar));
    fit_segments(&segments, &sep, width, g, style)
}

fn join_names(names: &[&str], limit: usize) -> String {
    let mut joined = names
        .iter()
        .take(limit)
        .map(|name| sanitize_plain_text(name))
        .collect::<Vec<_>>()
        .join(", ");
    if names.len() > limit {
        joined.push_str(&format!(" +{}", names.len() - limit));
    }
    joined
}

fn collect_attention_alert_count(m: &WatchFrameModel<'_>) -> usize {
    let mut count = 0usize;
    if m.snapshot.scheduler.failed || m.snapshot.services.iter().any(service_matches_failure) {
        count += 1;
    }
    if m.error_banner.is_some() {
        count += 1;
    }
    if m.walltime_progress
        .is_some_and(|progress| walltime_progress_percent(progress) >= 90)
    {
        count += 1;
    }
    if let Some(telemetry) = m.telemetry {
        count += telemetry.warnings.len();
        if metrics_age_seconds(m).is_some_and(|age| age >= METRICS_STALE_AFTER_SECONDS) {
            count += 1;
        }
    }
    count
}

/// `✓ 1 ready · 1 running · 1 waiting`: the services counted by the state
/// label their rows show, so the header and the table always agree.
pub(super) fn factual_service_counts(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let services = &m.snapshot.services;
    let total = services.len();
    if total == 0 {
        return format!("{} 0 services", g.ok);
    }
    let queued = job_is_queued(&m.snapshot.scheduler);
    // Display order of the states, and the word each is counted under.
    const WORDS: [(&str, &str); 12] = [
        ("READY", "ready"),
        ("RUN", "running"),
        ("START", "starting"),
        ("WAIT", "waiting"),
        ("RESTRT", "restarting"),
        ("DONE", "done"),
        ("STOP", "stopped"),
        ("QUEUED", "queued"),
        ("EXIT", "exited"),
        ("FAIL", "failed"),
        ("NOTRUN", "not started"),
        ("UNK", "unknown"),
    ];
    let mut counts = [0usize; WORDS.len() + 1];
    for service in services {
        let label = service_display_label(m, service, queued);
        let slot = WORDS
            .iter()
            .position(|(state, _)| *state == label)
            .unwrap_or(WORDS.len());
        counts[slot] += 1;
    }
    if counts[0] == total {
        return format!(
            "{} all {total} service{} ready",
            g.ok,
            if total == 1 { "" } else { "s" }
        );
    }
    let mut parts = WORDS
        .iter()
        .zip(counts)
        .filter(|(_, count)| *count > 0)
        .map(|((_, word), count)| format!("{count} {word}"))
        .collect::<Vec<_>>();
    if counts[WORDS.len()] > 0 {
        parts.push(format!("{} other", counts[WORDS.len()]));
    }
    format!("{} {}", g.ok, parts.join(&format!(" {} ", g.dot)))
}

/// An attention row whose lead (a glyph) carries the tone while the text
/// after it stays plain, cut to `width`: colour reinforces the shape, it
/// never fills prose.
fn toned_lead_row(
    lead: &str,
    text: &str,
    tone: fn(&StyleContext, &str) -> String,
    style: &StyleContext,
    width: usize,
    g: &Glyphs,
) -> String {
    let lead_width = visible_width(lead);
    if width <= lead_width + 1 {
        return tone(style, &ellipsize(lead, width, g));
    }
    format!(
        "{} {}",
        tone(style, lead),
        ellipsize(text, width - lead_width - 1, g)
    )
}

/// Whether the attention row states the error banner: it ranks below a
/// finished job and failing services. The footer then does not repeat it.
pub(super) fn attention_row_shows_error(m: &WatchFrameModel<'_>) -> bool {
    m.error_banner.is_some()
        && !m.snapshot.scheduler.terminal
        && !m.snapshot.services.iter().any(service_matches_failure)
}

/// The service a failed job is explained by: one that ran and failed before
/// one the failed allocation never started.
fn failed_service<'m>(m: &'m WatchFrameModel<'_>) -> Option<&'m PsServiceRow> {
    let mut failing = m
        .snapshot
        .services
        .iter()
        .filter(|service| service_matches_failure(service));
    let first = failing.clone().next();
    failing
        .find(|service| service_was_launched(service))
        .or(first)
}

/// What a failed job's state and exit code say, as labelled sentences: the
/// likely cause and what to do. An exit code that only the log explains
/// leads there instead. Empty unless the job failed.
fn failure_advice(m: &WatchFrameModel<'_>) -> Vec<(&'static str, String)> {
    let scheduler = &m.snapshot.scheduler;
    if !(scheduler.terminal && scheduler.failed) {
        return Vec::new();
    }
    let exit_code = failed_service(m)
        .and_then(|service| service.last_exit_code)
        .map(i64::from);
    match crate::terminal_state::diagnose_run(scheduler.attributed_state(), exit_code, None) {
        Some(diagnosis) => vec![("Cause", diagnosis.likely_cause), ("Fix", diagnosis.fix)],
        None => vec![(
            "Next",
            "read the failing log: e jumps to its last error, L opens all of it".to_string(),
        )],
    }
}

/// `Cause  …` and `Fix  …` under the status of a failed job, each at most
/// `max_rows` rows. A sentence that does not fit loses its side remark
/// first; `d` copies the command that explains the failure in full.
pub(super) fn failure_advice_rows(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    max_rows: usize,
) -> Vec<String> {
    const LABEL: usize = 7;
    let room = width.saturating_sub(LABEL).max(1);
    let mut rows = Vec::new();
    for (label, text) in failure_advice(m) {
        let text = sanitize_plain_text(&text).replace('`', "");
        let main = text.split([';', '(']).next().unwrap_or(&text).trim_end();
        let mut lines = wrap_words(&text, room);
        if lines.len() > max_rows && main.len() > text.len() / 2 {
            lines = wrap_words(main, room);
        }
        if lines.len() > max_rows {
            let rest = lines.split_off(max_rows - 1).join(" ");
            lines.push(ellipsize(&rest, room, g));
        }
        for (index, line) in lines.iter().enumerate() {
            let label = if index == 0 { label } else { "" };
            rows.push(format!(
                "{}{line}",
                m.style.heading(&pad_line(label, LABEL))
            ));
        }
    }
    rows
}

pub(super) fn header_attention_row(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    full_chrome: bool,
) -> String {
    let style = &m.style;
    let scheduler = &m.snapshot.scheduler;
    let services = &m.snapshot.services;
    let evidence_hint = format!(" {} v quality", g.dot);

    // 1. Terminal states (with one-shot summary when available).
    if scheduler.terminal {
        let state = sanitize_plain_text(&scheduler.state);
        let (
            telemetry_uptime_pct,
            allocation_evidence,
            unobserved_seconds,
            major_gpu_waste_reason,
            metrics_enabled,
        ) = if let Some(run) = m.finished {
            let waste = run
                .findings
                .iter()
                .find(|f| {
                    matches!(
                        f.id.as_str(),
                        "gpu_never_used" | "gpu_mostly_idle" | "gpu_unused_devices"
                    )
                })
                .map(|f| f.title.clone());
            let has_metrics_signal = m.telemetry.is_some()
                || run.headline.telemetry_uptime_pct.is_some()
                || run.headline.sample_count > 0;
            (
                run.headline.telemetry_uptime_pct,
                Some(run.energy_evidence),
                run.headline.unobserved_seconds,
                waste,
                has_metrics_signal,
            )
        } else if let Some(summary) = m
            .telemetry
            .and_then(|telemetry| telemetry.terminal_summary.as_ref())
        {
            let energy_ev = m
                .telemetry
                .map(|t| fallback_terminal_summary_evidence(summary, t).0);
            (
                summary.uptime_pct,
                energy_ev,
                summary.gap_seconds.map(|s| s as f64),
                None,
                true,
            )
        } else {
            (None, None, None, None, false)
        };
        let health = derive_run_health(&RunHealthInput {
            scheduler_state: &scheduler.state,
            terminal: scheduler.terminal,
            failed: scheduler.failed,
            failure_detail: None,
            metrics_enabled,
            cpu_only_job: job_is_cpu_only(m),
            telemetry_uptime_pct,
            allocation_evidence,
            unobserved_seconds,
            major_gpu_waste_reason: major_gpu_waste_reason.clone(),
            has_major_waste_finding: major_gpu_waste_reason.is_some(),
        });
        if health.tone == RunHealthTone::Failed {
            let failed = failed_service(m);
            let mut text = state.into_owned();
            if let Some(service) = failed {
                text.push_str(&format!(
                    " {} {}",
                    g.dot,
                    sanitize_plain_text(&service.service_name)
                ));
                if let Some(code) = service.last_exit_code {
                    text.push_str(&format!(" exit {code}"));
                }
            }
            let never = services
                .iter()
                .filter(|service| !service_was_launched(service))
                .count();
            if never > 0 {
                text.push_str(&format!(" {} {never} not started", g.dot));
            }
            // Full chrome gives the cause and the fix rows of their own.
            if !full_chrome && let Some((_, cause)) = failure_advice(m).first() {
                text.push_str(&format!(" {} {cause}", g.dot));
            }
            return toned_lead_row(g.fail, &text, StyleContext::danger, style, width, g);
        }
        // Colour marks the outcome glyph only; the facts stay plain text.
        // Shared health reducer (`VIS-1`): 0% telemetry, <95% uptime, partial
        // node scope, or major GPU waste use amber `▲`; `complete` with a small
        // tail stays green `✓`.
        let lead = match health.tone {
            RunHealthTone::Warning => format!("{} {state}", style.warning(g.warn)),
            _ => format!("{} {state}", style.success(g.ok)),
        };
        let mut parts = vec![lead];
        if let Some(waste) = major_gpu_waste_reason {
            parts.push(sanitize_plain_text(&waste).into_owned());
        }
        if let Some(run) = m.finished {
            // The shared derivation: the numbers the HTML report states.
            if let Some(wall) = run.wall_seconds {
                parts.push(format_duration_human(wall));
            }
            parts.extend(headline_segments(&run.headline, g));
        } else if let Some(summary) = m
            .telemetry
            .and_then(|telemetry| telemetry.terminal_summary.as_ref())
        {
            if let Some(dur) = summary.duration_seconds {
                parts.push(format_duration_human(dur));
            }
            if let Some(uptime) = summary.uptime_pct {
                let unobserved = summary.gap_seconds.unwrap_or(0) as f64;
                parts.push(format!(
                    "telemetry uptime {}%",
                    floor_uptime_percent(uptime, unobserved)
                ));
                if let Some(gap) = summary.gap_seconds.filter(|gap| *gap > 0) {
                    parts.push(format!("{} unobserved", format_duration_human(gap)));
                }
                if let Some((reporting, expected)) =
                    m.telemetry.and_then(WatchTelemetry::node_coverage)
                {
                    parts.push(format!("nodes {reporting}/{expected}"));
                }
            }
        } else {
            parts.push("all services finished".to_string());
        }
        let sep = format!(" {} ", style.muted(g.dot));
        return fit_segments(&parts, &sep, width, g, style);
    }

    // 2. Active failing services.
    let total = services.len();
    let failing = services
        .iter()
        .filter(|service| service_matches_failure(service))
        .collect::<Vec<_>>();
    if let Some(first) = failing.first() {
        let mut detail = Vec::new();
        if let Some(code) = first.last_exit_code {
            detail.push(format!("exit {code}"));
        }
        if let (Some(count), Some(max)) = (first.restart_count, first.max_restarts) {
            detail.push(format!("restart {count}/{max}"));
        }
        let names = failing
            .iter()
            .map(|service| service.service_name.as_str())
            .collect::<Vec<_>>();
        let mut text = format!(
            "{} of {total} failing: {}",
            failing.len(),
            join_names(&names, 2)
        );
        if !detail.is_empty() {
            text.push_str(&format!(" ({})", detail.join(", ")));
        }
        return toned_lead_row(g.warn, &text, StyleContext::danger, style, width, g);
    }

    // 3. Live probe / refresh / log read errors (never hidden behind 4s notices).
    if let Some(error) = m.error_banner.as_deref() {
        let error = sanitize_plain_text(error);
        let text = format!(
            "{error} {} {} {} Ctrl-L retry",
            g.dot,
            last_known_state(m),
            g.dot
        );
        return toned_lead_row(g.warn, &text, StyleContext::danger, style, width, g);
    }

    // 4. Walltime >= 90% warning (compact chrome only: full chrome already
    // renders the red WALL gauge and remaining/overrun time on Row 1, so
    // repeating it here would hide telemetry warnings and service counts).
    if !full_chrome && let Some(progress) = m.walltime_progress {
        let pct = walltime_progress_percent(progress);
        if pct >= 90 {
            // Past the limit the job runs on in Slurm's grace time: say by
            // how much, never "0s left".
            let over = job_elapsed_seconds(m)
                .filter(|elapsed| *elapsed > progress.total_seconds)
                .map(|elapsed| elapsed - progress.total_seconds);
            let tail = match over {
                Some(over) => format!("over the limit by {}", format_duration_human(over)),
                None => format!("{} left", format_duration_human(progress.remaining_seconds)),
            };
            let text = format!("walltime {pct}% {} {tail}", g.dot);
            let lead = format!("{} ", style.danger(g.warn));
            let room = width.saturating_sub(visible_width(&lead));
            return format!("{lead}{}", ellipsize(&text, room, g));
        }
    }

    // 5. Watchdog & telemetry coverage / staleness warnings (dedicated never-truncated row).
    if let Some(telemetry) = m.telemetry {
        let mut warnings: Vec<String> = telemetry
            .warnings
            .iter()
            .map(|warning| sanitize_plain_text(warning).into_owned())
            .collect();
        if let Some(age) = metrics_age_seconds(m).filter(|age| *age >= METRICS_STALE_AFTER_SECONDS)
        {
            warnings.push(format!("metrics {} old", format_duration_human(age)));
        }
        if let Some(first) = warnings.first() {
            let extra = warnings.len().saturating_sub(1);
            let suffix = if extra > 0 {
                format!(" (+{extra} more){evidence_hint}")
            } else {
                evidence_hint
            };
            let suffix_w = visible_width(&suffix);
            let lead_w = visible_width(g.warn) + 1;
            if width > lead_w + suffix_w + 10 {
                let body = ellipsize(first, width - lead_w - suffix_w, g);
                return format!("{} {body}{suffix}", style.warning(g.warn));
            }
            return toned_lead_row(g.warn, first, StyleContext::warning, style, width, g);
        }
    }

    // 6. Queued / scheduler detail / starting.
    if job_is_queued(scheduler)
        && JobState::parse(&scheduler.state) != JobState::WaitingForScheduler
    {
        let text = queued_banner(m, g);
        return toned_lead_row(g.busy, &text, StyleContext::warning, style, width, g);
    }
    if let Some(detail) = scheduler.detail.as_deref() {
        let detail = sanitize_plain_text(detail);
        return toned_lead_row(g.busy, &detail, StyleContext::warning, style, width, g);
    }
    // A service still waiting on a dependency counts as waiting, never also
    // as starting: the row reads `WAIT`.
    let starting = services
        .iter()
        .filter(|service| {
            service.status.as_deref() == Some("starting") && waiting_for(m, service).is_empty()
        })
        .map(|service| service.service_name.as_str())
        .collect::<Vec<_>>();
    // Services starting, then services waiting on a dependency, in one row.
    let waiting = services
        .iter()
        .map(|service| (service, waiting_for(m, service)))
        .filter(|(_, dependencies)| !dependencies.is_empty())
        .collect::<Vec<_>>();
    let mut pending = Vec::new();
    if !starting.is_empty() {
        pending.push(format!(
            "{} of {total} starting: {}",
            starting.len(),
            join_names(&starting, 3)
        ));
    }
    if let Some((first, dependencies)) = waiting.first() {
        // `1 of 3 waiting: api waiting for db` alone; after the starting
        // count just `api waiting for db`.
        let deps = dependencies
            .iter()
            .map(|dep| sanitize_plain_text(dep))
            .collect::<Vec<_>>()
            .join(", ");
        let mut text = format!(
            "{} waiting for {deps}",
            sanitize_plain_text(&first.service_name),
        );
        if starting.is_empty() {
            text = format!("{} of {total} waiting: {text}", waiting.len());
        }
        if waiting.len() > 1 {
            text.push_str(&format!(" (+{} more waiting)", waiting.len() - 1));
        }
        pending.push(text);
    }
    if !pending.is_empty() {
        let glyph = if starting.is_empty() {
            g.busy
        } else {
            g.starting
        };
        let lead = format!("{} ", style.warning(glyph));
        let room = width.saturating_sub(visible_width(&lead));
        let text = pending.join(&format!(" {} ", g.dot));
        return format!("{lead}{}", ellipsize(&text, room, g));
    }
    if total > 0
        && services
            .iter()
            .all(|service| matches!(service.status.as_deref(), Some("unknown") | None))
    {
        return style.muted(&format!("{} waiting for runtime state", g.busy));
    }
    // Colour marks the glyph only; the counts stay plain text.
    let counts = factual_service_counts(m, g);
    let (glyph, text) = counts.split_once(' ').unwrap_or((counts.as_str(), ""));
    let room = width.saturating_sub(visible_width(glyph) + 1);
    format!("{} {}", style.success(glyph), ellipsize(text, room, g))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CanonicalPhase {
    Queue,
    BootToReady,
    ActiveRun,
    Teardown,
    Done,
}

/// The canonical phase a failed job ended in, from what its services did:
/// still queued when nothing launched and no start is known; booting when a
/// service never launched or a configured readiness probe never passed;
/// otherwise the run itself. Later phases were never reached.
fn failed_in_phase(m: &WatchFrameModel<'_>) -> CanonicalPhase {
    let services = &m.snapshot.services;
    if m.snapshot.job_started_at_unix.is_none() && !services.iter().any(service_was_launched) {
        return CanonicalPhase::Queue;
    }
    let never_ready = services.iter().any(|service| {
        !service_was_launched(service)
            || (service.readiness_configured == Some(true)
                && service.ready_at.is_none()
                && service.healthy != Some(true))
    });
    if never_ready {
        CanonicalPhase::BootToReady
    } else {
        CanonicalPhase::ActiveRun
    }
}

fn current_canonical_phase(m: &WatchFrameModel<'_>) -> CanonicalPhase {
    if m.snapshot.scheduler.terminal {
        return CanonicalPhase::Done;
    }
    if job_is_queued(&m.snapshot.scheduler) {
        return CanonicalPhase::Queue;
    }
    let services = &m.snapshot.services;
    let any_stopped = services
        .iter()
        .any(|s| s.status.as_deref() == Some("stopped"));
    if any_stopped {
        return CanonicalPhase::Teardown;
    }
    let any_readiness_pending = services
        .iter()
        .any(|s| s.status.as_deref() == Some("starting"));
    if any_readiness_pending {
        return CanonicalPhase::BootToReady;
    }
    CanonicalPhase::ActiveRun
}

/// How much of a declared phase's timing its chip states. The strip
/// shortens chips step by step until it fits its row, completed phases
/// first, and never cuts a number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PhaseChipDetail {
    /// Elapsed time and limit: `train 4h 15m / 5h`.
    Full,
    /// Completed phases drop their limit: `stage_weights 3m 58s`.
    CompletedElapsed,
    /// Completed phases drop their timing: `stage_weights`.
    CompletedName,
}

/// Plain text of one declared-phase chip at `detail`.
fn phase_chip_text(
    item: &crate::job::measurements::LivePhaseStripItem,
    detail: PhaseChipDetail,
    g: &Glyphs,
) -> String {
    use crate::job::measurements::LivePhaseStripItemState as State;
    let completed = matches!(item.state, State::Completed | State::CompletedOverrun);
    let mut label = sanitize_plain_text(&item.name).into_owned();
    if let Some(exp_count) = item.expected_count {
        label.push_str(&format!(" {}/{exp_count}", item.iteration));
    } else if item.iteration > 1 {
        label.push_str(&format!(" {}{}", g.times, item.iteration));
    }
    let show_elapsed = !(completed && detail >= PhaseChipDetail::CompletedName);
    let show_limit = !(completed && detail >= PhaseChipDetail::CompletedElapsed);
    if let Some(elapsed) = item.elapsed_seconds.filter(|_| show_elapsed) {
        label.push_str(&format!(" {}", format_duration_human(elapsed)));
        if let Some(limit) = item.expect_seconds.filter(|_| show_limit) {
            label.push_str(&format!(" / {}", format_duration_human(limit)));
        }
    }
    let glyph = match item.state {
        State::Completed => g.ok,
        State::Active => g.active,
        State::Overrun | State::CompletedOverrun => g.warn,
        State::Pending => g.dot,
    };
    let mut text = format!("{glyph} {label}");
    if matches!(item.state, State::Overrun | State::CompletedOverrun)
        && show_limit
        && let Some(warn) = item.warn_after_seconds
    {
        text.push_str(&format!(" (warn after {})", format_duration_human(warn)));
    }
    text
}

/// Colours a chip's leading state glyph; the label stays plain.
fn styled_phase_chip(
    style: &StyleContext,
    state: crate::job::measurements::LivePhaseStripItemState,
    text: &str,
) -> String {
    use crate::job::measurements::LivePhaseStripItemState as State;
    let (glyph, rest) = text.split_once(' ').unwrap_or((text, ""));
    let glyph = match state {
        State::Completed => style.success(glyph),
        State::Active => style.info(glyph),
        State::Overrun | State::CompletedOverrun => style.warning(glyph),
        State::Pending => style.muted(glyph),
    };
    if matches!(state, State::Pending) {
        format!("{glyph} {}", style.muted(rest))
    } else {
        format!("{glyph} {rest}")
    }
}

/// Whether the job has declared phases or active phase overlays to show in the
/// dedicated `PHASE` strip.
fn has_declared_phases(m: &WatchFrameModel<'_>) -> bool {
    m.snapshot
        .phase_strip
        .as_ref()
        .is_some_and(|strip| !strip.main_phases.is_empty() || !strip.active_overlays.is_empty())
}

/// `PHASE ✓ stage_weights 3m 58s ▸ ● train 4h 15m / 5h`: the declared
/// phases, fitted to `width` cells; `None` when the job declares none.
pub(super) fn render_phase_strip(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> Option<String> {
    if !has_declared_phases(m) {
        return None;
    }
    let style = &m.style;
    let strip = m.snapshot.phase_strip.as_ref()?;
    let overlays = strip
        .active_overlays
        .iter()
        .map(|ov| {
            let tag = format!(
                "[{}:{} {}]",
                sanitize_plain_text(&ov.track),
                sanitize_plain_text(&ov.name),
                format_duration_human(ov.elapsed_seconds)
            );
            if ov.overrun {
                format!("{} {tag}", style.warning(g.warn))
            } else {
                tag
            }
        })
        .collect::<Vec<_>>();
    let arrow = format!(" {} ", style.muted(g.select));
    let lead = style.muted("PHASE");
    let build = |detail: PhaseChipDetail| {
        let chips = strip
            .main_phases
            .iter()
            .map(|item| styled_phase_chip(style, item.state, &phase_chip_text(item, detail, g)))
            .collect::<Vec<_>>();
        let mut line = if chips.is_empty() {
            lead.clone()
        } else {
            format!("{lead} {}", chips.join(&arrow))
        };
        for overlay in &overlays {
            line.push(' ');
            line.push_str(overlay);
        }
        line
    };
    for detail in [
        PhaseChipDetail::Full,
        PhaseChipDetail::CompletedElapsed,
        PhaseChipDetail::CompletedName,
    ] {
        let line = build(detail);
        if visible_width(&line) <= width {
            return Some(line);
        }
    }
    // Still too wide: count the completed phases instead of naming them,
    // then keep whole chips from the active phase on.
    let chips = strip
        .main_phases
        .iter()
        .map(|item| {
            styled_phase_chip(
                style,
                item.state,
                &phase_chip_text(item, PhaseChipDetail::CompletedName, g),
            )
        })
        .collect::<Vec<_>>();
    let done = strip
        .main_phases
        .iter()
        .take_while(|item| {
            matches!(
                item.state,
                crate::job::measurements::LivePhaseStripItemState::Completed
                    | crate::job::measurements::LivePhaseStripItemState::CompletedOverrun
            )
        })
        .count()
        .min(chips.len().saturating_sub(1));
    let earlier = if done > 0 {
        format!("{} {done} done{arrow}", style.success(g.ok))
    } else {
        String::new()
    };
    let room = width.saturating_sub(visible_width(&lead) + 1 + visible_width(&earlier));
    let mut line = format!(
        "{lead} {earlier}{}",
        fit_segments(&chips[done..], &arrow, room, g, style)
    );
    for overlay in &overlays {
        if visible_width(&line) + 1 + visible_width(overlay) <= width {
            line.push(' ');
            line.push_str(overlay);
        }
    }
    Some(line)
}

/// `✓ queue ▸ ✓ start ▸ ● run ▸ · stop`: where a job without declared
/// phases stands, or where it failed.
fn stage_trail(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let style = &m.style;
    let current = current_canonical_phase(m);
    let stages = [
        (CanonicalPhase::Queue, "queue"),
        (CanonicalPhase::BootToReady, "start"),
        (CanonicalPhase::ActiveRun, "run"),
        (CanonicalPhase::Teardown, "stop"),
    ];
    let rank = |phase: CanonicalPhase| match phase {
        CanonicalPhase::Queue => 0u8,
        CanonicalPhase::BootToReady => 1,
        CanonicalPhase::ActiveRun => 2,
        CanonicalPhase::Teardown => 3,
        CanonicalPhase::Done => 4,
    };
    let cur_rank = rank(current);
    // A failed run marks the phase it failed in and leaves later phases
    // unreached instead of checking all of them.
    let failed_rank = (m.snapshot.scheduler.terminal && m.snapshot.scheduler.failed)
        .then(|| rank(failed_in_phase(m)));
    let mut parts = Vec::with_capacity(stages.len());
    for (phase, label) in stages {
        let r = rank(phase);
        if let Some(failed_rank) = failed_rank {
            parts.push(match r.cmp(&failed_rank) {
                std::cmp::Ordering::Less => format!("{} {label}", style.success(g.ok)),
                std::cmp::Ordering::Equal => format!("{} {label}", style.danger(g.fail)),
                std::cmp::Ordering::Greater => style.muted(&format!("{} {label}", g.dot)),
            });
            continue;
        }
        // Done and current stages tint their glyph; the label stays plain.
        let item = if r < cur_rank {
            format!("{} {label}", style.success(g.ok))
        } else if r == cur_rank {
            format!("{} {label}", style.info(g.active))
        } else {
            style.muted(&format!("{} {label}", g.dot))
        };
        parts.push(item);
    }
    let arrow = format!(" {} ", style.muted(g.select));
    parts.join(&arrow)
}

/// The status row, with the stage trail at its right end where a job
/// without declared phases leaves room for it.
pub(super) fn header_status_row(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let status = header_attention_row(m, g, width, true);
    let declared = has_declared_phases(m);
    // A run that ended well passed every stage.
    let done = m.snapshot.scheduler.terminal && !m.snapshot.scheduler.failed;
    if declared || done || m.band_mode == BandMode::Off {
        return status;
    }
    let trail = stage_trail(m, g);
    if visible_width(&status) + 3 + visible_width(&trail) > width {
        return status;
    }
    compose_left_right(&status, &trail, width)
}

/// `JOBS  job 4 of 4 · ‹ 3 earlier  │  ● 94825 train    J list`:
/// the tracked jobs around the watched one, with its position and how many
/// jobs did not fit on either side. Job IDs are never cut: a job that does
/// not fit whole is counted, not shown.
pub(super) fn render_jobs_strip(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    let current = &m.snapshot.record;
    // The state glyph carries the colour; IDs and names stay plain.
    let segment = |job: &ListedJob, with_name: bool| {
        let job_id = sanitize_plain_text(&job.record.job_id);
        let label = if with_name {
            format!("{job_id} {}", sanitize_plain_text(&job.name))
        } else {
            job_id.into_owned()
        };
        let glyph = job.state.glyph(g);
        if same_job(&job.record, current) {
            if style.color() {
                style.highlight(&format!("{glyph} {label}"))
            } else {
                format!("[{glyph} {label}]")
            }
        } else {
            format!("{} {label}", job.state.styled(style, glyph))
        }
    };
    let total = m.jobs.len();
    let current_index = m
        .jobs
        .iter()
        .position(|job| same_job(&job.record, current))
        .unwrap_or(0);
    // The footer has the keys that switch jobs.
    let hint = style.muted("J list");
    let of = if m.jobs_total > total {
        format!(
            "job {} of {total} recent ({} tracked)",
            current_index + 1,
            m.jobs_total
        )
    } else {
        format!("job {} of {total}", current_index + 1)
    };
    let lead = format!("{}  {}", style.heading("JOBS"), style.muted(&of));
    let gap = format!("  {}  ", style.muted(g.dot));
    // At least three cells between the strip and the key hint.
    let budget_for = |hint: &str| {
        width.saturating_sub(visible_width(&lead) + visible_width(&gap) + visible_width(hint) + 3)
    };
    let separator = format!("  {}  ", style.muted(g.vbar));
    let sep_w = visible_width(&separator);
    let earlier_text = |count: usize| style.muted(&format!("{} {count} earlier", g.earlier));
    let later_text = |count: usize| style.muted(&format!("{} {count} later", g.more));
    let segments = m
        .jobs
        .iter()
        .map(|job| segment(job, true))
        .collect::<Vec<_>>();
    // Cells used by jobs `start..end` with their overflow markers.
    let used = |start: usize, end: usize, current_segment: &str| {
        let mut cells = 0usize;
        let mut parts = 0usize;
        if start > 0 {
            cells += visible_width(&earlier_text(start));
            parts += 1;
        }
        for (index, job_segment) in segments.iter().enumerate().take(end).skip(start) {
            cells += if index == current_index {
                visible_width(current_segment)
            } else {
                visible_width(job_segment)
            };
            parts += 1;
        }
        if end < total {
            cells += visible_width(&later_text(total - end));
            parts += 1;
        }
        cells + parts.saturating_sub(1) * sep_w
    };
    // The watched job with its name if that fits, else its ID alone.
    let named = segments[current_index].clone();
    let id_only = segment(&m.jobs[current_index], false);
    let budget = budget_for(&hint);
    let current_segment = if used(current_index, current_index + 1, &named) <= budget {
        named
    } else {
        id_only
    };
    // Show as many earlier jobs as fit, then as many later ones.
    let mut start = current_index;
    while start > 0 && used(start - 1, current_index + 1, &current_segment) <= budget {
        start -= 1;
    }
    let mut end = current_index + 1;
    while end < total && used(start, end + 1, &current_segment) <= budget {
        end += 1;
    }
    let mut parts = Vec::new();
    if start > 0 {
        parts.push(earlier_text(start));
    }
    for (index, job_segment) in segments.iter().enumerate().take(end).skip(start) {
        parts.push(if index == current_index {
            current_segment.clone()
        } else {
            job_segment.clone()
        });
    }
    if end < total {
        parts.push(later_text(total - end));
    }
    let left = format!("{lead}{gap}{}", parts.join(&separator));
    compose_left_right(&left, &hint, width)
}
