//! Priority-ordered header attention row, alert counting, and failure advice rows.

use super::gauges::{fallback_terminal_summary_evidence, headline_segments};
use super::{METRICS_STALE_AFTER_SECONDS, job_elapsed_seconds, metrics_age_seconds};
use crate::insight::run_telemetry::{RunHealthInput, RunHealthTone, derive_run_health};
use crate::insight::service_graph::service_was_launched;
use crate::job::observations::{JobState, PsServiceRow, walltime_progress_percent};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;
use crate::watch_ui::charts::{floor_uptime_percent, job_is_cpu_only};
use crate::watch_ui::footer::{last_known_state, queued_banner};
use crate::watch_ui::model::{WatchFrameModel, job_is_queued};
use crate::watch_ui::selection::service_matches_failure;
use crate::watch_ui::services::{service_display_label, waiting_for};
use crate::watch_ui::telemetry::WatchTelemetry;
use crate::watch_ui::text::{pad_line, sanitize_plain_text, visible_width, wrap_words};
use crate::watch_ui::widgets::{GAUGE_DANGER_PERCENT, Glyphs, ellipsize, fit_segments};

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

pub(super) fn collect_attention_alert_count(m: &WatchFrameModel<'_>) -> usize {
    let mut count = 0usize;
    if m.snapshot.scheduler.failed || m.snapshot.services.iter().any(service_matches_failure) {
        count += 1;
    }
    if m.status.error_banner.is_some() {
        count += 1;
    }
    if m.walltime_progress
        .is_some_and(|progress| walltime_progress_percent(progress) >= GAUGE_DANGER_PERCENT)
    {
        count += 1;
    }
    if let Some(telemetry) = m.telemetry.current {
        count += telemetry.warnings.len();
        if metrics_age_seconds(m).is_some_and(|age| age >= METRICS_STALE_AFTER_SECONDS) {
            count += 1;
        }
    }
    count
}

/// `✓ 1 ready · 1 running · 1 waiting`: the services counted by the state
/// label their rows show, so the header and the table always agree.
pub(in crate::watch_ui) fn factual_service_counts(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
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
pub(in crate::watch_ui) fn attention_row_shows_error(m: &WatchFrameModel<'_>) -> bool {
    m.status.error_banner.is_some()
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
pub(in crate::watch_ui) fn failure_advice_rows(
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

pub(in crate::watch_ui) fn header_attention_row(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    full_chrome: bool,
) -> String {
    let style = &m.style;
    let scheduler = &m.snapshot.scheduler;
    let services = &m.snapshot.services;

    // 1. Terminal states (with one-shot summary when available).
    if scheduler.terminal {
        return terminal_attention_row(m, g, width, full_chrome);
    }

    // 2. Active failing services.
    if let Some(row) = failing_services_row(m, g, width) {
        return row;
    }

    // 3. Live probe / refresh / log read errors (never hidden behind 4s notices).
    if let Some(error) = m.status.error_banner.as_deref() {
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
    if !full_chrome && let Some(row) = compact_walltime_warning_row(m, g, width) {
        return row;
    }

    // 5. Watchdog & telemetry coverage / staleness warnings.
    if let Some(row) = telemetry_warning_row(m, g, width) {
        return row;
    }

    // 6. Queued / scheduler detail / starting / waiting.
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
    if let Some(row) = pending_services_row(m, g, width) {
        return row;
    }
    if !services.is_empty()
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

fn terminal_attention_row(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    full_chrome: bool,
) -> String {
    let style = &m.style;
    let scheduler = &m.snapshot.scheduler;
    let services = &m.snapshot.services;
    let state = sanitize_plain_text(&scheduler.state);
    let (
        telemetry_uptime_pct,
        allocation_evidence,
        unobserved_seconds,
        major_gpu_waste_reason,
        metrics_enabled,
    ) = if let Some(run) = m.telemetry.finished {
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
        let has_metrics_signal = m.telemetry.current.is_some()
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
        .current
        .and_then(|telemetry| telemetry.terminal_summary.as_ref())
    {
        let energy_ev = m
            .telemetry
            .current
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
    // Shared health reducer: 0% telemetry, <95% uptime, partial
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
    if let Some(run) = m.telemetry.finished {
        // The shared derivation: the numbers the HTML report states.
        if let Some(wall) = run.wall_seconds {
            parts.push(format_duration_human(wall));
        }
        parts.extend(headline_segments(&run.headline, g));
    } else if let Some(summary) = m
        .telemetry
        .current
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
                m.telemetry.current.and_then(WatchTelemetry::node_coverage)
            {
                parts.push(format!("nodes {reporting}/{expected}"));
            }
        }
    } else {
        parts.push("all services finished".to_string());
    }
    let sep = format!(" {} ", style.muted(g.dot));
    fit_segments(&parts, &sep, width, g, style)
}

fn failing_services_row(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> Option<String> {
    let services = &m.snapshot.services;
    let total = services.len();
    let failing = services
        .iter()
        .filter(|service| service_matches_failure(service))
        .collect::<Vec<_>>();
    let first = failing.first()?;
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
    Some(toned_lead_row(
        g.warn,
        &text,
        StyleContext::danger,
        &m.style,
        width,
        g,
    ))
}

fn compact_walltime_warning_row(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> Option<String> {
    let progress = m.walltime_progress?;
    let pct = walltime_progress_percent(progress);
    if pct < GAUGE_DANGER_PERCENT {
        return None;
    }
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
    let lead = format!("{} ", m.style.danger(g.warn));
    let room = width.saturating_sub(visible_width(&lead));
    Some(format!("{lead}{}", ellipsize(&text, room, g)))
}

fn telemetry_warning_row(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> Option<String> {
    let telemetry = m.telemetry.current?;
    let mut warnings: Vec<String> = telemetry
        .warnings
        .iter()
        .map(|warning| sanitize_plain_text(warning).into_owned())
        .collect();
    if let Some(age) = metrics_age_seconds(m).filter(|age| *age >= METRICS_STALE_AFTER_SECONDS) {
        warnings.push(format!("metrics {} old", format_duration_human(age)));
    }
    let first = warnings.first()?;
    let evidence_hint = format!(" {} v quality", g.dot);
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
        return Some(format!("{} {body}{suffix}", m.style.warning(g.warn)));
    }
    Some(toned_lead_row(
        g.warn,
        first,
        StyleContext::warning,
        &m.style,
        width,
        g,
    ))
}

fn pending_services_row(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> Option<String> {
    let services = &m.snapshot.services;
    let total = services.len();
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
    if pending.is_empty() {
        return None;
    }
    let glyph = if starting.is_empty() {
        g.busy
    } else {
        g.starting
    };
    let lead = format!("{} ", m.style.warning(glyph));
    let room = width.saturating_sub(visible_width(&lead));
    let text = pending.join(&format!(" {} ", g.dot));
    Some(format!("{lead}{}", ellipsize(&text, room, g)))
}
