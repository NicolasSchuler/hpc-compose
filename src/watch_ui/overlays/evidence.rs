//! Telemetry data-quality, collector status, and heuristic pattern overlay (`v`).

use super::{overlay_centered_box, scrolled_rows, segment_lines};
use crate::insight::patterns::{PatternFinding, PatternSeverity};
use crate::job::measurements::{
    AllocationEvidence, CollectorCoverageScope, CollectorCoverageSummary,
};
use crate::term::StyleContext;
use crate::time_util::{format_duration_human, format_gpu_time};
use crate::watch_ui::charts::{
    floor_uptime_percent, job_is_cpu_only, live_uptime_for_model, ruler_label,
    sampler_interval_seconds,
};
use crate::watch_ui::header::{
    evidence_note, evidence_value, fallback_terminal_summary_evidence, format_energy_compact,
    headline_segments,
};
use crate::watch_ui::model::{WatchFrameModel, shown_findings};
use crate::watch_ui::services::FINDING_WRAP_MIN_WIDTH;
use crate::watch_ui::telemetry::{WatchTelemetry, telemetry_history_interval};
use crate::watch_ui::text::{pad_line, sanitize_plain_text, visible_width, wrap_words};
use crate::watch_ui::widgets::{Glyphs, OVERLAY_FRAME_INSET_X, ellipsize};

/// `gpu  ▲ gaps · nodes 2/2 · 27 degraded ticks · reason`: one collector's
/// status in plain words, the reason wrapped under it (at most two lines)
/// when the row is wider than `inner`. A running job says whether the
/// collector is incomplete right now, so a gap that has recovered does not
/// read as a current fault.
pub(in crate::watch_ui) fn collector_status_lines(
    summary: &CollectorCoverageSummary,
    running: bool,
    g: &Glyphs,
    style: &StyleContext,
    inner: usize,
) -> Vec<String> {
    let coverage = &summary.coverage;
    let incomplete_now = coverage.is_incomplete_now();
    let (mark, word) = if running {
        match (incomplete_now, coverage.degraded) {
            (true, _) => (style.warning(g.warn), "incomplete now"),
            (false, true) => (style.success(g.ok), "complete now, gaps earlier"),
            (false, false) => (style.success(g.ok), "complete"),
        }
    } else if coverage.degraded || incomplete_now {
        (style.warning(g.warn), "gaps")
    } else {
        (style.success(g.ok), "complete")
    };
    let mut parts = vec![format!("{mark} {word}")];
    parts.push(format!(
        "nodes {}/{}",
        coverage.observed_nodes, coverage.expected_nodes
    ));
    if coverage.scope == CollectorCoverageScope::BatchNode {
        parts.push("batch node only".to_string());
    }
    if let Some(ticks) = coverage.degraded_ticks.filter(|ticks| *ticks > 0) {
        parts.push(format!(
            "{ticks} degraded tick{}",
            if ticks == 1 { "" } else { "s" }
        ));
    }
    let collector = sanitize_plain_text(&summary.collector);
    let lead = format!("  {} ", pad_line(&collector, 5));
    let sep = format!(" {} ", g.dot);
    let line = format!("{lead}{}", parts.join(&sep));
    let Some(reason) = coverage.reason.as_deref().filter(|r| !r.trim().is_empty()) else {
        return vec![line];
    };
    let reason = sanitize_plain_text(reason);
    let one_line = format!("{line}{sep}{reason}");
    if visible_width(&one_line) <= inner {
        return vec![one_line];
    }
    // The reason wraps under the status rather than running off the box.
    let indent = visible_width(&lead);
    let mut lines = vec![line];
    let mut wrapped = wrap_words(&reason, inner.saturating_sub(indent).max(12));
    if wrapped.len() > 2 {
        wrapped.truncate(2);
        if let Some(last) = wrapped.last_mut() {
            last.push_str(g.ellipsis);
        }
    }
    lines.extend(
        wrapped
            .into_iter()
            .map(|part| format!("{}{}", " ".repeat(indent), style.muted(&part))),
    );
    lines
}

/// The quality overlay (`v`): telemetry uptime, sampling interval and chart
/// resolution, partial stretches, totals with their evidence class,
/// collector status, and the heuristic findings. A finished or archived run
/// states the shared derivation's numbers (the HTML report's); a live run
/// states its history so far in the same words.
pub(in crate::watch_ui) fn overlay_evidence(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    chart_seconds_per_column: Option<u64>,
) -> (Vec<String>, usize) {
    let style = &m.style;
    let inner = width.saturating_sub(OVERLAY_FRAME_INSET_X);
    let sep = format!(" {} ", g.dot);
    let running = !m.snapshot.scheduler.terminal && !m.archive_mode;

    let mut lines = vec![
        format!(
            "Job {}{sep}{}{}",
            sanitize_plain_text(&m.snapshot.record.job_id),
            sanitize_plain_text(&m.snapshot.scheduler.state),
            if m.archive_mode {
                format!("{sep}archive replay")
            } else {
                String::new()
            }
        ),
        String::new(),
        style.heading("Telemetry"),
    ];
    append_telemetry_section(&mut lines, m, g, inner, &sep, chart_seconds_per_column);
    append_totals_section(&mut lines, m, g, inner, &sep);
    append_collectors_section(&mut lines, m, running, g, inner);

    lines.push(String::new());
    lines.push(
        style.heading(if m.telemetry.finished.is_some() || !running {
            "Patterns (heuristic, whole run)"
        } else {
            "Patterns (heuristic, run so far)"
        }),
    );

    // The box shrinks to its height: wrapped summaries give way to their
    // one-line forms, and the full form scrolls when that is not enough.
    let rows = body.len().saturating_sub(2);
    let assembled = [true, false]
        .into_iter()
        .map(|wrap| [lines.clone(), evidence_pattern_lines(m, g, inner, wrap)].concat())
        .find(|assembled| assembled.len() <= rows)
        .unwrap_or_else(|| [lines.clone(), evidence_pattern_lines(m, g, inner, true)].concat());
    let (assembled, scroll) = scrolled_rows(assembled, rows, m.overlays.scroll, g, style);
    (
        overlay_centered_box(
            body,
            " Data Quality & Patterns ",
            assembled,
            g,
            style,
            width,
        ),
        scroll,
    )
}

fn append_telemetry_section(
    lines: &mut Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    inner: usize,
    sep: &str,
    chart_seconds_per_column: Option<u64>,
) {
    let style = &m.style;
    let mut sampling = match m.telemetry.finished {
        Some(run) => {
            lines.extend(segment_lines(
                &headline_segments(&run.headline, g),
                sep,
                inner,
                g,
            ));
            Some(vec![format!(
                "sampled every {} ({} samples)",
                format_duration_human(run.headline.interval_seconds.max(1)),
                run.headline.sample_count
            )])
        }
        None => {
            let sampler = sampler_interval_seconds(m);
            match live_uptime_for_model(m) {
                Some(uptime) => {
                    let mut segments = vec![format!(
                        "telemetry uptime {}%",
                        floor_uptime_percent(uptime.percent, uptime.missing_seconds as f64)
                    )];
                    if uptime.largest_gap_seconds > 0 {
                        segments.push(format!(
                            "largest gap {}",
                            format_duration_human(uptime.largest_gap_seconds)
                        ));
                    }
                    // `no gaps` only when nothing is missing: ticks where
                    // part of the fleet reported are unobserved node-time.
                    if uptime.missing_seconds > 0 {
                        segments.push(format!(
                            "{} unobserved",
                            format_duration_human(uptime.missing_seconds)
                        ));
                    } else if uptime.percent < 100.0 {
                        segments.push("<1s unobserved".to_string());
                    } else if uptime.percent >= 100.0 && uptime.largest_gap_seconds == 0 {
                        segments.push("no gaps".to_string());
                    }
                    if let Some((reporting, expected)) =
                        m.telemetry.current.and_then(WatchTelemetry::node_coverage)
                    {
                        segments.push(format!("nodes {reporting}/{expected}"));
                    }
                    lines.extend(segment_lines(&segments, sep, inner, g));
                }
                None => lines.push(style.muted("  no telemetry samples yet")),
            }
            sampler
                .map(|interval| vec![format!("sampled every {}", format_duration_human(interval))])
        }
    };
    if let Some(per_column) = chart_seconds_per_column {
        sampling.get_or_insert_with(Vec::new).push(format!(
            "charts: one point per {} ({})",
            format_duration_human(per_column),
            m.telemetry.window.label()
        ));
    }
    if let Some(segments) = sampling {
        lines.extend(segment_lines(&segments, sep, inner, g));
    }
    if let Some(run) = m.telemetry.finished {
        const SHOWN_STRETCHES: usize = 3;
        for stretch in run.partial_stretches.iter().take(SHOWN_STRETCHES) {
            lines.push(format!(
                "  {} Partial telemetry ({} of {} nodes){sep}{}{}{}",
                style.warning(g.shade),
                stretch.observed_nodes,
                stretch.expected_nodes,
                ruler_label(stretch.start_rel_s),
                g.dash,
                ruler_label(stretch.end_rel_s),
            ));
        }
        if run.partial_stretches.len() > SHOWN_STRETCHES {
            lines.push(style.muted(&format!(
                "  +{} more partial stretches",
                run.partial_stretches.len() - SHOWN_STRETCHES
            )));
        }
    }
}

fn append_totals_section(
    lines: &mut Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    inner: usize,
    sep: &str,
) {
    if job_is_cpu_only(m) {
        return;
    }
    if let Some(run) = m.telemetry.finished {
        let uptime = run.headline.telemetry_uptime_pct;
        let unobserved = run.headline.unobserved_seconds.unwrap_or(0.0);
        let total = |label: &str, value: Option<String>, evidence: AllocationEvidence| {
            let value = evidence_value(value, evidence, g).unwrap_or_else(|| g.none.to_string());
            let mut segments = vec![format!("{label} {value}")];
            if evidence != AllocationEvidence::Complete {
                segments.push(evidence_note(evidence, uptime, unobserved, g));
            }
            segment_lines(&segments, sep, inner, g)
        };
        lines.extend(total(
            "GPU energy",
            run.energy_wh.map(format_energy_compact),
            run.energy_evidence,
        ));
        lines.extend(total(
            "Idle GPU time",
            run.idle_gpu_seconds.map(format_gpu_time),
            run.idle_evidence,
        ));
    } else if let Some(telemetry) = m.telemetry.current
        && let Some(summary) = telemetry.terminal_summary.as_ref()
    {
        let (energy_ev, idle_ev) = fallback_terminal_summary_evidence(summary, telemetry);
        let unobserved = summary.gap_seconds.unwrap_or(0) as f64;
        let total = |label: &str, value: Option<String>, evidence: AllocationEvidence| {
            let value = evidence_value(value, evidence, g)?;
            let mut segments = vec![format!("{label} {value}")];
            if evidence != AllocationEvidence::Complete {
                segments.push(evidence_note(evidence, summary.uptime_pct, unobserved, g));
            }
            Some(segment_lines(&segments, sep, inner, g))
        };
        if let Some(rows) = total(
            "GPU energy",
            summary.gpu_energy_wh.map(format_energy_compact),
            energy_ev,
        ) {
            lines.extend(rows);
        }
        if let Some(rows) = total(
            "Idle GPU time",
            summary
                .gpu_idle_seconds
                .map(|idle| format_gpu_time(idle as f64)),
            idle_ev,
        ) {
            lines.extend(rows);
        }
    }
}

fn append_collectors_section(
    lines: &mut Vec<String>,
    m: &WatchFrameModel<'_>,
    running: bool,
    g: &Glyphs,
    inner: usize,
) {
    let style = &m.style;
    lines.push(String::new());
    lines.push(style.heading("Collectors"));
    match m.telemetry.current {
        Some(telemetry) if !telemetry.collector_coverages.is_empty() => {
            for summary in &telemetry.collector_coverages {
                lines.extend(collector_status_lines(summary, running, g, style, inner));
            }
            if let Some(watchdog) = telemetry.watchdog_summary.as_deref() {
                lines.push(format!(
                    "  {} watchdog: {}",
                    style.warning(g.warn),
                    sanitize_plain_text(watchdog)
                ));
            }
        }
        Some(_) => lines.push(style.muted("  no collector status recorded yet")),
        None => lines.push(style.muted("  no telemetry recorded for this run")),
    }
}

fn evidence_pattern_lines(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    inner: usize,
    wrap: bool,
) -> Vec<String> {
    let style = &m.style;
    let history = m.telemetry.history;
    let findings = shown_findings(m);
    let mut out = Vec::new();
    if findings.is_empty() {
        out.push(
            style.muted(if m.telemetry.finished.is_none() && history.len() < 3 {
                "  needs at least 3 telemetry samples"
            } else {
                "  none detected"
            }),
        );
        return out;
    }
    // Without room to wrap, each finding takes its one-line form.
    let width = if wrap {
        inner
    } else {
        inner.min(FINDING_WRAP_MIN_WIDTH - 1)
    };
    out.extend(pattern_finding_lines(findings, g, style, width));
    let interval = m.telemetry.finished.map_or_else(
        || telemetry_history_interval(history, sampler_interval_seconds(m)),
        |run| run.pattern_interval_seconds,
    );
    out.push(style.muted(&format!(
        "  read at {} resolution: dips shorter than {} do not show",
        format_duration_human(interval.max(1)),
        format_duration_human(interval.max(1) * 2)
    )));
    out
}

/// Overlay rows of the findings: a finding whose full summary fits in
/// `width` cells takes one row; with room for a wrapped paragraph (at least
/// [`FINDING_WRAP_MIN_WIDTH`] cells) the full summary wraps under its title;
/// narrower, the row shows the one-line short summary
/// ([`PatternFinding::short_summary`]), then drops the window, and only then
/// cuts with an ellipsis.
fn pattern_finding_lines(
    findings: &[PatternFinding],
    g: &Glyphs,
    style: &StyleContext,
    width: usize,
) -> Vec<String> {
    let mut lines = Vec::new();
    for finding in findings {
        let mark = match finding.severity {
            PatternSeverity::Critical => style.danger(g.fail),
            PatternSeverity::Warn => style.warning(g.warn),
            PatternSeverity::Info => style.info(g.dot),
        };
        let window = finding
            .window_rel_s
            .map(|(start, end)| {
                format!(
                    " {} {}{}{}",
                    g.dot,
                    ruler_label(start),
                    g.dash,
                    ruler_label(end)
                )
            })
            .unwrap_or_default();
        let title = sanitize_plain_text(&finding.title);
        let summary = sanitize_plain_text(&finding.summary);
        let short_summary = sanitize_plain_text(&finding.short_summary);
        let head = format!("  {mark} {title}{}", style.muted(&window));
        let full = format!("{head} {} {summary}", g.dot);
        if visible_width(&full) <= width {
            lines.push(full);
        } else if width >= FINDING_WRAP_MIN_WIDTH {
            lines.push(head);
            let indent = "      ";
            lines.extend(
                wrap_words(&summary, width - indent.len())
                    .into_iter()
                    .map(|line| format!("{indent}{line}")),
            );
        } else {
            // The one-line form, without the window when that is what it
            // takes to keep the facts whole.
            let short = format!("{head} {} {short_summary}", g.dot);
            let bare = format!("  {mark} {title} {} {short_summary}", g.dot);
            lines.push(if visible_width(&short) <= width {
                short
            } else {
                ellipsize(&bare, width, g)
            });
        }
    }
    lines
}
