//! Header resource gauge row and allocation-evidence formatting helpers.

use super::{job_elapsed_seconds, metrics_age_seconds, metrics_current_limit};
use crate::insight::run_telemetry::RunTelemetryHeadline;
use crate::job::measurements::{AllocationEvidence, CollectorCoverageScope, UtilizationSummary};
use crate::job::observations::walltime_progress_percent;
use crate::term::StyleContext;
use crate::time_util::{format_duration_human, format_gpu_time};
use crate::watch_ui::charts::{floor_uptime_percent, job_is_cpu_only, whole};
use crate::watch_ui::model::{WatchFrameModel, job_is_queued};
use crate::watch_ui::telemetry::{WatchTelemetry, WatchTerminalSummary, format_bytes_compact};
use crate::watch_ui::text::sanitize_plain_text;
use crate::watch_ui::widgets::{
    GAUGE_DANGER_PERCENT, GAUGE_WARN_PERCENT, Glyphs, Tint, fit_segments, format_compact_duration,
    gauge_bar, memory_usage_text, mib_to_gib,
};

/// Threshold color for gauges where high is bad (walltime, memory).
fn gauge_tone(percent: u64) -> Tint {
    if percent >= GAUGE_DANGER_PERCENT {
        StyleContext::danger
    } else if percent >= GAUGE_WARN_PERCENT {
        StyleContext::warning
    } else {
        StyleContext::success
    }
}

pub(in crate::watch_ui) fn format_energy_compact(wh: f64) -> String {
    crate::domain::format_energy_wh(wh)
}

/// An allocation-wide total in the report's words: the plain value when the
/// telemetry supports it, `≥` and the value for a lower bound, and `—` (not
/// stated) when the allocation was only partly observed.
pub(in crate::watch_ui) fn evidence_value(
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
pub(in crate::watch_ui) fn evidence_note(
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
pub(in crate::watch_ui) fn headline_segments(
    headline: &RunTelemetryHeadline,
    g: &Glyphs,
) -> Vec<String> {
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
pub(in crate::watch_ui) fn fallback_terminal_summary_evidence(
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
pub(in crate::watch_ui) fn header_gauge_row(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> String {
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
    if let Some(run) = m.telemetry.finished {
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
        if let Some(rss) = m
            .telemetry
            .current
            .and_then(|telemetry| telemetry.max_rss_bytes)
        {
            segments.push(format!("RSS {}", format_bytes_compact(rss)));
        }
        let sep = format!(" {} ", style.muted(g.vbar));
        return fit_segments(&segments, &sep, width, g, style);
    }
    if let Some(telemetry) = m.telemetry.current {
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
