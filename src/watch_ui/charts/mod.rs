//! Render live and archived telemetry series at the requested time scale.

mod panel;
mod series;
mod tracks;

pub(super) use self::panel::render_telemetry_panel;

use self::series::format_metric_value;
use super::model::WatchFrameModel;
use super::telemetry::{
    LiveSeries, LiveUptime, TelemetryTickSample, gpu_is_primary, live_uptime_for,
    telemetry_history_interval,
};
use super::widgets::{Glyphs, compose_left_right};
use crate::insight::run_telemetry::{
    RunHealthInput, RunHealthTone, derive_run_health, percentile_linear,
};
use crate::job::measurements::{UtilizationSummary, format_uptime_pct_floor};

/// A whole number, rounded half away from zero like the header gauges'
/// `round()`. Every number a frame shows twice goes through here: `{:.0}`
/// alone rounds halves to even, so 32.5 % read 32 % in the panel and 33 % in
/// the header of the same frame, and 900.5 W read 900 W and 901 W.
pub(super) fn whole(value: f64) -> String {
    // `+ 0.0` turns a rounded `-0.0` into `0`.
    format!("{:.0}", value.round() + 0.0)
}

/// `M:SS` (or `H:MM:SS`) for the time ruler, without a sign.
fn ruler_clock(seconds: f64) -> String {
    let total = seconds.max(0.0).round() as u64;
    if total >= 3_600 {
        format!(
            "{}:{:02}:{:02}",
            total / 3_600,
            (total % 3_600) / 60,
            total % 60
        )
    } else {
        format!("{}:{:02}", total / 60, total % 60)
    }
}

/// `+M:SS` (or `+H:MM:SS`) offsets for the time ruler and finding windows.
pub(super) fn ruler_label(seconds: f64) -> String {
    format!("+{}", ruler_clock(seconds))
}

/// What the time ruler counts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RulerAnchor {
    /// Offsets after the chart start (`+0:00 … +1:32:40`).
    Start,
    /// Time before the chart end, which reads `now` for a live job and
    /// `end` for a finished one (`-15:00 … now`).
    End(&'static str),
}

/// Time ruler of exactly `cells` cells counting from the chart start.
pub(super) fn render_time_ruler(span_seconds: f64, cells: usize) -> String {
    render_anchored_ruler(span_seconds, cells, RulerAnchor::Start)
}

/// Time ruler of exactly `cells` cells: both ends, and quarter marks
/// wherever they fit without colliding.
fn render_anchored_ruler(span_seconds: f64, cells: usize, anchor: RulerAnchor) -> String {
    /// Writes `label` at `position` unless it would touch another label.
    fn place(row: &mut [char], position: usize, label: &str) {
        let chars = label.chars().collect::<Vec<_>>();
        let cells = row.len();
        let start = position.min(cells.saturating_sub(chars.len()));
        let end = start + chars.len();
        let free = (start.saturating_sub(2)..(end + 2).min(cells)).all(|index| row[index] == ' ');
        if end <= cells && free {
            row[start..end].copy_from_slice(&chars);
        }
    }
    let label_at = |fraction: f64| match anchor {
        RulerAnchor::Start => ruler_label(span_seconds * fraction),
        RulerAnchor::End(end) if fraction >= 1.0 => end.to_string(),
        RulerAnchor::End(_) => format!("-{}", ruler_clock(span_seconds * (1.0 - fraction))),
    };
    let mut row = vec![' '; cells];
    let start_label = label_at(0.0);
    place(&mut row, 0, &start_label);
    let end_label = label_at(1.0);
    place(
        &mut row,
        cells.saturating_sub(end_label.chars().count()),
        &end_label,
    );
    let mut previous = start_label;
    for quarter in 1..4 {
        let label = label_at(quarter as f64 / 4.0);
        // Short spans round several ticks to the same second; label it once.
        if label == previous || label == end_label {
            continue;
        }
        let center = cells * quarter / 4;
        place(
            &mut row,
            center.saturating_sub(label.chars().count() / 2),
            &label,
        );
        previous = label;
    }
    row.into_iter().collect()
}

/// Sampler interval in seconds: the finished run's, else the live
/// sampler's.
pub(super) fn sampler_interval_seconds(m: &WatchFrameModel<'_>) -> Option<u64> {
    m.telemetry
        .finished
        .map(|run| run.headline.interval_seconds)
        .or_else(|| m.telemetry.current.and_then(|t| t.interval_seconds))
        .filter(|interval| *interval > 0)
}

/// Whether the job has no GPU to chart: no GPU reading exists anywhere and
/// the spec does not ask for GPUs (or cannot be read).
pub(super) fn job_is_cpu_only(m: &WatchFrameModel<'_>) -> bool {
    if m.telemetry.gpu_requested == Some(true) {
        return false;
    }
    let gpu_reading = |sample: &TelemetryTickSample| {
        sample.gpu_util_pct.is_some() || sample.vram_pct.is_some() || sample.power_w.is_some()
    };
    !(m.telemetry.history.iter().any(gpu_reading)
        || m.telemetry.recent.iter().any(gpu_reading)
        || m.telemetry.current.is_some_and(|t| !t.gpu_nodes.is_empty())
        || m.telemetry
            .finished
            .is_some_and(|run| run.gpu_util.is_some()))
}

/// Telemetry uptime in whole percent, never rounded up (as the report
/// floors it), so `99.96` reads `99%`.
pub(super) fn floor_percent(percent: f64) -> u64 {
    if percent >= 100.0 {
        100
    } else {
        percent.max(0.0).floor() as u64
    }
}

/// Telemetry uptime in whole percent routed through [`format_uptime_pct_floor`]
/// so any non-zero unobserved time never displays as `100%`.
pub(super) fn floor_uptime_percent(percent: f64, unobserved_seconds: f64) -> u64 {
    floor_percent(format_uptime_pct_floor(percent, unobserved_seconds))
}

/// Computes live telemetry uptime for `m`, incorporating job start origin,
/// live wall-clock time for active stalls, and the per-node max gap tracked
/// by the sampler tail.
pub(super) fn live_uptime_for_model(m: &WatchFrameModel<'_>) -> Option<LiveUptime> {
    let history = m.telemetry.history;
    let interval = telemetry_history_interval(history, sampler_interval_seconds(m));
    let origin = m.snapshot.job_started_at_unix.filter(|&start| start > 0);
    let now_if_live = (!m.snapshot.scheduler.terminal && !m.archive_mode).then_some(m.now);
    live_uptime_for(
        history,
        interval,
        origin,
        now_if_live,
        m.telemetry.max_node_gap_s,
    )
}

fn live_telemetry_node_counts(m: &WatchFrameModel<'_>) -> (usize, usize) {
    let history = m.telemetry.history;
    m.telemetry
        .current
        .and_then(|telemetry| telemetry.uptime_node_coverage(gpu_is_primary(history)))
        .or_else(|| {
            history
                .last()
                .filter(|sample| sample.nodes_expected > 0)
                .map(|sample| (sample.nodes_reporting, sample.nodes_expected))
        })
        .unwrap_or((0, 0))
}

/// `2/2 · telemetry uptime 97%`: the nodes that reported and the telemetry
/// uptime, from the shared derivation for a finished run and from the
/// history so far for a live one.
pub(super) fn telemetry_nodes_text(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    if let Some(run) = m.telemetry.finished {
        let nodes = format!(
            "{}/{}",
            run.headline.observed_nodes, run.headline.expected_nodes
        );
        // The status row states the uptime of a non-failed finished run;
        // failed runs lead with failure details instead, so keep uptime here.
        if !m.snapshot.scheduler.failed {
            return nodes;
        }
        let uptime = run.headline.telemetry_uptime_pct.map_or_else(
            || "no samples".to_string(),
            |pct| {
                format!(
                    "telemetry uptime {}%",
                    floor_uptime_percent(pct, run.headline.unobserved_seconds.unwrap_or(0.0))
                )
            },
        );
        return if run.headline.expected_nodes > 0 {
            format!("{nodes} {} {uptime}", g.dot)
        } else {
            uptime
        };
    }
    let (reporting, expected) = live_telemetry_node_counts(m);
    let uptime = live_uptime_for_model(m).map_or_else(
        || "no samples yet".to_string(),
        |uptime| {
            format!(
                "telemetry uptime {}%",
                floor_uptime_percent(uptime.percent, uptime.missing_seconds as f64)
            )
        },
    );
    if expected > 0 {
        format!("{reporting}/{expected} {} {uptime}", g.dot)
    } else {
        uptime
    }
}

/// Colors a coverage statement by the shared run-health rules, so the one-row
/// digest and the full panel agree: a run measured but for a short tail reads
/// plain, a partly measured one is a warning. Coverage is judged on its own
/// here; whether the job failed is the status row's message.
fn toned_coverage(m: &WatchFrameModel<'_>, text: &str) -> String {
    let (uptime, evidence, unobserved, nodes) = match m.telemetry.finished {
        Some(run) => (
            run.headline.telemetry_uptime_pct,
            Some(run.energy_evidence),
            run.headline.unobserved_seconds,
            (run.headline.observed_nodes, run.headline.expected_nodes),
        ),
        None => {
            let uptime = live_uptime_for_model(m);
            (
                uptime.map(|uptime| uptime.percent),
                None,
                uptime.map(|uptime| uptime.missing_seconds as f64),
                live_telemetry_node_counts(m),
            )
        }
    };
    let health = derive_run_health(&RunHealthInput {
        scheduler_state: "COMPLETED",
        terminal: true,
        metrics_enabled: true,
        cpu_only_job: job_is_cpu_only(m),
        telemetry_uptime_pct: uptime,
        allocation_evidence: evidence,
        unobserved_seconds: unobserved,
        ..RunHealthInput::default()
    });
    if health.tone == RunHealthTone::Warning || nodes.0 < nodes.1 {
        m.style.warning(text)
    } else {
        text.to_string()
    }
}

/// One row standing in for the telemetry panel where it does not fit by
/// default (`P` shows it): the run's GPU and CPU p95 and the node coverage,
/// which is where a problem in the hidden charts shows first.
pub(super) fn render_telemetry_digest(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    let live = m
        .telemetry
        .live_run_stats
        .filter(|_| m.telemetry.finished.is_none());
    let p95_label = if live.is_some_and(|stats| stats.approximate()) {
        format!("p95{}", g.approx)
    } else {
        "p95".to_string()
    };
    let history = m.telemetry.history;
    let p95 = |finished: Option<&UtilizationSummary>,
               series: LiveSeries,
               pick: fn(&TelemetryTickSample) -> Option<f64>| {
        match m.telemetry.finished {
            Some(_) => finished.and_then(|summary| summary.p95),
            None => live.and_then(|stats| stats.summary(series).1).or_else(|| {
                percentile_linear(&history.iter().filter_map(pick).collect::<Vec<_>>(), 95.0)
            }),
        }
    };
    let mut parts = Vec::new();
    if !job_is_cpu_only(m) {
        let value = p95(
            m.telemetry.finished.and_then(|run| run.gpu_util.as_ref()),
            LiveSeries::GpuUtil,
            |sample| sample.gpu_util_pct,
        );
        parts.push(format!(
            "GPU {p95_label} {}",
            format_metric_value(value, "%", g)
        ));
    }
    let value = p95(
        m.telemetry.finished.and_then(|run| run.cpu_util.as_ref()),
        LiveSeries::CpuUtil,
        |sample| sample.cpu_util_pct,
    );
    parts.push(format!(
        "CPU {p95_label} {}",
        format_metric_value(value, "%", g)
    ));
    let nodes = telemetry_nodes_text(m, g);
    parts.push(if m.telemetry.finished.is_some() {
        format!("nodes {}", toned_coverage(m, &nodes))
    } else {
        toned_coverage(m, &nodes)
    });
    let left = format!(
        "{}  {}",
        style.heading("TELEMETRY"),
        parts.join(&format!(" {} ", style.muted(g.vbar)))
    );
    compose_left_right(&left, &style.muted("P graphs"), width)
}
