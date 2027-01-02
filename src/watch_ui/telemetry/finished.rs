//! Finished and archived run telemetry derivation shared with the HTML report.

use super::history::{
    TELEMETRY_RECENT_SECONDS, TELEMETRY_RING_CAPACITY, TelemetryTickSample, push_telemetry_sample,
};
use crate::insight::patterns::PatternFinding;
use crate::insight::run_telemetry::{
    CoverageWindow, LoadedRunTelemetry, RunTelemetryHeadline, best_observed_fraction,
    load_run_telemetry, window_is_partial,
};
use crate::job::measurements::{
    AllocationEvidence, GpuDeviceSampleRow, GpuNodeSummary, UtilizationSummary, summarize_gpu_rows,
};
use crate::job::repository::SubmissionRecord;
use crate::time_util::parse_rfc3339_utc_unix;
use std::collections::BTreeMap;
use std::path::Path;

/// Facts the watch screen states about a finished or archived run, taken
/// once from the shared run-telemetry derivation ([`load_run_telemetry`]):
/// the numbers, findings, and chart series the HTML report of the same run
/// states.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::watch_ui) struct FinishedRun {
    /// Telemetry uptime, largest gap, unobserved time, sampler interval, and
    /// observed nodes, as [`LoadedRunTelemetry::headline`] states them.
    pub(in crate::watch_ui) headline: RunTelemetryHeadline,
    /// Pattern findings of the whole run, most severe first.
    pub(in crate::watch_ui) findings: Vec<PatternFinding>,
    /// Tick spacing the pattern detectors ran with.
    pub(in crate::watch_ui) pattern_interval_seconds: u64,
    /// Run-level GPU utilization over the observed ticks.
    pub(in crate::watch_ui) gpu_util: Option<UtilizationSummary>,
    /// Run-level host CPU utilization over the observed ticks.
    pub(in crate::watch_ui) cpu_util: Option<UtilizationSummary>,
    /// GPU energy total in watt-hours.
    pub(in crate::watch_ui) energy_wh: Option<f64>,
    /// How far the energy total is supported by the recorded telemetry.
    pub(in crate::watch_ui) energy_evidence: AllocationEvidence,
    /// Idle GPU time in GPU-seconds.
    pub(in crate::watch_ui) idle_gpu_seconds: Option<f64>,
    /// How far the idle GPU time is supported by the recorded telemetry.
    pub(in crate::watch_ui) idle_evidence: AllocationEvidence,
    /// Stretches in which only part of the fleet reported, oldest first.
    pub(in crate::watch_ui) partial_stretches: Vec<PartialStretch>,
    /// Shared coverage windows from [`LoadedRunTelemetry`], driving the
    /// finished-run NODES track identically to the HTML report.
    pub(in crate::watch_ui) coverage_windows: Vec<CoverageWindow>,
    /// Wall-clock duration of the run, when known.
    pub(in crate::watch_ui) wall_seconds: Option<u64>,
    /// Unix time of the run's first recorded fact: the chart origin that
    /// finding windows are relative to.
    pub(in crate::watch_ui) t0_unix: u64,
    /// Unix time of the run's last recorded fact: the chart end.
    pub(in crate::watch_ui) t_end_unix: u64,
    /// Chart series at sampler resolution, oldest first, with the fleet sums
    /// (VRAM, power) dropped inside partial stretches.
    pub(in crate::watch_ui) ticks: Vec<TelemetryTickSample>,
}

/// A stretch of a finished run in which only part of the fleet reported
/// ([`window_is_partial`]).
#[derive(Debug, Clone, PartialEq)]
pub(in crate::watch_ui) struct PartialStretch {
    /// Start in seconds after the run's first recorded fact.
    pub(in crate::watch_ui) start_rel_s: f64,
    /// End in seconds after the run's first recorded fact.
    pub(in crate::watch_ui) end_rel_s: f64,
    /// Nodes that reported (the fewest across the merged windows).
    pub(in crate::watch_ui) observed_nodes: usize,
    /// Nodes the allocation spans.
    pub(in crate::watch_ui) expected_nodes: usize,
}

/// Loads the finished run of `record` once: from `archive_root` in archive
/// replay, else from the job's tracked files. `None` when nothing could be
/// read.
pub(in crate::watch_ui) fn load_finished_run(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
) -> Option<FinishedRun> {
    load_run_telemetry(record, archive_root)
        .ok()
        .as_ref()
        .map(finished_run_from_loaded)
}

/// Builds the screen's view of a finished run from the shared derivation.
pub(in crate::watch_ui) fn finished_run_from_loaded(loaded: &LoadedRunTelemetry) -> FinishedRun {
    let telemetry = &loaded.telemetry;
    let windows = &telemetry.coverage_windows;
    let best = best_observed_fraction(windows);
    let expected = loaded.expected_nodes.max(1) as usize;
    let cpu_nodes_by_tick = loaded.cpu_nodes_by_tick();
    let gpu_nodes_by_tick = gpu_nodes_by_tick(loaded);
    let ticks = telemetry
        .ticks
        .iter()
        .zip(cpu_nodes_by_tick)
        .zip(gpu_nodes_by_tick)
        .map(|((tick, cpu_nodes), gpu_nodes)| {
            // A partial tick keeps the mean utilization of the GPUs that did
            // report, but a sum over fewer nodes is not the fleet's value.
            let partial = tick.has_partial_node_coverage(windows, best);
            let capacity = telemetry
                .fleet_capacity
                .get(&tick.ts_unix)
                .copied()
                .unwrap_or_default();
            let (vram_used, power) = if partial {
                (None, None)
            } else {
                (tick.vram_used_mib, tick.gpu_power_total_w)
            };
            let vram_pct = match (vram_used, capacity.vram_total_mib) {
                (Some(used), Some(total)) if total > 0.0 => Some(used * 100.0 / total),
                _ => None,
            };
            TelemetryTickSample {
                at: Some(tick.ts_unix),
                gpu_util_pct: tick.gpu_util_mean_pct,
                vram_pct,
                vram_used_mib: vram_used,
                vram_total_mib: capacity.vram_total_mib,
                power_w: power,
                power_limit_w: capacity.power_limit_w,
                cpu_util_pct: tick.cpu_util_mean_pct,
                // Partial means "fewer nodes than the best-covered ticks",
                // exactly as the shared predicate says, never re-derived.
                nodes_reporting: 0,
                nodes_expected: 0,
                degraded_or_missing: partial,
                devices: Vec::new(),
                cpu_nodes,
                last_at: None,
                ticks: 0,
                gap_ticks: 0,
                peaks: None,
                gpu_nodes,
                partial_node_ticks: 0.0,
            }
        })
        .collect();
    let mut partial_stretches: Vec<PartialStretch> = Vec::new();
    for window in windows
        .iter()
        .filter(|window| window_is_partial(window, best))
    {
        let observed =
            ((window.observed_fraction * expected as f64).round() as usize).min(expected);
        match partial_stretches.last_mut() {
            Some(last) if (last.end_rel_s - window.start_rel_s).abs() < 1e-6 => {
                last.end_rel_s = window.end_rel_s;
                last.observed_nodes = last.observed_nodes.min(observed);
            }
            _ => partial_stretches.push(PartialStretch {
                start_rel_s: window.start_rel_s,
                end_rel_s: window.end_rel_s,
                observed_nodes: observed,
                expected_nodes: expected,
            }),
        }
    }
    let summary = loaded.snapshot.summary.as_ref();
    let (energy_evidence, idle_evidence) = loaded.totals_evidence();
    FinishedRun {
        headline: loaded.headline(),
        findings: telemetry.findings.clone(),
        pattern_interval_seconds: telemetry.pattern_interval_seconds,
        gpu_util: summary.and_then(|summary| summary.gpu_util_pct.clone()),
        cpu_util: summary.and_then(|summary| summary.cpu_util_pct.clone()),
        energy_wh: summary.and_then(|summary| summary.gpu_energy_wh),
        energy_evidence,
        idle_gpu_seconds: summary.and_then(|summary| summary.idle_gpu_seconds),
        idle_evidence,
        partial_stretches,
        coverage_windows: windows.clone(),
        wall_seconds: summary.and_then(|summary| summary.wall_seconds),
        t0_unix: loaded.t0_unix,
        t_end_unix: loaded.t_end_unix,
        ticks,
    }
}

type NodeTickSamples = BTreeMap<Option<String>, (u64, Vec<GpuDeviceSampleRow>)>;

/// Per-node GPU summaries aligned with `loaded.telemetry.ticks`. Inside any
/// prebucketed tick spanning multiple timestamps, keeps each node's latest
/// timestamp within the bucket so device counts and memory sums never double-count.
fn gpu_nodes_by_tick(loaded: &LoadedRunTelemetry) -> Vec<Vec<GpuNodeSummary>> {
    let ticks = &loaded.telemetry.ticks;
    if ticks.is_empty() || loaded.display.gpu_rows.is_empty() {
        return vec![Vec::new(); ticks.len()];
    }
    let mut per_tick: Vec<NodeTickSamples> = vec![BTreeMap::new(); ticks.len()];
    for row in &loaded.display.gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        let index = ticks.partition_point(|tick| tick.end_unix() < ts);
        if ticks.get(index).is_some_and(|tick| tick.start_unix() <= ts) {
            let entry = per_tick[index]
                .entry(row.node.clone())
                .or_insert_with(|| (ts, Vec::new()));
            if ts > entry.0 {
                entry.0 = ts;
                entry.1.clear();
                entry.1.push(row.clone());
            } else if ts == entry.0 {
                entry.1.push(row.clone());
            }
        }
    }
    per_tick
        .into_iter()
        .map(|nodes| {
            let rows: Vec<GpuDeviceSampleRow> =
                nodes.into_values().flat_map(|(_, rows)| rows).collect();
            if rows.is_empty() {
                Vec::new()
            } else {
                summarize_gpu_rows(rows)
            }
        })
        .collect()
}

/// Chart history of a finished run: the whole run merged into the bounded
/// history, and its last 15 minutes at sampler resolution.
pub(in crate::watch_ui) fn finished_run_history(
    run: &FinishedRun,
) -> (Vec<TelemetryTickSample>, Vec<TelemetryTickSample>) {
    let mut history = Vec::with_capacity(TELEMETRY_RING_CAPACITY);
    for tick in &run.ticks {
        push_telemetry_sample(&mut history, tick.clone());
    }
    let cutoff = run.t_end_unix.saturating_sub(TELEMETRY_RECENT_SECONDS);
    let recent = run
        .ticks
        .iter()
        .filter(|tick| tick.at.is_some_and(|at| at >= cutoff))
        .cloned()
        .collect();
    (history, recent)
}
