//! Browser-verifier integrator payloads, coverage window merging,
//! pre-bucketing, phase bands, and service lifecycle lanes.

use std::collections::{BTreeMap, BTreeSet};

use crate::insight::run_telemetry::{
    AlignedTick, CoverageWindow, PhaseInterval, TickBucket, best_observed_fraction, coverage_at,
    round2, window_is_partial,
};
use crate::job::{
    CoverageEvent, GpuDeviceSampleRow, PhaseSourceKind, RecordedTelemetry, ServiceRuntimeStateFile,
    StatsSnapshot, StopReason, is_mig_slice_row,
};
use crate::time_util::parse_rfc3339_utc_unix;

use super::model::{
    ChartTelemetryGaps, IntegratorCoverageEvent, IntegratorDeviceKind, IntegratorGpuSample,
    IntegratorInput, PartialTelemetrySpan, RelativeSpan, ReportPhaseBand, ReportServiceLane,
    ServiceLaneStatus,
};

/// Reduces the raw rows to the fields the job layer's run integration reads,
/// parsed the way that layer parses them (`job::analytics::parse_f64`: a
/// plain number, no unit suffix), so the page's integrator starts from the
/// same values as `stats --summary`.
pub(super) fn build_integrator_input(
    gpu_rows: &[GpuDeviceSampleRow],
    coverage_events: &[CoverageEvent],
    t0_unix: u64,
    sampler_interval_seconds: Option<u64>,
) -> IntegratorInput {
    let non_blank = |value: &Option<String>| -> Option<String> {
        value.clone().filter(|text| !text.trim().is_empty())
    };
    let number = |raw: &Option<String>| -> Option<f64> {
        raw.as_deref()
            .and_then(|text| text.trim().parse::<f64>().ok())
            .filter(|value| value.is_finite())
    };
    let rel_s = |ts: u64| ts as i64 - t0_unix as i64;

    struct Row {
        rel_s: i64,
        node: String,
        device: String,
        util_pct: Option<f64>,
        power_w: Option<f64>,
        kind: IntegratorDeviceKind,
        parent: Option<String>,
    }
    let rows: Vec<Row> = gpu_rows
        .iter()
        .filter_map(|row| {
            let ts = parse_rfc3339_utc_unix(&row.sampled_at)?;
            let uuid = non_blank(&row.uuid);
            let mig = is_mig_slice_row(row);
            let kind = if mig {
                IntegratorDeviceKind::MigSlice
            } else if uuid.is_some() {
                IntegratorDeviceKind::PhysicalWithUuid
            } else {
                IntegratorDeviceKind::PhysicalWithoutUuid
            };
            Some(Row {
                rel_s: rel_s(ts),
                node: row.node.clone().unwrap_or_default(),
                device: uuid
                    .or_else(|| non_blank(&row.index))
                    .unwrap_or_else(|| "0".to_string()),
                util_pct: number(&row.utilization_gpu),
                power_w: number(&row.power_draw_w),
                kind,
                parent: mig.then(|| non_blank(&row.parent_uuid)).flatten(),
            })
        })
        .collect();

    let names: Vec<String> = rows
        .iter()
        .flat_map(|row| [Some(&row.node), Some(&row.device), row.parent.as_ref()])
        .flatten()
        .cloned()
        .collect::<BTreeSet<String>>()
        .into_iter()
        .collect();
    let index_of: BTreeMap<&str, usize> = names
        .iter()
        .enumerate()
        .map(|(index, name)| (name.as_str(), index))
        .collect();
    let gpu_samples = rows
        .iter()
        .map(|row| IntegratorGpuSample {
            rel_s: row.rel_s,
            node: index_of[row.node.as_str()],
            device: index_of[row.device.as_str()],
            util_pct: row.util_pct,
            power_w: row.power_w,
            kind: row.kind,
            parent: row.parent.as_deref().map(|parent| index_of[parent]),
        })
        .collect();
    let coverage_events = coverage_events
        .iter()
        .map(|event| IntegratorCoverageEvent {
            rel_s: rel_s(event.ts),
            collector: event.collector.clone(),
            scope: event.scope.as_str(),
            expected_nodes: event.expected_nodes,
            observed_nodes: event.observed_nodes,
            degraded: event.degraded,
        })
        .collect();
    IntegratorInput {
        sampler_interval_seconds,
        names,
        gpu_samples,
        coverage_events,
        execution_span_rel_s: None,
        cpu_sample_rel_s: None,
        legacy_coverage_fraction: None,
    }
}

/// Populates execution-span and legacy-uptime context onto an
/// [`IntegratorInput`] so the page's browser integrator clips windowed wall
/// time and evaluates legacy archives identically to `stats --summary`.
pub(super) fn populate_integrator_context(
    integrator: &mut IntegratorInput,
    samples: &RecordedTelemetry,
    execution_span: Option<(u64, u64)>,
    t0_unix: u64,
) {
    integrator.execution_span_rel_s = execution_span.map(|(started, finished)| {
        [
            started as i64 - t0_unix as i64,
            finished as i64 - t0_unix as i64,
        ]
    });

    if samples.coverage_events.is_empty() {
        let mut cpu_rel: Vec<i64> = samples
            .cpu_rows
            .iter()
            .filter(|row| row.cpu_util_pct.is_some_and(f64::is_finite))
            .filter_map(|row| parse_rfc3339_utc_unix(row.sampled_at.as_deref()?))
            .map(|ts| ts as i64 - t0_unix as i64)
            .collect();
        cpu_rel.sort_unstable();
        cpu_rel.dedup();
        if !cpu_rel.is_empty() {
            integrator.cpu_sample_rel_s = Some(cpu_rel);
        }
        let has_gpu_util = samples.gpu_rows.iter().any(|r| {
            parse_rfc3339_utc_unix(&r.sampled_at).is_some()
                && r.utilization_gpu
                    .as_deref()
                    .and_then(|s| s.trim().parse::<f64>().ok())
                    .is_some_and(f64::is_finite)
        });
        integrator.legacy_coverage_fraction = samples.legacy_coverage_fraction(has_gpu_util);
    }
}

/// Merges the partially covered coverage windows
/// ([`window_is_partial`]) into spans and states how many nodes reported in
/// each, from the coverage events the windows were built from.
pub(super) fn build_partial_telemetry_spans(
    coverage_windows: &[CoverageWindow],
    coverage_events: &[CoverageEvent],
) -> Vec<PartialTelemetrySpan> {
    let best = best_observed_fraction(coverage_windows);
    let node_counts: BTreeMap<(&str, u64), (u32, u32)> = coverage_events
        .iter()
        .map(|event| {
            (
                (event.collector.as_str(), event.ts),
                (event.observed_nodes, event.expected_nodes),
            )
        })
        .collect();
    let mut spans: Vec<PartialTelemetrySpan> = Vec::new();
    for window in coverage_windows
        .iter()
        .filter(|window| window_is_partial(window, best))
    {
        let (observed_nodes, expected_nodes) = node_counts
            .get(&(window.collector.as_str(), window.start_unix))
            .copied()
            .unwrap_or((0, 0));
        match spans.last_mut() {
            Some(last)
                if last.end_unix == window.start_unix && last.expected_nodes == expected_nodes =>
            {
                last.end_unix = window.end_unix;
                last.end_rel_s = window.end_rel_s;
                last.observed_nodes = last.observed_nodes.min(observed_nodes);
            }
            _ => spans.push(PartialTelemetrySpan {
                start_unix: window.start_unix,
                end_unix: window.end_unix,
                start_rel_s: window.start_rel_s,
                end_rel_s: window.end_rel_s,
                observed_nodes,
                expected_nodes,
            }),
        }
    }
    spans
}

/// Merges contiguous coverage windows that share the same collector,
/// observed fraction, scope, degraded flag, and reason.
pub(crate) fn merge_coverage_windows(windows: Vec<CoverageWindow>) -> Vec<CoverageWindow> {
    let mut merged: Vec<CoverageWindow> = Vec::with_capacity(windows.len().min(64));
    for window in windows {
        match merged.last_mut() {
            Some(last)
                if last.end_unix == window.start_unix
                    && (last.end_rel_s - window.start_rel_s).abs() < 1e-6
                    && last.collector == window.collector
                    && (last.observed_fraction - window.observed_fraction).abs() < 1e-9
                    && last.scope == window.scope
                    && last.degraded == window.degraded
                    && last.reason == window.reason =>
            {
                last.end_unix = window.end_unix;
                last.end_rel_s = window.end_rel_s;
            }
            _ => merged.push(window),
        }
    }
    merged
}

/// Deterministic min/mean/max pre-bucketing for presentation ticks above
/// [`REPORT_MAX_PRESENTATION_TICKS`], preserving explicit gap
/// markers and GPU outage boundaries so charts never bridge unobserved spans.
pub(super) fn prebucket_report_ticks(
    ticks: Vec<AlignedTick>,
    coverage_windows: &[CoverageWindow],
    target_buckets: usize,
) -> Vec<AlignedTick> {
    let sample_count = ticks.iter().filter(|t| !t.is_gap_marker()).count();
    if sample_count <= target_buckets {
        return ticks;
    }
    let stride = sample_count.div_ceil(target_buckets.max(1)).max(2);
    let best_cov = best_observed_fraction(coverage_windows);
    let gpu_outage = |tick: &AlignedTick| {
        tick.gpu_util_mean_pct.is_none()
            && coverage_at(coverage_windows, tick.ts_unix).is_some_and(|w| {
                w.collector == "gpu" && w.observed_fraction <= 0.0 && tick.ts_unix < w.end_unix
            })
    };

    let mut bucketed = Vec::with_capacity(target_buckets + 64);
    let mut idx = 0usize;
    while idx < ticks.len() {
        if ticks[idx].is_gap_marker() {
            bucketed.push(ticks[idx].clone());
            idx += 1;
            continue;
        }
        let run_start = idx;
        let in_outage = gpu_outage(&ticks[idx]);
        while idx < ticks.len()
            && !ticks[idx].is_gap_marker()
            && gpu_outage(&ticks[idx]) == in_outage
        {
            idx += 1;
        }
        for chunk in ticks[run_start..idx].chunks(stride) {
            let mid = &chunk[chunk.len() / 2];
            let avg = |iter: Vec<f64>| -> Option<f64> {
                (!iter.is_empty()).then(|| round2(iter.iter().sum::<f64>() / iter.len() as f64))
            };
            let g_means: Vec<f64> = chunk.iter().filter_map(|t| t.gpu_util_mean_pct).collect();
            let g_mins: Vec<f64> = chunk.iter().filter_map(|t| t.gpu_util_min_pct).collect();
            let g_maxs: Vec<f64> = chunk.iter().filter_map(|t| t.gpu_util_max_pct).collect();
            let vrams: Vec<f64> = chunk.iter().filter_map(|t| t.vram_used_mib).collect();
            let powers: Vec<f64> = chunk.iter().filter_map(|t| t.gpu_power_total_w).collect();
            let cpus: Vec<f64> = chunk.iter().filter_map(|t| t.cpu_util_mean_pct).collect();
            let partial = chunk
                .iter()
                .any(|t| t.has_partial_node_coverage(coverage_windows, best_cov));
            bucketed.push(AlignedTick {
                ts_unix: mid.ts_unix,
                bucket: Some(TickBucket {
                    start_unix: chunk[0].start_unix(),
                    end_unix: chunk[chunk.len() - 1].end_unix(),
                    partial_coverage: partial,
                }),
                rel_s: mid.rel_s,
                gpu_util_mean_pct: avg(g_means),
                gpu_util_min_pct: g_mins.into_iter().reduce(f64::min).map(round2),
                gpu_util_max_pct: g_maxs.into_iter().reduce(f64::max).map(round2),
                vram_used_mib: if partial { None } else { avg(vrams) },
                gpu_power_total_w: if partial { None } else { avg(powers) },
                cpu_util_mean_pct: avg(cpus),
            });
        }
    }
    bucketed
}

/// Merges the coverage windows in which nobody observed anything into spans.
pub(crate) fn merge_outage_windows(coverage_windows: &[CoverageWindow]) -> Vec<RelativeSpan> {
    let mut spans: Vec<RelativeSpan> = Vec::new();
    for window in coverage_windows {
        if window.observed_fraction > 0.0 || window.end_rel_s <= window.start_rel_s {
            continue;
        }
        match spans.last_mut() {
            Some(last) if (last.end_rel_s - window.start_rel_s).abs() < 1e-6 => {
                last.end_rel_s = last.end_rel_s.max(window.end_rel_s);
            }
            _ => spans.push(RelativeSpan {
                start_rel_s: window.start_rel_s,
                end_rel_s: window.end_rel_s,
            }),
        }
    }
    spans
}

/// The gaps of the CPU chart.
///
/// With coverage events of the CPU collector (`cpu_coverage_windows`), its
/// outage and partial windows, merged. Without any, the chart is hatched only
/// where CPU samples are in fact missing: between two ticks with a CPU value
/// more than two tick spacings apart, from one spacing after the earlier one
/// (a sample speaks for one interval). A gap of the GPU collector alone never
/// reaches the CPU chart.
pub(super) fn build_cpu_telemetry_gaps(
    cpu_coverage_windows: &[CoverageWindow],
    coverage_events: &[CoverageEvent],
    ticks: &[AlignedTick],
    tick_spacing_seconds: u64,
) -> ChartTelemetryGaps {
    if !cpu_coverage_windows.is_empty() {
        return ChartTelemetryGaps {
            outages: merge_outage_windows(cpu_coverage_windows),
            partial: build_partial_telemetry_spans(cpu_coverage_windows, coverage_events),
        };
    }
    let spacing = tick_spacing_seconds.max(1) as f64;
    let mut outages = Vec::new();
    let mut previous: Option<f64> = None;
    for tick in ticks.iter().filter(|tick| tick.cpu_util_mean_pct.is_some()) {
        if let Some(earlier) = previous
            && tick.rel_s - earlier > 2.0 * spacing
        {
            outages.push(RelativeSpan {
                start_rel_s: earlier + spacing,
                end_rel_s: tick.rel_s,
            });
        }
        previous = Some(tick.rel_s);
    }
    ChartTelemetryGaps {
        outages,
        partial: Vec::new(),
    }
}

/// Phase bands of the timeline ribbon: one band per declared phase interval
/// (already paired and ordered by `insight::run_telemetry`), or the canonical
/// built-in phases laid out back to back when the run declared none.
pub(super) fn build_phase_bands(
    snapshot: &StatsSnapshot,
    phase_intervals: &[PhaseInterval],
    t0_unix: u64,
    t_end_unix: u64,
) -> Vec<ReportPhaseBand> {
    let Some(phases) = snapshot.phases.as_ref() else {
        return Vec::new();
    };
    if phases.source == PhaseSourceKind::Declared {
        let row_map: BTreeMap<(&str, &str), &crate::job::PhaseTelemetryRow> = phases
            .phases
            .iter()
            .map(|r| ((r.track.as_str(), r.name.as_str()), r))
            .collect();
        let mut interval_counts: BTreeMap<(&str, &str), usize> = BTreeMap::new();
        for interval in phase_intervals {
            *interval_counts
                .entry((interval.track.as_str(), interval.name.as_str()))
                .or_insert(0) += 1;
        }
        return phase_intervals
            .iter()
            .map(|interval| {
                let key = (interval.track.as_str(), interval.name.as_str());
                let row = row_map.get(&key).copied();
                let repeated = row.is_some_and(|r| r.iteration_count > 1)
                    || interval_counts.get(&key).copied().unwrap_or(0) > 1;
                let (start_rel_s, end_rel_s) = interval.rel_window(t0_unix);
                let duration_seconds = interval.end_unix.saturating_sub(interval.start_unix) as f64;
                // A multi-iteration phase row aggregates energy across all
                // iterations; withhold per-band energy instead of stamping the
                // summed total onto each individual occurrence.
                let gpu_energy_wh = if repeated {
                    None
                } else {
                    row.and_then(|r| r.gpu_energy_wh)
                };
                let overrun = if repeated {
                    row.and_then(|r| r.warn_after_seconds)
                        .is_some_and(|warn| duration_seconds > warn as f64)
                } else {
                    row.is_some_and(|r| r.overrun)
                };
                ReportPhaseBand {
                    name: interval.name.clone(),
                    track: interval.track.clone(),
                    start_unix: interval.start_unix,
                    end_unix: interval.end_unix,
                    start_rel_s,
                    end_rel_s,
                    expect_idle_gpu: interval.expect_idle_gpu,
                    expect_idle_cpu: interval.expect_idle_cpu,
                    gpu_energy_wh,
                    duration_seconds,
                    overrun,
                }
            })
            .collect();
    }

    // Canonical built-in phases laid out sequentially from `t0_unix`.
    let mut bands = Vec::new();
    let mut cursor = t0_unix;
    for row in &phases.phases {
        if row.duration_seconds <= 0.0 || row.name == "queue" {
            continue;
        }
        let dur_u = row.duration_seconds.round().max(1.0) as u64;
        let end = (cursor + dur_u).min(t_end_unix.max(cursor));
        bands.push(ReportPhaseBand {
            name: row.name.clone(),
            track: row.track.clone(),
            start_unix: cursor,
            end_unix: end,
            start_rel_s: cursor.saturating_sub(t0_unix) as f64,
            end_rel_s: end.saturating_sub(t0_unix) as f64,
            expect_idle_gpu: false,
            expect_idle_cpu: false,
            gpu_energy_wh: row.gpu_energy_wh,
            duration_seconds: row.duration_seconds,
            overrun: row.overrun,
        });
        cursor = end;
    }
    bands
}

/// One lane per service of the runtime state. Times are seconds after
/// `t0_unix` and keep their sign: under an analysis window a service that
/// started or became ready before the window has a negative offset, so its
/// readiness is stated as before the window instead of at its start. A
/// service with no recorded start, readiness, end or exit code never
/// started ([`ServiceLaneStatus::NotStarted`]) and gets an empty lane.
pub(super) fn build_service_lanes(
    runtime_state: Option<&ServiceRuntimeStateFile>,
    t0_unix: u64,
    t_end_unix: u64,
) -> Vec<ReportServiceLane> {
    let Some(st) = runtime_state else {
        return Vec::new();
    };
    let rel = |unix: u64| unix as f64 - t0_unix as f64;
    let mut lanes = Vec::new();
    for svc in &st.services {
        let never_started = svc.started_at.is_none()
            && svc.ready_at.is_none()
            && svc.finished_at.is_none()
            && svc.last_exit_code.is_none()
            && svc.healthy != Some(true);
        let start = svc.started_at.unwrap_or(t0_unix);
        let end = svc.finished_at.unwrap_or(t_end_unix).max(start);
        let intentional_stop = matches!(
            svc.stop_reason,
            Some(StopReason::CompletedTrigger | StopReason::GracefulStop | StopReason::Cleanup)
        );
        let status = if never_started {
            ServiceLaneStatus::NotStarted
        } else if svc.completed_successfully == Some(true) {
            ServiceLaneStatus::Exited
        } else if intentional_stop {
            ServiceLaneStatus::Stopped
        } else if svc.last_exit_code.is_some_and(|c| c != 0) {
            ServiceLaneStatus::Failed
        } else if svc.healthy == Some(true) {
            ServiceLaneStatus::Ready
        } else if svc.finished_at.is_some() {
            ServiceLaneStatus::Stopped
        } else {
            ServiceLaneStatus::Running
        };
        let (start_rel_s, end_rel_s) = if never_started {
            let end = rel(t_end_unix);
            (end, end)
        } else {
            (rel(start), rel(end))
        };
        lanes.push(ReportServiceLane {
            service: svc.service_name.clone(),
            status,
            start_rel_s,
            ready_rel_s: svc.ready_at.map(rel),
            end_rel_s,
            exit_code: svc.last_exit_code,
            restart_count: svc.restart_count.unwrap_or(0),
            readiness_probe: svc.readiness_configured,
        });
    }
    lanes
}
