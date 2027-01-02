//! Boundary-clipped phase telemetry integration, per-candidate evaluation,
//! and whole-run conservation checks.

use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
use crate::job::sampler_protocol::CpuSampleRow;
use crate::job::sampler_protocol::{GpuDeviceSampleRow, RecordedTelemetry, SamplerMetaFile};
use crate::job::telemetry::CoverageEvent;
use crate::job::telemetry_summary::{
    DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, RunTelemetrySummary, TelemetryView, coverage_ratio,
    credited_sample_pair, gpu_node_coverage_gaps, has_interior_gap,
    node_sample_timestamps_from_gpu_rows, round2, round4,
};
use crate::spec::DEFAULT_PHASE_TRACK;

use super::intervals::{
    build_cpu_node_series, build_gpu_util_series, build_physical_gpu_power_series,
    integrate_phase_coverage, merge_intervals, nearest_power, overlap_seconds,
    peak_gpu_memory_in_intervals, subtract_intervals, summarize_cpu_in_intervals,
    summarize_weighted,
};
use super::timeline::PhaseCandidate;
use super::{PhaseConservationSummary, PhaseSourceKind, PhaseTelemetryReport, PhaseTelemetryRow};

/// Computes the exact deterministic Watt-hour difference between whole-run
/// unsplit trapezoidal scaling (`0.5 * (p0 + p1) * covered_s`) and per-phase
/// linearly-interpolated sub-segment integration when a partial outage trims a
/// ramping power pair `[t0, credited_end]`. Zero whenever no partial outage
/// split occurs on a ramping pair.
fn expected_partial_outage_energy_delta_wh(
    power_by_device: &BTreeMap<(String, String), Vec<(u64, f64)>>,
    node_timestamps: &BTreeMap<String, BTreeSet<u64>>,
    coverage_events: &[CoverageEvent],
    recorded_interval_seconds: Option<u64>,
) -> f64 {
    let mut delta_joules = 0.0_f64;
    for ((node, _), series) in power_by_device {
        let (outages, unobserved_ticks) =
            gpu_node_coverage_gaps(node, node_timestamps, coverage_events);
        if outages.is_empty() {
            continue;
        }
        let merged_outages = merge_intervals(&outages);
        for pair in series.windows(2) {
            let (t0, p0) = pair[0];
            let (t1, p1) = pair[1];
            if t1 <= t0 || has_interior_gap(t0, t1, &unobserved_ticks) {
                continue;
            }
            let (credited_end, stalled) = credited_sample_pair(t0, t1, recorded_interval_seconds);
            if stalled || (p1 - p0).abs() <= 1e-12 {
                continue;
            }
            let covered_segs = subtract_intervals((t0, credited_end), &merged_outages);
            let covered_len: u64 = covered_segs.iter().map(|&(a, b)| b - a).sum();
            let full_len = credited_end - t0;
            if covered_len == 0 || covered_len == full_len {
                continue;
            }
            let whole_run_j = 0.5 * (p0 + p1) * covered_len as f64;
            let dt_pair = (t1 - t0) as f64;
            let phase_interp_j: f64 = covered_segs
                .iter()
                .map(|&(lo, hi)| {
                    let p_lo = p0 + (p1 - p0) * ((lo - t0) as f64 / dt_pair);
                    let p_hi = p0 + (p1 - p0) * ((hi - t0) as f64 / dt_pair);
                    0.5 * (p_lo + p_hi) * (hi - lo) as f64
                })
                .sum();
            delta_joules += whole_run_j - phase_interp_j;
        }
    }
    delta_joules / 3600.0
}

/// Test input bundle for [`integrate_phase_telemetry`].
#[cfg(test)]
pub(super) struct PhaseIntegrationInput<'a> {
    pub(super) source: PhaseSourceKind,
    pub(super) candidates: &'a [PhaseCandidate],
    pub(super) expect_idle_gpu_union: &'a [(u64, u64)],
    pub(super) allocation: (Option<u64>, Option<u64>),
    pub(super) sampler_interval_seconds: u64,
    pub(super) gpu_rows: &'a [GpuDeviceSampleRow],
    pub(super) cpu_rows: &'a [CpuSampleRow],
    pub(super) coverage_events: &'a [CoverageEvent],
    pub(super) meta: Option<&'a SamplerMetaFile>,
    pub(super) run_summary: Option<&'a RunTelemetrySummary>,
}

/// Core pure boundary-clipped integrator shared by production code and
/// conservation property tests.
#[cfg(test)]
pub(super) fn integrate_phase_telemetry(input: &PhaseIntegrationInput<'_>) -> PhaseTelemetryReport {
    let samples = RecordedTelemetry {
        meta: input.meta.cloned(),
        gpu_rows: input.gpu_rows.to_vec(),
        cpu_rows: input.cpu_rows.to_vec(),
        coverage_events: input.coverage_events.to_vec(),
        ..RecordedTelemetry::default()
    };
    integrate_phase_telemetry_in_window(
        input.source,
        input.candidates,
        input.expect_idle_gpu_union,
        input.allocation,
        input.sampler_interval_seconds,
        &TelemetryView::new(&samples, None),
        input.run_summary,
    )
}

pub(super) fn integrate_phase_telemetry_in_window(
    source: PhaseSourceKind,
    candidates: &[PhaseCandidate],
    expect_idle_gpu_union: &[(u64, u64)],
    allocation: (Option<u64>, Option<u64>),
    sampler_interval_seconds: u64,
    view: &TelemetryView<'_>,
    run_summary: Option<&RunTelemetrySummary>,
) -> PhaseTelemetryReport {
    let (alloc_start, alloc_end) = allocation;
    let window = view.window;
    let RecordedTelemetry {
        meta,
        gpu_rows,
        cpu_rows,
        coverage_events,
        ..
    } = view.samples;
    let meta = meta.as_ref();
    let sampler_interval_seconds = sampler_interval_seconds.max(1);
    let node_timestamps = node_sample_timestamps_from_gpu_rows(gpu_rows);

    // Pre-build per-device physical GPU power series (excluding MIG slice rows).
    let power_by_device = build_physical_gpu_power_series(gpu_rows);
    // Pre-build MIG-deduplicated GPU utilization series per device.
    let util_by_device = build_gpu_util_series(gpu_rows);
    // Pre-build per-node CPU preceding-delta series.
    let cpu_by_node = build_cpu_node_series(cpu_rows);
    // The interval the sampler recorded, which the stall rule needs; the
    // `sampler_interval_seconds` argument falls back to a default without
    // `meta.json` and must not turn ordinary sample pairs into stalls.
    let recorded_interval_seconds = meta.map(|meta| meta.interval_seconds);
    let cov_windows = view.coverage_windows();

    // Determine full telemetry span [min_ts, max_ts] so any sample outside
    // declared main-track phases is honestly captured in `(unattributed)`.
    let telemetry_min = power_by_device
        .values()
        .flat_map(|s| s.first().map(|(t, _)| *t))
        .chain(
            util_by_device
                .values()
                .flat_map(|s| s.first().map(|(t, _)| *t)),
        )
        .chain(coverage_events.iter().map(|e| e.ts))
        .min();
    let telemetry_max = power_by_device
        .values()
        .flat_map(|s| s.last().map(|(t, _)| *t))
        .chain(
            util_by_device
                .values()
                .flat_map(|s| s.last().map(|(t, _)| *t)),
        )
        .chain(coverage_events.iter().map(|e| e.ts))
        .max();

    let raw_domain_start = [alloc_start, telemetry_min].into_iter().flatten().min();
    let raw_domain_end = [alloc_end, telemetry_max].into_iter().flatten().max();
    let (domain_start, domain_end) = match (raw_domain_start, raw_domain_end, window) {
        (Some(s), Some(e), Some((w_start, w_end))) => {
            let lo = s.max(w_start);
            let hi = e.min(w_end);
            if hi > lo {
                (Some(lo), Some(hi))
            } else {
                (None, None)
            }
        }
        (s, e, _) => (s, e),
    };

    // Collect disjoint union of in-allocation `"main"`-track phase intervals.
    let main_covered_intervals: Vec<(u64, u64)> = merge_intervals(
        &candidates
            .iter()
            .filter(|c| c.track == DEFAULT_PHASE_TRACK && c.kind != "builtin_queue")
            .flat_map(|c| c.intervals.iter().copied())
            .collect::<Vec<_>>(),
    );

    let unattributed_intervals = match (domain_start, domain_end) {
        (Some(s), Some(e)) if e > s => subtract_intervals((s, e), &main_covered_intervals),
        _ => Vec::new(),
    };

    let mut rows = Vec::with_capacity(candidates.len() + 1);
    let mut main_track_duration_s = 0.0_f64;
    let mut main_track_idle_s = 0.0_f64;
    let mut main_track_decl_idle_s = 0.0_f64;
    let mut main_track_undecl_idle_s = 0.0_f64;
    let mut main_track_joules = 0.0_f64;
    let mut withheld_sub_interval_joules = 0.0_f64;
    let mut saw_any_idle_interval = false;
    let mut saw_any_energy_interval = false;

    let prepared_series = PreparedTelemetrySeries {
        expect_idle_gpu_union,
        sampler_interval_seconds,
        power_by_device: &power_by_device,
        util_by_device: &util_by_device,
        cpu_by_node: &cpu_by_node,
        gpu_rows,
        node_timestamps: &node_timestamps,
        coverage_events,
        cov_windows,
        meta,
    };

    for cand in candidates {
        let eval = evaluate_candidate(cand, &prepared_series);
        if cand.track == DEFAULT_PHASE_TRACK && cand.kind != "builtin_queue" {
            main_track_duration_s += eval.duration_s;
            if let Some(idle) = eval.idle_s {
                saw_any_idle_interval = true;
                main_track_idle_s += idle;
                main_track_decl_idle_s += eval.decl_idle_s;
                main_track_undecl_idle_s += eval.undecl_idle_s;
            }
            if let Some(j) = eval.raw_joules {
                saw_any_energy_interval = true;
                if eval.row.sub_interval {
                    withheld_sub_interval_joules += j;
                } else {
                    main_track_joules += j;
                }
            }
        }
        rows.push(eval.row);
    }

    // Evaluate `(unattributed)` complement if non-empty.
    let mut unattr_duration_s = 0.0_f64;
    let mut unattr_idle_s = 0.0_f64;
    let mut unattr_joules = 0.0_f64;
    if !unattributed_intervals.is_empty() {
        let unattr_cand = PhaseCandidate {
            name: "(unattributed)".to_string(),
            track: DEFAULT_PHASE_TRACK.to_string(),
            kind: "unattributed".to_string(),
            intervals: unattributed_intervals,
            iteration_count: 1,
            expect_count: None,
            active: false,
            overrun: false,
            too_short: false,
            expect_seconds: None,
            warn_after_seconds: None,
            min_seconds: None,
            expect_idle: Vec::new(),
            earliest_not_before: None,
            boundary_uncertainty_seconds: None,
            force_unobserved: false,
        };
        let eval = evaluate_candidate(&unattr_cand, &prepared_series);
        unattr_duration_s = eval.duration_s;
        if let Some(idle) = eval.idle_s {
            saw_any_idle_interval = true;
            unattr_idle_s = idle;
            main_track_decl_idle_s += eval.decl_idle_s;
            main_track_undecl_idle_s += eval.undecl_idle_s;
        }
        if let Some(j) = eval.raw_joules {
            saw_any_energy_interval = true;
            if eval.row.sub_interval {
                withheld_sub_interval_joules += j;
            } else {
                unattr_joules = j;
            }
        }
        // Only emit `(unattributed)` row when it has positive duration or telemetry.
        if eval.duration_s > 0.0 || eval.idle_s.is_some() || eval.raw_joules.is_some() {
            // Place `(unattributed)` right after the last main-track row and before secondary tracks.
            let insert_pos = rows
                .iter()
                .rposition(|r| r.track == DEFAULT_PHASE_TRACK)
                .map_or(rows.len(), |idx| idx + 1);
            rows.insert(insert_pos, eval.row);
        }
    }

    // Conservation check against whole-run totals.
    let run_idle_total = run_summary.and_then(|s| s.idle_gpu_seconds);
    let idle_total = run_idle_total
        .or_else(|| saw_any_idle_interval.then(|| round2(main_track_idle_s + unattr_idle_s)));
    let idle_residual = idle_total.map(|tot| round2(tot - (main_track_idle_s + unattr_idle_s)));

    let run_wh_total = run_summary.and_then(|s| s.gpu_energy_wh);
    let main_wh = saw_any_energy_interval.then(|| round4(main_track_joules / 3600.0));
    let unattr_wh = (unattr_joules > 0.0).then(|| round4(unattr_joules / 3600.0));
    let withheld_wh =
        (withheld_sub_interval_joules > 0.0).then(|| round4(withheld_sub_interval_joules / 3600.0));
    let computed_wh_sum =
        (main_track_joules + unattr_joules + withheld_sub_interval_joules) / 3600.0;
    let wh_total =
        run_wh_total.or_else(|| saw_any_energy_interval.then(|| round4(computed_wh_sum)));
    let partial_cov_residual_wh = wh_total.map(|tot| {
        let diff = tot - computed_wh_sum;
        if diff.abs() < 1e-6 { 0.0 } else { round4(diff) }
    });

    let expected_partial_outage_delta_wh = if window.is_some() {
        0.0
    } else {
        expected_partial_outage_energy_delta_wh(
            &power_by_device,
            &node_timestamps,
            coverage_events,
            recorded_interval_seconds,
        )
    };
    let idle_ok = idle_residual.is_none_or(|r| r.abs() <= 0.05);
    let energy_ok = match wh_total {
        Some(tot) => {
            let residual = tot - computed_wh_sum;
            let unexplained_over_attribution =
                computed_wh_sum > tot + (-expected_partial_outage_delta_wh).max(0.0) + 0.001;
            !unexplained_over_attribution
                && (residual - expected_partial_outage_delta_wh).abs() <= 0.001
        }
        None => !saw_any_energy_interval,
    };

    let wall_seconds_total =
        run_summary
            .and_then(|s| s.wall_seconds)
            .or_else(|| match (alloc_start, alloc_end) {
                (Some(s), Some(e)) if e >= s => Some(e - s),
                _ => None,
            });
    let domain_span_s = match (domain_start, domain_end) {
        (Some(s), Some(e)) if e >= s => Some((e - s) as f64),
        _ => None,
    };
    let attributed_duration_s = main_track_duration_s + unattr_duration_s;
    let duration_ok = domain_span_s.is_none_or(|span| (attributed_duration_s - span).abs() <= 0.05)
        && wall_seconds_total.is_none_or(|wall| attributed_duration_s + 0.05 >= wall as f64);

    let conservation = PhaseConservationSummary {
        wall_seconds_total,
        main_track_duration_seconds: round2(main_track_duration_s),
        unattributed_duration_seconds: round2(unattr_duration_s),
        idle_gpu_seconds_total: idle_total,
        main_track_idle_gpu_seconds: saw_any_idle_interval.then(|| round2(main_track_idle_s)),
        declared_idle_gpu_seconds_total: saw_any_idle_interval
            .then(|| round2(main_track_decl_idle_s)),
        undeclared_idle_gpu_seconds_total: saw_any_idle_interval
            .then(|| round2(main_track_undecl_idle_s)),
        unattributed_idle_gpu_seconds: (unattr_idle_s > 0.0).then(|| round2(unattr_idle_s)),
        idle_gpu_residual_seconds: idle_residual,
        gpu_energy_wh_total: wh_total,
        main_track_gpu_energy_wh: main_wh,
        unattributed_gpu_energy_wh: unattr_wh,
        withheld_sub_interval_gpu_energy_wh: withheld_wh,
        partial_coverage_residual_gpu_energy_wh: partial_cov_residual_wh,
        conserved_within_tolerance: idle_ok && energy_ok && duration_ok,
    };

    PhaseTelemetryReport {
        source,
        sampler_interval_seconds,
        phases: rows,
        conservation,
    }
}

struct EvaluatedCandidate {
    row: PhaseTelemetryRow,
    duration_s: f64,
    idle_s: Option<f64>,
    decl_idle_s: f64,
    undecl_idle_s: f64,
    raw_joules: Option<f64>,
}

struct PreparedTelemetrySeries<'a> {
    expect_idle_gpu_union: &'a [(u64, u64)],
    sampler_interval_seconds: u64,
    power_by_device: &'a BTreeMap<(String, String), Vec<(u64, f64)>>,
    util_by_device: &'a BTreeMap<(String, String), Vec<(u64, f64)>>,
    cpu_by_node: &'a BTreeMap<String, Vec<(u64, Option<f64>)>>,
    gpu_rows: &'a [GpuDeviceSampleRow],
    node_timestamps: &'a BTreeMap<String, BTreeSet<u64>>,
    coverage_events: &'a [CoverageEvent],
    cov_windows: &'a [(u64, u64, f64)],
    meta: Option<&'a SamplerMetaFile>,
}

fn evaluate_candidate(
    cand: &PhaseCandidate,
    series: &PreparedTelemetrySeries<'_>,
) -> EvaluatedCandidate {
    let PreparedTelemetrySeries {
        expect_idle_gpu_union,
        sampler_interval_seconds,
        power_by_device,
        util_by_device,
        cpu_by_node,
        gpu_rows,
        node_timestamps,
        coverage_events,
        cov_windows,
        meta,
    } = *series;
    // The recorded interval, not the defaulted `sampler_interval_seconds`:
    // without `meta.json` no sample pair is a stalled stretch.
    let recorded_interval_seconds = meta.map(|meta| meta.interval_seconds);
    let intervals = merge_intervals(&cand.intervals);
    let start_unix = intervals
        .first()
        .map(|(s, _)| *s)
        .or_else(|| cand.intervals.first().map(|(s, _)| *s));
    let end_unix = intervals
        .last()
        .map(|(_, e)| *e)
        .or_else(|| cand.intervals.last().map(|(_, e)| *e));
    let duration_s: f64 = intervals
        .iter()
        .map(|&(s, e)| e.saturating_sub(s) as f64)
        .fold(0.0, |acc, dt| acc + dt);

    let sub_interval = cand.kind != "builtin_queue"
        && !cand.force_unobserved
        && duration_s > 0.0
        && duration_s < sampler_interval_seconds as f64;

    // 1. Coverage within phase intervals.
    let mut coverage_unknown = false;
    let (observed_s, uncovered_s, coverage_ratio, degraded_coverage, mut unobserved) = if cand
        .force_unobserved
        || cand.kind == "builtin_queue"
        || (!coverage_events.is_empty() && cov_windows.is_empty())
    {
        (
            0.0,
            duration_s,
            (duration_s > 0.0).then_some(0.0),
            duration_s > 0.0,
            true,
        )
    } else if duration_s <= 0.0 {
        (0.0, 0.0, None, false, false)
    } else {
        match integrate_phase_coverage(&intervals, duration_s, cov_windows, meta) {
            Some((obs, unc)) => {
                let ratio = coverage_ratio(obs, unc);
                let degraded = unc > 1e-6;
                let unobs = obs <= 1e-6;
                (obs, unc, ratio, degraded, unobs)
            }
            None => {
                coverage_unknown = true;
                (0.0, duration_s, None, false, true)
            }
        }
    };

    // 2. Boundary-clipped GPU idle seconds (declared vs undeclared) & GPU utilization.
    let known_unobserved = unobserved && !coverage_unknown;
    let mut idle_total_s = 0.0_f64;
    let mut decl_idle_s = 0.0_f64;
    let mut undecl_idle_s = 0.0_f64;
    let mut idle_interval_count = 0usize;
    let mut gpu_util_weighted: Vec<(f64, f64)> = Vec::new();
    let mut gpu_util_min = f64::INFINITY;
    let mut gpu_util_max = f64::NEG_INFINITY;
    let mut gpu_util_values: Vec<f64> = Vec::new();
    let mut gpu_util_interior_values: Vec<f64> = Vec::new();
    let mut gpu_util_interior_min = f64::INFINITY;
    let mut gpu_util_interior_max = f64::NEG_INFINITY;

    if !cand.force_unobserved
        && cand.kind != "builtin_queue"
        && !known_unobserved
        && !intervals.is_empty()
    {
        for ((node, _), series) in util_by_device {
            let (outages, unobserved_ticks) =
                gpu_node_coverage_gaps(node, node_timestamps, coverage_events);
            let merged_outages = merge_intervals(&outages);
            for &(ts, u) in series {
                if intervals.iter().any(|&(a, b)| ts >= a && ts <= b) {
                    gpu_util_values.push(u);
                    if intervals.iter().any(|&(a, b)| ts > a && ts < b) {
                        gpu_util_interior_min = gpu_util_interior_min.min(u);
                        gpu_util_interior_max = gpu_util_interior_max.max(u);
                        gpu_util_interior_values.push(u);
                    }
                }
            }
            for pair in series.windows(2) {
                let (t0, u0) = pair[0];
                let (t1, _) = pair[1];
                if t1 <= t0 || has_interior_gap(t0, t1, &unobserved_ticks) {
                    continue;
                }
                // A stalled pair counts for one sampler interval, as in the
                // run total it has to add up to.
                let (credited_end, _) = credited_sample_pair(t0, t1, recorded_interval_seconds);
                let covered_segs = subtract_intervals((t0, credited_end), &merged_outages);
                for &(a, b) in &intervals {
                    for &(c_lo, c_hi) in &covered_segs {
                        let lo = c_lo.max(a);
                        let hi = c_hi.min(b);
                        if hi <= lo {
                            continue;
                        }
                        let dt = (hi - lo) as f64;
                        gpu_util_weighted.push((u0, dt));
                        gpu_util_min = gpu_util_min.min(u0);
                        gpu_util_max = gpu_util_max.max(u0);
                        idle_interval_count += 1;
                        if u0 <= DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT {
                            let decl = overlap_seconds((lo, hi), expect_idle_gpu_union) as f64;
                            let undecl = (dt - decl).max(0.0);
                            idle_total_s += dt;
                            decl_idle_s += decl;
                            undecl_idle_s += undecl;
                        }
                    }
                }
            }
        }
    }

    // When a phase has no covered weighted intervals, only strictly interior
    // samples (not boundary samples from an adjacent phase) can support an
    // unweighted GPU utilization summary; a known-unobserved phase
    // (coverage_ratio == 0.0) always withholds gpu_util_pct.
    let gpu_util_pct = if known_unobserved {
        None
    } else if !gpu_util_weighted.is_empty() {
        let min_v = gpu_util_min.min(gpu_util_interior_min);
        let max_v = gpu_util_max.max(gpu_util_interior_max);
        summarize_weighted(gpu_util_weighted, min_v, max_v, gpu_util_values)
    } else if !gpu_util_interior_values.is_empty() {
        summarize_weighted(
            Vec::new(),
            gpu_util_interior_min,
            gpu_util_interior_max,
            gpu_util_interior_values,
        )
    } else {
        None
    };

    // 3. Peak GPU memory within phase intervals (MIG-deduplicated).
    let peak_gpu_memory_mib =
        if !cand.force_unobserved && cand.kind != "builtin_queue" && !known_unobserved {
            peak_gpu_memory_in_intervals(gpu_rows, &intervals)
        } else {
            None
        };

    // 4. Boundary-clipped CPU utilization (preceding-delta weighting).
    let cpu_util_pct = if !cand.force_unobserved && cand.kind != "builtin_queue" {
        summarize_cpu_in_intervals(cpu_by_node, &intervals)
    } else {
        None
    };

    // 5. Boundary-clipped trapezoidal physical-GPU energy with linear endpoint interpolation.
    let mut raw_joules = 0.0_f64;
    let mut covered_power_device_s = 0.0_f64;
    let mut power_interval_count = 0usize;
    let mut boundary_power_sum_w = 0.0_f64;
    let mut boundary_power_count = 0usize;

    if !cand.force_unobserved
        && cand.kind != "builtin_queue"
        && !known_unobserved
        && !intervals.is_empty()
    {
        for ((node, _), series) in power_by_device {
            let (outages, unobserved_ticks) =
                gpu_node_coverage_gaps(node, node_timestamps, coverage_events);
            let merged_outages = merge_intervals(&outages);
            if let Some(start_ts) = start_unix
                && let Some(p_near) = nearest_power(series, start_ts)
            {
                boundary_power_sum_w += p_near;
                boundary_power_count += 1;
            }
            for pair in series.windows(2) {
                let (t0, p0) = pair[0];
                let (t1, p1) = pair[1];
                if t1 <= t0 || has_interior_gap(t0, t1, &unobserved_ticks) {
                    continue;
                }
                // A stalled pair holds the earlier sample's power for one
                // sampler interval, as in the run total it has to add up to.
                let (credited_end, stalled) =
                    credited_sample_pair(t0, t1, recorded_interval_seconds);
                let p1 = if stalled { p0 } else { p1 };
                let dt_pair = (t1 - t0) as f64;
                let covered_segs = subtract_intervals((t0, credited_end), &merged_outages);
                for &(a, b) in &intervals {
                    for &(c_lo, c_hi) in &covered_segs {
                        let lo = c_lo.max(a);
                        let hi = c_hi.min(b);
                        if hi <= lo {
                            continue;
                        }
                        let p_lo = p0 + (p1 - p0) * ((lo - t0) as f64 / dt_pair);
                        let p_hi = p0 + (p1 - p0) * ((hi - t0) as f64 / dt_pair);
                        let dt = (hi - lo) as f64;
                        raw_joules += 0.5 * (p_lo + p_hi) * dt;
                        covered_power_device_s += dt;
                        power_interval_count += 1;
                    }
                }
            }
        }
    }

    let has_power = power_interval_count > 0 && covered_power_device_s > 0.0;
    if coverage_unknown && (gpu_util_pct.is_some() || cpu_util_pct.is_some() || has_power) {
        unobserved = false;
    }
    let gpu_util_pct = if unobserved { None } else { gpu_util_pct };
    let (gpu_energy_joules, gpu_energy_wh, gpu_power_mean_w) = if has_power && !sub_interval {
        (
            Some(round2(raw_joules)),
            Some(round4(raw_joules / 3600.0)),
            Some(round2(raw_joules / covered_power_device_s)),
        )
    } else {
        (None, None, None)
    };

    let boundary_energy_uncertainty_wh =
        match (cand.boundary_uncertainty_seconds, boundary_power_count > 0) {
            (Some(dt_unc), true) if dt_unc > 0 => {
                Some(round4((boundary_power_sum_w * dt_unc as f64) / 3600.0))
            }
            _ => None,
        };

    let idle_opt = (idle_interval_count > 0).then_some(idle_total_s);

    let row = PhaseTelemetryRow {
        name: cand.name.clone(),
        track: cand.track.clone(),
        kind: cand.kind.clone(),
        iteration_count: cand.iteration_count,
        expected_count: cand.expect_count,
        start_unix,
        end_unix,
        not_before_unix: cand.earliest_not_before,
        boundary_uncertainty_seconds: cand.boundary_uncertainty_seconds,
        boundary_energy_uncertainty_wh,
        active: cand.active,
        overrun: cand.overrun,
        too_short: cand.too_short,
        expect_seconds: cand.expect_seconds,
        warn_after_seconds: cand.warn_after_seconds,
        min_seconds: cand.min_seconds,
        expect_idle: cand.expect_idle.clone(),
        duration_seconds: round2(duration_s),
        observed_seconds: observed_s,
        uncovered_seconds: uncovered_s,
        coverage_ratio,
        degraded_coverage,
        unobserved,
        sub_interval,
        cpu_util_pct,
        gpu_util_pct,
        peak_gpu_memory_mib,
        idle_gpu_seconds: idle_opt.map(round2),
        declared_idle_gpu_seconds: idle_opt.map(|_| round2(decl_idle_s)),
        undeclared_idle_gpu_seconds: idle_opt.map(|_| round2(undecl_idle_s)),
        gpu_energy_joules,
        gpu_energy_wh,
        gpu_power_mean_w,
    };

    EvaluatedCandidate {
        row,
        duration_s,
        idle_s: idle_opt,
        decl_idle_s,
        undecl_idle_s,
        raw_joules: has_power.then_some(raw_joules),
    }
}
