//! Compact telemetry brief derivation (`jobs list --with-status`) from bounded
//! metrics-file tails, reusing the shared coverage integrator and pattern
//! detectors.

use std::collections::BTreeSet;

use crate::insight::patterns::PatternFinding;
use crate::job::{
    CoverageEvent, CpuSampleRow, GpuDeviceSampleRow, InventoryPatternFindingBrief,
    InventoryTelemetryBrief, MetricsTail, STATUS_GPU_HISTORY_LEN, history_slot_seconds,
    parse_scheduler_timestamp,
};

use super::{
    AlignedTick, DEFAULT_SAMPLER_INTERVAL_SECONDS, PhaseInterval, RunTelemetryInput,
    compute_telemetry_uptime, derive_run_telemetry, physical_gpu_count,
};

/// Maximum pattern findings retained in a compact telemetry brief (`jobs list --with-status`).
pub(crate) const STATUS_PATTERN_FINDINGS_MAX: usize = 6;

/// Inputs for building an [`InventoryTelemetryBrief`] via [`telemetry_brief`].
pub(crate) struct TelemetryBriefInputs<'a> {
    /// Expected nodes in the allocation.
    pub(crate) expected_nodes: usize,
    /// Sampler interval from `meta.json`.
    pub(crate) interval_seconds: Option<u64>,
    /// Optional explicit `[start_unix, end_unix]` analysis window; when `None`,
    /// defaults to the rolling `STATUS_GPU_HISTORY_LEN` slots ending at the
    /// newest sample.
    pub(crate) window: Option<(u64, u64)>,
    /// Optional known run wall duration (seconds) for closed-run parity with
    /// `stats` and `report`.
    pub(crate) known_wall_seconds: Option<u64>,
    /// `Some` for a running job: pattern findings are derived for it.
    pub(crate) patterns: Option<PatternBriefInputs<'a>>,
}

/// Job facts that pattern findings in [`telemetry_brief`] depend on.
pub(crate) struct PatternBriefInputs<'a> {
    /// Attention summary already states a coverage problem, so drop duplicate
    /// `telemetry_gaps` findings.
    pub(crate) coverage_already_reported: bool,
    /// Yields declared GPU-idle phase intervals up to `newest_tick_unix`.
    pub(crate) declared_idle_gpu: &'a dyn Fn(u64) -> Vec<PhaseInterval>,
}

/// Builds an [`InventoryTelemetryBrief`] from bounded metrics-file tails using
/// the single shared protocol parser (`sampler_protocol`), coverage integrator
/// ([`compute_telemetry_uptime`]), and telemetry derivation
/// ([`derive_run_telemetry`]).
#[must_use]
pub(crate) fn telemetry_brief(
    gpu: &MetricsTail,
    cpu: &MetricsTail,
    coverage: &MetricsTail,
    inputs: &TelemetryBriefInputs<'_>,
) -> Option<InventoryTelemetryBrief> {
    let gpu_parsed: Vec<(u64, GpuDeviceSampleRow)> = gpu
        .lines
        .iter()
        .filter_map(|line| GpuDeviceSampleRow::from_json_line(line))
        .filter_map(|row| Some((parse_scheduler_timestamp(&row.sampled_at)?, row)))
        .collect();
    let cpu_parsed: Vec<(u64, CpuSampleRow)> = cpu
        .lines
        .iter()
        .filter_map(|line| CpuSampleRow::from_json_line(line))
        .filter_map(|row| {
            let ts = row
                .sampled_at
                .as_deref()
                .and_then(parse_scheduler_timestamp)?;
            Some((ts, row))
        })
        .collect();

    let latest_gpu_unix = gpu_parsed.iter().map(|(ts, _)| *ts).max();
    let latest_cpu_unix = cpu_parsed.iter().map(|(ts, _)| *ts).max();
    let end_unix = inputs
        .window
        .map(|(_, hi)| hi)
        .or_else(|| latest_gpu_unix.max(latest_cpu_unix))?;

    let observed_spacing = |stamps_iter: Vec<u64>| -> Option<u64> {
        let stamps: BTreeSet<u64> = stamps_iter.into_iter().collect();
        let stamps: Vec<u64> = stamps.into_iter().collect();
        let mut deltas: Vec<u64> = stamps.windows(2).map(|pair| pair[1] - pair[0]).collect();
        deltas.sort_unstable();
        deltas.get(deltas.len().saturating_sub(1) / 2).copied()
    };
    let interval = inputs
        .interval_seconds
        .or_else(|| {
            if !gpu_parsed.is_empty() {
                observed_spacing(gpu_parsed.iter().map(|(ts, _)| *ts).collect())
            } else {
                observed_spacing(cpu_parsed.iter().map(|(ts, _)| *ts).collect())
            }
        })
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    let slot_seconds = history_slot_seconds(interval);
    let window_seconds = slot_seconds * STATUS_GPU_HISTORY_LEN as u64;
    let (window_start_exclusive, explicit_window) = match inputs.window {
        Some((lo, hi)) => (lo.saturating_sub(1), Some((lo, hi))),
        None => (end_unix.saturating_sub(window_seconds), None),
    };
    let in_window = |ts: u64| match explicit_window {
        Some((lo, hi)) => ts >= lo && ts <= hi,
        None => ts > window_start_exclusive && ts <= end_unix,
    };

    let mut latest_gpu_rows = Vec::new();
    let mut window_gpu_rows = Vec::new();
    let mut oldest_gpu_unix: Option<u64> = None;
    let mut gpu_rows_before_window = false;
    for (ts, row) in gpu_parsed {
        if Some(ts) == latest_gpu_unix {
            latest_gpu_rows.push(row.clone());
        }
        if in_window(ts) {
            oldest_gpu_unix = Some(oldest_gpu_unix.map_or(ts, |m| m.min(ts)));
            window_gpu_rows.push(row);
        } else if ts <= window_start_exclusive {
            gpu_rows_before_window = true;
        }
    }

    let mut latest_cpu_rows = Vec::new();
    let mut window_cpu_rows = Vec::new();
    let mut oldest_cpu_unix: Option<u64> = None;
    for (ts, row) in cpu_parsed {
        if Some(ts) == latest_cpu_unix {
            latest_cpu_rows.push(row.clone());
        }
        if in_window(ts) {
            oldest_cpu_unix = Some(oldest_cpu_unix.map_or(ts, |m| m.min(ts)));
            window_cpu_rows.push(row);
        }
    }

    let latest_gpu_tick = (!latest_gpu_rows.is_empty())
        .then(|| GpuDeviceSampleRow::aggregate_fleet_tick(&latest_gpu_rows, &[]));
    let latest_cpu_tick = (!latest_cpu_rows.is_empty())
        .then(|| GpuDeviceSampleRow::aggregate_fleet_tick(&[], &latest_cpu_rows));
    let observed_nodes = latest_gpu_tick
        .as_ref()
        .map(|tick| tick.observed_node_count())
        .filter(|count| *count > 0)
        .or_else(|| {
            latest_cpu_tick
                .as_ref()
                .map(|tick| tick.observed_node_count())
        })
        .unwrap_or(0);

    // Parse coverage events cleanly through the typed CoverageEvent struct.
    let all_coverage_events: Vec<CoverageEvent> = coverage
        .lines
        .iter()
        .filter_map(|line| serde_json::from_str::<CoverageEvent>(line.trim()).ok())
        .collect();
    let coverage_window = match explicit_window {
        Some(win) => Some(win),
        None => all_coverage_events
            .iter()
            .map(|ev| ev.ts)
            .max()
            .map(|newest| {
                (
                    newest.saturating_sub(window_seconds).saturating_add(1),
                    newest,
                )
            }),
    };
    let telemetry_uptime = compute_telemetry_uptime(
        &window_gpu_rows,
        &window_cpu_rows,
        &all_coverage_events,
        inputs.interval_seconds,
        coverage_window,
        inputs.known_wall_seconds,
        false,
    );
    let telemetry_uptime_pct = telemetry_uptime.map(|uptime| {
        if inputs.known_wall_seconds.is_some() {
            uptime.floored_pct
        } else {
            uptime.raw_pct
        }
    });

    let window_first_unix = [oldest_gpu_unix, oldest_cpu_unix]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(end_unix);
    let window_coverage_events: Vec<CoverageEvent> = all_coverage_events
        .into_iter()
        .filter(|ev| in_window(ev.ts))
        .collect();
    let declared_idle_gpu_windows: Vec<(f64, f64)> = match &inputs.patterns {
        Some(patterns) if oldest_gpu_unix.is_some() => (patterns.declared_idle_gpu)(end_unix)
            .iter()
            .filter(|interval| interval.end_unix >= window_first_unix)
            .map(|interval| interval.rel_window(window_first_unix))
            .collect(),
        _ => Vec::new(),
    };
    let telemetry = derive_run_telemetry(&RunTelemetryInput {
        gpu_rows: &window_gpu_rows,
        cpu_rows: &window_cpu_rows,
        coverage_events: &window_coverage_events,
        t0_unix: window_first_unix,
        t_end_unix: end_unix,
        interval_seconds: interval,
        sampler_interval_seconds: inputs.interval_seconds,
        coverage_ratio: None,
        declared_idle_gpu_windows: &declared_idle_gpu_windows,
    });

    let read_was_cut = [gpu, cpu]
        .iter()
        .any(|tail| !tail.reaches_file_start && !tail.lines.is_empty());
    let slots = if read_was_cut {
        STATUS_GPU_HISTORY_LEN
    } else {
        (((end_unix - window_first_unix) / slot_seconds) as usize + 1).min(STATUS_GPU_HISTORY_LEN)
    };
    let gpu_util_history = if oldest_gpu_unix.is_some() {
        brief_slot_history(&telemetry.ticks, end_unix, slot_seconds, slots, |tick| {
            tick.gpu_util_mean_pct
        })
    } else {
        Vec::new()
    };
    let cpu_util_history = if oldest_cpu_unix.is_some() {
        brief_slot_history(&telemetry.ticks, end_unix, slot_seconds, slots, |tick| {
            tick.cpu_util_mean_pct
        })
    } else {
        Vec::new()
    };
    let has_history = !gpu_util_history.is_empty() || !cpu_util_history.is_empty();

    let (pattern_findings, pattern_window_seconds) = match &inputs.patterns {
        Some(patterns) => {
            let reaches_run_start = gpu.reaches_file_start && !gpu_rows_before_window;
            let findings = telemetry
                .findings
                .iter()
                .filter(|finding| reaches_run_start || !finding.needs_run_start())
                .filter(|finding| {
                    !(patterns.coverage_already_reported && finding.id == "telemetry_gaps")
                })
                .take(STATUS_PATTERN_FINDINGS_MAX)
                .map(pattern_finding_to_brief)
                .collect();
            (findings, Some(end_unix - window_first_unix + interval))
        }
        None => (Vec::new(), None),
    };

    let cpu_util_pct = latest_cpu_tick
        .as_ref()
        .and_then(|tick| tick.cpu_util_mean_pct());
    let cpu_sampled_at_unix = cpu_util_pct.and(latest_cpu_unix);

    Some(InventoryTelemetryBrief {
        gpu_util_pct: latest_gpu_tick
            .as_ref()
            .and_then(|tick| tick.gpu_util_mean_pct()),
        vram_used_mib: latest_gpu_tick
            .as_ref()
            .and_then(|tick| tick.vram_used_mib)
            .map(|mib| mib.round() as u64),
        vram_total_mib: latest_gpu_tick
            .as_ref()
            .and_then(|tick| tick.vram_total_mib)
            .map(|mib| mib.round() as u64),
        power_w: latest_gpu_tick.as_ref().and_then(|tick| tick.power_draw_w),
        power_limit_w: latest_gpu_tick.as_ref().and_then(|tick| tick.power_limit_w),
        cpu_util_pct,
        gpu_util_history,
        observed_nodes,
        expected_nodes: inputs.expected_nodes.max(1),
        telemetry_uptime_pct,
        gpu_count: u32::try_from(physical_gpu_count(&latest_gpu_rows))
            .ok()
            .filter(|count| *count > 0),
        history_interval_seconds: has_history.then_some(slot_seconds),
        history_end_unix: has_history.then_some(end_unix),
        cpu_util_history,
        pattern_findings,
        pattern_window_seconds,
        gpu_sampled_at_unix: latest_gpu_unix,
        cpu_sampled_at_unix,
    })
}

fn brief_slot_history(
    ticks: &[AlignedTick],
    end_unix: u64,
    slot_seconds: u64,
    slots: usize,
    value: impl Fn(&AlignedTick) -> Option<f64>,
) -> Vec<Option<u8>> {
    let mut sums = vec![(0.0_f64, 0_u32); slots];
    for tick in ticks.iter().filter(|tick| tick.ts_unix <= end_unix) {
        let Some(reading) = value(tick).filter(|reading| reading.is_finite()) else {
            continue;
        };
        let slots_back = ((end_unix - tick.ts_unix) / slot_seconds.max(1)) as usize;
        if slots_back < slots {
            let slot = &mut sums[slots - 1 - slots_back];
            slot.0 += reading;
            slot.1 += 1;
        }
    }
    sums.into_iter()
        .map(|(sum, count)| {
            (count > 0).then(|| (sum / f64::from(count)).round().clamp(0.0, 100.0) as u8)
        })
        .collect()
}

fn pattern_finding_to_brief(finding: &PatternFinding) -> InventoryPatternFindingBrief {
    InventoryPatternFindingBrief {
        id: finding.id.clone(),
        severity: serde_json::to_value(finding.severity)
            .ok()
            .and_then(|severity| severity.as_str().map(str::to_string))
            .unwrap_or_default(),
        title: finding.title.clone(),
        short_summary: finding.short_summary.clone(),
        summary: finding.summary.clone(),
    }
}
