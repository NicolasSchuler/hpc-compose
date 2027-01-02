//! Allocation-evidence classification, phase-timing derivation, attempt
//! disclosure, and time-weighted host CPU utilization summaries.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use crate::job::model::SubmissionRecord;
use crate::job::record::{path_within_boundary, runtime_job_root_for_record};
use crate::job::runtime_state::ServiceRuntimeStateFile;
#[cfg(test)]
use crate::job::sampler_protocol::GpuDeviceSampleRow;
use crate::job::sampler_protocol::{CpuSampleRow, SamplerMetaFile};
use crate::job::telemetry::{
    CollectorCoverageScope, CoverageEvent, HostFacts, coverage_event_is_incomplete,
};
use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;
use crate::tracked_paths;

use super::coverage::{credited_sample_pair, time_weighted_quantile};
use super::gpu_table::ParsedGpuTable;
use super::{AllocationEvidence, UtilizationSummary, clip_interval, round2};

#[cfg(test)]
pub(super) fn classify_allocation_evidence(
    coverage_events: &[CoverageEvent],
    gpu_rows: &[GpuDeviceSampleRow],
    sampler_interval_seconds: Option<u64>,
    device_samples_stalled: bool,
) -> Option<AllocationEvidence> {
    let parsed = ParsedGpuTable::from_rows(gpu_rows);
    classify_allocation_evidence_with_gaps_parsed(
        coverage_events,
        &parsed,
        sampler_interval_seconds,
        device_samples_stalled,
        (0.0, None),
        None,
    )
}

/// Classifies [`AllocationEvidence`] from the per-tick coverage events,
/// unobserved leading/trailing gaps, and the nodes the GPU rows name. Returns
/// `Some(AllocationEvidence::LowerBound)` without coverage events when device
/// samples experienced a stall, or `None` otherwise.
pub(super) fn classify_allocation_evidence_with_gaps_parsed(
    coverage_events: &[CoverageEvent],
    parsed_gpu: &ParsedGpuTable<'_>,
    sampler_interval_seconds: Option<u64>,
    device_samples_stalled: bool,
    gaps: (f64, Option<u64>),
    window: Option<(u64, u64)>,
) -> Option<AllocationEvidence> {
    let (uncovered_seconds, unobserved_tail_seconds) = gaps;
    let mut full_events_by_collector: BTreeMap<&str, Vec<&CoverageEvent>> = BTreeMap::new();
    for event in coverage_events {
        full_events_by_collector
            .entry(event.collector.as_str())
            .or_default()
            .push(event);
    }
    for events in full_events_by_collector.values_mut() {
        events.sort_by_key(|event| event.ts);
    }
    let mut events_by_collector = full_events_by_collector.clone();
    if let Some((w_start, w_end)) = window {
        for events in events_by_collector.values_mut() {
            let mut active = Vec::new();
            for (idx, &event) in events.iter().enumerate() {
                let in_win = event.ts >= w_start && event.ts <= w_end;
                let governs_win = events
                    .get(idx + 1)
                    .is_some_and(|next| clip_interval(event.ts, next.ts, window).is_some());
                if in_win || governs_win {
                    active.push(event);
                }
            }
            *events = active;
        }
        events_by_collector.retain(|_, events| !events.is_empty());
    }
    let observed_a_node =
        |events: &Vec<&CoverageEvent>| events.iter().any(|event| event.observed_nodes > 0);
    if events_by_collector.values().any(observed_a_node) {
        events_by_collector.retain(|_, events| observed_a_node(events));
    }
    let Some((&deciding_collector, events)) = events_by_collector
        .get_key_value(MetricsCollector::Gpu.as_str())
        .or_else(|| {
            events_by_collector
                .iter()
                .max_by_key(|(_, events)| events.len())
        })
    else {
        return device_samples_stalled.then_some(AllocationEvidence::LowerBound);
    };
    let expected_nodes = events
        .iter()
        .map(|event| event.expected_nodes)
        .max()
        .unwrap_or(0)
        .max(1);
    let whole_allocation_observed = events.iter().any(|event| {
        event.observed_nodes >= expected_nodes
            && (expected_nodes == 1 || event.scope == CollectorCoverageScope::Allocation)
    });
    let (has_gpu_rows, named_gpu_node_count) = match window {
        None => {
            let mut named = BTreeSet::new();
            for row in &parsed_gpu.rows {
                if !parsed_gpu.interner.resolve(row.node).trim().is_empty() {
                    named.insert(row.node);
                }
            }
            (!parsed_gpu.rows.is_empty(), named.len())
        }
        Some((w_start, w_end)) => {
            let mut by_dev: BTreeMap<(u32, u32), Vec<(u64, u32)>> = BTreeMap::new();
            for row in &parsed_gpu.rows {
                if let Some(ts) = row.ts {
                    by_dev
                        .entry((row.node, row.device))
                        .or_default()
                        .push((ts, row.node));
                }
            }
            let mut kept_any = false;
            let mut named = BTreeSet::new();
            for mut rows in by_dev.into_values() {
                rows.sort_by_key(|(ts, _)| *ts);
                for (idx, &(ts, node_id)) in rows.iter().enumerate() {
                    let in_win = ts >= w_start && ts <= w_end;
                    let governs_win = rows
                        .get(idx + 1)
                        .is_some_and(|&(next_ts, _)| clip_interval(ts, next_ts, window).is_some());
                    if in_win || governs_win {
                        kept_any = true;
                        if !parsed_gpu.interner.resolve(node_id).trim().is_empty() {
                            named.insert(node_id);
                        }
                    }
                }
            }
            (kept_any, named.len())
        }
    };
    let gpu_rows_miss_a_node =
        has_gpu_rows && named_gpu_node_count.max(1) < expected_nodes as usize;
    let partial_node_scope = !whole_allocation_observed || gpu_rows_miss_a_node;
    let full_deciding_events = full_events_by_collector
        .get(deciding_collector)
        .map_or(events.as_slice(), Vec::as_slice);
    let events_stalled = full_deciding_events.windows(2).any(|pair| {
        let (credited_end, stalled) =
            credited_sample_pair(pair[0].ts, pair[1].ts, sampler_interval_seconds);
        stalled && clip_interval(credited_end, pair[1].ts, window).is_some()
    });
    let jitter_seconds = sampler_interval_seconds.filter(|&i| i > 0).unwrap_or(0);
    let has_unobserved_run_gap = unobserved_tail_seconds.is_some_and(|tail| tail > jitter_seconds)
        || uncovered_seconds > jitter_seconds as f64 + 1e-9;
    Some(if partial_node_scope {
        AllocationEvidence::PartialNodeScope
    } else if events_stalled
        || device_samples_stalled
        || has_unobserved_run_gap
        || events
            .iter()
            .any(|event| coverage_event_is_incomplete(event))
    {
        AllocationEvidence::LowerBound
    } else {
        AllocationEvidence::Complete
    })
}

pub(super) fn last_telemetry_timestamp_unix(
    coverage_events: &[CoverageEvent],
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
    meta: Option<&SamplerMetaFile>,
    window: Option<(u64, u64)>,
) -> Option<u64> {
    let in_window = |ts: u64| window.is_none_or(|(w_start, w_end)| ts >= w_start && ts <= w_end);
    let meta_ts = meta.into_iter().flat_map(|m| {
        m.collectors
            .iter()
            .filter_map(|c| c.last_sampled_at.as_deref())
            .filter_map(parse_rfc3339_utc_unix)
    });
    coverage_events
        .iter()
        .map(|e| e.ts)
        .chain(gpu_series.iter().map(|(ts, _)| *ts))
        .chain(cpu_series.iter().map(|(ts, _)| *ts))
        .chain(meta_ts)
        .filter(|&ts| in_window(ts))
        .max()
}

pub(super) fn resolve_attempt_disclosure(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    archive_boundary: Option<&Path>,
) -> Option<(u32, u32)> {
    let job_root = runtime_job_root_for_record(record);
    let attempts_dir = tracked_paths::attempts_dir(&job_root);
    let mut nums = Vec::new();
    if attempts_dir.is_dir()
        && path_within_boundary(&attempts_dir, archive_boundary)
        && let Ok(entries) = fs::read_dir(&attempts_dir)
    {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir()
                && path_within_boundary(&path, archive_boundary)
                && let Some(num) = entry
                    .file_name()
                    .to_str()
                    .and_then(|name| name.parse::<u32>().ok())
            {
                nums.push(num);
            }
        }
        nums.sort_unstable();
        nums.dedup();
    }

    let state_attempt = runtime_state.and_then(|state| state.attempt);
    let is_resume = runtime_state.and_then(|state| state.is_resume) == Some(true);

    if nums.len() >= 2 {
        let latest = *nums.last()?;
        return if nums[0] == 0 {
            let k = latest.saturating_add(1);
            let n = k.max(nums.len() as u32);
            (n > 1).then_some((k, n))
        } else {
            let n = latest.max(nums.len() as u32);
            (n > 1).then_some((latest, n))
        };
    }

    if let Some(&idx) = nums.first() {
        if idx == 0 {
            return None;
        }
        if is_resume {
            let k = idx.saturating_add(1);
            return Some((k, k));
        }
        if idx >= 2 {
            return Some((idx, idx));
        }
        return None;
    }

    if is_resume
        && let Some(att) = state_attempt
        && att >= 1
    {
        let k = att.saturating_add(1);
        return Some((k, k));
    }
    if let Some(att) = state_attempt
        && att >= 2
    {
        return Some((att, att));
    }
    None
}

pub(super) fn aggregate_cpu_ticks(rows: &[CpuSampleRow]) -> Vec<(u64, f64)> {
    let mut by_ts: BTreeMap<u64, Vec<f64>> = BTreeMap::new();
    for row in rows {
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        if let Some(util) = row.cpu_util_pct
            && util.is_finite()
        {
            by_ts.entry(ts).or_default().push(util);
        }
    }
    by_ts
        .into_iter()
        .filter_map(|(ts, values)| {
            if values.is_empty() {
                None
            } else {
                let mean = values.iter().sum::<f64>() / values.len() as f64;
                Some((ts, mean))
            }
        })
        .collect()
}

type DerivedPhaseTimings = (Option<u64>, Option<u64>, Option<(u64, u64)>, Option<u64>);

/// True when a service that declares a readiness probe never reported ready:
/// it failed, was blocked or never started before its probe passed, so the
/// run never reached the moment every service was ready.
pub(in crate::job) fn readiness_never_completed(state: &ServiceRuntimeStateFile) -> bool {
    state
        .services
        .iter()
        .any(|service| service.readiness_configured == Some(true) && service.ready_at.is_none())
}

/// The moment every service that declares a readiness probe had reported
/// ready: the latest `ready_at`. `None` while (or because) one of them never
/// reported ready, so a failed or blocked startup is never stated as "ready
/// after" the services that did come up. A service whose state does not say
/// whether it declares a probe counts by its `ready_at` alone.
pub(in crate::job) fn all_services_ready_at(state: &ServiceRuntimeStateFile) -> Option<u64> {
    if readiness_never_completed(state) {
        return None;
    }
    state.services.iter().filter_map(|s| s.ready_at).max()
}

pub(super) fn derive_phase_timings(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    host_facts: Option<&HostFacts>,
    scheduler_bounds: (Option<u64>, Option<u64>),
    coverage_events: &[CoverageEvent],
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
) -> DerivedPhaseTimings {
    let (scheduler_start_unix, scheduler_end_unix) = scheduler_bounds;
    let min_started = runtime_state
        .and_then(|state| state.services.iter().filter_map(|s| s.started_at).min())
        .or(scheduler_start_unix);
    let alloc_start = scheduler_start_unix
        .or_else(|| host_facts.and_then(|facts| facts.captured_at_unix))
        .or(min_started);
    let max_ready = runtime_state.and_then(all_services_ready_at);
    let max_service_finished = runtime_state.and_then(|state| {
        let all_finished =
            !state.services.is_empty() && state.services.iter().all(|s| s.finished_at.is_some());
        if all_finished {
            state.services.iter().filter_map(|s| s.finished_at).max()
        } else {
            None
        }
    });
    let job_end_unix = [
        runtime_state.and_then(|state| state.job_finished_at),
        max_service_finished,
        scheduler_end_unix,
    ]
    .into_iter()
    .flatten()
    .max();

    let queue_wait_seconds = alloc_start.and_then(|started| {
        if record.submitted_at > 0 {
            started.checked_sub(record.submitted_at)
        } else {
            None
        }
    });
    let time_to_ready_seconds = match (min_started, max_ready) {
        (Some(started), Some(ready)) => Some(ready.saturating_sub(started)),
        _ => None,
    };
    let execution_span = match (min_started, job_end_unix) {
        (Some(started), Some(finished)) => Some((started, finished)),
        _ => telemetry_span_bounds(coverage_events, gpu_series, cpu_series),
    };

    (
        queue_wait_seconds,
        time_to_ready_seconds,
        execution_span,
        job_end_unix,
    )
}

fn telemetry_span_bounds(
    coverage_events: &[CoverageEvent],
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
) -> Option<(u64, u64)> {
    let mut min_ts: Option<u64> = None;
    let mut max_ts: Option<u64> = None;
    for ts in coverage_events
        .iter()
        .map(|e| e.ts)
        .chain(gpu_series.iter().map(|(ts, _)| *ts))
        .chain(cpu_series.iter().map(|(ts, _)| *ts))
    {
        min_ts = Some(min_ts.map_or(ts, |curr| curr.min(ts)));
        max_ts = Some(max_ts.map_or(ts, |curr| curr.max(ts)));
    }
    match (min_ts, max_ts) {
        (Some(lo), Some(hi)) if hi > lo => Some((lo, hi)),
        _ => None,
    }
}

/// Summarizes CPU utilization weighting each `/proc/stat` delta sample by the
/// **preceding** interval `[t_{k-1}, t_k]` (preserving the initial `null`
/// baseline timestamp per node so the first measured interval is weighted
/// accurately).
pub(super) fn summarize_cpu_utilization(
    rows: &[CpuSampleRow],
    window: Option<(u64, u64)>,
) -> Option<UtilizationSummary> {
    let mut by_node: BTreeMap<&str, Vec<(u64, Option<f64>)>> = BTreeMap::new();
    let mut numeric_values = Vec::new();
    for row in rows {
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        let util = row.cpu_util_pct.filter(|v| v.is_finite());
        let in_window = window.is_none_or(|(w_start, w_end)| ts >= w_start && ts <= w_end);
        if in_window && let Some(val) = util {
            numeric_values.push(val);
        }
        by_node
            .entry(row.node.as_deref().unwrap_or(""))
            .or_default()
            .push((ts, util));
    }

    let mut weighted: Vec<(f64, f64)> = Vec::new();
    let mut total_weight = 0.0;
    for samples in by_node.values_mut() {
        samples.sort_by_key(|(ts, _)| *ts);
        for pair in samples.windows(2) {
            if let Some((lo, hi)) = clip_interval(pair[0].0, pair[1].0, window)
                && let Some(util) = pair[1].1
            {
                let dt = (hi - lo) as f64;
                weighted.push((util, dt));
                total_weight += dt;
            }
        }
    }

    if numeric_values.is_empty() && weighted.is_empty() {
        return None;
    }

    let mut min = numeric_values.iter().copied().fold(f64::INFINITY, f64::min);
    let mut max = numeric_values
        .iter()
        .copied()
        .fold(f64::NEG_INFINITY, f64::max);
    for &(val, _) in &weighted {
        min = min.min(val);
        max = max.max(val);
    }
    let sample_count = if numeric_values.is_empty() {
        weighted.len()
    } else {
        numeric_values.len()
    };

    let (mean, p95) = if total_weight > 0.0 {
        let mean = weighted.iter().map(|(v, w)| v * w).sum::<f64>() / total_weight;
        let p95_val = time_weighted_quantile(&weighted, 0.95).unwrap_or(max);
        (mean, p95_val)
    } else {
        let mean = numeric_values.iter().sum::<f64>() / numeric_values.len() as f64;
        numeric_values.sort_by(f64::total_cmp);
        let idx = ((numeric_values.len() as f64 * 0.95).ceil() as usize)
            .saturating_sub(1)
            .min(numeric_values.len() - 1);
        (mean, numeric_values[idx])
    };

    Some(UtilizationSummary {
        min: Some(round2(min)),
        mean: Some(round2(mean)),
        p95: Some(round2(p95)),
        max: Some(round2(max)),
        sample_count,
    })
}
