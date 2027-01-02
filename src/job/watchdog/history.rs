//! Watchdog telemetry history extraction, Slurm step CPU and memory folding,
//! phase filtering, and sliding evaluation-window selection.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::job::analytics::{estimated_step_memory_bytes, find_tres_value};
use crate::job::model::SubmissionRecord;
use crate::job::polling::{metrics_latest_tick_window_seconds, read_metrics_tail};
use crate::job::sampler_protocol::{
    CpuSampleRow, FleetTick, GpuDeviceSampleRow, RecordedSlurm, RecordedTelemetry, SlurmSampleRow,
    resolve_requested_cpus, slurm_job_cpu_utilization_series, step_from_slurm_sample_row,
};
use crate::job::scheduler::parse_scheduler_timestamp;
use crate::job::telemetry::{CollectorStatus, StepStats};
use crate::memory::parse_memory_bytes;
use crate::time_util::parse_rfc3339_utc_unix;
use crate::tracked_paths::MetricsFile;

#[derive(Debug, Default)]
pub(super) struct WatchdogHistory {
    pub(super) interval_seconds: Option<u64>,
    pub(super) collectors: Vec<CollectorStatus>,
    pub(super) gpu_samples: BTreeMap<String, ResourceWindowSample>,
    pub(super) cpu_samples: BTreeMap<String, ResourceWindowSample>,
    /// True when `cpu_samples` holds job-level CPU utilization derived from
    /// Slurm step `ave_cpu` deltas rather than node-wide `/proc/stat`.
    pub(super) cpu_uses_job_level: bool,
    pub(super) notes: Vec<String>,
}

#[derive(Debug, Default, Clone)]
pub(super) struct ResourceWindowSample {
    pub(super) compute_values_pct: Vec<f64>,
    pub(super) memory_resident_pct: Option<f64>,
    pub(super) memory_signal: Option<&'static str>,
}

#[derive(Debug, Default)]
struct CpuAccumulator {
    compute_values_pct: Vec<f64>,
}

pub(super) struct RecentWindow<'a> {
    pub(super) samples: Vec<(&'a str, &'a ResourceWindowSample, u64)>,
    pub(super) observed_seconds: u64,
    pub(super) stale_age_seconds: Option<u64>,
    pub(super) mean_compute_pct: Option<f64>,
    pub(super) max_compute_pct: Option<f64>,
    pub(super) mean_memory_resident_pct: Option<f64>,
    pub(super) memory_signal: Option<&'static str>,
}

pub(super) fn earliest_telemetry_timestamp(telemetry: &RecordedTelemetry) -> Option<u64> {
    telemetry
        .coverage_events
        .iter()
        .map(|ev| ev.ts)
        .chain(
            telemetry
                .gpu_rows
                .iter()
                .filter_map(|row| parse_rfc3339_utc_unix(&row.sampled_at)),
        )
        .chain(
            telemetry
                .cpu_rows
                .iter()
                .filter_map(|row| parse_rfc3339_utc_unix(row.sampled_at.as_deref()?)),
        )
        .chain(
            telemetry
                .slurm
                .iter()
                .flat_map(|s| &s.rows)
                .filter_map(|row| parse_rfc3339_utc_unix(&row.sampled_at)),
        )
        .min()
}

pub(super) fn filter_samples_for_phase(
    samples: &BTreeMap<String, ResourceWindowSample>,
    min_ts: Option<u64>,
    expect_idle_intervals: &[(u64, u64)],
) -> BTreeMap<String, ResourceWindowSample> {
    if min_ts.is_none() && expect_idle_intervals.is_empty() {
        return samples.clone();
    }
    samples
        .iter()
        .filter(|(timestamp, _)| {
            let Some(ts) = parse_rfc3339_utc_unix(timestamp) else {
                return true;
            };
            if let Some(floor) = min_ts
                && ts < floor
            {
                return false;
            }
            !expect_idle_intervals
                .iter()
                .any(|&(start, end)| ts >= start && ts < end)
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

pub(super) fn watchdog_history(
    metrics_dir: &Path,
    record: &SubmissionRecord,
    data: &RecordedTelemetry,
    slurm_window: Option<u64>,
) -> WatchdogHistory {
    let interval_seconds = data.meta.as_ref().map(|m| m.interval_seconds);
    let collectors = data.reconciled_collectors();
    let mut notes = data.meta_error.iter().cloned().collect::<Vec<_>>();
    if let Some(warning) = data.protocol_version_warning() {
        notes.push(warning);
    }
    if data.skipped() > 0 {
        notes.push(format!("skipped {} malformed sampler rows", data.skipped()));
    }
    let mut cpu_samples = cpu_sample_history(&data.cpu_rows);
    let mut cpu_uses_job_level = false;
    // Only the fleet poll can defer Slurm memory/CPU evidence. Full observations
    // and watch refreshes already include the rows used to project stats.
    let deferred = slurm_window.filter(|_| data.slurm.is_none()).map(|window| {
        let tail = read_metrics_tail(
            &MetricsFile::Slurm.path_in(metrics_dir),
            window.saturating_add(metrics_latest_tick_window_seconds(interval_seconds)),
        );
        RecordedSlurm::from_lines(&tail.lines)
    });
    if let Some(slurm) = data.slurm.as_ref().or(deferred.as_ref()) {
        if slurm.skipped > 0 {
            notes.push(format!(
                "skipped {} malformed Slurm memory sampler rows",
                slurm.skipped
            ));
        }
        // Prefer job-level CPU utilization computed from Slurm step `ave_cpu`
        // deltas over raw unscaled node-wide `/proc/stat` CPU.
        if let Some(requested_cpus) =
            resolve_requested_cpus(&slurm.rows, record.config_snapshot_yaml.as_deref())
        {
            let job_cpu = slurm_job_cpu_utilization_series(&slurm.rows, requested_cpus);
            if !job_cpu.is_empty() {
                cpu_uses_job_level = true;
                cpu_samples = job_cpu
                    .into_iter()
                    .map(|(timestamp, util_pct)| {
                        (
                            timestamp,
                            ResourceWindowSample {
                                compute_values_pct: vec![util_pct],
                                memory_resident_pct: None,
                                memory_signal: None,
                            },
                        )
                    })
                    .collect();
            }
        }
        merge_cpu_memory_samples(
            &mut cpu_samples,
            slurm_memory_history(&slurm.rows, &mut notes),
        );
    }
    WatchdogHistory {
        interval_seconds,
        collectors,
        gpu_samples: gpu_sample_history(&data.gpu_rows),
        cpu_samples,
        cpu_uses_job_level,
        notes,
    }
}

pub(super) fn gpu_sample_history(
    rows: &[GpuDeviceSampleRow],
) -> BTreeMap<String, ResourceWindowSample> {
    // Group rows by parsed unix timestamp (falling back to raw `sampled_at`)
    // so `:00Z` and `:00.000Z` MIG/physical rows at the same second coalesce
    // inside `FleetTick::from_gpu_rows`.
    let mut by_unix: BTreeMap<u64, (String, Vec<GpuDeviceSampleRow>)> = BTreeMap::new();
    let mut by_raw: BTreeMap<String, Vec<GpuDeviceSampleRow>> = BTreeMap::new();
    for row in rows {
        if let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) {
            by_unix
                .entry(ts)
                .or_insert_with(|| (row.sampled_at.clone(), Vec::new()))
                .1
                .push(row.clone());
        } else {
            by_raw
                .entry(row.sampled_at.clone())
                .or_default()
                .push(row.clone());
        }
    }
    by_unix
        .into_values()
        .chain(by_raw)
        .map(|(timestamp, tick_rows)| {
            let tick = FleetTick::from_gpu_rows(&tick_rows);
            let memory_resident_pct = tick.vram_resident_pct();
            (
                timestamp,
                ResourceWindowSample {
                    compute_values_pct: tick.gpu_utils_pct,
                    memory_resident_pct,
                    memory_signal: memory_resident_pct.map(|_| "gpu_memory_used_total"),
                },
            )
        })
        .collect()
}

fn cpu_sample_history(rows: &[CpuSampleRow]) -> BTreeMap<String, ResourceWindowSample> {
    let mut samples: BTreeMap<String, CpuAccumulator> = BTreeMap::new();
    for row in rows {
        let Some(ts) = row.sampled_at.as_ref() else {
            continue;
        };
        if let Some(value) = row.cpu_util_pct {
            samples
                .entry(ts.clone())
                .or_default()
                .compute_values_pct
                .push(value);
        } else {
            samples.entry(ts.clone()).or_default();
        }
    }

    samples
        .into_iter()
        .map(|(timestamp, sample)| {
            (
                timestamp,
                ResourceWindowSample {
                    compute_values_pct: sample.compute_values_pct,
                    memory_resident_pct: None,
                    memory_signal: None,
                },
            )
        })
        .collect()
}

pub(super) fn slurm_memory_history(
    rows: &[SlurmSampleRow],
    notes: &mut Vec<String>,
) -> BTreeMap<String, f64> {
    let mut samples: BTreeMap<String, f64> = BTreeMap::new();
    let mut noted = false;
    for row in rows {
        let step = match step_from_slurm_sample_row(row.clone()) {
            Ok(step) => step,
            Err(error) => {
                if !noted {
                    notes.push(format!("failed to parse Slurm memory sampler row: {error}"));
                    noted = true;
                }
                continue;
            }
        };
        if let Some(percent) = step_memory_resident_pct(&step) {
            let max = samples.entry(row.sampled_at.clone()).or_default();
            *max = max.max(percent);
        }
    }
    samples
}

fn merge_cpu_memory_samples(
    cpu_samples: &mut BTreeMap<String, ResourceWindowSample>,
    memory_samples: BTreeMap<String, f64>,
) {
    for (timestamp, memory_resident_pct) in memory_samples {
        let sample = cpu_samples.entry(timestamp).or_default();
        sample.memory_resident_pct = Some(memory_resident_pct);
        sample.memory_signal = Some("slurm_rss_alloc_tres");
    }
}

pub(super) fn step_memory_resident_pct(step: &StepStats) -> Option<f64> {
    let observed = estimated_step_memory_bytes(&step.max_rss, &step.ave_rss, &step.ntasks)?;
    let allocated = find_tres_value(&step.alloc_tres_map, "mem")
        .or_else(|| find_tres_value(&step.alloc_tres_map, "memory"))
        .and_then(|value| parse_memory_bytes(&value))?;
    (allocated > 0).then(|| observed as f64 * 100.0 / allocated as f64)
}

fn live_sample_staleness_threshold(interval_seconds: Option<u64>) -> u64 {
    interval_seconds.unwrap_or(0).saturating_mul(3).max(60)
}

pub(super) fn recent_window_samples<'a>(
    samples: &'a BTreeMap<String, ResourceWindowSample>,
    window_seconds: u64,
    interval_seconds: Option<u64>,
    live_now_unix: Option<u64>,
) -> RecentWindow<'a> {
    if let Some(now_unix) = live_now_unix
        && let Some((newest_ts, _)) = samples.iter().next_back()
        && let Some(newest_unix) = parse_scheduler_timestamp(newest_ts)
    {
        let age = now_unix.saturating_sub(newest_unix);
        if age > live_sample_staleness_threshold(interval_seconds) {
            return RecentWindow {
                samples: Vec::new(),
                observed_seconds: 0,
                stale_age_seconds: Some(age),
                mean_compute_pct: None,
                max_compute_pct: None,
                mean_memory_resident_pct: None,
                memory_signal: None,
            };
        }
    }

    let durations = duration_by_timestamp_for(samples.keys().cloned().collect(), interval_seconds);
    let mut selected = Vec::new();
    let mut observed_seconds = 0_u64;
    for (timestamp, sample) in samples.iter().rev() {
        let duration = durations.get(timestamp).copied().unwrap_or(1).max(1);
        selected.push((timestamp.as_str(), sample, duration));
        observed_seconds = observed_seconds.saturating_add(duration);
        if observed_seconds >= window_seconds {
            break;
        }
    }
    selected.reverse();

    let mut weighted_compute = 0.0;
    let mut compute_weight = 0_u64;
    let mut max_compute_pct = None;
    let mut weighted_memory = 0.0;
    let mut memory_weight = 0_u64;
    let mut memory_signal = None;
    for (_, sample, duration) in &selected {
        if !sample.compute_values_pct.is_empty() {
            let mean = sample.compute_values_pct.iter().sum::<f64>()
                / sample.compute_values_pct.len() as f64;
            weighted_compute += mean * *duration as f64;
            compute_weight = compute_weight.saturating_add(*duration);
            max_compute_pct = Some(max_compute_pct.map_or(mean, |value: f64| value.max(mean)));
        }
        if let Some(memory) = sample.memory_resident_pct {
            weighted_memory += memory * *duration as f64;
            memory_weight = memory_weight.saturating_add(*duration);
            memory_signal = sample.memory_signal.or(memory_signal);
        }
    }

    RecentWindow {
        samples: selected,
        observed_seconds,
        stale_age_seconds: None,
        mean_compute_pct: (compute_weight > 0).then(|| weighted_compute / compute_weight as f64),
        max_compute_pct,
        mean_memory_resident_pct: (memory_weight > 0)
            .then(|| weighted_memory / memory_weight as f64),
        memory_signal,
    }
}

pub(super) fn duration_by_timestamp_for(
    timestamps: BTreeSet<String>,
    interval_seconds: Option<u64>,
) -> BTreeMap<String, u64> {
    let parsed = timestamps
        .iter()
        .filter_map(|timestamp| parse_scheduler_timestamp(timestamp).map(|unix| (timestamp, unix)))
        .collect::<Vec<_>>();
    if parsed.is_empty() {
        return timestamps
            .into_iter()
            .map(|timestamp| (timestamp, interval_seconds.unwrap_or(1).max(1)))
            .collect();
    }

    let mut durations = BTreeMap::new();
    for (index, (timestamp, unix)) in parsed.iter().enumerate() {
        let duration = parsed
            .get(index + 1)
            .and_then(|(_, next)| next.checked_sub(*unix))
            .filter(|value| *value > 0)
            .or(interval_seconds)
            .unwrap_or(1);
        let duration = interval_seconds
            .map(|interval| duration.min(interval))
            .unwrap_or(duration);
        durations.insert((*timestamp).clone(), duration.max(1));
    }
    durations
}
