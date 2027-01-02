//! Slurm step sampler parsing: CPU duration differentiation, requested CPU
//! resolution, bounded concurrent step RSS peaks, and [`StepStats`] conversion.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::job::analytics::{find_tres_value, parse_tres_map};
use crate::job::telemetry::{
    MAX_BOUNDED_TELEMETRY_BYTES, MAX_BOUNDED_TELEMETRY_LINES, StepStats, append_telemetry_row,
    visit_telemetry_jsonl_bounded,
};
use crate::time_util::parse_rfc3339_utc_unix;

use super::wire::SlurmSampleRow;

/// Parses a Slurm `AveCPU` / `TRESUsageInAve` CPU duration string
/// (`[D-]HH:MM:SS[.fff]` or `MM:SS[.fff]`) into total seconds.
#[must_use]
pub(super) fn parse_slurm_cpu_seconds(raw: &str) -> Option<f64> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("n/a")
        || trimmed.eq_ignore_ascii_case("none")
        || trimmed.eq_ignore_ascii_case("unknown")
    {
        return None;
    }
    let (days, rest) = match trimmed.split_once('-') {
        Some((d, r)) => (d.trim().parse::<u64>().ok()?, r.trim()),
        None => (0_u64, trimmed),
    };
    let parts: Vec<&str> = rest.split(':').collect();
    let (hours, minutes, seconds) = match parts.as_slice() {
        [mm, ss] => (
            0_u64,
            mm.trim().parse::<u64>().ok()?,
            ss.trim().parse::<f64>().ok()?,
        ),
        [hh, mm, ss] => (
            hh.trim().parse::<u64>().ok()?,
            mm.trim().parse::<u64>().ok()?,
            ss.trim().parse::<f64>().ok()?,
        ),
        _ => return None,
    };
    if !seconds.is_finite() || seconds < 0.0 {
        return None;
    }
    let total =
        (days as f64) * 86_400.0 + (hours as f64) * 3_600.0 + (minutes as f64) * 60.0 + seconds;
    total.is_finite().then_some(total)
}

/// Derives requested CPU cores for a job from a persisted or publish-redacted
/// config snapshot.
#[must_use]
pub(super) fn requested_cpus_from_snapshot(snapshot_yaml: &str) -> Option<u64> {
    let doc = crate::spec::parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
    let slurm = doc
        .get("slurm")
        .or_else(|| doc.get("x-slurm"))
        .and_then(serde_norway::Value::as_mapping)?;

    let u64_field = |map: &serde_norway::Mapping, key: &str| {
        map.get(key)
            .and_then(serde_norway::Value::as_u64)
            .filter(|v| *v > 0)
    };
    let nodes = u64_field(slurm, "nodes").unwrap_or(1);
    if let Some(ntasks) = u64_field(slurm, "ntasks") {
        let cpt = u64_field(slurm, "cpus_per_task").unwrap_or(1);
        return Some(ntasks.saturating_mul(cpt));
    }
    if let Some(ntasks_per_node) = u64_field(slurm, "ntasks_per_node") {
        let cpt = u64_field(slurm, "cpus_per_task").unwrap_or(1);
        return Some(nodes.saturating_mul(ntasks_per_node).saturating_mul(cpt));
    }
    if let Some(cpt) = u64_field(slurm, "cpus_per_task") {
        return Some(nodes.saturating_mul(cpt));
    }
    if let Some(cpg) = u64_field(slurm, "cpus_per_gpu") {
        let gpus = u64_field(slurm, "gpus")
            .or_else(|| u64_field(slurm, "gpus_per_node").map(|g| g.saturating_mul(nodes)));
        if let Some(g) = gpus {
            return Some(g.saturating_mul(cpg));
        }
    }

    // Fall back to summing per-service CPU requests when top-level omits them.
    let services = doc
        .get("services")
        .and_then(serde_norway::Value::as_mapping)?;
    let mut sum = 0_u64;
    for service in services.values() {
        let Some(svc_slurm) = service
            .as_mapping()
            .and_then(|m| m.get("slurm").or_else(|| m.get("x-slurm")))
            .and_then(serde_norway::Value::as_mapping)
        else {
            continue;
        };
        let svc_nodes = u64_field(svc_slurm, "nodes").unwrap_or(1);
        let svc_cpus = if let Some(nt) = u64_field(svc_slurm, "ntasks") {
            nt.saturating_mul(u64_field(svc_slurm, "cpus_per_task").unwrap_or(1))
        } else if let Some(ntpn) = u64_field(svc_slurm, "ntasks_per_node") {
            svc_nodes
                .saturating_mul(ntpn)
                .saturating_mul(u64_field(svc_slurm, "cpus_per_task").unwrap_or(1))
        } else if let Some(cpt) = u64_field(svc_slurm, "cpus_per_task") {
            svc_nodes.saturating_mul(cpt)
        } else {
            0
        };
        sum = sum.saturating_add(svc_cpus);
    }
    (sum > 0).then_some(sum)
}

/// Resolves requested CPU cores from `AllocTRES` rows (if present) or a
/// persisted config snapshot.
#[must_use]
pub(crate) fn resolve_requested_cpus(
    slurm_rows: &[SlurmSampleRow],
    snapshot_yaml: Option<&str>,
) -> Option<u64> {
    let from_tres = slurm_rows
        .iter()
        .filter_map(|row| row.alloc_tres.as_deref())
        .filter_map(|raw| parse_tres_map(raw).ok())
        .filter_map(|map| find_tres_value(&map, "cpu"))
        .filter_map(|v| v.trim().parse::<u64>().ok())
        .filter(|&c| c > 0)
        .max();
    from_tres.or_else(|| snapshot_yaml.and_then(requested_cpus_from_snapshot))
}

/// Computes per-timestamp job-level CPU utilization (% of `requested_cpus`)
/// from consecutive Slurm step `ave_cpu` deltas.
///
/// Each step's cumulative CPU time (`ave_cpu * ntasks`) is differentiated
/// between consecutive samples to yield active busy cores during `(t0, t1]`;
/// concurrent steps are summed at `t1` and expressed as a percentage of
/// `requested_cpus`.
#[must_use]
pub(crate) fn slurm_job_cpu_utilization_series(
    rows: &[SlurmSampleRow],
    requested_cpus: u64,
) -> BTreeMap<String, f64> {
    if requested_cpus == 0 || rows.is_empty() {
        return BTreeMap::new();
    }
    // Group per step_id by unix timestamp, keeping the latest row per second.
    let mut by_step: BTreeMap<&str, BTreeMap<u64, (&str, f64)>> = BTreeMap::new();
    for row in rows {
        let Some(step_id) = row
            .step_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        let Some(ave_cpu_s) = row.ave_cpu.as_deref().and_then(parse_slurm_cpu_seconds) else {
            continue;
        };
        let ntasks = row
            .ntasks
            .as_deref()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(1)
            .max(1);
        let total_step_cpu_s = ave_cpu_s * ntasks as f64;
        by_step
            .entry(step_id)
            .or_default()
            .insert(ts, (row.sampled_at.as_str(), total_step_cpu_s));
    }

    // Sum per-interval busy cores across all active steps at each timestamp.
    let mut busy_cores_by_ts: BTreeMap<String, f64> = BTreeMap::new();
    for samples in by_step.values() {
        let ordered: Vec<(u64, &str, f64)> = samples
            .iter()
            .map(|(&ts, &(stamp, cpu_s))| (ts, stamp, cpu_s))
            .collect();
        for pair in ordered.windows(2) {
            let (t0, _, cpu0) = pair[0];
            let (t1, stamp1, cpu1) = pair[1];
            let dt = t1.saturating_sub(t0);
            if dt == 0 {
                continue;
            }
            let delta_cpu = (cpu1 - cpu0).max(0.0);
            let busy_cores = delta_cpu / dt as f64;
            *busy_cores_by_ts.entry(stamp1.to_string()).or_insert(0.0) += busy_cores;
        }
    }

    busy_cores_by_ts
        .into_iter()
        .map(|(stamp, busy_cores)| {
            let util_pct = (busy_cores / requested_cpus as f64 * 100.0).clamp(0.0, 100.0);
            (stamp, util_pct)
        })
        .collect()
}

/// Computes run-level total step CPU seconds (summed over distinct steps using
/// each step's highest observed cumulative `ave_cpu * ntasks`, or exact
/// windowed delta from each step's last sample strictly before `w_start` when
/// `window` is `Some`).
#[must_use]
pub(super) fn total_slurm_step_cpu_seconds(
    rows: &[SlurmSampleRow],
    window: Option<(u64, u64)>,
) -> Option<f64> {
    let mut per_step: BTreeMap<&str, BTreeMap<u64, f64>> = BTreeMap::new();
    let mut baseline_before_window: BTreeMap<&str, (u64, f64)> = BTreeMap::new();
    for row in rows {
        let Some(step_id) = row
            .step_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        let Some(ave_cpu_s) = row.ave_cpu.as_deref().and_then(parse_slurm_cpu_seconds) else {
            continue;
        };
        let ntasks = row
            .ntasks
            .as_deref()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(1)
            .max(1);
        let cumulative_cpu = ave_cpu_s * ntasks as f64;
        if let Some((w_start, w_end)) = window {
            if ts < w_start {
                baseline_before_window
                    .entry(step_id)
                    .and_modify(|(prev_ts, prev_cpu)| {
                        if ts >= *prev_ts {
                            *prev_ts = ts;
                            *prev_cpu = cumulative_cpu;
                        }
                    })
                    .or_insert((ts, cumulative_cpu));
                continue;
            }
            if ts > w_end {
                continue;
            }
        }
        per_step
            .entry(step_id)
            .or_default()
            .insert(ts, cumulative_cpu);
    }
    if per_step.is_empty() {
        return None;
    }
    let total: f64 = per_step
        .iter()
        .map(|(step_id, samples)| {
            if window.is_some() {
                let last = samples.values().next_back().copied().unwrap_or(0.0);
                if let Some(&(_, baseline)) = baseline_before_window.get(step_id) {
                    (last - baseline).max(0.0)
                } else if samples.len() >= 2 {
                    let first = samples.values().next().copied().unwrap_or(0.0);
                    (last - first).max(0.0)
                } else {
                    samples.values().copied().fold(0.0_f64, f64::max)
                }
            } else {
                samples.values().copied().fold(0.0_f64, f64::max)
            }
        })
        .sum();
    Some(total)
}

#[derive(Debug, Default)]
pub(in crate::job) struct RecordedSlurm {
    pub(in crate::job) rows: Vec<SlurmSampleRow>,
    pub(in crate::job) skipped: usize,
}

impl RecordedSlurm {
    pub(in crate::job) fn from_lines(lines: &[String]) -> Self {
        let mut data = Self::default();
        for line in lines {
            append_telemetry_row(line, &mut data.rows, &mut data.skipped);
        }
        data
    }
}

/// Highest concurrent per-tick sum of Slurm step RSS peaks observed in `slurm.jsonl`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SlurmPeakRss {
    /// Highest summed concurrent step RSS in bytes across observed ticks.
    pub(crate) bytes: u64,
    /// Number of concurrent distinct steps contributing to the peak tick.
    pub(crate) step_count: usize,
    /// `true` when scanning stopped early at the bounded byte or line limit.
    pub(crate) truncated: bool,
}

/// Estimates one Slurm step's resident memory in bytes as
/// `max(MaxRSS, AveRSS * ntasks)`, returning `None` when neither value is
/// positive.
#[must_use]
pub(crate) fn estimated_step_rss_bytes(
    max_rss: Option<&str>,
    ave_rss: Option<&str>,
    ntasks: Option<&str>,
) -> Option<u64> {
    let max_bytes = max_rss.and_then(crate::memory::parse_memory_bytes);
    let ave_total = ave_rss
        .and_then(crate::memory::parse_memory_bytes)
        .map(|bytes| {
            let tasks = ntasks
                .and_then(|raw| raw.trim().parse::<u64>().ok())
                .unwrap_or(1)
                .max(1);
            bytes.saturating_mul(tasks)
        });
    match (max_bytes, ave_total) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(v), None) | (None, Some(v)) => Some(v),
        (None, None) => None,
    }
    .filter(|&bytes| bytes > 0)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum RssTickKey {
    Unix(u64),
    Raw(String),
    Row(usize),
}

#[derive(Default)]
struct SlurmPeakRssAccumulator {
    per_tick: BTreeMap<RssTickKey, BTreeMap<String, u64>>,
    row_index: usize,
}

impl SlurmPeakRssAccumulator {
    fn push(
        &mut self,
        sampled_at: Option<&str>,
        step_id: Option<&str>,
        max_rss: Option<&str>,
        ave_rss: Option<&str>,
        ntasks: Option<&str>,
        window: Option<(u64, u64)>,
    ) {
        let trimmed_ts = sampled_at.map(str::trim).filter(|s| !s.is_empty());
        let parsed_ts = trimmed_ts.and_then(parse_rfc3339_utc_unix);
        if let Some((w_start, w_end)) = window {
            let Some(ts) = parsed_ts else {
                return;
            };
            if ts < w_start || ts > w_end {
                return;
            }
        }
        let Some(bytes) = estimated_step_rss_bytes(max_rss, ave_rss, ntasks) else {
            return;
        };
        let tick_key = match (parsed_ts, trimmed_ts) {
            (Some(ts), _) => RssTickKey::Unix(ts),
            (None, Some(raw)) => RssTickKey::Raw(raw.to_string()),
            (None, None) => RssTickKey::Row(self.row_index),
        };
        let step_key = step_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("step-{}", self.row_index));
        self.row_index += 1;
        self.per_tick
            .entry(tick_key)
            .or_default()
            .entry(step_key)
            .and_modify(|existing| *existing = (*existing).max(bytes))
            .or_insert(bytes);
    }

    fn finish(self, truncated: bool) -> Option<SlurmPeakRss> {
        self.per_tick
            .values()
            .map(|steps| {
                let sum = steps.values().copied().fold(0u64, u64::saturating_add);
                (sum, steps.len())
            })
            .filter(|&(sum, _)| sum > 0)
            .max_by_key(|&(sum, _)| sum)
            .map(|(bytes, step_count)| SlurmPeakRss {
                bytes,
                step_count,
                truncated,
            })
    }
}

/// Computes the highest concurrent per-tick sum of Slurm step RSS peaks from
/// already-loaded [`SlurmSampleRow`] records (optionally restricted to `window`).
#[must_use]
pub(super) fn peak_rss_from_slurm_rows(
    rows: &[SlurmSampleRow],
    window: Option<(u64, u64)>,
) -> Option<SlurmPeakRss> {
    let mut acc = SlurmPeakRssAccumulator::default();
    for row in rows {
        acc.push(
            Some(row.sampled_at.as_str()),
            row.step_id.as_deref(),
            row.max_rss.as_deref(),
            row.ave_rss.as_deref(),
            row.ntasks.as_deref(),
            window,
        );
    }
    acc.finish(false)
}

/// Streams `slurm.jsonl` with strict symlink rejection (`symlink_metadata`),
/// optional canonical `archive_boundary` confinement, and hard byte/line caps
/// to compute the highest concurrent per-tick sum of step RSS peaks.
///
/// Within each sampler tick (normalized by Unix second so `:00Z` and `:00.000Z`
/// coalesce), distinct steps present simultaneously are summed using
/// [`estimated_step_rss_bytes`], while strictly sequential steps are never
/// added together.
#[must_use]
pub(crate) fn scan_slurm_jsonl_peak_rss_bounded(
    path: &Path,
    archive_boundary: Option<&Path>,
    window: Option<(u64, u64)>,
) -> Option<SlurmPeakRss> {
    scan_slurm_jsonl_peak_rss_with_limits(
        path,
        archive_boundary,
        window,
        MAX_BOUNDED_TELEMETRY_BYTES,
        MAX_BOUNDED_TELEMETRY_LINES,
    )
}

pub(super) fn scan_slurm_jsonl_peak_rss_with_limits(
    path: &Path,
    archive_boundary: Option<&Path>,
    window: Option<(u64, u64)>,
    max_bytes: u64,
    max_lines: usize,
) -> Option<SlurmPeakRss> {
    #[derive(Deserialize)]
    struct SlurmRssWireRow {
        #[serde(default)]
        sampled_at: Option<String>,
        #[serde(default)]
        step_id: Option<String>,
        #[serde(default)]
        ntasks: Option<String>,
        #[serde(default)]
        ave_rss: Option<String>,
        #[serde(default)]
        max_rss: Option<String>,
    }

    let mut acc = SlurmPeakRssAccumulator::default();
    let (_, _, truncated) = visit_telemetry_jsonl_bounded::<SlurmRssWireRow, _>(
        path,
        archive_boundary,
        max_bytes,
        max_lines,
        |row| {
            acc.push(
                row.sampled_at.as_deref(),
                row.step_id.as_deref(),
                row.max_rss.as_deref(),
                row.ave_rss.as_deref(),
                row.ntasks.as_deref(),
                window,
            );
        },
    )?;
    acc.finish(truncated)
}

pub(crate) fn step_from_slurm_sample_row(row: SlurmSampleRow) -> Result<StepStats> {
    let step_id = required_json_string("step_id", row.step_id)?;
    let alloc_tres = row.alloc_tres.unwrap_or_default();
    let tres_usage_in_ave = row.tres_usage_in_ave.unwrap_or_default();
    let alloc_tres_map = parse_tres_map(&alloc_tres)
        .context(format!("failed to parse AllocTRES for step '{step_id}'"))?;
    let usage_tres_in_ave_map = parse_tres_map(&tres_usage_in_ave).context(format!(
        "failed to parse TRESUsageInAve for step '{step_id}'"
    ))?;

    Ok(StepStats {
        step_id,
        ntasks: row.ntasks.unwrap_or_default(),
        ave_cpu: row.ave_cpu.unwrap_or_default(),
        ave_rss: row.ave_rss.unwrap_or_default(),
        max_rss: row.max_rss.unwrap_or_default(),
        alloc_tres: alloc_tres.clone(),
        tres_usage_in_ave: tres_usage_in_ave.clone(),
        gpu_count: find_tres_value(&alloc_tres_map, "gres/gpu"),
        gpu_util: find_tres_value(&usage_tres_in_ave_map, "gres/gpuutil"),
        gpu_mem: find_tres_value(&usage_tres_in_ave_map, "gres/gpumem"),
        alloc_tres_map,
        usage_tres_in_ave_map,
    })
}

fn required_json_string(field: &str, value: Option<String>) -> Result<String> {
    value.context(format!("missing required field '{field}'"))
}
