//! Single-source requested-versus-used resource comparison (walltime, host RSS,
//! and GPU memory), workload end timestamp resolution, and metrics-enabled
//! snapshot checks.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde::Serialize;

use crate::job::{
    DeviceKind, ServiceRuntimeStateFile, SlurmPeakRss, StatsSnapshot, SubmissionRecord,
    TypedConfigSnapshot, estimated_step_rss_bytes, is_regular_file_within_boundary,
    load_runtime_state_bounded, scan_slurm_jsonl_peak_rss_bounded,
};
use crate::memory::{parse_memory_bytes, parse_slurm_memory_request_bytes};
use crate::spec::{DEFAULT_PHASE_TRACK, parse_slurm_time_limit};
use crate::tracked_paths::{MetricsFile, STATE_FILE_NAME};

/// Maximum bytes read from a fallback `state.json` when deriving `work_end_unix`
/// without a tracked `SubmissionRecord`.
const MAX_FALLBACK_STATE_BYTES: u64 = 4 * 1024 * 1024;

/// Single-source requested-versus-used resource comparison for a job run
/// (walltime, host RSS vs requested memory, and GPU memory vs capacity).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(crate) struct RequestedVsUsedSummary {
    /// Observed wall-clock duration in seconds (`phases` conservation total or summary wall time).
    pub(crate) wall_seconds: Option<u64>,
    /// Requested Slurm walltime limit in seconds.
    pub(crate) requested_walltime_seconds: Option<u64>,
    /// Highest concurrent resident memory observed across Slurm steps, in MiB.
    pub(crate) peak_rss_mib: Option<u64>,
    /// Number of concurrent distinct Slurm steps contributing to `peak_rss_mib`.
    pub(crate) peak_rss_step_count: Option<usize>,
    /// Requested allocation memory in MiB (from config snapshot or TRES accounting).
    pub(crate) requested_memory_mib: Option<u64>,
    /// Peak observed GPU memory in MiB (fleet-wide when available, else single-GPU fallback).
    pub(crate) peak_gpu_memory_mib: Option<u64>,
    /// Total GPU memory capacity matching `peak_gpu_memory_mib`, in MiB.
    pub(crate) gpu_memory_capacity_mib: Option<u64>,
    /// `true` when GPU memory fell back to per-GPU peak/capacity rather than fleet-wide totals.
    pub(crate) gpu_memory_per_gpu_fallback: bool,
}

/// Options controlling how [`derive_requested_vs_used`] resolves resource
/// limits and peak RSS for a [`StatsSnapshot`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RequestedVsUsedOptions<'a> {
    /// Whether the GPU collector covers the full allocation.
    pub(crate) gpu_covers_allocation: bool,
    /// True when the job requested no GPUs and host facts list none.
    pub(crate) cpu_only_job: bool,
    /// Fallback node count when neither config snapshot nor host facts record one.
    pub(crate) expected_nodes: Option<u32>,
    /// Optional canonical archive root confining any `slurm.jsonl` disk scan.
    pub(crate) archive_boundary: Option<&'a Path>,
    /// Optional inclusive `[start_unix, end_unix]` analysis window.
    pub(crate) window: Option<(u64, u64)>,
    /// When `true` (and `preloaded_slurm_peak` is `None`), performs a bounded,
    /// symlink-safe scan of `slurm.jsonl` on disk.
    pub(crate) scan_slurm_jsonl: bool,
    /// Pre-computed peak RSS from already-loaded telemetry rows, avoiding a
    /// duplicate `slurm.jsonl` scan.
    pub(crate) preloaded_slurm_peak: Option<SlurmPeakRss>,
}

fn bytes_to_mib_rounded(bytes: u64) -> Option<u64> {
    (bytes > 0).then(|| (bytes.saturating_add(524_288) / 1_048_576).max(1))
}

pub(super) fn snapshot_metrics_enabled_flag(snapshot: &StatsSnapshot) -> Option<bool> {
    let metrics = snapshot
        .record
        .as_ref()
        .and_then(|rec| rec.config_snapshot_yaml.as_deref())
        .and_then(|yaml| crate::spec::parse_upgraded_snapshot_yaml(yaml).ok())
        .and_then(|doc| doc.get("slurm").and_then(|s| s.get("metrics")).cloned())?;
    metrics.as_bool().or_else(|| {
        metrics
            .get("enabled")
            .and_then(serde_norway::Value::as_bool)
    })
}

/// Returns `true` when the job's recorded configuration snapshot explicitly
/// disabled metrics (`slurm.metrics: false` or `slurm.metrics.enabled: false`).
#[must_use]
pub(crate) fn metrics_explicitly_off(snapshot: &StatsSnapshot) -> bool {
    snapshot_metrics_enabled_flag(snapshot) == Some(false)
}

/// Resolves the timestamp at which workload execution ended (before teardown)
/// using phase boundaries first, then bounded/symlink-safe runtime state.
#[must_use]
pub(crate) fn work_end_unix(
    snapshot: &StatsSnapshot,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    archive_boundary: Option<&Path>,
) -> Option<u64> {
    if let Some(phases) = snapshot.phases.as_ref() {
        if let Some(teardown_start) = phases
            .phases
            .iter()
            .find(|p| p.track == DEFAULT_PHASE_TRACK && p.name == "teardown")
            .and_then(|p| p.start_unix)
        {
            return Some(teardown_start);
        }
        if let Some(active_end) = phases
            .phases
            .iter()
            .find(|p| p.track == DEFAULT_PHASE_TRACK && p.name == "active_run")
            .and_then(|p| p.end_unix)
        {
            return Some(active_end);
        }
    }
    let loaded_state;
    let state = match runtime_state {
        Some(state) => Some(state),
        None => {
            loaded_state = load_runtime_state_for_snapshot_bounded(snapshot, archive_boundary);
            loaded_state.as_ref()
        }
    }?;
    let non_stopped_end = state
        .services
        .iter()
        .filter(|svc| svc.stop_reason.is_none())
        .filter_map(|svc| svc.finished_at)
        .max();
    non_stopped_end.or(state.job_finished_at).or_else(|| {
        state
            .services
            .iter()
            .filter_map(|svc| svc.finished_at)
            .max()
    })
}

fn load_runtime_state_for_snapshot_bounded(
    snapshot: &StatsSnapshot,
    archive_boundary: Option<&Path>,
) -> Option<ServiceRuntimeStateFile> {
    if let Some(metrics_dir) = snapshot.metrics_dir.as_deref() {
        let job_dir = metrics_dir.parent()?;
        let candidates = [
            job_dir.join(STATE_FILE_NAME),
            job_dir
                .parent()
                .and_then(Path::parent)
                .map(|root| root.join(STATE_FILE_NAME))
                .unwrap_or_default(),
        ];
        for path in candidates {
            if path.as_os_str().is_empty() {
                continue;
            }
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink()
                || !meta.file_type().is_file()
                || meta.len() > MAX_FALLBACK_STATE_BYTES
            {
                continue;
            }
            if archive_boundary.is_some()
                && !is_regular_file_within_boundary(&path, archive_boundary)
            {
                continue;
            }
            if let Ok(raw) = fs::read_to_string(&path)
                && let Ok(state) = serde_json::from_str(&raw)
            {
                return Some(state);
            }
        }
        return None;
    }
    snapshot
        .record
        .as_ref()
        .and_then(|record| load_runtime_state_bounded(record, archive_boundary))
}

/// Derives requested-versus-used walltime, host RSS, and GPU memory metrics
/// for a [`StatsSnapshot`], parsing `config_snapshot_yaml` at most once and
/// using the bounded, symlink-safe `slurm.jsonl` reader when disk scanning is
/// requested.
#[must_use]
pub(crate) fn derive_requested_vs_used(
    snapshot: &StatsSnapshot,
    options: &RequestedVsUsedOptions<'_>,
) -> RequestedVsUsedSummary {
    let parsed_config = snapshot
        .record
        .as_ref()
        .and_then(|rec| rec.config_snapshot_yaml.as_deref())
        .and_then(|yaml| TypedConfigSnapshot::from_yaml_str(yaml).ok());

    let wall_seconds = snapshot
        .phases
        .as_ref()
        .and_then(|phases| phases.conservation.wall_seconds_total)
        .or_else(|| snapshot.summary.as_ref().and_then(|s| s.wall_seconds))
        .filter(|&s| s > 0);

    let requested_walltime_seconds =
        resolve_requested_walltime_s(snapshot.record.as_ref(), parsed_config.as_ref());
    let requested_memory_mib =
        resolve_requested_memory_mib(snapshot, parsed_config.as_ref(), options.expected_nodes);
    let (peak_rss_mib, peak_rss_step_count) = match resolve_peak_rss_mib(snapshot, options) {
        Some((mib, count)) => (Some(mib), Some(count)),
        None => (None, None),
    };

    let (peak_gpu_memory_mib, gpu_memory_capacity_mib, gpu_memory_per_gpu_fallback) = if !options
        .cpu_only_job
        && let Some(summary) = snapshot.summary.as_ref()
    {
        if let (Some(peak_fleet), Some(total_cap)) = (
            summary.peak_fleet_gpu_memory_mib,
            total_gpu_memory_mib(snapshot, options.gpu_covers_allocation),
        ) {
            (Some(peak_fleet), Some(total_cap), false)
        } else if let (Some(peak_dev), Some(single_cap)) =
            (summary.peak_gpu_memory_mib, single_gpu_memory_mib(snapshot))
        {
            (Some(peak_dev), Some(single_cap), true)
        } else {
            (None, None, false)
        }
    } else {
        (None, None, false)
    };

    RequestedVsUsedSummary {
        wall_seconds,
        requested_walltime_seconds,
        peak_rss_mib,
        peak_rss_step_count,
        requested_memory_mib,
        peak_gpu_memory_mib,
        gpu_memory_capacity_mib,
        gpu_memory_per_gpu_fallback,
    }
}

fn resolve_requested_walltime_s(
    record: Option<&SubmissionRecord>,
    parsed_config: Option<&TypedConfigSnapshot>,
) -> Option<u64> {
    let record = record?;
    if let Some(walltime) = record.requested_walltime.as_ref() {
        if walltime.seconds > 0 {
            return Some(walltime.seconds);
        }
        if let Ok(parsed) = parse_slurm_time_limit(&walltime.original)
            && parsed > 0
        {
            return Some(parsed);
        }
    }
    parsed_config
        .and_then(|parsed| parsed.effective_slurm()?.time.as_deref())
        .and_then(|raw| parse_slurm_time_limit(raw).ok())
        .filter(|&seconds| seconds > 0)
}

fn resolve_requested_memory_mib(
    snapshot: &StatsSnapshot,
    parsed_config: Option<&TypedConfigSnapshot>,
    expected_nodes: Option<u32>,
) -> Option<u64> {
    if let Some(slurm) = parsed_config.and_then(TypedConfigSnapshot::effective_slurm) {
        let nodes = slurm
            .nodes
            .filter(|&n| n > 0)
            .or_else(|| {
                snapshot
                    .host_facts
                    .as_ref()
                    .and_then(|h| h.node_count)
                    .filter(|&n| n > 0)
                    .map(u64::from)
            })
            .unwrap_or_else(|| u64::from(expected_nodes.unwrap_or(1).max(1)));
        if let Some(mem_raw) = slurm.mem.as_deref()
            && let Some(per_node_bytes) = parse_slurm_memory_request_bytes(mem_raw)
            && per_node_bytes > 0
        {
            return bytes_to_mib_rounded(per_node_bytes.saturating_mul(nodes));
        }
        if let Some(per_gpu_raw) = slurm.mem_per_gpu.as_deref()
            && let Some(per_gpu_bytes) = parse_slurm_memory_request_bytes(per_gpu_raw)
            && per_gpu_bytes > 0
        {
            let total_gpus = slurm
                .gpus
                .filter(|&g| g > 0)
                .map(u64::from)
                .or_else(|| {
                    slurm
                        .gpus_per_node
                        .filter(|&g| g > 0)
                        .map(|g| u64::from(g).saturating_mul(nodes))
                })
                .or_else(|| {
                    snapshot
                        .host_facts
                        .as_ref()
                        .map(|h| (h.gpus.len() as u64).saturating_mul(nodes))
                        .filter(|&g| g > 0)
                });
            if let Some(gpus) = total_gpus {
                return bytes_to_mib_rounded(per_gpu_bytes.saturating_mul(gpus));
            }
        }
    }
    let tres_mem = |map: &BTreeMap<String, String>| {
        map.get("mem")
            .or_else(|| map.get("memory"))
            .and_then(|raw| parse_memory_bytes(raw))
            .filter(|&bytes| bytes > 0)
    };
    if let Some(accounting) = snapshot.accounting.as_ref() {
        let from_req = accounting
            .rows
            .iter()
            .filter_map(|row| tres_mem(&row.req_tres_map))
            .max();
        let from_alloc = accounting
            .rows
            .iter()
            .filter_map(|row| tres_mem(&row.alloc_tres_map))
            .max();
        if let Some(bytes) = from_req.or(from_alloc) {
            return bytes_to_mib_rounded(bytes);
        }
    }
    snapshot
        .steps
        .iter()
        .filter_map(|step| tres_mem(&step.alloc_tres_map))
        .max()
        .and_then(bytes_to_mib_rounded)
}

fn resolve_peak_rss_mib(
    snapshot: &StatsSnapshot,
    options: &RequestedVsUsedOptions<'_>,
) -> Option<(u64, usize)> {
    let from_slurm = options
        .preloaded_slurm_peak
        .map(|peak| (peak.bytes, peak.step_count))
        .or_else(|| {
            if !options.scan_slurm_jsonl {
                return None;
            }
            let metrics_dir = snapshot.metrics_dir.as_deref()?;
            let path = MetricsFile::Slurm.path_in(metrics_dir);
            scan_slurm_jsonl_peak_rss_bounded(&path, options.archive_boundary, options.window)
                .map(|peak| (peak.bytes, peak.step_count))
        });
    let from_accounting = options
        .window
        .is_none()
        .then(|| {
            snapshot
                .accounting
                .as_ref()
                .and_then(|acc| acc.summary.as_ref())
                .and_then(|sum| sum.max_rss_bytes)
                .filter(|&bytes| bytes > 0)
                .map(|bytes| (bytes, 1usize))
        })
        .flatten();
    let steps_peak = || {
        let mut count = 0usize;
        let mut sum = 0u64;
        for step in &snapshot.steps {
            if let Some(bytes) = estimated_step_rss_bytes(
                Some(&step.max_rss),
                Some(&step.ave_rss),
                Some(&step.ntasks),
            ) {
                sum = sum.saturating_add(bytes);
                count += 1;
            }
        }
        (sum > 0).then_some((sum, count))
    };
    let chosen = match (from_slurm, from_accounting) {
        (Some((sb, sc)), Some((ab, ac))) => {
            if ab > sb {
                Some((ab, ac))
            } else {
                Some((sb, sc))
            }
        }
        (Some(v), None) => Some(v),
        (None, Some((ab, ac))) => {
            if !options.scan_slurm_jsonl {
                match steps_peak() {
                    Some((sb, sc)) if sb > ab => Some((sb, sc)),
                    _ => Some((ab, ac)),
                }
            } else {
                Some((ab, ac))
            }
        }
        (None, None) => steps_peak(),
    };
    chosen.and_then(|(bytes, count)| bytes_to_mib_rounded(bytes).map(|mib| (mib, count)))
}

fn total_gpu_memory_mib(snapshot: &StatsSnapshot, gpu_covers_allocation: bool) -> Option<u64> {
    if let Some(host) = snapshot.host_facts.as_ref() {
        let node_count = host.node_count.filter(|&n| n > 0).unwrap_or(1) as u64;
        if gpu_covers_allocation || node_count == 1 {
            let per_node: u64 = host.gpus.iter().filter_map(|g| g.memory_total_mib).sum();
            let total = per_node.saturating_mul(node_count);
            if total > 0 {
                return Some(total);
            }
        }
    }
    let gpu = snapshot.sampler.as_ref()?.gpu.as_ref()?;
    let from_nodes: u64 = gpu
        .nodes
        .iter()
        .filter_map(|node| node.memory_total_mib)
        .sum();
    if from_nodes > 0 {
        return Some(from_nodes);
    }
    let from_devices: u64 = gpu
        .gpus
        .iter()
        .filter(|d| !DeviceKind::from_raw(d.device_kind.as_deref()).is_mig())
        .filter_map(|d| d.memory_total_mib.as_deref())
        .filter_map(|raw| raw.trim().parse::<u64>().ok())
        .sum();
    (from_devices > 0).then_some(from_devices)
}

fn single_gpu_memory_mib(snapshot: &StatsSnapshot) -> Option<u64> {
    if let Some(host) = snapshot.host_facts.as_ref()
        && let Some(max_dev) = host.gpus.iter().filter_map(|g| g.memory_total_mib).max()
        && max_dev > 0
    {
        return Some(max_dev);
    }
    let gpu = snapshot.sampler.as_ref()?.gpu.as_ref()?;
    if let Some(max_dev) = gpu
        .gpus
        .iter()
        .filter(|d| !DeviceKind::from_raw(d.device_kind.as_deref()).is_mig())
        .filter_map(|d| d.memory_total_mib.as_deref())
        .filter_map(|raw| raw.trim().parse::<u64>().ok())
        .max()
        && max_dev > 0
    {
        return Some(max_dev);
    }
    gpu.nodes
        .iter()
        .filter(|node| node.gpu_count > 0)
        .filter_map(|node| node.memory_total_mib.map(|tot| tot / node.gpu_count as u64))
        .max()
        .filter(|&per_gpu| per_gpu > 0)
}
