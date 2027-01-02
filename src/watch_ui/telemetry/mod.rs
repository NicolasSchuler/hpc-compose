//! Project measured and sampled telemetry into bounded histories and display evidence.

mod finished;
mod history;
mod uptime;

#[cfg(test)]
pub(super) use self::finished::PartialStretch;
pub(super) use self::finished::{
    FinishedRun, finished_run_from_loaded, finished_run_history, load_finished_run,
};
#[cfg(test)]
pub(super) use self::history::merge_tick_samples;
pub(super) use self::history::{
    LiveRunStats, LiveSeries, MAX_TICK_DEVICES, TELEMETRY_RECENT_SECONDS, TELEMETRY_RING_CAPACITY,
    TelemetryTickSample, TickDevice, TickPeaks, gpu_is_primary, history_offsets_from,
    live_chart_origin, push_recent_sample, push_recent_sample_deque, push_telemetry_sample,
    telemetry_history_interval,
};
#[cfg(test)]
pub(super) use self::uptime::live_uptime;
pub(super) use self::uptime::{LiveUptime, live_pattern_findings, live_uptime_for};

use super::text::sanitize_plain_text;
use crate::job::measurements::{
    AllocationEvidence, CollectorCoverageSummary, GpuDeviceSample, GpuNodeSummary, StatsSnapshot,
    allocation_totals_evidence, collector_coverage_summaries, fleet_gpu_util_mean,
    telemetry_coverage_warnings,
};
use crate::job::observations::parse_scheduler_timestamp;
use crate::job::repository::SubmissionRecord;
use crate::memory::parse_memory_bytes;
use crate::spec::MetricsCollector;

/// One-shot terminal telemetry summary computed once when a job finishes
/// (or when inspecting an offline archive), avoiding per-tick JSONL re-parsing.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct WatchTerminalSummary {
    pub(super) duration_seconds: Option<u64>,
    pub(super) gpu_energy_wh: Option<f64>,
    pub(super) gpu_idle_seconds: Option<u64>,
    /// Share of the run the sampler observed, in percent.
    pub(super) uptime_pct: Option<f64>,
    /// Seconds of the run with no telemetry.
    pub(super) gap_seconds: Option<u64>,
    pub(super) supports_allocation_conclusions: Option<bool>,
    /// Allocation evidence class for `gpu_energy_wh` (populated from `allocation_totals_evidence`).
    pub(super) energy_evidence: Option<AllocationEvidence>,
    /// Allocation evidence class for `gpu_idle_seconds` (populated from `allocation_totals_evidence`).
    pub(super) idle_evidence: Option<AllocationEvidence>,
}

/// Structured telemetry shown in the header gauges, evidence drawer, and per-node GPU bars.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct WatchTelemetry {
    pub(super) gpu_nodes: Vec<GpuNodeSummary>,
    /// Mean GPU utilization across valid device readings, matching the
    /// telemetry panel's denominator. Falls back to [`aggregate_gpu_nodes`]
    /// when `None` (e.g., synthetic test fixtures).
    pub(super) fleet_gpu_util_pct: Option<f64>,
    pub(super) cpu_util_pct: Option<f64>,
    /// Largest per-step peak resident memory reported by Slurm, in bytes.
    pub(super) max_rss_bytes: Option<u64>,
    /// Age of the newest sampler row, when the sampler reports a timestamp.
    pub(super) sample_age_seconds: Option<u64>,
    /// Unix time of the newest sampler row, when the sampler reports one.
    pub(super) sampled_at: Option<u64>,
    /// Sampler interval in seconds, when the sampler reports one.
    pub(super) interval_seconds: Option<u64>,
    /// Plain-text telemetry warnings (coverage gaps, watchdog findings).
    pub(super) warnings: Vec<String>,
    /// Per-collector coverage summaries for the `v` evidence drawer and partial-node flags.
    pub(super) collector_coverages: Vec<CollectorCoverageSummary>,
    /// Watchdog advisory summary line, when present.
    pub(super) watchdog_summary: Option<String>,
    /// Expected allocation node count for multi-node coverage calculations.
    pub(super) expected_nodes: usize,
    /// One-shot terminal run summary (populated once on terminal hold or archive replay).
    pub(super) terminal_summary: Option<WatchTerminalSummary>,
}

impl WatchTelemetry {
    pub(super) fn is_empty(&self) -> bool {
        self.gpu_nodes.is_empty()
            && self.fleet_gpu_util_pct.is_none()
            && self.cpu_util_pct.is_none()
            && self.max_rss_bytes.is_none()
            && self.warnings.is_empty()
            && self.collector_coverages.is_empty()
            && self.watchdog_summary.is_none()
            && self.terminal_summary.is_none()
    }

    /// Fleet GPU summary using the valid-reading utilization mean when known.
    pub(super) fn fleet_gpu_summary(&self) -> Option<GpuNodeSummary> {
        (!self.gpu_nodes.is_empty()).then(|| {
            let mut summary = aggregate_gpu_nodes(&self.gpu_nodes);
            if let Some(util) = self.fleet_gpu_util_pct {
                summary.avg_utilization_gpu = Some(util);
            }
            summary
        })
    }

    /// True when GPU coverage is *currently* partial (missing nodes, active
    /// degradation, or batch-node/unknown multi-node scope), ignoring
    /// historical gaps that have already recovered.
    pub(super) fn has_partial_gpu_coverage_now(&self) -> bool {
        self.collector_coverages.iter().any(|cov| {
            cov.collector_kind() == Some(MetricsCollector::Gpu)
                && (cov.coverage.is_incomplete_now()
                    || cov.coverage.observed_nodes < cov.coverage.expected_nodes.max(1))
        }) || (!self.gpu_nodes.is_empty() && self.expected_nodes > self.gpu_nodes.len())
    }

    pub(super) fn to_tick_sample(&self) -> TelemetryTickSample {
        let fleet = self.fleet_gpu_summary();
        let vram_pct = fleet
            .as_ref()
            .and_then(|f| match (f.memory_used_mib, f.memory_total_mib) {
                (Some(used), Some(total)) if total > 0 => {
                    Some((used as f64 * 100.0) / total as f64)
                }
                _ => None,
            });
        let (nodes_reporting, nodes_expected) = self.uptime_node_coverage(false).unwrap_or((0, 0));
        let degraded_or_missing = (self.gpu_nodes.is_empty() && self.cpu_util_pct.is_none())
            || nodes_reporting < nodes_expected
            || (!self.gpu_nodes.is_empty() && self.has_partial_gpu_coverage_now());
        // A refresh carries per-node means only, never per-device readings,
        // so it adds no device to the bucket: the uneven-GPU detector must
        // never compare a node's mean against its own GPUs.
        TelemetryTickSample {
            at: self.sampled_at,
            gpu_util_pct: self
                .fleet_gpu_util_pct
                .or_else(|| fleet.as_ref().and_then(|f| f.avg_utilization_gpu)),
            vram_pct,
            vram_used_mib: fleet
                .as_ref()
                .and_then(|f| f.memory_used_mib)
                .map(|v| v as f64),
            vram_total_mib: fleet
                .as_ref()
                .and_then(|f| f.memory_total_mib)
                .map(|v| v as f64),
            power_w: fleet.as_ref().and_then(|f| f.power_draw_w),
            power_limit_w: fleet.as_ref().and_then(|f| f.power_limit_w),
            cpu_util_pct: self.cpu_util_pct,
            nodes_reporting,
            nodes_expected,
            degraded_or_missing,
            devices: Vec::new(),
            cpu_nodes: Vec::new(),
            // A raw sampler tick: gap-ness follows from the readings.
            last_at: None,
            ticks: 0,
            gap_ticks: 0,
            peaks: None,
            // A refresh is not a sampler tick; the live view never reads it.
            gpu_nodes: Vec::new(),
            partial_node_ticks: 0.0,
        }
    }

    /// An unavailable GPU collector may report zero nodes on every CPU-only
    /// refresh. A real GPU outage still takes precedence once GPUs were seen.
    pub(super) fn uptime_node_coverage(&self, gpu_primary: bool) -> Option<(usize, usize)> {
        if !gpu_primary
            && self.gpu_nodes.is_empty()
            && self.fleet_gpu_util_pct.is_none()
            && self.cpu_util_pct.is_some()
            && let Some(cpu) = self
                .collector_coverages
                .iter()
                .find(|cov| cov.collector_kind() == Some(MetricsCollector::Cpu))
        {
            let expected = cpu.coverage.expected_nodes.max(1);
            return Some((
                cpu.coverage.observed_nodes.min(expected) as usize,
                expected as usize,
            ));
        }
        self.node_coverage()
    }

    /// `(nodes reporting, nodes expected)` from the GPU collector coverage
    /// (else any collector), falling back to the per-node GPU summaries.
    pub(super) fn node_coverage(&self) -> Option<(usize, usize)> {
        let coverage = self
            .collector_coverages
            .iter()
            .find(|cov| cov.collector_kind() == Some(MetricsCollector::Gpu))
            .or_else(|| self.collector_coverages.first());
        if let Some(cov) = coverage {
            let expected = cov.coverage.expected_nodes.max(1) as usize;
            return Some((
                (cov.coverage.observed_nodes as usize).min(expected),
                expected,
            ));
        }
        (!self.gpu_nodes.is_empty()).then(|| {
            let reporting = self.gpu_nodes.len();
            (reporting, self.expected_nodes.max(reporting))
        })
    }

    /// `(devices reporting, devices expected)`. When nodes are missing, the
    /// expected count assumes they carry as many devices as the mean
    /// reporting node, so a partial view reads `6/9` instead of `≥6`.
    pub(super) fn gpu_device_counts(&self) -> (usize, usize) {
        let reporting: usize = self.gpu_nodes.iter().map(|node| node.gpu_count).sum();
        let reporting_nodes = self.gpu_nodes.len();
        let expected_nodes = self
            .node_coverage()
            .map_or(reporting_nodes, |(_, expected)| expected)
            .max(reporting_nodes);
        if reporting_nodes == 0 || expected_nodes <= reporting_nodes {
            return (reporting, reporting);
        }
        let per_node = reporting.div_ceil(reporting_nodes);
        (
            reporting,
            reporting + (expected_nodes - reporting_nodes) * per_node,
        )
    }
}

/// Whether the job's spec asks for GPUs, for the allocation or any service
/// step; `None` when the tracked spec snapshot cannot be read. Mirrors the
/// spec layer's `requests_gpu` rule on the effective configuration.
pub(super) fn spec_requests_gpu(record: &SubmissionRecord) -> Option<bool> {
    record
        .config_snapshot_yaml
        .as_deref()
        .and_then(crate::spec::EffectiveComposeConfig::snapshot_requests_gpu)
}

/// What the job asked Slurm for, in plain words: `2 GPUs`, `8 CPUs`, `32G
/// memory`. Empty when the spec leaves everything to the cluster.
pub(super) fn requested_resources(record: &SubmissionRecord) -> Vec<String> {
    let request = record
        .config_snapshot_yaml
        .as_deref()
        .and_then(crate::spec::EffectiveComposeConfig::snapshot_resources)
        .unwrap_or_default();
    let count = |number: u64, noun: &str| {
        let plural = if number == 1 { "" } else { "s" };
        format!("{number} {noun}{plural}")
    };
    let tasks = request.ntasks.filter(|tasks| *tasks > 1);
    let tasks_per_node = request.ntasks_per_node.filter(|tasks| *tasks > 1);
    let multi_task = tasks.is_some() || tasks_per_node.is_some();
    let cpus = request.cpus_per_task.map(|cpus| {
        let each = if multi_task { " per task" } else { "" };
        format!("{}{each}", count(cpus, "CPU"))
    });
    let gpus = request
        .gpus
        .filter(|gpus| *gpus > 0)
        .map(|gpus| count(gpus, "GPU"))
        .or_else(|| {
            request
                .gpus_per_node
                .filter(|gpus| *gpus > 0)
                .map(|gpus| format!("{} per node", count(gpus, "GPU")))
        })
        .or_else(|| {
            request
                .gpus_per_task
                .filter(|gpus| *gpus > 0)
                .map(|gpus| format!("{} per task", count(gpus, "GPU")))
        });
    [
        request.nodes.map(|nodes| count(nodes, "node")),
        gpus.or(request.gres),
        tasks.map(|tasks| count(tasks, "task")),
        tasks_per_node.map(|tasks| format!("{} per node", count(tasks, "task"))),
        cpus,
        request.mem.map(|mem| format!("{mem} memory")),
        request.partition.map(|name| format!("partition {name}")),
    ]
    .into_iter()
    .flatten()
    .map(|part| sanitize_plain_text(&part).into_owned())
    .collect()
}

pub(super) fn fleet_gpu_util_from_devices(devices: &[GpuDeviceSample]) -> Option<f64> {
    fleet_gpu_util_mean(devices.iter().map(GpuDeviceSample::as_metric_view))
}

pub(super) fn watch_terminal_summary_from_stats(
    snapshot: &StatsSnapshot,
    coverages: &[CollectorCoverageSummary],
    expected_nodes: u32,
) -> Option<WatchTerminalSummary> {
    let summary = snapshot.summary.as_ref()?;
    let duration_seconds = summary.wall_seconds.or_else(|| {
        (summary.observed_seconds > 0.0).then_some(summary.observed_seconds.round() as u64)
    });
    let uptime_pct = summary
        .coverage_ratio
        .map(|ratio| (ratio * 100.0).clamp(0.0, 100.0));
    let gap_seconds = (summary.uncovered_seconds.is_finite() && summary.uncovered_seconds > 0.0)
        .then(|| summary.uncovered_seconds.round() as u64)
        .or(uptime_pct.map(|_| 0));
    let supports_allocation_conclusions = (!coverages.is_empty()).then(|| {
        coverages.iter().all(|cov| {
            !cov.coverage.degraded
                && cov.coverage.observed_nodes >= cov.coverage.expected_nodes.max(1)
        })
    });
    let gpu_covers_allocation = coverages
        .iter()
        .filter(|cov| cov.collector_kind() == Some(MetricsCollector::Gpu))
        .all(|cov| cov.coverage.supports_allocation_conclusions(expected_nodes));
    let (energy_evidence, idle_evidence) =
        allocation_totals_evidence(Some(summary), gpu_covers_allocation);
    Some(WatchTerminalSummary {
        duration_seconds,
        gpu_energy_wh: summary.gpu_energy_wh,
        gpu_idle_seconds: summary.idle_gpu_seconds.map(|s| s.round() as u64),
        uptime_pct,
        gap_seconds,
        supports_allocation_conclusions,
        energy_evidence: Some(energy_evidence),
        idle_evidence: Some(idle_evidence),
    })
}

/// Telemetry warnings of `summaries`: for a running job only the collectors
/// that are incomplete right now (a recovered gap is no current problem),
/// for a finished or archived run the full warning, recovered gaps included.
pub(super) fn collector_warnings(
    summaries: &[CollectorCoverageSummary],
    running: bool,
) -> Vec<String> {
    if running {
        summaries
            .iter()
            .filter_map(|summary| summary.coverage.live_warning(&summary.collector))
            .collect()
    } else {
        telemetry_coverage_warnings(summaries)
    }
}

/// Extracts the watch telemetry from a stats snapshot, or `None` when it
/// carries nothing worth showing. `running` picks the live wording of the
/// telemetry warnings ([`collector_warnings`]).
pub(super) fn watch_telemetry_from_stats(
    snapshot: &StatsSnapshot,
    now: u64,
    running: bool,
) -> Option<WatchTelemetry> {
    let mut telemetry = WatchTelemetry::default();
    let mut expected_nodes_u32 = 1u32;
    if let Some(sampler) = &snapshot.sampler {
        expected_nodes_u32 = sampler
            .collectors
            .iter()
            .filter_map(|c| c.coverage.as_ref().map(|cov| cov.expected_nodes))
            .max()
            .unwrap_or(1)
            .max(1);
        telemetry.expected_nodes = expected_nodes_u32 as usize;
        let coverage = collector_coverage_summaries(&sampler.collectors, expected_nodes_u32);
        for warning in collector_warnings(&coverage, running) {
            push_unique(&mut telemetry.warnings, warning);
        }
        telemetry.collector_coverages = coverage;
        if let Some(gpu) = &sampler.gpu {
            telemetry.gpu_nodes = gpu.nodes.clone();
            telemetry.fleet_gpu_util_pct = fleet_gpu_util_from_devices(&gpu.gpus);
        }
        telemetry.cpu_util_pct = sampler
            .cpu
            .as_ref()
            .and_then(|cpu| cpu.summary.mean_util_pct);
        let sampled_at = sampler
            .gpu
            .as_ref()
            .map(|gpu| gpu.sampled_at.as_str())
            .or_else(|| sampler.cpu.as_ref().map(|cpu| cpu.sampled_at.as_str()));
        telemetry.sampled_at = sampled_at.and_then(parse_scheduler_timestamp);
        telemetry.sample_age_seconds = telemetry
            .sampled_at
            .map(|sampled| now.saturating_sub(sampled));
        telemetry.interval_seconds =
            (sampler.interval_seconds > 0).then_some(sampler.interval_seconds);
    }
    if let Some(watchdog) = &snapshot.watchdog {
        for warning in collector_warnings(&watchdog.telemetry_coverage, running) {
            push_unique(&mut telemetry.warnings, warning);
        }
        if let Some(message) = watchdog.warning_message() {
            telemetry.watchdog_summary = Some(message.to_string());
            push_unique(&mut telemetry.warnings, format!("watchdog: {message}"));
        }
    }
    telemetry.max_rss_bytes = snapshot
        .steps
        .iter()
        .filter_map(|step| parse_memory_bytes(&step.max_rss))
        .max();
    telemetry.terminal_summary = watch_terminal_summary_from_stats(
        snapshot,
        &telemetry.collector_coverages,
        expected_nodes_u32,
    );
    (!telemetry.is_empty()).then_some(telemetry)
}

fn push_unique(values: &mut Vec<String>, value: String) {
    if !values.contains(&value) {
        values.push(value);
    }
}

/// Formats bytes compactly with binary units (`41G`, `1.5G`, `512M`).
pub(super) fn format_bytes_compact(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "K", "M", "G", "T"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if value >= 10.0 || unit == 0 {
        format!("{value:.0}{}", UNITS[unit])
    } else {
        format!("{value:.1}{}", UNITS[unit])
    }
}

/// Sums a sequence of optional counts, yielding `None` only when every value is
/// absent (matching the per-node `sum_optional_stats` convention in `stats.rs`).
fn sum_optional_u64(values: impl Iterator<Item = Option<u64>>) -> Option<u64> {
    values
        .flatten()
        .fold(None, |total, value| Some(total.unwrap_or(0) + value))
}

/// Sums a sequence of optional power readings, yielding `None` only when every
/// value is absent.
fn sum_optional_f64(values: impl Iterator<Item = Option<f64>>) -> Option<f64> {
    values
        .flatten()
        .fold(None, |total, value| Some(total.unwrap_or(0.0) + value))
}

/// Collapses the per-node GPU summaries into one fleet-wide summary. Device
/// counts, memory (used/total), and power are summed across nodes; utilization
/// is the mean across every device (each node's average weighted by its device
/// count). Mirrors the summing convention in `summarize_gpu_nodes`.
pub(super) fn aggregate_gpu_nodes(nodes: &[GpuNodeSummary]) -> GpuNodeSummary {
    let gpu_count = nodes.iter().map(|node| node.gpu_count).sum();
    let mut util_weight = 0usize;
    let mut util_total = 0.0f64;
    for node in nodes {
        if let Some(util) = node.avg_utilization_gpu {
            util_total += util * node.gpu_count as f64;
            util_weight += node.gpu_count;
        }
    }
    let avg_utilization_gpu = (util_weight > 0).then(|| util_total / util_weight as f64);
    GpuNodeSummary {
        node: None,
        gpu_count,
        avg_utilization_gpu,
        memory_used_mib: sum_optional_u64(nodes.iter().map(|node| node.memory_used_mib)),
        memory_total_mib: sum_optional_u64(nodes.iter().map(|node| node.memory_total_mib)),
        power_draw_w: sum_optional_f64(nodes.iter().map(|node| node.power_draw_w)),
        power_limit_w: sum_optional_f64(nodes.iter().map(|node| node.power_limit_w)),
    }
}
