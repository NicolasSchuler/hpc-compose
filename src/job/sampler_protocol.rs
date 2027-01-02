use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;
use crate::tracked_paths::MetricsFile;

use super::analytics::{find_tres_value, parse_tres_map};
use super::metadata_io::read_json;
use super::model::SubmissionRecord;
use super::record::is_regular_file_within_boundary;
#[cfg(any(test, feature = "fuzzing"))]
use super::telemetry::parse_telemetry_jsonl_bytes;
use super::telemetry::{
    CollectorCoverage, CollectorCoverageScope, CollectorCoverageSummary, CollectorStatus,
    CoverageEvent, MAX_BOUNDED_TELEMETRY_BYTES, MAX_BOUNDED_TELEMETRY_LINES, StepStats,
    append_telemetry_row, collector_coverage_summaries, coverage_event_is_incomplete,
    load_coverage_events_bounded, metrics_dir_for_record_bounded, read_telemetry_jsonl,
    reconcile_coverage_with_events, visit_telemetry_jsonl_bounded,
};

/// Current sampler wire-protocol version written to `meta.json` and the first
/// `events.jsonl` record (`ARCH-07`). Legacy files without `sampler_protocol`
/// load as version `0`.
pub(crate) const CURRENT_SAMPLER_PROTOCOL: u32 = 1;

/// Typed interpretation of a raw sampler numeric metric field (`ARCH-01`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum MetricReading {
    /// A finite numeric reading (after stripping optional `%`, `MiB`, or `W` suffixes).
    Value(f64),
    /// An explicit unavailable sentinel (`n/a`, `[N/A]`, `[Not Supported]`, `Not Supported`).
    NotAvailable,
    /// Absent, `null`, empty, or unparseable value.
    Missing,
}

impl MetricReading {
    /// Parses a raw string metric such as `"85"`, `"88.5 %"`, `"4096 MiB"`,
    /// `"185.5 W"`, `"n/a"`, or `"[N/A]"`.
    #[must_use]
    pub(crate) fn parse_str(raw: Option<&str>) -> Self {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::Missing;
        };
        if text.eq_ignore_ascii_case("n/a")
            || text.eq_ignore_ascii_case("[n/a]")
            || text.eq_ignore_ascii_case("not supported")
            || text.eq_ignore_ascii_case("[not supported]")
        {
            return Self::NotAvailable;
        }
        let cleaned = text
            .strip_suffix('%')
            .or_else(|| text.strip_suffix("MiB"))
            .or_else(|| text.strip_suffix("mib"))
            .or_else(|| text.strip_suffix('W'))
            .unwrap_or(text)
            .trim();
        match cleaned.parse::<f64>() {
            Ok(value) if value.is_finite() => Self::Value(value),
            _ => Self::Missing,
        }
    }

    /// Parses a JSON number or metric string uniformly.
    #[must_use]
    pub(crate) fn parse_json(raw: Option<&serde_json::Value>) -> Self {
        match raw {
            None | Some(serde_json::Value::Null) => Self::Missing,
            Some(serde_json::Value::Number(num)) => num
                .as_f64()
                .filter(|v| v.is_finite())
                .map_or(Self::Missing, Self::Value),
            Some(serde_json::Value::String(text)) => Self::parse_str(Some(text.as_str())),
            Some(_) => Self::Missing,
        }
    }

    /// Returns the finite numeric value, if present.
    #[must_use]
    pub(crate) fn value(self) -> Option<f64> {
        match self {
            Self::Value(v) => Some(v),
            Self::NotAvailable | Self::Missing => None,
        }
    }

    /// Returns the finite numeric value when non-negative (`>= 0.0`).
    #[must_use]
    pub(crate) fn non_negative(self) -> Option<f64> {
        self.value().filter(|v| *v >= 0.0)
    }

    /// Returns a rounded non-negative integer value (for MiB/count readings).
    #[must_use]
    pub(crate) fn as_u64_rounded(self) -> Option<u64> {
        self.non_negative()
            .filter(|v| *v <= u64::MAX as f64)
            .map(|v| v.round() as u64)
    }

    /// Returns `true` when the reading was explicitly marked unavailable.
    #[allow(dead_code)] // Wave 2.2 typed metric helper.
    #[must_use]
    pub(crate) const fn is_not_available(self) -> bool {
        matches!(self, Self::NotAvailable)
    }

    /// Returns `true` when the reading was absent, null, or unparseable.
    #[allow(dead_code)] // Wave 2.2 typed metric helper.
    #[must_use]
    pub(crate) const fn is_missing(self) -> bool {
        matches!(self, Self::Missing)
    }
}

/// Typed kind of a GPU device row (`ARCH-01`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum DeviceKind {
    /// A physical GPU board.
    Physical,
    /// A Multi-Instance GPU (MIG) slice row referencing a physical parent board.
    Mig,
}

impl DeviceKind {
    /// Classifies a raw wire `device_kind` field (`"mig"` -> `Mig`, everything
    /// else -> `Physical`).
    #[must_use]
    pub(crate) fn from_raw(raw: Option<&str>) -> Self {
        if raw.is_some_and(|s| s.trim().eq_ignore_ascii_case("mig")) {
            Self::Mig
        } else {
            Self::Physical
        }
    }

    /// Returns `true` for MIG slice rows.
    #[must_use]
    pub(crate) const fn is_mig(self) -> bool {
        matches!(self, Self::Mig)
    }

    /// Returns `true` for physical GPU board rows.
    #[allow(dead_code)] // Wave 2.2 typed device-kind helper.
    #[must_use]
    pub(crate) const fn is_physical(self) -> bool {
        matches!(self, Self::Physical)
    }
}

/// Borrowed GPU device metrics used by single-source MIG-aware per-tick and
/// per-node aggregation across wire rows and snapshot device DTOs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct GpuMetricView<'a> {
    pub(crate) sampled_at: Option<&'a str>,
    pub(crate) node: Option<&'a str>,
    pub(crate) device_kind: Option<&'a str>,
    pub(crate) parent_uuid: Option<&'a str>,
    pub(crate) index: Option<&'a str>,
    pub(crate) uuid: Option<&'a str>,
    pub(crate) utilization_gpu: Option<&'a str>,
    pub(crate) memory_used_mib: Option<&'a str>,
    pub(crate) memory_total_mib: Option<&'a str>,
    pub(crate) power_draw_w: Option<&'a str>,
    pub(crate) power_limit_w: Option<&'a str>,
}

impl<'a> GpuMetricView<'a> {
    #[must_use]
    pub(crate) fn device_kind_typed(&self) -> DeviceKind {
        DeviceKind::from_raw(self.device_kind)
    }

    #[must_use]
    pub(crate) fn is_mig(&self) -> bool {
        self.device_kind_typed().is_mig()
    }

    #[must_use]
    pub(crate) fn trimmed_uuid(&self) -> Option<&'a str> {
        self.uuid.map(str::trim).filter(|s| !s.is_empty())
    }

    #[must_use]
    pub(crate) fn trimmed_index(&self) -> Option<&'a str> {
        self.index.map(str::trim).filter(|s| !s.is_empty())
    }

    #[must_use]
    pub(crate) fn mig_parent_uuid(&self) -> Option<&'a str> {
        if !self.is_mig() {
            return None;
        }
        self.parent_uuid.map(str::trim).filter(|s| !s.is_empty())
    }

    #[must_use]
    pub(crate) fn has_mig_parent(&self) -> bool {
        self.mig_parent_uuid().is_some()
    }

    #[must_use]
    pub(crate) fn utilization_gpu_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.utilization_gpu)
    }

    #[must_use]
    pub(crate) fn memory_used_mib_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.memory_used_mib)
    }

    #[must_use]
    pub(crate) fn memory_total_mib_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.memory_total_mib)
    }

    #[must_use]
    pub(crate) fn power_draw_w_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.power_draw_w)
    }

    #[must_use]
    pub(crate) fn power_limit_w_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.power_limit_w)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum TickTimestampKey {
    SingleTick,
    Unix(u64),
    Raw(String),
}

impl TickTimestampKey {
    fn from_sampled_at(raw: Option<&str>) -> Self {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::SingleTick;
        };
        match parse_rfc3339_utc_unix(text) {
            Some(ts) => Self::Unix(ts),
            None => Self::Raw(text.to_string()),
        }
    }
}

type MigParentLookupKey = (TickTimestampKey, String, String);

/// Single-source index of physical GPUs covered by child MIG slices per metric.
///
/// Multi-tick callers normalize timestamps to parsed Unix seconds so equivalent
/// RFC-3339 spellings (`:00Z` vs `:00.000Z`) coalesce identically. Single-tick
/// callers key solely by `(node, parent_uuid)`.
#[derive(Debug, Clone, Default)]
pub(crate) struct MigCoveredParents {
    single_tick: bool,
    any: BTreeSet<MigParentLookupKey>,
    utilization: BTreeSet<MigParentLookupKey>,
    memory_used: BTreeSet<MigParentLookupKey>,
    memory_total: BTreeSet<MigParentLookupKey>,
}

impl MigCoveredParents {
    /// Indexes MIG-covered physical parents across a multi-tick GPU row slice,
    /// coalescing timestamps by parsed Unix second.
    #[must_use]
    pub(crate) fn from_rows(rows: &[GpuDeviceSampleRow]) -> Self {
        Self::from_views(rows.iter().map(GpuDeviceSampleRow::as_metric_view), false)
    }

    /// Indexes MIG-covered physical parents within a single tick (or run-wide
    /// distinct-device count), ignoring timestamp formatting differences.
    #[must_use]
    pub(crate) fn from_single_tick_rows(rows: &[GpuDeviceSampleRow]) -> Self {
        Self::from_views(rows.iter().map(GpuDeviceSampleRow::as_metric_view), true)
    }

    /// Indexes MIG-covered physical parents from borrowed single-tick views.
    #[must_use]
    pub(crate) fn from_single_tick_views<'a>(
        views: impl IntoIterator<Item = GpuMetricView<'a>>,
    ) -> Self {
        Self::from_views(views, true)
    }

    fn from_views<'a>(
        views: impl IntoIterator<Item = GpuMetricView<'a>>,
        single_tick: bool,
    ) -> Self {
        let mut covered = Self {
            single_tick,
            ..Self::default()
        };
        for view in views {
            let Some(parent) = view.mig_parent_uuid() else {
                continue;
            };
            let ts_key = if single_tick {
                TickTimestampKey::SingleTick
            } else {
                TickTimestampKey::from_sampled_at(view.sampled_at)
            };
            let key = (
                ts_key,
                view.node.unwrap_or_default().to_string(),
                parent.to_string(),
            );
            covered.any.insert(key.clone());
            if view.utilization_gpu_reading().non_negative().is_some() {
                covered.utilization.insert(key.clone());
            }
            if view.memory_used_mib_reading().non_negative().is_some() {
                covered.memory_used.insert(key.clone());
            }
            if view.memory_total_mib_reading().non_negative().is_some() {
                covered.memory_total.insert(key);
            }
        }
        covered
    }

    /// True when `view` is a physical GPU with at least one child MIG slice.
    #[must_use]
    pub(crate) fn covers_any_view(&self, view: &GpuMetricView<'_>) -> bool {
        self.covers(&self.any, view)
    }

    /// True when `view` is a physical GPU whose child MIG slices report utilization.
    #[must_use]
    pub(crate) fn covers_utilization_view(&self, view: &GpuMetricView<'_>) -> bool {
        self.covers(&self.utilization, view)
    }

    /// True when `view` is a physical GPU whose child MIG slices report memory used.
    #[must_use]
    pub(crate) fn covers_memory_used_view(&self, view: &GpuMetricView<'_>) -> bool {
        self.covers(&self.memory_used, view)
    }

    /// True when `view` is a physical GPU whose child MIG slices report memory capacity.
    #[must_use]
    pub(crate) fn covers_memory_total_view(&self, view: &GpuMetricView<'_>) -> bool {
        self.covers(&self.memory_total, view)
    }

    /// True when `row` is a physical GPU whose child MIG slices report utilization.
    #[must_use]
    pub(crate) fn covers_utilization(&self, row: &GpuDeviceSampleRow) -> bool {
        self.covers_utilization_view(&row.as_metric_view())
    }

    /// True when `row` is a physical GPU whose child MIG slices report memory used.
    #[must_use]
    pub(crate) fn covers_memory_used(&self, row: &GpuDeviceSampleRow) -> bool {
        self.covers_memory_used_view(&row.as_metric_view())
    }

    /// True when `row` is a physical GPU whose child MIG slices report memory capacity.
    #[must_use]
    pub(crate) fn covers_memory_total(&self, row: &GpuDeviceSampleRow) -> bool {
        self.covers_memory_total_view(&row.as_metric_view())
    }

    fn covers(&self, parents: &BTreeSet<MigParentLookupKey>, view: &GpuMetricView<'_>) -> bool {
        if parents.is_empty() || view.is_mig() {
            return false;
        }
        let Some(uuid) = view.trimmed_uuid() else {
            return false;
        };
        let ts_key = if self.single_tick {
            TickTimestampKey::SingleTick
        } else {
            TickTimestampKey::from_sampled_at(view.sampled_at)
        };
        parents.contains(&(
            ts_key,
            view.node.unwrap_or_default().to_string(),
            uuid.to_string(),
        ))
    }
}

/// Canonical MIG-aware per-node GPU aggregate for one sampler tick.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct NodeGpuAggregate {
    pub(crate) node: Option<String>,
    pub(crate) gpu_count: usize,
    pub(crate) avg_utilization_gpu: Option<f64>,
    pub(crate) memory_used_mib: Option<u64>,
    pub(crate) memory_total_mib: Option<u64>,
    pub(crate) power_draw_w: Option<f64>,
    pub(crate) power_limit_w: Option<f64>,
}

/// Aggregates one tick's GPU device views per node using the canonical
/// [`FleetTick`] MIG-parent deduplication and metric parsing engine.
#[must_use]
pub(crate) fn aggregate_gpu_nodes<'a>(
    views: impl IntoIterator<Item = GpuMetricView<'a>>,
) -> Vec<NodeGpuAggregate> {
    let mut grouped: BTreeMap<Option<&'a str>, Vec<GpuMetricView<'a>>> = BTreeMap::new();
    for view in views {
        grouped.entry(view.node).or_default().push(view);
    }
    grouped
        .into_iter()
        .map(|(node, node_views)| {
            let tick = FleetTick::from_gpu_views(node_views);
            NodeGpuAggregate {
                node: node.map(str::to_string),
                gpu_count: tick.compute_device_count,
                avg_utilization_gpu: tick.gpu_util_mean_pct(),
                memory_used_mib: tick
                    .vram_used_mib
                    .filter(|v| *v >= 0.0 && *v <= u64::MAX as f64)
                    .map(|v| v.round() as u64),
                memory_total_mib: tick
                    .vram_total_mib
                    .filter(|v| *v >= 0.0 && *v <= u64::MAX as f64)
                    .map(|v| v.round() as u64),
                power_draw_w: tick.power_draw_w,
                power_limit_w: tick.power_limit_w,
            }
        })
        .collect()
}

/// Computes fleet-wide mean GPU utilization across one tick's device views
/// using the canonical [`FleetTick`] MIG-parent deduplication engine.
#[must_use]
pub(crate) fn fleet_gpu_util_mean<'a>(
    views: impl IntoIterator<Item = GpuMetricView<'a>>,
) -> Option<f64> {
    FleetTick::from_gpu_views(views).gpu_util_mean_pct()
}

/// Counts distinct compute GPU devices observed across `rows`, replacing a
/// physical parent board with its MIG slices whenever slices carry numeric
/// utilization (matching utilization and idle-GPU rollups).
#[must_use]
pub(crate) fn count_observed_compute_gpus(rows: &[GpuDeviceSampleRow]) -> Option<u32> {
    if rows.is_empty() {
        return None;
    }
    let covered = MigCoveredParents::from_single_tick_rows(rows);
    let mut devices: BTreeSet<(&str, DeviceKind, &str)> = BTreeSet::new();
    for row in rows {
        let view = row.as_metric_view();
        let node = view.node.unwrap_or_default();
        if covered.covers_utilization_view(&view) {
            continue;
        }
        if view.is_mig() && view.utilization_gpu_reading().non_negative().is_none() {
            if let Some(parent) = view.mig_parent_uuid() {
                devices.insert((node, DeviceKind::Physical, parent));
            }
            continue;
        }
        if let Some(id) = view.trimmed_uuid().or_else(|| view.trimmed_index()) {
            devices.insert((node, view.device_kind_typed(), id));
        }
    }
    let count = u32::try_from(devices.len()).unwrap_or(u32::MAX);
    (count > 0).then_some(count)
}

/// Single-source fleet aggregate of one sampler tick's GPU (and optional CPU)
/// rows, applying unified MIG parent deduplication:
/// - Physical GPU utilization, memory used, and memory total are replaced by
///   child MIG slice readings wherever at least one slice of that parent board
///   supplies that metric at the same tick and node.
/// - Board power draw and power limit come from physical GPUs (never MIG slices
///   that name a parent board).
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct FleetTick {
    pub(crate) gpu_utils_pct: Vec<f64>,
    pub(crate) vram_used_mib: Option<f64>,
    pub(crate) vram_total_mib: Option<f64>,
    pub(crate) power_draw_w: Option<f64>,
    pub(crate) power_limit_w: Option<f64>,
    pub(crate) cpu_utils_pct: Vec<f64>,
    pub(crate) gpu_nodes: BTreeSet<String>,
    pub(crate) cpu_nodes: BTreeSet<String>,
    /// Compute-unit count (MIG slices replace covered parent boards).
    pub(crate) compute_device_count: usize,
}

impl FleetTick {
    /// Aggregates one tick's GPU rows (without CPU rows).
    #[must_use]
    pub(crate) fn from_gpu_rows(gpu_rows: &[GpuDeviceSampleRow]) -> Self {
        Self::from_rows(gpu_rows, &[])
    }

    /// Aggregates one tick's borrowed GPU metric views (without CPU rows).
    #[must_use]
    pub(crate) fn from_gpu_views<'a>(views: impl IntoIterator<Item = GpuMetricView<'a>>) -> Self {
        Self::from_views_and_cpu(views, &[])
    }

    /// Aggregates one tick's GPU and CPU rows into a single [`FleetTick`].
    #[must_use]
    pub(crate) fn from_rows(gpu_rows: &[GpuDeviceSampleRow], cpu_rows: &[CpuSampleRow]) -> Self {
        Self::from_views_and_cpu(
            gpu_rows.iter().map(GpuDeviceSampleRow::as_metric_view),
            cpu_rows,
        )
    }

    fn from_views_and_cpu<'a>(
        gpu_views: impl IntoIterator<Item = GpuMetricView<'a>>,
        cpu_rows: &[CpuSampleRow],
    ) -> Self {
        let deduped = dedup_tick_gpu_views(gpu_views);
        let covered = MigCoveredParents::from_single_tick_views(deduped.iter().copied());

        let mut tick = Self::default();
        for view in &deduped {
            let node = view.node.unwrap_or_default();
            if !node.is_empty() {
                tick.gpu_nodes.insert(node.to_string());
            }

            if !covered.covers_any_view(view) {
                tick.compute_device_count += 1;
            }
            if !covered.covers_utilization_view(view)
                && let Some(util) = view.utilization_gpu_reading().non_negative()
            {
                tick.gpu_utils_pct.push(util);
            }
            if !covered.covers_memory_used_view(view)
                && let Some(used) = view.memory_used_mib_reading().non_negative()
            {
                *tick.vram_used_mib.get_or_insert(0.0) += used;
            }
            if !covered.covers_memory_total_view(view)
                && let Some(total) = view.memory_total_mib_reading().non_negative()
            {
                *tick.vram_total_mib.get_or_insert(0.0) += total;
            }
            if !view.has_mig_parent() {
                if let Some(power) = view.power_draw_w_reading().non_negative() {
                    *tick.power_draw_w.get_or_insert(0.0) += power;
                }
                if let Some(limit) = view.power_limit_w_reading().non_negative() {
                    *tick.power_limit_w.get_or_insert(0.0) += limit;
                }
            }
        }

        let mut latest_cpu_by_node: BTreeMap<&str, Option<f64>> = BTreeMap::new();
        for row in cpu_rows {
            let node = row.node.as_deref().unwrap_or_default();
            if !node.is_empty() {
                tick.cpu_nodes.insert(node.to_string());
            }
            latest_cpu_by_node.insert(node, row.cpu_util_pct.filter(|v| v.is_finite()));
        }
        for util in latest_cpu_by_node.into_values().flatten() {
            tick.cpu_utils_pct.push(util);
        }

        tick
    }

    /// Mean GPU utilization across reporting devices at this tick.
    #[must_use]
    pub(crate) fn gpu_util_mean_pct(&self) -> Option<f64> {
        (!self.gpu_utils_pct.is_empty())
            .then(|| self.gpu_utils_pct.iter().sum::<f64>() / self.gpu_utils_pct.len() as f64)
    }

    /// Minimum GPU utilization across reporting devices at this tick.
    #[must_use]
    pub(crate) fn gpu_util_min_pct(&self) -> Option<f64> {
        self.gpu_utils_pct.iter().copied().reduce(f64::min)
    }

    /// Maximum GPU utilization across reporting devices at this tick.
    #[must_use]
    pub(crate) fn gpu_util_max_pct(&self) -> Option<f64> {
        self.gpu_utils_pct.iter().copied().reduce(f64::max)
    }

    /// Mean host CPU utilization across reporting nodes at this tick.
    #[must_use]
    pub(crate) fn cpu_util_mean_pct(&self) -> Option<f64> {
        (!self.cpu_utils_pct.is_empty())
            .then(|| self.cpu_utils_pct.iter().sum::<f64>() / self.cpu_utils_pct.len() as f64)
    }

    /// Fleet VRAM residency percentage (`vram_used_mib / vram_total_mib * 100`).
    #[must_use]
    pub(crate) fn vram_resident_pct(&self) -> Option<f64> {
        match (self.vram_used_mib, self.vram_total_mib) {
            (Some(used), Some(total)) if total > 0.0 => Some(used * 100.0 / total),
            _ => None,
        }
    }

    /// Observed distinct node count (preferring GPU nodes when present).
    #[must_use]
    pub(crate) fn observed_node_count(&self) -> usize {
        if !self.gpu_nodes.is_empty() {
            self.gpu_nodes.len()
        } else {
            self.cpu_nodes.len()
        }
    }
}

/// Keeps the last row per `(node, device_kind, identity)` for rows within a
/// single timestamp tick so same-second flushes never double-count a device.
/// Rows lacking both `uuid` and `index` are all preserved.
pub(crate) fn dedup_tick_gpu_rows(rows: &[GpuDeviceSampleRow]) -> Vec<&GpuDeviceSampleRow> {
    let mut kept: Vec<&GpuDeviceSampleRow> = Vec::with_capacity(rows.len());
    let mut positions: BTreeMap<(&str, DeviceKind, &str, &str), usize> = BTreeMap::new();
    for row in rows {
        let view = row.as_metric_view();
        let node = view.node.unwrap_or_default();
        let kind = view.device_kind_typed();
        let identity = if let Some(uuid) = view.trimmed_uuid() {
            Some(("uuid", uuid))
        } else {
            view.trimmed_index().map(|idx| ("index", idx))
        };
        let Some((tag, val)) = identity else {
            kept.push(row);
            continue;
        };
        let key = (node, kind, tag, val);
        match positions.get(&key) {
            Some(&pos) => kept[pos] = row,
            None => {
                positions.insert(key, kept.len());
                kept.push(row);
            }
        }
    }
    kept
}

fn dedup_tick_gpu_views<'a>(
    views: impl IntoIterator<Item = GpuMetricView<'a>>,
) -> Vec<GpuMetricView<'a>> {
    let mut kept: Vec<GpuMetricView<'a>> = Vec::new();
    let mut positions: BTreeMap<(&'a str, DeviceKind, &'static str, &'a str), usize> =
        BTreeMap::new();
    for view in views {
        let node = view.node.unwrap_or_default();
        let kind = view.device_kind_typed();
        let identity = if let Some(uuid) = view.trimmed_uuid() {
            Some(("uuid", uuid))
        } else {
            view.trimmed_index().map(|idx| ("index", idx))
        };
        let Some((tag, val)) = identity else {
            kept.push(view);
            continue;
        };
        let key = (node, kind, tag, val);
        match positions.get(&key) {
            Some(&pos) => kept[pos] = view,
            None => {
                positions.insert(key, kept.len());
                kept.push(view);
            }
        }
    }
    kept
}

/// Parses a Slurm `AveCPU` / `TRESUsageInAve` CPU duration string
/// (`[D-]HH:MM:SS[.fff]` or `MM:SS[.fff]`) into total seconds (`ANA-10`).
#[must_use]
pub(crate) fn parse_slurm_cpu_seconds(raw: &str) -> Option<f64> {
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
/// config snapshot (`ANA-10`).
#[must_use]
pub(crate) fn requested_cpus_from_snapshot(snapshot_yaml: &str) -> Option<u64> {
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
/// persisted config snapshot (`ANA-10`).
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
/// from consecutive Slurm step `ave_cpu` deltas (`ANA-10`).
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
/// `window` is `Some`) (`ANA-10`).
#[must_use]
pub(crate) fn total_slurm_step_cpu_seconds(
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

fn deserialize_opt_string_or_number<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct StringOrNumberVisitor;

    impl<'de> serde::de::Visitor<'de> for StringOrNumberVisitor {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string, number, or null")
        }

        fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2: serde::Deserializer<'de>>(
            self,
            deserializer: D2,
        ) -> std::result::Result<Self::Value, D2::Error> {
            deserializer.deserialize_any(self)
        }

        fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }

        fn visit_string<E: serde::de::Error>(
            self,
            v: String,
        ) -> std::result::Result<Self::Value, E> {
            Ok(Some(v))
        }

        fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }

        fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }

        fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
    }

    deserializer.deserialize_option(StringOrNumberVisitor)
}

fn deserialize_opt_metric_f64<'de, D>(deserializer: D) -> std::result::Result<Option<f64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct MetricF64Visitor;

    impl<'de> serde::de::Visitor<'de> for MetricF64Visitor {
        type Value = Option<f64>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a number, metric string, or null")
        }

        fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2: serde::Deserializer<'de>>(
            self,
            deserializer: D2,
        ) -> std::result::Result<Self::Value, D2::Error> {
            deserializer.deserialize_any(self)
        }

        fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v as f64))
        }

        fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v as f64))
        }

        fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
            Ok(v.is_finite().then_some(v))
        }

        fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
            Ok(MetricReading::parse_str(Some(v)).value())
        }
    }

    deserializer.deserialize_option(MetricF64Visitor)
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct SamplerMetaFile {
    #[serde(default)]
    pub(super) sampler_protocol: Option<u32>,
    pub(super) interval_seconds: u64,
    #[serde(default)]
    pub(super) coverage_summary_complete: bool,
    /// Exact byte length of `coverage.jsonl` at the moment `meta.json` was
    /// written (emitted by `metrics_core.bash` so coarse-mtime filesystems
    /// never miss same-second appends).
    #[serde(default)]
    pub(super) coverage_bytes: Option<u64>,
    pub(super) collectors: Vec<CollectorStatus>,
}

/// Returns `true` when `meta.json` carries complete sticky coverage summaries
/// written by the sampler AND `coverage.jsonl` has neither grown past
/// `meta.coverage_bytes` nor been modified after `meta.json`, allowing callers
/// to skip reading the full `coverage.jsonl` history (`PERF-09`).
pub(super) fn coverage_summary_is_current(
    meta: &SamplerMetaFile,
    meta_path: &Path,
    coverage_path: &Path,
) -> bool {
    if !meta.coverage_summary_complete {
        return false;
    }
    let Ok(cov_meta) = std::fs::metadata(coverage_path) else {
        return meta.coverage_bytes.is_none_or(|bytes| bytes == 0);
    };
    if !cov_meta.is_file() {
        return true;
    }
    if let Some(meta_bytes) = meta.coverage_bytes
        && cov_meta.len() != meta_bytes
    {
        return false;
    }
    if cov_meta.len() == 0 {
        return true;
    }
    let (Ok(meta_mtime), Ok(cov_mtime)) = (
        std::fs::metadata(meta_path).and_then(|m| m.modified()),
        cov_meta.modified(),
    ) else {
        return false;
    };
    cov_mtime <= meta_mtime
}

impl SamplerMetaFile {
    /// Returns a warning note if `sampler_protocol` is newer than
    /// [`CURRENT_SAMPLER_PROTOCOL`] (`ARCH-07`). Legacy files without the
    /// field return `None`.
    #[must_use]
    pub(super) fn protocol_version_warning(&self) -> Option<String> {
        let version = self.sampler_protocol?;
        (version > CURRENT_SAMPLER_PROTOCOL).then(|| {
            format!(
                "metrics sampler protocol version {version} is newer than supported version {CURRENT_SAMPLER_PROTOCOL}; some fields may not be recognized"
            )
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GpuDeviceSampleRow {
    pub(crate) sampled_at: String,
    #[serde(default)]
    pub(crate) node: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) rank: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) local_rank: Option<String>,
    #[serde(default)]
    pub(crate) service: Option<String>,
    #[serde(default)]
    pub(crate) collector: Option<String>,
    #[serde(default)]
    pub(crate) vendor: Option<String>,
    #[serde(default)]
    pub(crate) device_kind: Option<String>,
    #[serde(default)]
    pub(crate) parent_uuid: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) mig_gi_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) mig_ci_id: Option<String>,
    #[serde(default)]
    pub(crate) mig_profile: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) index: Option<String>,
    #[serde(default)]
    pub(crate) uuid: Option<String>,
    #[serde(default)]
    pub(crate) name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) utilization_gpu: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) utilization_memory: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) memory_used_mib: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) memory_total_mib: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) temperature_c: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) power_draw_w: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) power_limit_w: Option<String>,
}

impl GpuDeviceSampleRow {
    /// Borrows this wire row as a [`GpuMetricView`] for shared MIG-aware aggregation.
    #[must_use]
    pub(crate) fn as_metric_view(&self) -> GpuMetricView<'_> {
        GpuMetricView {
            sampled_at: Some(self.sampled_at.as_str()),
            node: self.node.as_deref(),
            device_kind: self.device_kind.as_deref(),
            parent_uuid: self.parent_uuid.as_deref(),
            index: self.index.as_deref(),
            uuid: self.uuid.as_deref(),
            utilization_gpu: self.utilization_gpu.as_deref(),
            memory_used_mib: self.memory_used_mib.as_deref(),
            memory_total_mib: self.memory_total_mib.as_deref(),
            power_draw_w: self.power_draw_w.as_deref(),
            power_limit_w: self.power_limit_w.as_deref(),
        }
    }

    /// Typed device kind (`Physical` vs `Mig`).
    #[must_use]
    pub(crate) fn device_kind_typed(&self) -> DeviceKind {
        DeviceKind::from_raw(self.device_kind.as_deref())
    }

    /// Returns `true` when this row describes a MIG slice.
    #[must_use]
    pub(crate) fn is_mig(&self) -> bool {
        self.device_kind_typed().is_mig()
    }

    /// Returns the trimmed physical parent UUID when this row is a MIG slice
    /// that names its parent board.
    #[must_use]
    pub(crate) fn mig_parent_uuid(&self) -> Option<&str> {
        if !self.is_mig() {
            return None;
        }
        self.parent_uuid
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Returns `true` when this row is a MIG slice naming a physical parent GPU.
    #[must_use]
    pub(crate) fn has_mig_parent(&self) -> bool {
        self.mig_parent_uuid().is_some()
    }

    /// Parsed GPU compute utilization reading.
    #[must_use]
    pub(crate) fn utilization_gpu_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.utilization_gpu.as_deref())
    }

    /// Parsed GPU memory bandwidth utilization reading.
    #[allow(dead_code)] // Wave 2.2 typed metric helper.
    #[must_use]
    pub(crate) fn utilization_memory_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.utilization_memory.as_deref())
    }

    /// Parsed GPU memory used (MiB) reading.
    #[must_use]
    pub(crate) fn memory_used_mib_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.memory_used_mib.as_deref())
    }

    /// Parsed GPU memory total capacity (MiB) reading.
    #[must_use]
    pub(crate) fn memory_total_mib_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.memory_total_mib.as_deref())
    }

    /// Parsed GPU board power draw (W) reading.
    #[must_use]
    pub(crate) fn power_draw_w_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.power_draw_w.as_deref())
    }

    /// Parsed GPU board power limit (W) reading.
    #[must_use]
    pub(crate) fn power_limit_w_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.power_limit_w.as_deref())
    }

    /// Single-source metric-string parser accessible from outside `job` without
    /// duplicating suffix or sentinel rules.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn parse_metric_reading(raw: Option<&str>) -> MetricReading {
        MetricReading::parse_str(raw)
    }

    /// Single-source JSON metric parser accessible from outside `job`.
    #[allow(dead_code)] // Wave 2.2 typed metric helper.
    #[must_use]
    pub(crate) fn parse_metric_json(raw: Option<&serde_json::Value>) -> MetricReading {
        MetricReading::parse_json(raw)
    }

    /// Aggregates one tick's GPU and CPU rows into a [`FleetTick`] using the
    /// single MIG deduplication and metric parsing engine.
    #[must_use]
    pub(crate) fn aggregate_fleet_tick(gpu_rows: &[Self], cpu_rows: &[CpuSampleRow]) -> FleetTick {
        FleetTick::from_rows(gpu_rows, cpu_rows)
    }

    /// Decodes one JSONL line from `gpu.jsonl`, accepting both quoted strings
    /// and numeric JSON fields uniformly.
    #[must_use]
    pub(crate) fn from_json_line(line: &str) -> Option<Self> {
        let trimmed = line.trim();
        (!trimmed.is_empty())
            .then(|| serde_json::from_str::<Self>(trimmed).ok())
            .flatten()
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct GpuProcessSampleRow {
    #[allow(dead_code)]
    pub(super) sampled_at: String,
    #[serde(default)]
    pub(super) node: Option<String>,
    #[serde(default)]
    pub(super) rank: Option<String>,
    #[serde(default)]
    pub(super) local_rank: Option<String>,
    #[serde(default)]
    pub(super) service: Option<String>,
    #[serde(default)]
    pub(super) collector: Option<String>,
    pub(super) gpu_uuid: Option<String>,
    pub(super) pid: Option<String>,
    pub(super) process_name: Option<String>,
    pub(super) used_memory_mib: Option<String>,
    /// Raw `/proc/<pid>/cgroup` content captured live by the sampler with
    /// newlines condensed to `;`. Parsed here (not in the job) so the cgroup
    /// v1/v2 layouts stay unit-testable against fixtures.
    #[serde(default)]
    pub(super) cgroup: Option<String>,
    /// `SLURM_PROCID` read live from `/proc/<pid>/environ`, if readable.
    #[serde(default)]
    pub(super) slurm_procid: Option<String>,
    /// `SLURM_LOCALID` read live from `/proc/<pid>/environ`, if readable.
    #[serde(default)]
    pub(super) slurm_localid: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CpuSampleRow {
    #[serde(default)]
    pub(crate) sampled_at: Option<String>,
    #[serde(default)]
    pub(crate) node: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_metric_f64")]
    pub(crate) cpu_util_pct: Option<f64>,
    #[serde(default)]
    pub(crate) core_count: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_opt_metric_f64")]
    pub(super) loadavg_1m: Option<f64>,
}

impl CpuSampleRow {
    /// Decodes one JSONL line from `cpu.jsonl`, accepting numeric or string
    /// metric values uniformly.
    #[must_use]
    pub(crate) fn from_json_line(line: &str) -> Option<Self> {
        let trimmed = line.trim();
        (!trimmed.is_empty())
            .then(|| serde_json::from_str::<Self>(trimmed).ok())
            .flatten()
    }
}

/// One parse of the sampler data for a selected attempt. Keep the original
/// rows so integrations can use samples on both sides of a display window.
#[derive(Debug, Default)]
pub(crate) struct RecordedTelemetry {
    pub(super) meta: Option<SamplerMetaFile>,
    pub(super) meta_error: Option<String>,
    pub(crate) gpu_rows: Vec<GpuDeviceSampleRow>,
    pub(crate) cpu_rows: Vec<CpuSampleRow>,
    pub(crate) coverage_events: Vec<CoverageEvent>,
    /// Full-history readers and the watch worker also consume step metrics.
    /// Fleet status can defer them unless the watchdog needs memory evidence.
    pub(super) slurm: Option<RecordedSlurm>,
    pub(super) skipped_gpu: usize,
    pub(super) skipped_cpu: usize,
    pub(super) skipped_coverage: usize,
    /// Sticky degraded counts and earliest reason preserved across rolling
    /// `coverage_events` eviction in live incremental watch mode.
    pub(super) evicted_degraded_coverage: BTreeMap<String, (u64, Option<String>)>,
}

impl RecordedTelemetry {
    pub(super) fn load(metrics_dir: &Path, boundary: Option<&Path>) -> Self {
        let path = MetricsFile::Meta.path_in(metrics_dir);
        let mut data = Self::default();
        if is_regular_file_within_boundary(&path, boundary) {
            match read_json(&path) {
                Ok(meta) => data.meta = Some(meta),
                Err(error) => {
                    data.meta_error = Some(format!(
                        "failed to parse metrics sampler metadata at {}: {error}",
                        path.display()
                    ))
                }
            }
        }
        (data.gpu_rows, data.skipped_gpu) = read_telemetry_jsonl(
            &MetricsCollector::Gpu.metrics_file().path_in(metrics_dir),
            boundary,
        );
        compact_historical_gpu_rows(&mut data.gpu_rows);
        data.gpu_rows.shrink_to_fit();
        (data.cpu_rows, data.skipped_cpu) = read_telemetry_jsonl(
            &MetricsCollector::Cpu.metrics_file().path_in(metrics_dir),
            boundary,
        );
        data.cpu_rows.shrink_to_fit();
        (data.coverage_events, data.skipped_coverage) =
            read_telemetry_jsonl(&MetricsFile::Coverage.path_in(metrics_dir), boundary);
        data.coverage_events.shrink_to_fit();
        let (mut rows, skipped) = read_telemetry_jsonl(
            &MetricsCollector::Slurm.metrics_file().path_in(metrics_dir),
            boundary,
        );
        rows.shrink_to_fit();
        data.slurm = Some(RecordedSlurm { rows, skipped });
        data.with_coverage()
    }

    /// Decodes `meta.json`, `gpu.jsonl`, `cpu.jsonl`, `coverage.jsonl`, and
    /// `slurm.jsonl` directly from in-memory byte slices using the exact same
    /// line-skipping, historical compaction, and coverage reconciliation rules
    /// as [`Self::load`].
    #[cfg(any(test, feature = "fuzzing"))]
    pub(super) fn from_in_memory_bytes(
        meta: &[u8],
        gpu: &[u8],
        cpu: &[u8],
        coverage: &[u8],
        slurm: &[u8],
    ) -> Self {
        let mut data = Self::default();
        if !meta.iter().all(u8::is_ascii_whitespace) {
            match serde_json::from_slice::<SamplerMetaFile>(meta) {
                Ok(parsed) => data.meta = Some(parsed),
                Err(error) => {
                    data.meta_error = Some(format!(
                        "failed to parse metrics sampler metadata in memory: {error}"
                    ));
                }
            }
        }
        (data.gpu_rows, data.skipped_gpu) = parse_telemetry_jsonl_bytes(gpu);
        compact_historical_gpu_rows(&mut data.gpu_rows);
        (data.cpu_rows, data.skipped_cpu) = parse_telemetry_jsonl_bytes(cpu);
        (data.coverage_events, data.skipped_coverage) = parse_telemetry_jsonl_bytes(coverage);
        let (rows, skipped) = parse_telemetry_jsonl_bytes(slurm);
        data.slurm = Some(RecordedSlurm { rows, skipped });
        data.with_coverage()
    }

    /// Creates an empty incremental telemetry buffer for live `watch` polling
    /// (`PERF-09`), avoiding per-refresh full-file tail re-reads.
    pub(crate) fn new_incremental() -> Self {
        Self {
            slurm: Some(RecordedSlurm::default()),
            ..Self::default()
        }
    }

    /// Resets all accumulated rows and metadata (called on file truncation,
    /// rotation, or requeue attempt switches).
    pub(crate) fn reset_incremental(&mut self) {
        self.meta = None;
        self.meta_error = None;
        self.gpu_rows.clear();
        self.cpu_rows.clear();
        self.coverage_events.clear();
        self.slurm = Some(RecordedSlurm::default());
        self.skipped_gpu = 0;
        self.skipped_cpu = 0;
        self.skipped_coverage = 0;
        self.evicted_degraded_coverage.clear();
    }

    /// Updates cached `meta.json` from freshly read bytes and reconciles
    /// sticky coverage from accumulated (plus evicted) coverage events.
    pub(crate) fn update_meta_json(&mut self, path: &Path, raw: &str) {
        match serde_json::from_str::<SamplerMetaFile>(raw) {
            Ok(mut meta) => {
                apply_sticky_and_retained_coverage(
                    &mut meta.collectors,
                    &self.coverage_events,
                    &self.evicted_degraded_coverage,
                );
                self.meta = Some(meta);
                self.meta_error = None;
            }
            Err(error) => {
                self.meta = None;
                self.meta_error = Some(format!(
                    "failed to parse metrics sampler metadata at {}: {error}",
                    path.display()
                ));
            }
        }
    }

    /// Clears cached `meta.json` when the file is absent.
    pub(crate) fn clear_meta(&mut self) {
        self.meta = None;
        self.meta_error = None;
    }

    /// Sampler interval from `meta.json`, or `5` seconds when absent.
    #[must_use]
    pub(crate) fn interval_seconds_or_default(&self) -> u64 {
        self.meta
            .as_ref()
            .map(|meta| meta.interval_seconds.max(1))
            .unwrap_or(5)
    }

    /// True once `meta.json` has been loaded into the incremental buffer.
    #[must_use]
    pub(crate) fn has_meta(&self) -> bool {
        self.meta.is_some()
    }

    /// Appends newly tailed JSONL lines into the rolling incremental buffer
    /// and evicts stale rows older than `retention_cutoff_unix` while always
    /// retaining the newest timestamp group of each stream (`PERF-09`).
    pub(crate) fn append_incremental_lines(
        &mut self,
        gpu_lines: &[String],
        cpu_lines: &[String],
        coverage_lines: &[String],
        slurm_lines: &[String],
        retention_cutoff_unix: Option<u64>,
    ) {
        for line in gpu_lines {
            append_telemetry_row(line, &mut self.gpu_rows, &mut self.skipped_gpu);
        }
        for line in cpu_lines {
            append_telemetry_row(line, &mut self.cpu_rows, &mut self.skipped_cpu);
        }
        let prev_cov_len = self.coverage_events.len();
        for line in coverage_lines {
            append_telemetry_row(line, &mut self.coverage_events, &mut self.skipped_coverage);
        }
        let slurm = self.slurm.get_or_insert_with(RecordedSlurm::default);
        for line in slurm_lines {
            append_telemetry_row(line, &mut slurm.rows, &mut slurm.skipped);
        }

        if let Some(meta) = self.meta.as_mut()
            && self.coverage_events.len() > prev_cov_len
        {
            apply_sticky_and_retained_coverage(
                &mut meta.collectors,
                &self.coverage_events,
                &self.evicted_degraded_coverage,
            );
        }

        if let Some(cutoff) = retention_cutoff_unix {
            prune_rows_before_cutoff(&mut self.gpu_rows, cutoff, |r| Some(r.sampled_at.as_str()));
            prune_rows_before_cutoff(&mut self.cpu_rows, cutoff, |r| r.sampled_at.as_deref());
            if let Some(slurm) = self.slurm.as_mut() {
                prune_rows_before_cutoff(&mut slurm.rows, cutoff, |r| Some(r.sampled_at.as_str()));
            }
            if let Some(latest_ts) = self.coverage_events.last().map(|e| e.ts) {
                let effective_cutoff = cutoff.min(latest_ts);
                let drop_count = self
                    .coverage_events
                    .iter()
                    .take_while(|e| e.ts < effective_cutoff)
                    .count();
                if drop_count > 0 {
                    for evicted in self.coverage_events.drain(..drop_count) {
                        if coverage_event_is_incomplete(&evicted) {
                            let entry = self
                                .evicted_degraded_coverage
                                .entry(evicted.collector)
                                .or_insert((0, None));
                            entry.0 = entry.0.saturating_add(1);
                            if entry.1.is_none()
                                && let Some(reason) = evicted
                                    .reason
                                    .as_deref()
                                    .map(str::trim)
                                    .filter(|r| !r.is_empty())
                            {
                                entry.1 = Some(reason.to_string());
                            }
                        }
                    }
                }
            }
        }
        compact_historical_gpu_rows(&mut self.gpu_rows);
    }

    /// Decode the bounded lines of a fleet poll with the same rules as full history.
    pub(super) fn from_lines(
        meta: Option<SamplerMetaFile>,
        gpu: &[String],
        cpu: &[String],
        coverage: &[String],
    ) -> Self {
        let mut data = Self {
            meta,
            ..Self::default()
        };
        for line in gpu {
            append_telemetry_row(line, &mut data.gpu_rows, &mut data.skipped_gpu);
        }
        for line in cpu {
            append_telemetry_row(line, &mut data.cpu_rows, &mut data.skipped_cpu);
        }
        for line in coverage {
            append_telemetry_row(line, &mut data.coverage_events, &mut data.skipped_coverage);
        }
        data.with_coverage()
    }

    /// Sampler wire protocol version from `meta.json` (`None` for legacy files).
    #[must_use]
    pub(crate) fn sampler_protocol(&self) -> Option<u32> {
        self.meta.as_ref().and_then(|meta| meta.sampler_protocol)
    }

    /// Returns a warning note when `meta.json` declares a protocol version
    /// newer than [`CURRENT_SAMPLER_PROTOCOL`].
    #[must_use]
    pub(crate) fn protocol_version_warning(&self) -> Option<String> {
        let version = self.sampler_protocol()?;
        (version > CURRENT_SAMPLER_PROTOCOL).then(|| {
            format!(
                "metrics sampler protocol version {version} is newer than supported version {CURRENT_SAMPLER_PROTOCOL}; some fields may not be recognized"
            )
        })
    }

    /// Total host core count across distinct nodes seen in `cpu.jsonl` (`ANA-10`).
    #[must_use]
    pub(crate) fn node_core_count(&self) -> Option<u64> {
        let mut by_node: BTreeMap<&str, u64> = BTreeMap::new();
        for row in &self.cpu_rows {
            if let Some(cores) = row.core_count.filter(|&c| c > 0) {
                let node = row.node.as_deref().unwrap_or_default();
                by_node
                    .entry(node)
                    .and_modify(|existing| *existing = (*existing).max(cores))
                    .or_insert(cores);
            }
        }
        (!by_node.is_empty()).then(|| by_node.values().sum())
    }

    /// Highest concurrent per-tick sum of Slurm step RSS peaks from already-loaded
    /// `slurm.jsonl` rows (optionally restricted to `window`).
    #[must_use]
    pub(crate) fn slurm_peak_rss(&self, window: Option<(u64, u64)>) -> Option<SlurmPeakRss> {
        let slurm = self.slurm.as_ref()?;
        peak_rss_from_slurm_rows(&slurm.rows, window)
    }

    /// Total Slurm step CPU seconds recorded in `slurm.jsonl` (optionally
    /// clipped to `window`) (`ANA-10`).
    #[must_use]
    pub(crate) fn total_step_cpu_seconds(&self, window: Option<(u64, u64)>) -> Option<f64> {
        let slurm = self.slurm.as_ref()?;
        total_slurm_step_cpu_seconds(&slurm.rows, window)
    }

    /// Resolves requested CPU cores for the job from recorded `AllocTRES` or
    /// the config snapshot (`ANA-10`).
    #[must_use]
    pub(crate) fn resolve_requested_cpus(&self, snapshot_yaml: Option<&str>) -> Option<u64> {
        let rows = self
            .slurm
            .as_ref()
            .map_or(&[][..], |slurm| slurm.rows.as_slice());
        resolve_requested_cpus(rows, snapshot_yaml)
    }

    fn with_coverage(mut self) -> Self {
        if let Some(meta) = self.meta.as_mut() {
            reconcile_coverage_with_events(&mut meta.collectors, &self.coverage_events);
        }
        self
    }

    pub(super) fn reconciled_collectors(&self) -> Vec<CollectorStatus> {
        self.meta
            .as_ref()
            .map(|meta| meta.collectors.clone())
            .unwrap_or_default()
    }

    /// Only actual collector metadata can determine this fraction. A status
    /// view may add a placeholder for a legacy collector with unknown scope.
    pub(crate) fn legacy_coverage_fraction(&self, has_gpu_util: bool) -> Option<f64> {
        let preferred = if has_gpu_util {
            MetricsCollector::Gpu
        } else {
            MetricsCollector::Cpu
        };
        let coverage = self
            .meta
            .as_ref()?
            .collectors
            .iter()
            .find(|collector| collector.collector_kind() == Some(preferred))?
            .coverage
            .as_ref()?;
        Some((coverage.observed_nodes as f64 / coverage.expected_nodes.max(1) as f64).min(1.0))
    }

    pub(super) fn latest_timestamp(&self) -> Option<u64> {
        self.coverage_events
            .iter()
            .map(|event| event.ts)
            .chain(
                self.gpu_rows
                    .iter()
                    .filter_map(|row| parse_rfc3339_utc_unix(&row.sampled_at)),
            )
            .chain(
                self.cpu_rows
                    .iter()
                    .filter_map(|row| parse_rfc3339_utc_unix(row.sampled_at.as_deref()?)),
            )
            .chain(
                self.slurm
                    .iter()
                    .flat_map(|data| &data.rows)
                    .filter_map(|row| parse_rfc3339_utc_unix(&row.sampled_at)),
            )
            .chain(
                self.meta
                    .iter()
                    .flat_map(|meta| &meta.collectors)
                    .filter_map(|collector| {
                        parse_rfc3339_utc_unix(collector.last_sampled_at.as_deref()?)
                    }),
            )
            .max()
    }

    pub(super) fn skipped(&self) -> usize {
        self.skipped_gpu + self.skipped_cpu + self.skipped_coverage
    }
}

#[derive(Debug, Default)]
pub(super) struct RecordedSlurm {
    pub(super) rows: Vec<SlurmSampleRow>,
    pub(super) skipped: usize,
}

impl RecordedSlurm {
    pub(super) fn from_lines(lines: &[String]) -> Self {
        let mut data = Self::default();
        for line in lines {
            append_telemetry_row(line, &mut data.rows, &mut data.skipped);
        }
        data
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct SlurmSampleRow {
    pub(super) sampled_at: String,
    pub(super) step_id: Option<String>,
    pub(super) ntasks: Option<String>,
    pub(super) ave_cpu: Option<String>,
    pub(super) ave_rss: Option<String>,
    pub(super) max_rss: Option<String>,
    pub(super) alloc_tres: Option<String>,
    pub(super) tres_usage_in_ave: Option<String>,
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
pub(crate) fn peak_rss_from_slurm_rows(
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

fn scan_slurm_jsonl_peak_rss_with_limits(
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

/// Reads only sampler metadata to summarize coverage for a tracked job.
#[must_use]
pub fn load_collector_coverage_summaries(
    record: &SubmissionRecord,
    expected_nodes: u32,
) -> Vec<CollectorCoverageSummary> {
    load_collector_coverage_summaries_bounded(record, expected_nodes, None)
}

/// Reads sampler metadata bounded by an optional canonical archive boundary and
/// reconciles sticky degradation from `coverage.jsonl` unless `meta.json`
/// already carries up-to-date sticky coverage counters (`PERF-09`).
#[must_use]
pub(crate) fn load_collector_coverage_summaries_bounded(
    record: &SubmissionRecord,
    expected_nodes: u32,
    archive_boundary: Option<&Path>,
) -> Vec<CollectorCoverageSummary> {
    let metrics_dir = metrics_dir_for_record_bounded(record, archive_boundary);
    let meta_path = MetricsFile::Meta.path_in(&metrics_dir);
    if !is_regular_file_within_boundary(&meta_path, archive_boundary) {
        return Vec::new();
    }
    let Ok(mut meta) = read_json::<SamplerMetaFile>(&meta_path) else {
        return Vec::new();
    };
    let coverage_path = MetricsFile::Coverage.path_in(&metrics_dir);
    if !coverage_summary_is_current(&meta, &meta_path, &coverage_path) {
        let events = load_coverage_events_bounded(record, archive_boundary);
        reconcile_coverage_with_events(&mut meta.collectors, &events);
    }
    collector_coverage_summaries(&meta.collectors, expected_nodes)
}

fn apply_sticky_and_retained_coverage(
    collectors: &mut [CollectorStatus],
    retained_events: &[CoverageEvent],
    evicted_sticky: &BTreeMap<String, (u64, Option<String>)>,
) {
    reconcile_coverage_with_events(collectors, retained_events);
    if evicted_sticky.is_empty() {
        return;
    }
    let mut retained_degraded_counts: BTreeMap<&str, u64> = BTreeMap::new();
    for ev in retained_events {
        if coverage_event_is_incomplete(ev) {
            *retained_degraded_counts
                .entry(ev.collector.as_str())
                .or_insert(0) += 1;
        }
    }
    for collector in collectors.iter_mut() {
        let Some((evicted_ticks, evicted_reason)) = evicted_sticky.get(&collector.name) else {
            continue;
        };
        if *evicted_ticks == 0 {
            continue;
        }
        let retained_ticks = retained_degraded_counts
            .get(collector.name.as_str())
            .copied()
            .unwrap_or(0);
        let total_ticks = evicted_ticks.saturating_add(retained_ticks);
        let cov = collector.coverage.get_or_insert(CollectorCoverage {
            scope: CollectorCoverageScope::Unknown,
            expected_nodes: 1,
            observed_nodes: 0,
            degraded: true,
            currently_degraded: Some(false),
            degraded_ticks: Some(total_ticks),
            reason: None,
        });
        cov.degraded = true;
        cov.degraded_ticks = Some(cov.degraded_ticks.unwrap_or(0).max(total_ticks));
        if cov.reason.as_deref().is_none_or(|r| r.trim().is_empty()) {
            cov.reason = evicted_reason
                .clone()
                .or_else(|| Some("interruption recorded without a reason".to_string()));
        }
    }
}

/// Drops snapshot-only string fields on historical GPU rows (all rows strictly
/// before the newest `sampled_at` group) to cut peak telemetry RAM (`PERF-08`).
/// Every rollup, pattern detector, integrator, and chart reads only the fields
/// retained here; `stats` reads snapshot-only fields solely from the last tick.
fn compact_historical_gpu_rows(rows: &mut [GpuDeviceSampleRow]) {
    let Some(latest_ts) = rows.last().map(|r| r.sampled_at.clone()) else {
        return;
    };
    let keep_from = rows
        .iter()
        .rposition(|r| r.sampled_at != latest_ts)
        .map_or(0, |idx| idx + 1);
    for row in &mut rows[..keep_from] {
        row.rank = None;
        row.local_rank = None;
        row.service = None;
        row.collector = None;
        row.vendor = None;
        row.mig_gi_id = None;
        row.mig_ci_id = None;
        row.utilization_memory = None;
        row.temperature_c = None;
    }
}

fn prune_rows_before_cutoff<T>(
    rows: &mut Vec<T>,
    cutoff_unix: u64,
    sampled_at: impl Fn(&T) -> Option<&str>,
) {
    let Some(latest_str) = rows.iter().rev().find_map(&sampled_at).map(str::to_string) else {
        return;
    };
    let keep_from = rows
        .iter()
        .rposition(|row| sampled_at(row) != Some(latest_str.as_str()))
        .map_or(0, |idx| idx + 1);
    let mut drop_count = 0usize;
    for row in &rows[..keep_from] {
        if sampled_at(row)
            .and_then(parse_rfc3339_utc_unix)
            .is_some_and(|ts| ts < cutoff_unix)
        {
            drop_count += 1;
        } else {
            break;
        }
    }
    if drop_count > 0 {
        rows.drain(..drop_count);
    }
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

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{
        CURRENT_SAMPLER_PROTOCOL, CpuSampleRow, DeviceKind, FleetTick, GpuDeviceSampleRow,
        GpuProcessSampleRow, MetricReading, RecordedTelemetry, SamplerMetaFile, SlurmSampleRow,
        parse_slurm_cpu_seconds, requested_cpus_from_snapshot, slurm_job_cpu_utilization_series,
        total_slurm_step_cpu_seconds,
    };

    #[test]
    fn sampler_wire_rows_preserve_required_and_optional_fields() {
        let meta = serde_json::from_str::<SamplerMetaFile>(
            r#"{
                "interval_seconds": 15,
                "collectors": [{
                    "name": "gpu",
                    "enabled": true,
                    "available": true,
                    "note": null,
                    "last_sampled_at": "2026-08-12T12:00:00Z"
                }]
            }"#,
        )
        .expect("sampler metadata should deserialize");
        assert_eq!(meta.sampler_protocol, None);
        assert_eq!(meta.protocol_version_warning(), None);
        assert_eq!(meta.interval_seconds, 15);
        assert_eq!(meta.collectors.len(), 1);
        assert_eq!(meta.collectors[0].name, "gpu");

        let v1_meta = serde_json::from_str::<SamplerMetaFile>(
            r#"{"sampler_protocol": 1, "interval_seconds": 5, "collectors": []}"#,
        )
        .expect("v1 meta");
        assert_eq!(v1_meta.sampler_protocol, Some(CURRENT_SAMPLER_PROTOCOL));
        assert_eq!(v1_meta.protocol_version_warning(), None);

        let future_meta = serde_json::from_str::<SamplerMetaFile>(
            r#"{"sampler_protocol": 2, "interval_seconds": 5, "collectors": []}"#,
        )
        .expect("future meta");
        assert_eq!(future_meta.sampler_protocol, Some(2));
        let warning = future_meta
            .protocol_version_warning()
            .expect("warning for newer protocol");
        assert!(warning.contains("version 2") && warning.contains("supported version 1"));

        let gpu = serde_json::from_str::<GpuDeviceSampleRow>(
            r#"{"sampled_at":"2026-08-12T12:00:00Z","node":"n1","uuid":"GPU-1"}"#,
        )
        .expect("GPU device row should deserialize");
        assert_eq!(gpu.sampled_at, "2026-08-12T12:00:00Z");
        assert_eq!(gpu.node.as_deref(), Some("n1"));
        assert_eq!(gpu.uuid.as_deref(), Some("GPU-1"));

        let process = serde_json::from_str::<GpuProcessSampleRow>(
            r#"{"sampled_at":"2026-08-12T12:00:00Z","pid":"42","cgroup":"0::/job"}"#,
        )
        .expect("GPU process row should deserialize");
        assert_eq!(process.pid.as_deref(), Some("42"));
        assert_eq!(process.cgroup.as_deref(), Some("0::/job"));

        let cpu = serde_json::from_str::<CpuSampleRow>(
            r#"{"node":"n1","cpu_util_pct":37.5,"core_count":8,"loadavg_1m":2.5}"#,
        )
        .expect("CPU row should deserialize");
        assert_eq!(cpu.node.as_deref(), Some("n1"));
        assert_eq!(cpu.cpu_util_pct, Some(37.5));

        let slurm = serde_json::from_str::<SlurmSampleRow>(
            r#"{"sampled_at":"2026-08-12T12:00:00Z","step_id":"42.0","ntasks":"8"}"#,
        )
        .expect("Slurm row should deserialize");
        assert_eq!(slurm.step_id.as_deref(), Some("42.0"));
        assert_eq!(slurm.ntasks.as_deref(), Some("8"));
    }

    #[test]
    fn sampler_wire_rows_keep_current_missing_field_semantics() {
        let gpu =
            serde_json::from_str::<GpuDeviceSampleRow>(r#"{"sampled_at":"2026-08-12T12:00:00Z"}"#)
                .expect("optional GPU fields should default to null");
        assert!(gpu.node.is_none());
        assert!(gpu.uuid.is_none());

        let process =
            serde_json::from_str::<GpuProcessSampleRow>(r#"{"sampled_at":"2026-08-12T12:00:00Z"}"#)
                .expect("optional GPU process fields should default to null");
        assert!(process.pid.is_none());
        assert!(process.cgroup.is_none());

        let cpu = serde_json::from_str::<CpuSampleRow>("{}")
            .expect("all CPU fields should default to null");
        assert!(cpu.node.is_none());
        assert!(cpu.cpu_util_pct.is_none());

        assert!(serde_json::from_str::<GpuDeviceSampleRow>("{}").is_err());
        assert!(serde_json::from_str::<GpuProcessSampleRow>("{}").is_err());
        assert!(serde_json::from_str::<SlurmSampleRow>("{}").is_err());
        assert!(serde_json::from_str::<SamplerMetaFile>(r#"{"collectors":[]}"#).is_err());
    }

    #[test]
    fn metric_reading_parses_numbers_units_sentinels_and_missing_uniformly() {
        assert_eq!(
            MetricReading::parse_str(Some("85")),
            MetricReading::Value(85.0)
        );
        assert_eq!(
            MetricReading::parse_str(Some("88.5 %")),
            MetricReading::Value(88.5)
        );
        assert_eq!(
            MetricReading::parse_str(Some("4096 MiB")),
            MetricReading::Value(4096.0)
        );
        assert_eq!(
            MetricReading::parse_str(Some("185.5 W")),
            MetricReading::Value(185.5)
        );
        assert_eq!(
            MetricReading::parse_str(Some("n/a")),
            MetricReading::NotAvailable
        );
        assert_eq!(
            MetricReading::parse_str(Some("[N/A]")),
            MetricReading::NotAvailable
        );
        assert_eq!(
            MetricReading::parse_str(Some("[Not Supported]")),
            MetricReading::NotAvailable
        );
        assert!(MetricReading::parse_str(Some("N/A")).is_not_available());
        assert!(MetricReading::parse_str(None).is_missing());
        assert!(MetricReading::parse_str(Some("")).is_missing());
        assert!(MetricReading::parse_str(Some("NaN")).is_missing());
        assert_eq!(MetricReading::parse_str(Some("-5")).value(), Some(-5.0));
        assert_eq!(MetricReading::parse_str(Some("-5")).non_negative(), None);
        assert_eq!(
            MetricReading::parse_str(Some("4096 MiB")).as_u64_rounded(),
            Some(4096)
        );

        assert_eq!(
            MetricReading::parse_json(Some(&serde_json::json!(60))),
            MetricReading::Value(60.0)
        );
        assert_eq!(
            MetricReading::parse_json(Some(&serde_json::json!("4096 MiB"))),
            MetricReading::Value(4096.0)
        );
        assert_eq!(
            MetricReading::parse_json(Some(&serde_json::json!("[N/A]"))),
            MetricReading::NotAvailable
        );
        assert_eq!(
            MetricReading::parse_json(Some(&serde_json::Value::Null)),
            MetricReading::Missing
        );

        // Numeric JSON fields decode seamlessly into GpuDeviceSampleRow and CpuSampleRow.
        let numeric_gpu = GpuDeviceSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:05Z","node":"n0","utilization_gpu":60,"memory_used_mib":"4096 MiB","power_draw_w":185.5}"#,
        )
        .expect("numeric gpu row");
        assert_eq!(
            numeric_gpu.utilization_gpu_reading(),
            MetricReading::Value(60.0)
        );
        assert_eq!(
            numeric_gpu.memory_used_mib_reading(),
            MetricReading::Value(4096.0)
        );
        assert_eq!(
            numeric_gpu.power_draw_w_reading(),
            MetricReading::Value(185.5)
        );
        let string_cpu = CpuSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:05Z","node":"n0","cpu_util_pct":"42.5 %"}"#,
        )
        .expect("string cpu row");
        assert_eq!(string_cpu.cpu_util_pct, Some(42.5));
    }

    #[test]
    fn fleet_tick_deduplicates_mig_parents_and_keeps_board_power_physical() {
        assert_eq!(DeviceKind::from_raw(Some("mig")), DeviceKind::Mig);
        assert_eq!(DeviceKind::from_raw(Some("physical")), DeviceKind::Physical);
        assert_eq!(DeviceKind::from_raw(None), DeviceKind::Physical);

        let parent = GpuDeviceSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n0","device_kind":"physical","uuid":"GPU-P","utilization_gpu":"40","memory_used_mib":"10000 MiB","memory_total_mib":"81920 MiB","power_draw_w":"200 W","power_limit_w":"400 W"}"#,
        )
        .unwrap();
        let slice = GpuDeviceSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n0","device_kind":"mig","parent_uuid":"GPU-P","uuid":"MIG-1","utilization_gpu":"80 %","memory_used_mib":"4096 MiB","memory_total_mib":"40960 MiB","power_draw_w":"200 W","power_limit_w":"400 W"}"#,
        )
        .unwrap();
        let plain = GpuDeviceSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n1","device_kind":"physical","uuid":"GPU-2","utilization_gpu":"20","memory_used_mib":"1024","memory_total_mib":"40960","power_draw_w":"100","power_limit_w":"300"}"#,
        )
        .unwrap();

        let tick = FleetTick::from_gpu_rows(&[parent, slice, plain]);
        assert_eq!(tick.compute_device_count, 2);
        assert_eq!(tick.gpu_util_mean_pct(), Some(50.0));
        assert_eq!(tick.gpu_util_min_pct(), Some(20.0));
        assert_eq!(tick.gpu_util_max_pct(), Some(80.0));
        assert_eq!(tick.vram_used_mib, Some(5120.0));
        assert_eq!(tick.vram_total_mib, Some(81920.0));
        assert_eq!(tick.power_draw_w, Some(300.0));
        assert_eq!(tick.power_limit_w, Some(700.0));
        assert_eq!(tick.observed_node_count(), 2);
    }

    #[test]
    fn slurm_job_cpu_parser_and_series_compute_busy_cores_against_requested_cpus() {
        assert_eq!(parse_slurm_cpu_seconds("00:00:55"), Some(55.0));
        assert_eq!(parse_slurm_cpu_seconds("01:02:03.500"), Some(3723.5));
        assert_eq!(parse_slurm_cpu_seconds("1-00:00:10"), Some(86_410.0));
        assert_eq!(parse_slurm_cpu_seconds("05:30"), Some(330.0));
        assert_eq!(parse_slurm_cpu_seconds("N/A"), None);

        let snap = "slurm:\n  cpus_per_task: 4\nservices:\n  app:\n    image: alpine:3.20\n";
        assert_eq!(requested_cpus_from_snapshot(snap), Some(4));

        // 1 of 4 requested cores running at 100% -> 25% job CPU utilization.
        let rows = vec![
            SlurmSampleRow {
                sampled_at: "2026-12-01T10:00:00Z".into(),
                step_id: Some("100.0".into()),
                ntasks: Some("1".into()),
                ave_cpu: Some("00:00:10".into()),
                ave_rss: None,
                max_rss: None,
                alloc_tres: None,
                tres_usage_in_ave: None,
            },
            SlurmSampleRow {
                sampled_at: "2026-12-01T10:00:10Z".into(),
                step_id: Some("100.0".into()),
                ntasks: Some("1".into()),
                ave_cpu: Some("00:00:20".into()),
                ave_rss: None,
                max_rss: None,
                alloc_tres: None,
                tres_usage_in_ave: None,
            },
        ];
        let series = slurm_job_cpu_utilization_series(&rows, 4);
        assert_eq!(series.get("2026-12-01T10:00:10Z"), Some(&25.0));
        assert_eq!(total_slurm_step_cpu_seconds(&rows, None), Some(20.0));
    }

    #[test]
    fn coverage_summary_complete_flag_skips_coverage_jsonl_and_compacts_historical_gpu_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let meta_path = dir.path().join("meta.json");
        let cov_path = dir.path().join("coverage.jsonl");
        std::fs::write(&cov_path, "{\"ts\":100,\"collector\":\"gpu\"}\n").expect("cov");
        // Write meta.json after coverage.jsonl so its mtime is >= coverage.jsonl.
        std::fs::write(
            &meta_path,
            r#"{
                "sampler_protocol": 1,
                "interval_seconds": 5,
                "coverage_summary_complete": true,
                "collectors": [{"name":"gpu","enabled":true,"available":true}]
            }"#,
        )
        .expect("meta");
        let meta: SamplerMetaFile =
            serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap())
                .expect("parse meta");
        assert!(super::coverage_summary_is_current(
            &meta, &meta_path, &cov_path
        ));

        // Legacy meta without `coverage_summary_complete` always falls back to reading coverage.jsonl.
        let legacy: SamplerMetaFile = serde_json::from_str(
            r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .expect("legacy meta");
        assert!(!super::coverage_summary_is_current(
            &legacy, &meta_path, &cov_path
        ));

        // Historical GPU row compaction clears snapshot-only fields on earlier ticks
        // while keeping the latest tick's full metadata intact.
        let mut rows: Vec<GpuDeviceSampleRow> = vec![
            serde_json::from_str(
                r#"{"sampled_at":"2026-01-01T00:00:00Z","node":"n1","uuid":"GPU-1","collector":"nvidia-smi","vendor":"nvidia","temperature_c":"55","utilization_gpu":"80","power_draw_w":"200"}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"2026-01-01T00:00:05Z","node":"n1","uuid":"GPU-1","collector":"nvidia-smi","vendor":"nvidia","temperature_c":"60","utilization_gpu":"90","power_draw_w":"220"}"#,
            )
            .unwrap(),
        ];
        super::compact_historical_gpu_rows(&mut rows);
        assert!(rows[0].temperature_c.is_none());
        assert!(rows[0].vendor.is_none());
        assert_eq!(rows[0].utilization_gpu.as_deref(), Some("80"));
        assert_eq!(rows[0].power_draw_w.as_deref(), Some("200"));
        assert_eq!(rows[1].temperature_c.as_deref(), Some("60"));
        assert_eq!(rows[1].vendor.as_deref(), Some("nvidia"));
    }

    #[test]
    fn coverage_summary_is_current_checks_coverage_bytes_even_when_mtime_matches() {
        let dir = tempfile::tempdir().expect("tempdir");
        let meta_path = dir.path().join("meta.json");
        let cov_path = dir.path().join("coverage.jsonl");
        let initial = "{\"ts\":100,\"collector\":\"gpu\"}\n";
        std::fs::write(&cov_path, initial).expect("cov");
        let expected_len = initial.len() as u64;
        std::fs::write(
            &meta_path,
            format!(
                r#"{{"sampler_protocol":1,"interval_seconds":5,"coverage_summary_complete":true,"coverage_bytes":{expected_len},"collectors":[{{"name":"gpu","enabled":true,"available":true}}]}}"#
            ),
        )
        .expect("meta");
        let meta: SamplerMetaFile =
            serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap()).expect("meta");
        assert!(super::coverage_summary_is_current(
            &meta, &meta_path, &cov_path
        ));

        // Append a same-second line so file length grows while coarse mtime may stay equal.
        std::fs::write(
            &cov_path,
            format!("{initial}{{\"ts\":105,\"collector\":\"gpu\",\"degraded\":true}}\n"),
        )
        .expect("append cov");
        assert!(
            !super::coverage_summary_is_current(&meta, &meta_path, &cov_path),
            "byte-length mismatch must invalidate cached summary even within the same mtime tick"
        );
    }

    #[test]
    fn append_incremental_lines_uses_full_retained_events_and_preserves_sticky_degraded_across_eviction()
     {
        let mut telemetry = RecordedTelemetry::new_incremental();
        let clean_meta = r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}}]}"#;
        telemetry.update_meta_json(Path::new("meta.json"), clean_meta);

        // Tick 1: degraded.
        telemetry.append_incremental_lines(
            &[],
            &[],
            &[r#"{"ts":100,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":1,"degraded":true,"reason":"node02 timeout"}"#.to_string()],
            &[],
            None,
        );
        let cov = telemetry.reconciled_collectors()[0]
            .coverage
            .clone()
            .expect("cov");
        assert!(cov.degraded);
        assert_eq!(cov.currently_degraded, Some(true));

        // Tick 2: single clean tick must NOT clear `currently_degraded` yet (needs 3 consecutive clean ticks).
        telemetry.append_incremental_lines(
            &[],
            &[],
            &[r#"{"ts":105,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}"#.to_string()],
            &[],
            None,
        );
        let cov = telemetry.reconciled_collectors()[0]
            .coverage
            .clone()
            .expect("cov");
        assert_eq!(
            cov.currently_degraded,
            Some(true),
            "single clean tick must not clear currently_degraded prematurely"
        );

        // Ticks 3 & 4: clean -> now 3 consecutive clean ticks clear `currently_degraded`, keeping sticky `degraded: true`.
        telemetry.append_incremental_lines(
            &[],
            &[],
            &[
                r#"{"ts":110,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}"#.to_string(),
                r#"{"ts":115,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}"#.to_string(),
            ],
            &[],
            None,
        );
        let cov = telemetry.reconciled_collectors()[0]
            .coverage
            .clone()
            .expect("cov");
        assert!(cov.degraded);
        assert_eq!(cov.currently_degraded, Some(false));
        assert_eq!(cov.degraded_ticks, Some(1));

        // Advance >30 minutes so earlier events are evicted, then refresh clean meta.json.
        telemetry.append_incremental_lines(
            &[],
            &[],
            &[r#"{"ts":3000,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}"#.to_string()],
            &[],
            Some(1200),
        );
        telemetry.update_meta_json(Path::new("meta.json"), clean_meta);
        let cov = telemetry.reconciled_collectors()[0]
            .coverage
            .clone()
            .expect("cov after eviction");
        assert!(cov.degraded, "sticky degraded must survive 30-min eviction");
        assert_eq!(cov.degraded_ticks, Some(1));
        assert_eq!(cov.reason.as_deref(), Some("node02 timeout"));
        assert_eq!(cov.currently_degraded, Some(false));
    }

    #[test]
    fn total_slurm_step_cpu_seconds_uses_pre_window_baseline_for_single_and_multi_sample_windows() {
        let mk_row = |ts: &str, cpu: &str| SlurmSampleRow {
            sampled_at: ts.into(),
            step_id: Some("100.0".into()),
            ntasks: Some("2".into()),
            ave_cpu: Some(cpu.into()),
            ave_rss: None,
            max_rss: None,
            alloc_tres: None,
            tres_usage_in_ave: None,
        };
        // Cumulative step CPU (ave_cpu * 2 tasks):
        // 10:00:00 -> 100s, 10:00:10 -> 120s, 10:00:20 -> 150s
        let rows = vec![
            mk_row("2026-12-01T10:00:00Z", "00:00:50"),
            mk_row("2026-12-01T10:00:10Z", "00:01:00"),
            mk_row("2026-12-01T10:00:20Z", "00:01:15"),
        ];
        let t0 = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:00:00Z").unwrap();
        // Single-sample window [t0 + 5, t0 + 15] has only t0 + 10 (120s); baseline is t0 (100s) -> delta 20s!
        assert_eq!(
            total_slurm_step_cpu_seconds(&rows, Some((t0 + 5, t0 + 15))),
            Some(20.0)
        );
        // Multi-sample window [t0 + 5, t0 + 25] has t0 + 10 (120s) and t0 + 20 (150s); baseline is t0 (100s) -> delta 50s!
        assert_eq!(
            total_slurm_step_cpu_seconds(&rows, Some((t0 + 5, t0 + 25))),
            Some(50.0)
        );
        // Unwindowed full run returns max cumulative 150s.
        assert_eq!(total_slurm_step_cpu_seconds(&rows, None), Some(150.0));
    }

    #[test]
    fn metric_reading_device_kind_and_slurm_cpu_helpers_cover_edge_cases() {
        // MetricReading::parse_json non-number/non-string -> Missing; DeviceKind::is_physical.
        assert!(MetricReading::parse_json(Some(&serde_json::json!(true))).is_missing());
        assert!(MetricReading::parse_json(Some(&serde_json::json!([1]))).is_missing());
        assert!(
            GpuDeviceSampleRow::parse_metric_json(Some(&serde_json::json!("42.5%"))).value()
                == Some(42.5)
        );
        assert!(DeviceKind::from_raw(None).is_physical());
        assert!(!DeviceKind::from_raw(Some("mig")).is_physical());

        // parse_slurm_cpu_seconds error branches.
        assert_eq!(parse_slurm_cpu_seconds("1:2:3:4"), None);
        assert_eq!(parse_slurm_cpu_seconds("00:-5.0"), None);
        assert_eq!(parse_slurm_cpu_seconds("1-00:00:10"), Some(86_410.0));

        // GpuDeviceSampleRow::utilization_memory_reading.
        let gpu_row = GpuDeviceSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:00Z","utilization_memory":"64%"}"#,
        )
        .expect("parse gpu row");
        assert_eq!(gpu_row.utilization_memory_reading().value(), Some(64.0));
    }

    #[test]
    fn requested_cpus_from_snapshot_covers_all_top_level_and_service_fallbacks() {
        assert_eq!(
            requested_cpus_from_snapshot(
                "version: \"2\"\nslurm:\n  nodes: 2\n  ntasks_per_node: 4\n  cpus_per_task: 3\nservices: {}\n"
            ),
            Some(24)
        );
        assert_eq!(
            requested_cpus_from_snapshot(
                "version: \"2\"\nslurm:\n  nodes: 2\n  cpus_per_task: 8\nservices: {}\n"
            ),
            Some(16)
        );
        assert_eq!(
            requested_cpus_from_snapshot(
                "version: \"2\"\nslurm:\n  nodes: 2\n  gpus_per_node: 4\n  cpus_per_gpu: 6\nservices: {}\n"
            ),
            Some(48)
        );
        assert_eq!(
            requested_cpus_from_snapshot(
                "version: \"2\"\nslurm:\n  gpus: 2\n  cpus_per_gpu: 4\nservices: {}\n"
            ),
            Some(8)
        );
        // Service-level fallbacks: skips service without slurm, sums ntasks, ntasks_per_node, cpus_per_task, and 0.
        let svc_yaml = r#"version: "2"
slurm:
  partition: gpu
services:
  plain:
    image: alpine
  a:
    slurm:
      ntasks: 2
      cpus_per_task: 3
  b:
    slurm:
      nodes: 2
      ntasks_per_node: 2
      cpus_per_task: 2
  c:
    slurm:
      nodes: 2
      cpus_per_task: 5
  d:
    slurm:
      partition: gpu
"#;
        assert_eq!(requested_cpus_from_snapshot(svc_yaml), Some(6 + 8 + 10));
    }

    #[test]
    fn slurm_cpu_series_and_windowed_totals_skip_invalid_rows_and_handle_window_bounds() {
        let mk_row = |ts: &str, step: Option<&str>, cpu: Option<&str>| SlurmSampleRow {
            sampled_at: ts.into(),
            step_id: step.map(str::to_string),
            ntasks: Some("1".into()),
            ave_cpu: cpu.map(str::to_string),
            ave_rss: None,
            max_rss: None,
            alloc_tres: None,
            tres_usage_in_ave: None,
        };
        // Empty / zero requested_cpus returns empty series.
        assert!(slurm_job_cpu_utilization_series(&[], 4).is_empty());
        let rows = vec![
            mk_row("2026-12-01T10:00:00Z", None, Some("00:00:10")),
            mk_row("not-a-timestamp", Some("1.0"), Some("00:00:10")),
            mk_row("2026-12-01T10:00:00Z", Some("1.0"), Some("bad")),
            mk_row("2026-12-01T10:00:10Z", Some("1.0"), Some("00:00:20")),
            mk_row("2026-12-01T10:00:20Z", Some("1.0"), Some("00:00:35")),
            mk_row("2026-12-01T10:01:00Z", Some("1.0"), Some("00:01:00")),
            mk_row("2026-12-01T10:00:15Z", Some("1.1"), Some("00:00:08")),
        ];
        assert!(slurm_job_cpu_utilization_series(&rows, 0).is_empty());
        let series = slurm_job_cpu_utilization_series(&rows, 4);
        assert!(!series.is_empty());

        let t10 = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:00:10Z").unwrap();
        let t20 = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:00:20Z").unwrap();
        // Window [t10, t20]: step 1.0 has no pre-window baseline and 2 samples (35 - 20 = 15),
        // step 1.1 has 1 sample (8), and t=10:01:00 (> w_end) is skipped -> total 23.0.
        assert_eq!(
            total_slurm_step_cpu_seconds(&rows, Some((t10, t20))),
            Some(23.0)
        );
    }

    #[test]
    fn custom_serde_visitors_accept_null_numbers_strings_and_report_expecting_on_wrong_types() {
        // StringOrNumberVisitor: null, negative i64, u64, f64, owned String via Value, and bool error.
        let from_null: GpuDeviceSampleRow =
            serde_json::from_str(r#"{"sampled_at":"2026-12-01T10:00:00Z","utilization_gpu":null,"temperature_c":-5,"power_draw_w":120.5,"memory_used_mib":1024}"#)
                .expect("null and numeric fields");
        assert_eq!(from_null.utilization_gpu, None);
        assert_eq!(from_null.temperature_c.as_deref(), Some("-5"));
        assert_eq!(from_null.power_draw_w.as_deref(), Some("120.5"));
        assert_eq!(from_null.memory_used_mib.as_deref(), Some("1024"));

        let from_value: GpuDeviceSampleRow = serde_json::from_value(serde_json::json!({
            "sampled_at": "2026-12-01T10:00:00Z",
            "utilization_gpu": "88%"
        }))
        .expect("owned string visit_string");
        assert_eq!(from_value.utilization_gpu.as_deref(), Some("88%"));

        let err_str_or_num = serde_json::from_str::<GpuDeviceSampleRow>(
            r#"{"sampled_at":"2026-12-01T10:00:00Z","utilization_gpu":true}"#,
        )
        .unwrap_err()
        .to_string();
        assert!(err_str_or_num.contains("a string, number, or null"));

        // MetricF64Visitor: null, negative i64, u64, f64, string, and bool error.
        let cpu_null: CpuSampleRow =
            serde_json::from_str(r#"{"cpu_util_pct":null}"#).expect("null metric");
        assert_eq!(cpu_null.cpu_util_pct, None);
        let cpu_neg: CpuSampleRow =
            serde_json::from_str(r#"{"cpu_util_pct":-3}"#).expect("i64 metric");
        assert_eq!(cpu_neg.cpu_util_pct, Some(-3.0));
        let cpu_u64: CpuSampleRow =
            serde_json::from_str(r#"{"cpu_util_pct":42}"#).expect("u64 metric");
        assert_eq!(cpu_u64.cpu_util_pct, Some(42.0));
        let cpu_f64: CpuSampleRow =
            serde_json::from_str(r#"{"cpu_util_pct":42.5}"#).expect("f64 metric");
        assert_eq!(cpu_f64.cpu_util_pct, Some(42.5));
        let cpu_str: CpuSampleRow =
            serde_json::from_str(r#"{"cpu_util_pct":"77.5%"}"#).expect("str metric");
        assert_eq!(cpu_str.cpu_util_pct, Some(77.5));
        let err_metric = serde_json::from_str::<CpuSampleRow>(r#"{"cpu_util_pct":true}"#)
            .unwrap_err()
            .to_string();
        assert!(err_metric.contains("a number, metric string, or null"));
    }

    #[test]
    fn coverage_summary_is_current_and_load_collector_coverage_summaries_cover_branches() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let meta_path = tmp.path().join("meta.json");
        let cov_path = tmp.path().join("coverage.jsonl");

        let mut meta = SamplerMetaFile {
            sampler_protocol: Some(CURRENT_SAMPLER_PROTOCOL),
            interval_seconds: 5,
            coverage_summary_complete: false,
            coverage_bytes: Some(0),
            collectors: vec![],
        };
        // Incomplete summary -> false.
        assert!(!super::coverage_summary_is_current(
            &meta, &meta_path, &cov_path
        ));

        // Missing coverage.jsonl with coverage_bytes Some(0) -> true; Some(10) -> false.
        meta.coverage_summary_complete = true;
        assert!(super::coverage_summary_is_current(
            &meta, &meta_path, &cov_path
        ));
        meta.coverage_bytes = Some(10);
        assert!(!super::coverage_summary_is_current(
            &meta, &meta_path, &cov_path
        ));

        // Directory at coverage_path -> !is_file() -> true.
        let dir_cov = tmp.path().join("cov_dir");
        std::fs::create_dir(&dir_cov).unwrap();
        assert!(super::coverage_summary_is_current(
            &meta, &meta_path, &dir_cov
        ));

        // Byte mismatch -> false; empty file with coverage_bytes None -> true.
        std::fs::write(&cov_path, b"").unwrap();
        assert!(!super::coverage_summary_is_current(
            &meta, &meta_path, &cov_path
        ));
        meta.coverage_bytes = None;
        assert!(super::coverage_summary_is_current(
            &meta, &meta_path, &cov_path
        ));

        // Non-empty coverage.jsonl with missing meta.json -> false.
        std::fs::write(&cov_path, b"{\"ts\":1}\n").unwrap();
        assert!(!super::coverage_summary_is_current(
            &meta, &meta_path, &cov_path
        ));

        // Public load_collector_coverage_summaries: missing meta, corrupt meta, and reconciled meta.
        let compose = tmp.path().join("compose.yaml");
        std::fs::write(&compose, "").unwrap();
        let record = super::super::record::tracked_record(&compose, "555", 1_700_000_000, "main");
        let metrics_dir = super::metrics_dir_for_record_bounded(&record, None);
        std::fs::create_dir_all(&metrics_dir).unwrap();
        assert!(super::load_collector_coverage_summaries(&record, 2).is_empty());

        std::fs::write(metrics_dir.join("meta.json"), "{invalid json").unwrap();
        assert!(super::load_collector_coverage_summaries(&record, 2).is_empty());

        std::fs::write(
            metrics_dir.join("meta.json"),
            r#"{"interval_seconds":5,"coverage_summary_complete":false,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .unwrap();
        std::fs::write(
            metrics_dir.join("coverage.jsonl"),
            "{\"ts\":100,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true,\"reason\":\"node02 down\"}\n",
        )
        .unwrap();
        let summaries = super::load_collector_coverage_summaries(&record, 2);
        assert_eq!(summaries.len(), 1);
        assert!(summaries[0].coverage.degraded);
    }

    #[test]
    fn recorded_telemetry_incremental_meta_errors_pruning_and_evicted_fallback_reason() {
        let mut t = RecordedTelemetry::default();
        assert!(!t.has_meta());
        assert_eq!(t.interval_seconds_or_default(), 5);

        // Invalid meta JSON sets meta_error and clears meta.
        t.update_meta_json(Path::new("meta.json"), "{bad");
        assert!(!t.has_meta());
        assert!(
            t.meta_error
                .as_deref()
                .is_some_and(|e| e.contains("failed to parse"))
        );
        t.clear_meta();
        assert!(t.meta_error.is_none());

        // Append GPU, CPU, Slurm, and coverage lines with a degraded event lacking a reason,
        // then prune older ticks and apply sticky coverage onto a meta whose collector lacks `coverage`.
        let t1 = "2026-12-01T10:00:00Z";
        let t2 = "2026-12-01T11:00:00Z";
        let cutoff = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:30:00Z").unwrap();
        t.append_incremental_lines(
            &[
                format!(r#"{{"sampled_at":"{t1}","utilization_gpu":"10"}}"#),
                format!(r#"{{"sampled_at":"{t2}","utilization_gpu":"90"}}"#),
            ],
            &[
                format!(r#"{{"sampled_at":"{t1}","cpu_util_pct":20}}"#),
                format!(r#"{{"sampled_at":"{t2}","cpu_util_pct":80}}"#),
            ],
            &[
                r#"{"ts":100,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":1,"degraded":true,"reason":"  "}"#.to_string(),
                r#"{"ts":4000,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":1,"degraded":true,"reason":"still degraded"}"#.to_string(),
            ],
            &[
                format!(r#"{{"sampled_at":"{t1}","step_id":"1.0","ave_cpu":"00:00:10"}}"#),
                format!(r#"{{"sampled_at":"{t2}","step_id":"1.0","ave_cpu":"00:00:30"}}"#),
            ],
            Some(cutoff),
        );
        assert_eq!(t.gpu_rows.len(), 1);
        assert_eq!(t.cpu_rows.len(), 1);
        assert_eq!(t.slurm.as_ref().unwrap().rows.len(), 1);

        // Update meta with a collector having no prior coverage AND another collector not in evicted_sticky.
        t.update_meta_json(
            Path::new("meta.json"),
            r#"{"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true},{"name":"cpu","enabled":true,"available":true}]}"#,
        );
        assert!(t.has_meta());
        assert_eq!(t.interval_seconds_or_default(), 10);
        let collectors = t.reconciled_collectors();
        let gpu_cov = collectors[0].coverage.as_ref().unwrap();
        assert!(gpu_cov.degraded);
        assert!(gpu_cov.degraded_ticks.unwrap_or(0) >= 2);
    }

    #[test]
    fn mig_deduplication_coalesces_fractional_timestamps_empty_uuids_and_partial_slices() {
        use super::{
            MigCoveredParents, aggregate_gpu_nodes, count_observed_compute_gpus,
            fleet_gpu_util_mean,
        };

        // Parent row uses `:00Z` while MIG slices use `:00.000Z`.
        // Slice A supplies utilization only (no memory); Slice B supplies memory
        // used only (no utilization, no memory_total); an empty-UUID physical
        // GPU on the same node must never falsely match MIG parent sets.
        let parent = GpuDeviceSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n0","device_kind":"physical","index":"0","uuid":"GPU-P","utilization_gpu":"99","memory_used_mib":"80000","memory_total_mib":"81920","power_draw_w":"250.0","power_limit_w":"400.0"}"#,
        )
        .unwrap();
        let slice_util_only = GpuDeviceSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:00.000Z","node":"n0","device_kind":"mig","parent_uuid":"GPU-P","index":"0:0","uuid":"MIG-0","utilization_gpu":"30 %","power_draw_w":"250.0","power_limit_w":"400.0"}"#,
        )
        .unwrap();
        let slice_mem_only = GpuDeviceSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:00.000Z","node":"n0","device_kind":"mig","parent_uuid":"GPU-P","index":"0:1","uuid":"MIG-1","memory_used_mib":"12000 MiB","power_draw_w":"250.0","power_limit_w":"400.0"}"#,
        )
        .unwrap();
        let empty_uuid_plain = GpuDeviceSampleRow::from_json_line(
            r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n0","device_kind":"physical","index":"1","uuid":"   ","utilization_gpu":"70","memory_used_mib":"4000","memory_total_mib":"40960","power_draw_w":"150.0","power_limit_w":"300.0"}"#,
        )
        .unwrap();
        let rows_mixed = vec![
            parent.clone(),
            slice_util_only.clone(),
            slice_mem_only.clone(),
            empty_uuid_plain.clone(),
        ];

        // Multi-tick index coalesces `:00Z` and `:00.000Z` by Unix second.
        let covered = MigCoveredParents::from_rows(&rows_mixed);
        assert!(covered.covers_utilization(&parent));
        assert!(covered.covers_memory_used(&parent));
        assert!(
            !covered.covers_memory_total(&parent),
            "neither MIG slice reported memory_total_mib, so parent total must be kept"
        );
        assert!(
            !covered.covers_utilization(&empty_uuid_plain),
            "empty/whitespace UUID must never match a MIG parent key"
        );

        // Compare against uniform `:00Z` timestamps: every canonical aggregator must match identically.
        let mut slice_u_z = slice_util_only;
        slice_u_z.sampled_at = "2026-12-01T10:00:00Z".to_string();
        let mut slice_m_z = slice_mem_only;
        slice_m_z.sampled_at = "2026-12-01T10:00:00Z".to_string();
        let rows_uniform = vec![parent, slice_u_z, slice_m_z, empty_uuid_plain];

        let tick_mixed = FleetTick::from_gpu_rows(&rows_mixed);
        let tick_uniform = FleetTick::from_gpu_rows(&rows_uniform);
        assert_eq!(tick_mixed, tick_uniform);
        // Utilization: slice_util_only (30) + empty_uuid_plain (70) -> mean 50.0.
        assert_eq!(tick_mixed.gpu_util_mean_pct(), Some(50.0));
        // Memory used: slice_mem_only (12000) + empty_uuid_plain (4000) -> 16000.
        assert_eq!(tick_mixed.vram_used_mib, Some(16_000.0));
        // Memory total: parent (81920, not covered) + empty_uuid_plain (40960) -> 122880.
        assert_eq!(tick_mixed.vram_total_mib, Some(122_880.0));
        // Board power: physical parent (250) + empty_uuid_plain (150) -> 400 (MIG rows excluded).
        assert_eq!(tick_mixed.power_draw_w, Some(400.0));
        assert_eq!(tick_mixed.power_limit_w, Some(700.0));
        // Compute devices: 2 MIG slices + 1 plain physical GPU = 3.
        assert_eq!(tick_mixed.compute_device_count, 3);

        // Per-node and fleet mean helpers match FleetTick identically.
        let nodes_mixed =
            aggregate_gpu_nodes(rows_mixed.iter().map(GpuDeviceSampleRow::as_metric_view));
        let nodes_uniform =
            aggregate_gpu_nodes(rows_uniform.iter().map(GpuDeviceSampleRow::as_metric_view));
        assert_eq!(nodes_mixed, nodes_uniform);
        assert_eq!(nodes_mixed.len(), 1);
        assert_eq!(nodes_mixed[0].gpu_count, 3);
        assert_eq!(nodes_mixed[0].avg_utilization_gpu, Some(50.0));
        assert_eq!(nodes_mixed[0].memory_used_mib, Some(16_000));
        assert_eq!(nodes_mixed[0].memory_total_mib, Some(122_880));
        assert_eq!(nodes_mixed[0].power_draw_w, Some(400.0));
        assert_eq!(nodes_mixed[0].power_limit_w, Some(700.0));
        assert_eq!(
            fleet_gpu_util_mean(rows_mixed.iter().map(GpuDeviceSampleRow::as_metric_view)),
            Some(50.0)
        );
        assert_eq!(
            count_observed_compute_gpus(&rows_mixed),
            count_observed_compute_gpus(&rows_uniform)
        );
    }

    #[test]
    fn scan_slurm_jsonl_peak_rss_bounded_sums_concurrent_steps_coalesces_timestamps_and_enforces_safety()
     {
        use super::{
            SlurmPeakRss, estimated_step_rss_bytes, peak_rss_from_slurm_rows,
            scan_slurm_jsonl_peak_rss_bounded, scan_slurm_jsonl_peak_rss_with_limits,
        };

        assert_eq!(
            estimated_step_rss_bytes(Some("512M"), Some("400M"), Some("2")),
            Some(800 * 1024 * 1024)
        );
        assert_eq!(estimated_step_rss_bytes(None, None, None), None);

        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path().join("archive");
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        let slurm_path = root.join("slurm.jsonl");
        // Tick 10:00:00 has two concurrent steps written with `:00Z` and `:00.000Z`
        // (1 GiB + 512 MiB = 1.5 GiB across 2 steps).
        // Tick 10:00:10 has one sequential step (1.25 GiB) -> must NOT be summed with tick 1.
        let lines = concat!(
            "{\"sampled_at\":\"2026-12-01T10:00:00Z\",\"step_id\":\"42.0\",\"ntasks\":\"2\",\"ave_rss\":\"512M\",\"max_rss\":\"800M\"}\n",
            "{\"sampled_at\":\"2026-12-01T10:00:00.000Z\",\"step_id\":\"42.1\",\"ntasks\":\"1\",\"ave_rss\":\"256M\",\"max_rss\":\"512M\"}\n",
            "{\"sampled_at\":\"2026-12-01T10:00:10Z\",\"step_id\":\"42.2\",\"ntasks\":\"1\",\"ave_rss\":\"1G\",\"max_rss\":\"1280M\"}\n",
        );
        std::fs::write(&slurm_path, lines).unwrap();

        let t0 = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:00:00Z").unwrap();
        let expected_full = SlurmPeakRss {
            bytes: (1024 + 512) * 1024 * 1024,
            step_count: 2,
            truncated: false,
        };
        assert_eq!(
            scan_slurm_jsonl_peak_rss_bounded(&slurm_path, Some(&root), None),
            Some(expected_full)
        );
        // Window restricted to tick 2 sees only the 1280 MiB step.
        assert_eq!(
            scan_slurm_jsonl_peak_rss_bounded(&slurm_path, Some(&root), Some((t0 + 5, t0 + 15))),
            Some(SlurmPeakRss {
                bytes: 1280 * 1024 * 1024,
                step_count: 1,
                truncated: false,
            })
        );
        // In-memory `peak_rss_from_slurm_rows` agrees identically.
        let parsed: Vec<SlurmSampleRow> = lines
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(peak_rss_from_slurm_rows(&parsed, None), Some(expected_full));

        // Line cap truncates cleanly.
        let capped =
            scan_slurm_jsonl_peak_rss_with_limits(&slurm_path, Some(&root), None, 4096, 1).unwrap();
        assert!(capped.truncated);
        assert_eq!(capped.bytes, 1024 * 1024 * 1024);
        assert_eq!(capped.step_count, 1);

        // Rejects directories and outside-boundary paths.
        assert_eq!(scan_slurm_jsonl_peak_rss_bounded(&root, None, None), None);
        let ext = outside.join("slurm.jsonl");
        std::fs::write(&ext, lines).unwrap();
        assert_eq!(
            scan_slurm_jsonl_peak_rss_bounded(&ext, Some(&root), None),
            None
        );

        // Rejects symlinks in both live and archive modes.
        #[cfg(unix)]
        {
            let link = root.join("slurm-link.jsonl");
            std::os::unix::fs::symlink(&slurm_path, &link).unwrap();
            assert_eq!(scan_slurm_jsonl_peak_rss_bounded(&link, None, None), None);
            assert_eq!(
                scan_slurm_jsonl_peak_rss_bounded(&link, Some(&root), None),
                None
            );
        }
    }

    #[test]
    fn recorded_telemetry_from_in_memory_bytes_decodes_and_reconciles_coverage() {
        let meta = br#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#;
        let gpu = concat!(
            "{\"sampled_at\":\"2026-08-12T12:00:00Z\",\"node\":\"n0\",\"index\":\"0\",\"utilization_gpu\":\"45\",\"memory_used_mib\":\"1000\",\"memory_total_mib\":\"40000\"}\n",
            "corrupt-row\n"
        )
        .as_bytes();
        let cpu =
            b"{\"sampled_at\":\"2026-08-12T12:00:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0}\n";
        let coverage = b"{\"ts\":1700000000,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true,\"reason\":\"timeout\"}\n";
        let slurm = b"{\"sampled_at\":\"2026-08-12T12:00:00Z\",\"step_id\":\"101.0\",\"max_rss\":\"1024K\"}\n";

        let loaded = RecordedTelemetry::from_in_memory_bytes(meta, gpu, cpu, coverage, slurm);
        assert!(loaded.meta_error.is_none());
        assert_eq!(loaded.gpu_rows.len(), 1);
        assert_eq!(loaded.skipped_gpu, 1);
        assert_eq!(loaded.cpu_rows.len(), 1);
        assert_eq!(loaded.coverage_events.len(), 1);
        let cov = loaded
            .meta
            .as_ref()
            .and_then(|m| m.collectors.first())
            .and_then(|c| c.coverage.as_ref())
            .expect("reconciled coverage");
        assert!(cov.degraded);

        let bad_meta = RecordedTelemetry::from_in_memory_bytes(b"{bad", b"", b"", b"", b"");
        assert!(bad_meta.meta.is_none());
        assert!(bad_meta.meta_error.is_some());
    }
}
