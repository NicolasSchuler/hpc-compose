//! Single-source MIG-aware GPU tick deduplication and fleet/per-node GPU
//! aggregation shared across sampler readers, stats snapshots, and watch views.

use std::collections::{BTreeMap, BTreeSet};

use crate::time_util::parse_rfc3339_utc_unix;

use super::wire::{CpuSampleRow, DeviceKind, GpuDeviceSampleRow, MetricReading};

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

    /// Aggregates one tick's GPU and CPU rows into a [`FleetTick`] using the
    /// single MIG deduplication and metric parsing engine.
    #[must_use]
    pub(crate) fn aggregate_fleet_tick(gpu_rows: &[Self], cpu_rows: &[CpuSampleRow]) -> FleetTick {
        FleetTick::from_rows(gpu_rows, cpu_rows)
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
