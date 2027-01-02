//! Single-pass parsed and string-interned GPU sample table shared by run-level
//! utilization, peak memory, idle-GPU, and energy integrators.

use std::collections::BTreeMap;

use crate::job::sampler_protocol::{GpuDeviceSampleRow, MigCoveredParents};
use crate::job::telemetry::{CollectorCoverageScope, CoverageEvent};
use crate::time_util::parse_rfc3339_utc_unix;

/// Whether a GPU sample row describes a MIG slice rather than a physical GPU.
pub(crate) fn is_mig_slice_row(row: &GpuDeviceSampleRow) -> bool {
    row.is_mig()
}

/// Borrowed string interner for compact GPU rollup tables.
#[derive(Default)]
pub(super) struct StrInterner<'a> {
    to_id: BTreeMap<&'a str, u32>,
    strings: Vec<&'a str>,
}

impl<'a> StrInterner<'a> {
    fn intern(&mut self, value: &'a str) -> u32 {
        if let Some(&id) = self.to_id.get(value) {
            return id;
        }
        let id = self.strings.len() as u32;
        self.strings.push(value);
        self.to_id.insert(value, id);
        id
    }

    pub(super) fn resolve(&self, id: u32) -> &'a str {
        self.strings[id as usize]
    }
}

pub(super) struct CompactGpuRow {
    pub(super) ts: Option<u64>,
    pub(super) node: u32,
    pub(super) device: u32,
    pub(super) is_mig: bool,
    pub(super) skip_util: bool,
    pub(super) skip_mem: bool,
    pub(super) util: Option<f64>,
    pub(super) mem_mib: Option<u64>,
    pub(super) power_w: Option<f64>,
}

/// Single-pass parsed & string-interned GPU sample table shared by all
/// `summarize_observations` rollups, delegating MIG deduplication to
/// [`MigCoveredParents`].
pub(super) struct ParsedGpuTable<'a> {
    pub(super) interner: StrInterner<'a>,
    pub(super) rows: Vec<CompactGpuRow>,
    node_timestamps: BTreeMap<u32, Vec<u64>>,
}

impl<'a> ParsedGpuTable<'a> {
    pub(super) fn from_rows(gpu_rows: &'a [GpuDeviceSampleRow]) -> Self {
        let covered = MigCoveredParents::from_rows(gpu_rows);
        let mut interner = StrInterner::default();
        let mut rows = Vec::with_capacity(gpu_rows.len());
        let mut node_timestamps: BTreeMap<u32, Vec<u64>> = BTreeMap::new();

        for row in gpu_rows {
            let ts = parse_rfc3339_utc_unix(&row.sampled_at);
            let node_str = row.node.as_deref().unwrap_or("");
            let node = interner.intern(node_str);
            let uuid_str = row.uuid.as_deref().filter(|s| !s.trim().is_empty());
            let dev_str = uuid_str
                .or_else(|| row.index.as_deref().filter(|s| !s.trim().is_empty()))
                .unwrap_or("0");
            let device = interner.intern(dev_str);
            let is_mig = is_mig_slice_row(row);
            let skip_util = covered.covers_utilization(row);
            let skip_mem = covered.covers_memory_used(row);
            let util = row.utilization_gpu_reading().non_negative();
            let mem_mib = row.memory_used_mib_reading().as_u64_rounded();
            let power_w = row.power_draw_w_reading().non_negative();

            if let Some(ts) = ts {
                node_timestamps.entry(node).or_default().push(ts);
            }

            rows.push(CompactGpuRow {
                ts,
                node,
                device,
                is_mig,
                skip_util,
                skip_mem,
                util,
                mem_mib,
                power_w,
            });
        }

        for stamps in node_timestamps.values_mut() {
            stamps.sort_unstable();
            stamps.dedup();
        }

        Self {
            interner,
            rows,
            node_timestamps,
        }
    }

    pub(super) fn aggregate_gpu_ticks(
        &self,
        window: Option<(u64, u64)>,
    ) -> (Vec<(u64, f64)>, Option<u64>, Option<u64>) {
        let mut by_ts: BTreeMap<u64, (f64, usize)> = BTreeMap::new();
        let mut mem_by_ts: BTreeMap<u64, BTreeMap<(u32, u32), u64>> = BTreeMap::new();
        let mut peak_mem: Option<u64> = None;
        for row in &self.rows {
            let mem_in_window = match window {
                None => true,
                Some((w_start, w_end)) => row.ts.is_some_and(|ts| ts >= w_start && ts <= w_end),
            };
            if mem_in_window
                && !row.skip_mem
                && let Some(mem) = row.mem_mib
            {
                peak_mem = Some(peak_mem.map_or(mem, |curr| curr.max(mem)));
                if let Some(ts) = row.ts {
                    mem_by_ts
                        .entry(ts)
                        .or_default()
                        .insert((row.node, row.device), mem);
                }
            }
            let Some(ts) = row.ts else {
                continue;
            };
            if !row.skip_util
                && let Some(util) = row.util
            {
                let entry = by_ts.entry(ts).or_insert((0.0, 0));
                entry.0 += util;
                entry.1 += 1;
            }
        }
        let peak_fleet_mem = mem_by_ts
            .values()
            .map(|devs| devs.values().copied().fold(0_u64, u64::saturating_add))
            .max();
        let series = by_ts
            .into_iter()
            .filter(|&(_, (_, count))| count > 0)
            .map(|(ts, (sum, count))| (ts, sum / count as f64))
            .collect();
        (series, peak_mem, peak_fleet_mem)
    }

    fn node_observed_near(&self, node_id: u32, target_ts: u64) -> bool {
        let Some(stamps) = self.node_timestamps.get(&node_id) else {
            return false;
        };
        let lo = target_ts.saturating_sub(2);
        let hi = target_ts.saturating_add(2);
        let idx = stamps.partition_point(|&ts| ts < lo);
        stamps.get(idx).is_some_and(|&ts| ts <= hi)
    }

    pub(super) fn node_coverage_gaps(
        &self,
        node_id: u32,
        sorted_gpu_events: &[&CoverageEvent],
    ) -> (Vec<(u64, u64)>, Vec<u64>) {
        let mut outages = Vec::new();
        let mut unobserved_ticks = Vec::new();
        for event in sorted_gpu_events {
            let is_full_outage =
                event.observed_nodes == 0 || event.scope == CollectorCoverageScope::Unknown;
            let is_partial_for_node = (event.scope == CollectorCoverageScope::BatchNode
                || event.degraded
                || (event.expected_nodes > 1 && event.observed_nodes < event.expected_nodes))
                && !self.node_observed_near(node_id, event.ts);
            if is_full_outage || is_partial_for_node {
                unobserved_ticks.push(event.ts);
            }
        }
        for pair in sorted_gpu_events.windows(2) {
            let left = pair[0];
            let right = pair[1];
            if right.ts <= left.ts {
                continue;
            }
            let is_full_outage =
                left.observed_nodes == 0 || left.scope == CollectorCoverageScope::Unknown;
            let is_partial_for_node = (left.scope == CollectorCoverageScope::BatchNode
                || left.degraded
                || (left.expected_nodes > 1 && left.observed_nodes < left.expected_nodes))
                && !self.node_observed_near(node_id, left.ts);
            if is_full_outage || is_partial_for_node {
                outages.push((left.ts, right.ts));
            }
        }
        (outages, unobserved_ticks)
    }
}

pub(super) type NodeCoverageGaps = (Vec<(u64, u64)>, Vec<u64>);

/// Stable-sorts `(ts, val)` samples by timestamp and keeps the last value for
/// each duplicate `ts` (matching `BTreeMap::insert` semantics with flat Vec
/// layout and zero per-node heap allocations).
pub(super) fn sort_dedup_last_by_ts(series: &mut Vec<(u64, f64)>) {
    if series.len() <= 1 {
        return;
    }
    series.sort_by_key(|(ts, _)| *ts);
    let mut write = 0usize;
    for read in 1..series.len() {
        if series[read].0 == series[write].0 {
            series[write].1 = series[read].1;
        } else {
            write += 1;
            series[write] = series[read];
        }
    }
    series.truncate(write + 1);
}
