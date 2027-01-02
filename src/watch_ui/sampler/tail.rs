//! Streaming sampler tick coalescing, aggregation, and per-node gap tracking.

use super::{
    DEFAULT_SAMPLER_INTERVAL_SECONDS, SamplerFileCursor, SamplerFileRead,
    read_sampler_interval_from_meta, read_sampler_lines,
};
use crate::insight::run_telemetry::{device_display_name, device_index_number, device_key_for_row};
use crate::job::measurements::{
    CoverageEvent, CpuSampleRow, GpuDeviceSampleRow, MigCoveredParents, dedup_tick_gpu_rows,
    metrics_dir_for_record,
};
use crate::job::repository::SubmissionRecord;
use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;
use crate::tracked_paths::MetricsFile;
use crate::watch_ui::telemetry::{MAX_TICK_DEVICES, TelemetryTickSample, TickDevice};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

fn spec_sampler_interval(record: &SubmissionRecord) -> Option<u64> {
    record
        .config_snapshot_yaml
        .as_deref()
        .and_then(crate::spec::EffectiveComposeConfig::snapshot_metrics_interval_seconds)
}

/// Rows of one sampler tick, collected until the tick is complete.
#[derive(Debug, Default)]
pub(in crate::watch_ui) struct PendingSamplerTick {
    pub(in crate::watch_ui) gpu_rows: Vec<GpuDeviceSampleRow>,
    pub(super) cpu_rows: Vec<CpuSampleRow>,
    /// Coverage row per collector: `(observed nodes, expected nodes)`.
    pub(in crate::watch_ui) coverage: BTreeMap<String, (u32, u32)>,
}

impl PendingSamplerTick {
    fn has_data(&self) -> bool {
        !self.gpu_rows.is_empty() || !self.cpu_rows.is_empty()
    }

    /// True when `other` belongs to the same sampling cycle (disjoint GPU
    /// `(node, device_key)` pairs, disjoint CPU nodes, and disjoint collector
    /// coverage keys).
    fn can_merge_with(&self, other: &Self) -> bool {
        if other
            .coverage
            .keys()
            .any(|collector| self.coverage.contains_key(collector))
        {
            return false;
        }
        if !self.gpu_rows.is_empty() && !other.gpu_rows.is_empty() {
            let existing: BTreeSet<(Option<&str>, String)> = self
                .gpu_rows
                .iter()
                .map(|row| (row.node.as_deref(), device_key_for_row(row)))
                .collect();
            if other
                .gpu_rows
                .iter()
                .any(|row| existing.contains(&(row.node.as_deref(), device_key_for_row(row))))
            {
                return false;
            }
        }
        if !self.cpu_rows.is_empty() && !other.cpu_rows.is_empty() {
            let existing: BTreeSet<Option<&str>> = self
                .cpu_rows
                .iter()
                .map(|row| row.node.as_deref())
                .collect();
            if other
                .cpu_rows
                .iter()
                .any(|row| existing.contains(&row.node.as_deref()))
            {
                return false;
            }
        }
        true
    }

    fn merge_from(&mut self, mut other: Self) {
        self.gpu_rows.append(&mut other.gpu_rows);
        self.cpu_rows.append(&mut other.cpu_rows);
        for (collector, counts) in other.coverage {
            self.coverage.entry(collector).or_insert(counts);
        }
    }
}

/// Compact per-node telemetry silence state (`O(nodes)`), streamed from the
/// background worker's [`SamplerTail`] so the UI thread computes live uptime
/// gaps without opening sampler files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::watch_ui) struct SamplerGapState {
    pub(in crate::watch_ui) interval_seconds: u64,
    gpu_node_last_seen: BTreeMap<String, u64>,
    cpu_node_last_seen: BTreeMap<String, u64>,
    gpu_max_node_gap_s: u64,
    cpu_max_node_gap_s: u64,
}

impl Default for SamplerGapState {
    fn default() -> Self {
        Self {
            interval_seconds: DEFAULT_SAMPLER_INTERVAL_SECONDS,
            gpu_node_last_seen: BTreeMap::new(),
            cpu_node_last_seen: BTreeMap::new(),
            gpu_max_node_gap_s: 0,
            cpu_max_node_gap_s: 0,
        }
    }
}

impl SamplerGapState {
    fn new(interval_seconds: u64) -> Self {
        Self {
            interval_seconds,
            ..Self::default()
        }
    }

    fn reset_nodes(&mut self) {
        self.gpu_node_last_seen.clear();
        self.cpu_node_last_seen.clear();
        self.gpu_max_node_gap_s = 0;
        self.cpu_max_node_gap_s = 0;
    }

    fn record_nodes(
        seen: &mut BTreeMap<String, u64>,
        max_gap: &mut u64,
        nodes: BTreeSet<String>,
        ts: u64,
        interval: u64,
    ) {
        let threshold = interval.saturating_mul(2);
        for node in nodes {
            if let Some(prev) = seen.insert(node, ts) {
                let delta = ts.saturating_sub(prev);
                if delta > threshold {
                    *max_gap = (*max_gap).max(delta.saturating_sub(interval));
                }
            }
        }
    }

    /// Longest per-node telemetry silence observed so far (`O(nodes)`,
    /// survives history compaction), including any node currently silent at
    /// `current_ts`.
    pub(in crate::watch_ui) fn max_per_node_gap_seconds(
        &self,
        gpu_primary: bool,
        current_ts: Option<u64>,
    ) -> u64 {
        let (seen, mut max_gap) = if gpu_primary && !self.gpu_node_last_seen.is_empty() {
            (&self.gpu_node_last_seen, self.gpu_max_node_gap_s)
        } else if !self.cpu_node_last_seen.is_empty() {
            (&self.cpu_node_last_seen, self.cpu_max_node_gap_s)
        } else {
            (&self.gpu_node_last_seen, self.gpu_max_node_gap_s)
        };
        let interval = self.interval_seconds.max(1);
        let threshold = interval.saturating_mul(2);
        if let Some(now) = current_ts {
            for &last in seen.values() {
                let delta = now.saturating_sub(last);
                if delta > threshold {
                    max_gap = max_gap.max(delta.saturating_sub(interval));
                }
            }
        }
        max_gap
    }
}

/// Reads complete sampler ticks from the job's `coverage.jsonl`,
/// `gpu.jsonl`, and `cpu.jsonl` as the sampler appends them, with one byte
/// cursor per file, independent of the scheduler and `sstat` refreshes.
///
/// Staggered GPU, CPU, and coverage lines belonging to the same sampling cycle
/// (within `interval / 2`) are coalesced onto one tick, and coverage-only rows
/// with `observed_nodes > 0` never materialize as phantom empty gap ticks.
/// Pending lag is bounded at `2 * interval` so a stalled `coverage.jsonl`
/// cannot pin `pending` indefinitely, and even terminal `flush` never advances
/// `last_emitted` past chunks not yet read from larger files.
pub(in crate::watch_ui) struct SamplerTail {
    pub(in crate::watch_ui) record: SubmissionRecord,
    pub(in crate::watch_ui) dir: Option<PathBuf>,
    pub(in crate::watch_ui) coverage: SamplerFileCursor,
    pub(in crate::watch_ui) gpu: SamplerFileCursor,
    pub(in crate::watch_ui) cpu: SamplerFileCursor,
    pub(in crate::watch_ui) pending: BTreeMap<u64, PendingSamplerTick>,
    /// Collectors that wrote a coverage row so far.
    pub(in crate::watch_ui) collectors: BTreeSet<String>,
    /// Newest tick handed out.
    pub(in crate::watch_ui) last_emitted: Option<u64>,
    /// Largest observed node share of any tick so far: a tick with fewer
    /// nodes is partial, as the shared `window_is_partial` rule says.
    best_fraction: f64,
    /// Last expected allocation node count observed from `coverage.jsonl`.
    last_expected_nodes: usize,
    /// Per-node silence tracking and sampler cadence.
    pub(in crate::watch_ui) gap_state: SamplerGapState,
}

impl SamplerTail {
    /// A reader for the sampler files of `record`'s latest attempt.
    pub(in crate::watch_ui) fn new(record: SubmissionRecord) -> Self {
        let interval_seconds =
            spec_sampler_interval(&record).unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS);
        Self {
            record,
            dir: None,
            coverage: SamplerFileCursor::default(),
            gpu: SamplerFileCursor::default(),
            cpu: SamplerFileCursor::default(),
            pending: BTreeMap::new(),
            collectors: BTreeSet::new(),
            last_emitted: None,
            best_fraction: 0.0,
            last_expected_nodes: 0,
            gap_state: SamplerGapState::new(interval_seconds),
        }
    }

    /// Snapshot of the `O(nodes)` per-node gap tracker for the UI thread.
    pub(in crate::watch_ui) fn gap_state(&self) -> SamplerGapState {
        self.gap_state.clone()
    }

    fn coalesce_tolerance(&self) -> u64 {
        self.gap_state.interval_seconds / 2
    }

    /// Longest per-node telemetry silence observed so far (`O(nodes)`,
    /// survives history compaction), including any node currently silent at
    /// `current_ts`.
    #[cfg(test)]
    pub(in crate::watch_ui) fn max_per_node_gap_seconds(
        &self,
        gpu_primary: bool,
        current_ts: Option<u64>,
    ) -> u64 {
        self.gap_state
            .max_per_node_gap_seconds(gpu_primary, current_ts)
    }

    /// Forgets every cursor and collected row, keeping what was handed out.
    fn restart(&mut self) {
        self.coverage = SamplerFileCursor::default();
        self.gpu = SamplerFileCursor::default();
        self.cpu = SamplerFileCursor::default();
        self.pending.clear();
    }

    /// Reads what the sampler appended since the last poll and returns the
    /// ticks that became complete, oldest first. With `flush` every pending
    /// tick whose files have read past it counts as complete (never advancing
    /// `last_emitted` past unread chunks of larger files).
    pub(in crate::watch_ui) fn poll(&mut self, flush: bool) -> Vec<TelemetryTickSample> {
        let dir = metrics_dir_for_record(&self.record);
        if self.dir.as_ref() != Some(&dir) {
            // A requeue attempt writes into its own directory.
            self.restart();
            self.gap_state.reset_nodes();
            if let Some(interval) = read_sampler_interval_from_meta(&dir) {
                self.gap_state.interval_seconds = interval;
            }
            self.dir = Some(dir.clone());
        } else if let Some(interval) = read_sampler_interval_from_meta(&dir) {
            self.gap_state.interval_seconds = interval;
        }
        if !self.read_files(&dir) {
            self.restart();
            self.read_files(&dir);
        }
        self.coalesce_pending();
        self.take_complete(flush)
    }

    /// Reads all three files; `false` when one of them asks for a restart.
    fn read_files(&mut self, dir: &Path) -> bool {
        let SamplerFileRead::Lines(lines) =
            read_sampler_lines(&MetricsFile::Coverage.path_in(dir), &mut self.coverage)
        else {
            return false;
        };
        for line in lines {
            let Ok(event) = serde_json::from_str::<CoverageEvent>(&line) else {
                continue;
            };
            self.coverage.newest_ts = self.coverage.newest_ts.max(Some(event.ts));
            self.collectors.insert(event.collector.clone());
            self.last_expected_nodes = self
                .last_expected_nodes
                .max(event.expected_nodes.max(1) as usize);
            if self.last_emitted.is_some_and(|last| event.ts <= last) {
                continue;
            }
            self.pending.entry(event.ts).or_default().coverage.insert(
                event.collector,
                (event.observed_nodes, event.expected_nodes),
            );
        }
        let SamplerFileRead::Lines(lines) =
            read_sampler_lines(&MetricsFile::Gpu.path_in(dir), &mut self.gpu)
        else {
            return false;
        };
        for line in lines {
            let Ok(row) = serde_json::from_str::<GpuDeviceSampleRow>(&line) else {
                continue;
            };
            let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
                continue;
            };
            self.gpu.newest_ts = self.gpu.newest_ts.max(Some(ts));
            if self.last_emitted.is_none_or(|last| ts > last) {
                self.pending.entry(ts).or_default().gpu_rows.push(row);
            }
        }
        let SamplerFileRead::Lines(lines) =
            read_sampler_lines(&MetricsFile::Cpu.path_in(dir), &mut self.cpu)
        else {
            return false;
        };
        for line in lines {
            let Ok(row) = serde_json::from_str::<CpuSampleRow>(&line) else {
                continue;
            };
            let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
                continue;
            };
            self.cpu.newest_ts = self.cpu.newest_ts.max(Some(ts));
            if self.last_emitted.is_none_or(|last| ts > last) {
                self.pending.entry(ts).or_default().cpu_rows.push(row);
            }
        }
        true
    }

    /// Coalesces staggered GPU, CPU, and coverage lines that belong to the
    /// same sampling cycle (`<= interval / 2`).
    fn coalesce_pending(&mut self) {
        let tol = self.coalesce_tolerance();
        if tol == 0 || self.pending.len() < 2 {
            return;
        }
        // Pass 1: merge compatible data ticks within `<= tol` onto the earlier
        // data tick's timestamp.
        let data_keys: Vec<u64> = self
            .pending
            .iter()
            .filter_map(|(&ts, tick)| tick.has_data().then_some(ts))
            .collect();
        let mut anchor: Option<u64> = None;
        for ts in data_keys {
            let can_merge = anchor.is_some_and(|anchor_ts| {
                ts.saturating_sub(anchor_ts) <= tol
                    && self
                        .pending
                        .get(&anchor_ts)
                        .zip(self.pending.get(&ts))
                        .is_some_and(|(a, b)| a.can_merge_with(b))
            });
            if can_merge && let Some(anchor_ts) = anchor {
                if let Some(later) = self.pending.remove(&ts)
                    && let Some(target) = self.pending.get_mut(&anchor_ts)
                {
                    target.merge_from(later);
                }
            } else {
                anchor = Some(ts);
            }
        }
        // Pass 2: attach each non-outage coverage-only entry (`observed_nodes > 0`)
        // to the nearest compatible data tick within `<= tol`. Outage events with
        // `observed_nodes == 0` remain standalone gap ticks.
        let cov_only_keys: Vec<u64> = self
            .pending
            .iter()
            .filter_map(|(&ts, tick)| {
                (!tick.has_data()
                    && !tick.coverage.is_empty()
                    && tick.coverage.values().any(|&(observed, _)| observed > 0))
                .then_some(ts)
            })
            .collect();
        if cov_only_keys.is_empty() {
            return;
        }
        let data_keys: Vec<u64> = self
            .pending
            .iter()
            .filter_map(|(&ts, tick)| tick.has_data().then_some(ts))
            .collect();
        for cov_ts in cov_only_keys {
            let Some(cov_tick) = self.pending.get(&cov_ts) else {
                continue;
            };
            let pos = data_keys.partition_point(|&t| t < cov_ts);
            let mut candidates = Vec::with_capacity(2);
            if let Some(left_idx) = pos.checked_sub(1) {
                let left_ts = data_keys[left_idx];
                let dist = cov_ts.saturating_sub(left_ts);
                if dist <= tol {
                    candidates.push((dist, left_ts));
                }
            }
            if let Some(&right_ts) = data_keys.get(pos) {
                let dist = right_ts.saturating_sub(cov_ts);
                if dist <= tol {
                    candidates.push((dist, right_ts));
                }
            }
            candidates.sort_by_key(|&(dist, ts)| (dist, ts));
            let target_ts = candidates.into_iter().find_map(|(_, data_ts)| {
                self.pending
                    .get(&data_ts)
                    .is_some_and(|data_tick| data_tick.can_merge_with(cov_tick))
                    .then_some(data_ts)
            });
            if let Some(target_ts) = target_ts
                && let Some(cov_entry) = self.pending.remove(&cov_ts)
                && let Some(target) = self.pending.get_mut(&target_ts)
            {
                target.merge_from(cov_entry);
            }
        }
    }

    /// True once every sampler file has reached EOF or read past `ts + tol`,
    /// guaranteeing no unread chunk still holds rows for `ts`.
    fn all_files_read_past(&self, ts: u64) -> bool {
        let cutoff = ts.saturating_add(self.coalesce_tolerance());
        let read_past = |cursor: &SamplerFileCursor| {
            cursor.at_end || cursor.newest_ts.is_some_and(|newest| newest > cutoff)
        };
        read_past(&self.coverage) && read_past(&self.gpu) && read_past(&self.cpu)
    }

    /// Whether every row of the pending tick at `ts` has been read.
    fn tick_is_complete(&self, ts: u64, tick: &PendingSamplerTick) -> bool {
        if !self.all_files_read_past(ts) {
            return false;
        }
        let cutoff = ts.saturating_add(self.coalesce_tolerance());
        let covered = !self.collectors.is_empty()
            && self
                .collectors
                .iter()
                .all(|collector| tick.coverage.contains_key(collector));
        let later =
            |cursor: &SamplerFileCursor| cursor.newest_ts.is_some_and(|newest| newest > cutoff);
        // Bound pending lag: if coverage stalls while GPU/CPU data continues
        // advancing past `2 * interval`, emit older pending ticks as
        // incomplete instead of letting `pending` grow unboundedly.
        let max_lag = self.gap_state.interval_seconds.saturating_mul(2).max(1);
        let newest_data = self.gpu.newest_ts.max(self.cpu.newest_ts);
        let data_lag_exceeded =
            newest_data.is_some_and(|newest| newest.saturating_sub(ts) > max_lag);
        covered
            || later(&self.coverage)
            || data_lag_exceeded
            || (self.collectors.is_empty() && (later(&self.gpu) || later(&self.cpu)))
    }

    /// Match the recorded view's fallback when the default GPU collector
    /// has never seen a node. Once GPU samples exist, keep its outages.
    fn primary_coverage(&self, tick: &PendingSamplerTick) -> Option<(u32, u32)> {
        let gpu_name = MetricsCollector::Gpu.as_str();
        let cpu_name = MetricsCollector::Cpu.as_str();
        let gpu = tick.coverage.get(gpu_name);
        if self.gpu.newest_ts.is_none()
            && self.gap_state.gpu_node_last_seen.is_empty()
            && tick.gpu_rows.is_empty()
            && gpu.is_none_or(|&(observed, _)| observed == 0)
            && (self.cpu.newest_ts.is_some() || tick.coverage.contains_key(cpu_name))
        {
            return tick.coverage.get(cpu_name).copied();
        }
        if self.gpu.newest_ts.is_some()
            || !self.gap_state.gpu_node_last_seen.is_empty()
            || !tick.gpu_rows.is_empty()
            || self.collectors.contains(gpu_name)
        {
            return gpu.copied();
        }
        gpu.or_else(|| tick.coverage.values().next()).copied()
    }

    pub(in crate::watch_ui) fn take_complete(&mut self, flush: bool) -> Vec<TelemetryTickSample> {
        let mut ready = Vec::new();
        while let Some((&ts, tick)) = self.pending.first_key_value() {
            // Even on terminal flush, never emit or advance `last_emitted` past
            // unread chunks of larger files.
            if !self.all_files_read_past(ts) {
                break;
            }
            if !flush && !self.tick_is_complete(ts, tick) {
                break;
            }
            let Some((entry_ts, entry_tick)) = self.pending.pop_first() else {
                break;
            };
            if !entry_tick.has_data() {
                // Only emit a coverage-only tick as a gap when primary coverage
                // explicitly reports zero observed nodes. Coverage-only events
                // with `observed_nodes > 0` must never materialize as phantom
                // empty gap ticks.
                let primary_observed = self
                    .primary_coverage(&entry_tick)
                    .map(|(observed, _)| observed);
                if primary_observed != Some(0) {
                    continue;
                }
            }
            self.last_emitted = Some(entry_ts);
            ready.push((entry_ts, entry_tick));
        }
        let newest = ready.len().checked_sub(1);
        ready
            .into_iter()
            .enumerate()
            .map(|(index, (ts, tick))| {
                let mut sample = self.aggregate(ts, &tick);
                // Only the newest tick feeds the live header and per-node
                // rows; the first poll of a long run reads thousands.
                if Some(index) == newest {
                    sample.gpu_nodes = crate::job::measurements::summarize_gpu_rows(tick.gpu_rows);
                }
                sample
            })
            .collect()
    }

    /// Folds the rows of one tick into a history sample: per-device GPU
    /// readings (MIG parents deduplicated via [`MigCoveredParents`]), fleet
    /// sums, the CPU mean, and the node count of the tick.
    pub(super) fn aggregate(&mut self, ts: u64, tick: &PendingSamplerTick) -> TelemetryTickSample {
        fn add(total: &mut Option<f64>, value: f64) {
            *total = Some(total.unwrap_or(0.0) + value);
        }
        let deduped = dedup_tick_gpu_rows(&tick.gpu_rows);
        let covered = MigCoveredParents::from_single_tick_rows(&tick.gpu_rows);
        let mut devices = Vec::new();
        let mut utils = Vec::new();
        let (mut vram_used, mut vram_total, mut power, mut power_limit) = (None, None, None, None);
        let mut nodes = BTreeSet::new();
        let mut gpu_row_nodes = BTreeSet::new();
        let mut gpu_seen_nodes = BTreeSet::new();
        for row in deduped {
            let node = row.node.clone().unwrap_or_default();
            nodes.insert(node.clone());
            gpu_row_nodes.insert(node.clone());
            let mut row_has_reading = false;
            if !covered.covers_utilization(row)
                && let Some(util) = row.utilization_gpu_reading().non_negative()
            {
                row_has_reading = true;
                utils.push(util);
                if devices.len() < MAX_TICK_DEVICES {
                    let key = device_key_for_row(row);
                    devices.push(TickDevice {
                        node: node.clone(),
                        name: device_display_name(row.index.as_deref(), &key),
                        index: device_index_number(row.index.as_deref()),
                        device: key,
                        util_pct: util,
                    });
                }
            }
            if !covered.covers_memory_used(row)
                && let Some(used) = row.memory_used_mib_reading().non_negative()
            {
                row_has_reading = true;
                add(&mut vram_used, used);
            }
            if !covered.covers_memory_total(row)
                && let Some(total) = row.memory_total_mib_reading().non_negative()
            {
                add(&mut vram_total, total);
            }
            if !row.has_mig_parent() {
                if let Some(draw) = row.power_draw_w_reading().non_negative() {
                    row_has_reading = true;
                    add(&mut power, draw);
                }
                if let Some(limit) = row.power_limit_w_reading().non_negative() {
                    add(&mut power_limit, limit);
                }
            }
            if row_has_reading {
                gpu_seen_nodes.insert(node);
            }
        }
        let mut cpu = Vec::new();
        let mut cpu_nodes: Vec<(String, f64)> = Vec::new();
        let mut cpu_seen_nodes = BTreeSet::new();
        for row in &tick.cpu_rows {
            let node = row.node.clone().unwrap_or_default();
            nodes.insert(node.clone());
            if let Some(value) = row.cpu_util_pct.filter(|value| value.is_finite()) {
                cpu.push(value);
                cpu_seen_nodes.insert(node.clone());
                if !cpu_nodes.iter().any(|(name, _)| *name == node) {
                    cpu_nodes.push((node, value));
                }
            }
        }
        // Update O(nodes) per-node gap tracking using the unified > 2× nominal threshold.
        let interval = self.gap_state.interval_seconds.max(1);
        SamplerGapState::record_nodes(
            &mut self.gap_state.gpu_node_last_seen,
            &mut self.gap_state.gpu_max_node_gap_s,
            gpu_seen_nodes,
            ts,
            interval,
        );
        SamplerGapState::record_nodes(
            &mut self.gap_state.cpu_node_last_seen,
            &mut self.gap_state.cpu_max_node_gap_s,
            cpu_seen_nodes,
            ts,
            interval,
        );
        let coverage = self.primary_coverage(tick);
        let gpu_primary = self.gpu.newest_ts.is_some()
            || !self.gap_state.gpu_node_last_seen.is_empty()
            || !tick.gpu_rows.is_empty();
        let missing_coverage = !self.collectors.is_empty() && coverage.is_none();
        let (nodes_reporting, nodes_expected) = match coverage {
            Some((observed, expected)) => {
                let expected = expected.max(1) as usize;
                ((observed as usize).min(expected), expected)
            }
            None => {
                let expected = if gpu_primary {
                    self.last_expected_nodes
                        .max(self.gap_state.gpu_node_last_seen.len())
                        .max(nodes.len())
                } else {
                    self.last_expected_nodes.max(nodes.len())
                };
                let reporting = if gpu_primary {
                    gpu_row_nodes.len()
                } else {
                    nodes.len()
                };
                (reporting.min(expected), expected)
            }
        };
        let fraction = if nodes_expected > 0 {
            nodes_reporting as f64 / nodes_expected as f64
        } else {
            0.0
        };
        self.best_fraction = self.best_fraction.max(fraction);
        let partial = nodes_reporting > 0 && fraction < self.best_fraction;
        if partial {
            vram_used = None;
            power = None;
        }
        let mean = |values: &[f64]| {
            (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
        };
        TelemetryTickSample {
            at: Some(ts),
            gpu_util_pct: mean(&utils),
            vram_pct: match (vram_used, vram_total) {
                (Some(used), Some(total)) if total > 0.0 => Some(used * 100.0 / total),
                _ => None,
            },
            vram_used_mib: vram_used,
            vram_total_mib: vram_total,
            power_w: power,
            power_limit_w: power_limit,
            cpu_util_pct: mean(&cpu),
            nodes_reporting,
            nodes_expected,
            degraded_or_missing: partial || nodes_reporting < nodes_expected || missing_coverage,
            devices,
            cpu_nodes,
            last_at: None,
            ticks: 0,
            gap_ticks: 0,
            peaks: None,
            gpu_nodes: Vec::new(),
            partial_node_ticks: 0.0,
        }
    }
}
