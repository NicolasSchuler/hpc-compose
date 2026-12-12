//! Read new sampler rows and reconcile partial ticks between polls.

use super::telemetry::{MAX_TICK_DEVICES, TelemetryTickSample, TickDevice};
use crate::insight::run_telemetry::{
    device_display_name, device_index_number, device_key_for_row, mig_covered_parents,
    mig_slice_has_parent, parse_metric_f64,
};
use crate::job::measurements::{
    CoverageEvent, CpuSampleRow, GpuDeviceSampleRow, metrics_dir_for_record,
};
use crate::job::repository::SubmissionRecord;
use crate::time_util::parse_rfc3339_utc_unix;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

/// Bytes one poll reads from one sampler file at most; a long run's files
/// are caught up over several polls.
const MAX_SAMPLER_READ_BYTES: u64 = 16 * 1024 * 1024;

/// Byte cursor into one append-only sampler file.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct SamplerFileCursor {
    /// Bytes consumed so far; always the end of a complete line.
    pub(super) offset: u64,
    /// Identity (device and inode on Unix) of the file the cursor reads, so
    /// a replaced file is read again from its start.
    identity: Option<(u64, u64)>,
    /// Newest tick time read from the file.
    pub(super) newest_ts: Option<u64>,
    /// The last read reached the end of the file.
    pub(super) at_end: bool,
}

/// What one read of a sampler file found.
pub(super) enum SamplerFileRead {
    /// Complete lines appended since the cursor.
    Lines(Vec<String>),
    /// The file was truncated, replaced, or removed: start over.
    Restart,
}

#[cfg(unix)]
fn sampler_file_identity(metadata: &std::fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
fn sampler_file_identity(_metadata: &std::fs::Metadata) -> Option<(u64, u64)> {
    None
}

/// Reads the complete lines appended to `path` since `cursor`, at most
/// [`MAX_SAMPLER_READ_BYTES`] per call. An incomplete last line is left for
/// the next read. Non-regular files (such as FIFOs) are skipped without
/// opening so the UI thread never hangs.
pub(super) fn read_sampler_lines(path: &Path, cursor: &mut SamplerFileCursor) -> SamplerFileRead {
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => {
            cursor.at_end = true;
            return SamplerFileRead::Lines(Vec::new());
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if cursor.offset > 0 || cursor.identity.is_some() {
                return SamplerFileRead::Restart;
            }
            // Not written yet: nothing is missing from it.
            cursor.at_end = true;
            return SamplerFileRead::Lines(Vec::new());
        }
        Err(_) => {
            cursor.at_end = false;
            return SamplerFileRead::Lines(Vec::new());
        }
    }
    let Ok(mut file) = File::open(path) else {
        if cursor.offset > 0 || cursor.identity.is_some() {
            return SamplerFileRead::Restart;
        }
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    };
    let Ok(metadata) = file.metadata() else {
        cursor.at_end = false;
        return SamplerFileRead::Lines(Vec::new());
    };
    if !metadata.is_file() {
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    }
    let identity = sampler_file_identity(&metadata);
    if (cursor.identity.is_some() && identity != cursor.identity) || metadata.len() < cursor.offset
    {
        return SamplerFileRead::Restart;
    }
    cursor.identity = identity;
    let available = metadata.len() - cursor.offset;
    if available == 0 {
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    }
    let wanted = available.min(MAX_SAMPLER_READ_BYTES);
    let mut buffer = Vec::with_capacity(wanted as usize);
    if file.seek(SeekFrom::Start(cursor.offset)).is_err()
        || Read::by_ref(&mut file)
            .take(wanted)
            .read_to_end(&mut buffer)
            .is_err()
    {
        cursor.at_end = false;
        return SamplerFileRead::Lines(Vec::new());
    }
    let consumed = match buffer.iter().rposition(|byte| *byte == b'\n') {
        Some(position) => position + 1,
        // A single line longer than a whole read is skipped, not retried.
        None if buffer.len() as u64 >= MAX_SAMPLER_READ_BYTES => buffer.len(),
        None => 0,
    };
    cursor.offset += consumed as u64;
    cursor.at_end = buffer.len() as u64 == available;
    let lines = buffer[..consumed]
        .split(|&byte| byte == b'\n')
        .filter_map(|line| std::str::from_utf8(line).ok())
        .filter(|line| !line.trim().is_empty())
        .map(str::to_string)
        .collect();
    SamplerFileRead::Lines(lines)
}

/// Default sampler cadence in seconds when neither `meta.json` nor the spec
/// snapshot specifies one.
pub(super) const DEFAULT_SAMPLER_INTERVAL_SECONDS: u64 = 5;

fn read_sampler_interval_from_meta(dir: &Path) -> Option<u64> {
    let path = dir.join("meta.json");
    if !std::fs::metadata(&path).is_ok_and(|meta| meta.is_file()) {
        return None;
    }
    let raw = std::fs::read_to_string(&path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&raw).ok()?;
    value
        .get("interval_seconds")
        .and_then(serde_json::Value::as_u64)
        .filter(|&seconds| seconds > 0)
}

fn spec_sampler_interval(record: &SubmissionRecord) -> Option<u64> {
    let config = record.config_snapshot_yaml.as_deref().and_then(|yaml| {
        serde_norway::from_str::<crate::spec::EffectiveComposeConfig>(yaml).ok()
    })?;
    let interval = config.slurm.metrics?.interval_seconds;
    (interval > 0).then_some(interval)
}

/// Rows of one sampler tick, collected until the tick is complete.
#[derive(Debug, Default)]
pub(super) struct PendingSamplerTick {
    pub(super) gpu_rows: Vec<GpuDeviceSampleRow>,
    cpu_rows: Vec<CpuSampleRow>,
    /// Coverage row per collector: `(observed nodes, expected nodes)`.
    pub(super) coverage: BTreeMap<String, (u32, u32)>,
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
pub(super) struct SamplerTail {
    pub(super) record: SubmissionRecord,
    pub(super) dir: Option<PathBuf>,
    pub(super) coverage: SamplerFileCursor,
    pub(super) gpu: SamplerFileCursor,
    pub(super) cpu: SamplerFileCursor,
    pub(super) pending: BTreeMap<u64, PendingSamplerTick>,
    /// Collectors that wrote a coverage row so far.
    pub(super) collectors: BTreeSet<String>,
    /// Newest tick handed out.
    pub(super) last_emitted: Option<u64>,
    /// Largest observed node share of any tick so far: a tick with fewer
    /// nodes is partial, as the shared `window_is_partial` rule says.
    best_fraction: f64,
    /// Configured or observed sampler cadence, in seconds.
    pub(super) interval_seconds: u64,
    /// Last expected allocation node count observed from `coverage.jsonl`.
    last_expected_nodes: usize,
    /// Per-node last-seen timestamp for GPU readings (O(nodes), survives compaction).
    gpu_node_last_seen: BTreeMap<String, u64>,
    /// Per-node last-seen timestamp for CPU readings (O(nodes), survives compaction).
    cpu_node_last_seen: BTreeMap<String, u64>,
    /// Longest observed per-node GPU telemetry gap, in seconds.
    gpu_max_node_gap_s: u64,
    /// Longest observed per-node CPU telemetry gap, in seconds.
    cpu_max_node_gap_s: u64,
}

impl SamplerTail {
    /// A reader for the sampler files of `record`'s latest attempt.
    pub(super) fn new(record: SubmissionRecord) -> Self {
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
            interval_seconds,
            last_expected_nodes: 0,
            gpu_node_last_seen: BTreeMap::new(),
            cpu_node_last_seen: BTreeMap::new(),
            gpu_max_node_gap_s: 0,
            cpu_max_node_gap_s: 0,
        }
    }

    fn coalesce_tolerance(&self) -> u64 {
        self.interval_seconds / 2
    }

    /// Longest per-node telemetry silence observed so far (O(nodes), survives
    /// history compaction), including any node currently silent at `current_ts`.
    pub(super) fn max_per_node_gap_seconds(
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
    pub(super) fn poll(&mut self, flush: bool) -> Vec<TelemetryTickSample> {
        let dir = metrics_dir_for_record(&self.record);
        if self.dir.as_ref() != Some(&dir) {
            // A requeue attempt writes into its own directory.
            self.restart();
            self.gpu_node_last_seen.clear();
            self.cpu_node_last_seen.clear();
            self.gpu_max_node_gap_s = 0;
            self.cpu_max_node_gap_s = 0;
            if let Some(interval) = read_sampler_interval_from_meta(&dir) {
                self.interval_seconds = interval;
            }
            self.dir = Some(dir.clone());
        } else if let Some(interval) = read_sampler_interval_from_meta(&dir) {
            self.interval_seconds = interval;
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
            read_sampler_lines(&dir.join("coverage.jsonl"), &mut self.coverage)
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
            read_sampler_lines(&dir.join("gpu.jsonl"), &mut self.gpu)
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
            read_sampler_lines(&dir.join("cpu.jsonl"), &mut self.cpu)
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
        let max_lag = self.interval_seconds.saturating_mul(2).max(1);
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
        let gpu = tick.coverage.get("gpu");
        if self.gpu.newest_ts.is_none()
            && self.gpu_node_last_seen.is_empty()
            && tick.gpu_rows.is_empty()
            && gpu.is_none_or(|&(observed, _)| observed == 0)
            && (self.cpu.newest_ts.is_some() || tick.coverage.contains_key("cpu"))
        {
            return tick.coverage.get("cpu").copied();
        }
        if self.gpu.newest_ts.is_some()
            || !self.gpu_node_last_seen.is_empty()
            || !tick.gpu_rows.is_empty()
            || self.collectors.contains("gpu")
        {
            return gpu.copied();
        }
        gpu.or_else(|| tick.coverage.values().next()).copied()
    }

    pub(super) fn take_complete(&mut self, flush: bool) -> Vec<TelemetryTickSample> {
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
    /// readings (MIG parents counted once, as the shared derivation counts
    /// them), fleet sums, the CPU mean, and the node count of the tick.
    pub(super) fn aggregate(&mut self, ts: u64, tick: &PendingSamplerTick) -> TelemetryTickSample {
        fn add(total: &mut Option<f64>, value: f64) {
            *total = Some(total.unwrap_or(0.0) + value);
        }
        let covered = mig_covered_parents(&tick.gpu_rows);
        let mut devices = Vec::new();
        let mut utils = Vec::new();
        let (mut vram_used, mut vram_total, mut power, mut power_limit) = (None, None, None, None);
        let mut nodes = BTreeSet::new();
        let mut gpu_row_nodes = BTreeSet::new();
        let mut gpu_seen_nodes = BTreeSet::new();
        for row in &tick.gpu_rows {
            let node = row.node.clone().unwrap_or_default();
            nodes.insert(node.clone());
            gpu_row_nodes.insert(node.clone());
            let mut row_has_reading = false;
            if !covered.utilization(row)
                && let Some(util) = parse_metric_f64(row.utilization_gpu.as_deref())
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
            if !covered.memory_used(row)
                && let Some(used) = parse_metric_f64(row.memory_used_mib.as_deref())
            {
                row_has_reading = true;
                add(&mut vram_used, used);
            }
            if !covered.memory_total(row)
                && let Some(total) = parse_metric_f64(row.memory_total_mib.as_deref())
            {
                add(&mut vram_total, total);
            }
            if !mig_slice_has_parent(row) {
                if let Some(draw) = parse_metric_f64(row.power_draw_w.as_deref()) {
                    row_has_reading = true;
                    add(&mut power, draw);
                }
                if let Some(limit) = parse_metric_f64(row.power_limit_w.as_deref()) {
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
        let interval = self.interval_seconds.max(1);
        let gap_threshold = interval.saturating_mul(2);
        for node in gpu_seen_nodes {
            if let Some(prev) = self.gpu_node_last_seen.insert(node, ts) {
                let delta = ts.saturating_sub(prev);
                if delta > gap_threshold {
                    self.gpu_max_node_gap_s =
                        self.gpu_max_node_gap_s.max(delta.saturating_sub(interval));
                }
            }
        }
        for node in cpu_seen_nodes {
            if let Some(prev) = self.cpu_node_last_seen.insert(node, ts) {
                let delta = ts.saturating_sub(prev);
                if delta > gap_threshold {
                    self.cpu_max_node_gap_s =
                        self.cpu_max_node_gap_s.max(delta.saturating_sub(interval));
                }
            }
        }
        let coverage = self.primary_coverage(tick);
        let gpu_primary = self.gpu.newest_ts.is_some()
            || !self.gpu_node_last_seen.is_empty()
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
                        .max(self.gpu_node_last_seen.len())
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
