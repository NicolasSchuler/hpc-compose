//! Read new sampler rows and reconcile partial ticks between polls.

use super::telemetry::{MAX_TICK_DEVICES, TelemetryTickSample, TickDevice};
use crate::insight::run_telemetry::{device_display_name, device_index_number, device_key_for_row};
use crate::job::measurements::{
    CoverageEvent, CpuSampleRow, GpuDeviceSampleRow, MigCoveredParents, RecordedTelemetry,
    StatsOptions, StatsSnapshot, dedup_tick_gpu_rows, live_stats_from_observation,
    metrics_dir_for_record,
};
use crate::job::observations::{JobObservation, SchedulerStatus};
use crate::job::repository::SubmissionRecord;
use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;
use crate::tracked_paths::MetricsFile;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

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
    read_sampler_lines_with_limit(path, cursor, MAX_SAMPLER_READ_BYTES, false)
}

/// Reads complete appended lines up to `max_bytes`. When `seek_tail_on_attach`
/// is `true` and the cursor is attaching fresh (`offset == 0`, no prior file
/// identity) to a file already larger than `max_bytes`, seeks to the final
/// `max_bytes` window and discards the partial leading line so the first poll
/// catches up to current EOF telemetry immediately instead of reading stale
/// chunks from the beginning of a long-running job.
fn read_sampler_lines_with_limit(
    path: &Path,
    cursor: &mut SamplerFileCursor,
    max_bytes: u64,
    seek_tail_on_attach: bool,
) -> SamplerFileRead {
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
    let attaching = cursor.identity.is_none() && cursor.offset == 0;
    cursor.identity = identity;
    let file_len = metadata.len();
    let skip_first_partial = if attaching && seek_tail_on_attach && file_len > max_bytes {
        cursor.offset = file_len - max_bytes;
        true
    } else {
        false
    };
    let available = file_len.saturating_sub(cursor.offset);
    if available == 0 {
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    }
    let wanted = available.min(max_bytes);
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
    let start_idx = if skip_first_partial {
        match buffer.iter().position(|&byte| byte == b'\n') {
            Some(position) => position + 1,
            None => buffer.len(),
        }
    } else {
        0
    };
    let consumed = match buffer[start_idx..].iter().rposition(|byte| *byte == b'\n') {
        Some(rel_pos) => start_idx + rel_pos + 1,
        // A single line longer than a whole read is skipped, not retried.
        None if start_idx == 0 && buffer.len() as u64 >= max_bytes => buffer.len(),
        None => start_idx,
    };
    cursor.offset += consumed as u64;
    cursor.at_end = buffer.len() as u64 == available;
    let lines = buffer[start_idx..consumed]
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
    let path = MetricsFile::Meta.path_in(dir);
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

/// Incremental byte-offset reader for the background watch worker's periodic
/// live-stats projection. Keeps one [`SamplerFileCursor`] per
/// sampler file (`gpu.jsonl`, `cpu.jsonl`, `coverage.jsonl`, `slurm.jsonl`) and
/// caches `meta.json` by `(len, mtime)` so steady-state 5 s watch ticks only
/// read newly appended bytes instead of re-reading multi-MB tails.
pub(super) struct WatchMetricsTail {
    record: SubmissionRecord,
    dir: Option<PathBuf>,
    meta_stamp: Option<(u64, SystemTime)>,
    gpu: SamplerFileCursor,
    cpu: SamplerFileCursor,
    coverage: SamplerFileCursor,
    slurm: SamplerFileCursor,
    watchdog_window_seconds: u64,
    max_read_bytes: u64,
    telemetry: RecordedTelemetry,
}

impl WatchMetricsTail {
    pub(super) fn new(record: SubmissionRecord) -> Self {
        let watchdog_window_seconds = max_configured_watchdog_window_seconds(&record);
        Self {
            record,
            dir: None,
            meta_stamp: None,
            gpu: SamplerFileCursor::default(),
            cpu: SamplerFileCursor::default(),
            coverage: SamplerFileCursor::default(),
            slurm: SamplerFileCursor::default(),
            watchdog_window_seconds,
            max_read_bytes: MAX_SAMPLER_READ_BYTES,
            telemetry: RecordedTelemetry::new_incremental(),
        }
    }

    fn reset(&mut self) {
        self.meta_stamp = None;
        self.gpu = SamplerFileCursor::default();
        self.cpu = SamplerFileCursor::default();
        self.coverage = SamplerFileCursor::default();
        self.slurm = SamplerFileCursor::default();
        self.telemetry.reset_incremental();
    }

    /// Reads any newly appended sampler lines (and refreshed `meta.json`) and
    /// projects a live [`StatsSnapshot`] from the incremental telemetry buffer.
    pub(super) fn poll_live_stats(
        &mut self,
        now_unix: u64,
        options: &StatsOptions,
        prefetched: SchedulerStatus,
        observation: &JobObservation,
    ) -> anyhow::Result<StatsSnapshot> {
        self.refresh_files(now_unix);
        if !self.telemetry.has_meta() {
            return live_stats_from_observation(&self.record, options, prefetched, observation);
        }
        self.telemetry
            .live_stats_from_observation(&self.record, options, prefetched, observation)
    }

    fn refresh_files(&mut self, now_unix: u64) {
        let dir = metrics_dir_for_record(&self.record);
        if self.dir.as_ref() != Some(&dir) {
            self.reset();
            self.dir = Some(dir.clone());
        }
        self.refresh_meta(&dir);
        if !self.read_appended(&dir, now_unix) {
            self.reset();
            self.refresh_meta(&dir);
            let _ = self.read_appended(&dir, now_unix);
        }
    }

    fn refresh_meta(&mut self, dir: &Path) {
        let path = MetricsFile::Meta.path_in(dir);
        let Ok(meta) = std::fs::metadata(&path) else {
            if self.meta_stamp.is_some() {
                self.meta_stamp = None;
                self.telemetry.clear_meta();
            }
            return;
        };
        if !meta.is_file() {
            return;
        }
        let stamp = meta.modified().ok().map(|mtime| (meta.len(), mtime));
        if stamp.is_some() && stamp == self.meta_stamp {
            return;
        }
        if let Ok(raw) = std::fs::read_to_string(&path) {
            self.telemetry.update_meta_json(&path, &raw);
            self.meta_stamp = stamp;
        }
    }

    fn read_appended(&mut self, dir: &Path, now_unix: u64) -> bool {
        let limit = self.max_read_bytes;
        let read = |file: MetricsFile, cursor: &mut SamplerFileCursor| {
            read_sampler_lines_with_limit(&file.path_in(dir), cursor, limit, true)
        };
        let SamplerFileRead::Lines(gpu_lines) = read(MetricsFile::Gpu, &mut self.gpu) else {
            return false;
        };
        let SamplerFileRead::Lines(cpu_lines) = read(MetricsFile::Cpu, &mut self.cpu) else {
            return false;
        };
        let SamplerFileRead::Lines(coverage_lines) =
            read(MetricsFile::Coverage, &mut self.coverage)
        else {
            return false;
        };
        let SamplerFileRead::Lines(slurm_lines) = read(MetricsFile::Slurm, &mut self.slurm) else {
            return false;
        };
        if gpu_lines.is_empty()
            && cpu_lines.is_empty()
            && coverage_lines.is_empty()
            && slurm_lines.is_empty()
        {
            return true;
        }
        // Retain at least the configured watchdog window (including any phase
        // watchdog overrides), 30 minutes, or 6 sampler intervals while always
        // preserving the latest timestamp group.
        let keep_window = self
            .telemetry
            .interval_seconds_or_default()
            .saturating_mul(6)
            .max(self.watchdog_window_seconds)
            .max(30 * 60);
        let cutoff = now_unix.checked_sub(keep_window);
        self.telemetry.append_incremental_lines(
            &gpu_lines,
            &cpu_lines,
            &coverage_lines,
            &slurm_lines,
            cutoff,
        );
        true
    }
}

/// Largest active watchdog window configured on the job or any declared phase
/// override so live `watch` retains enough history for watchdog windows > 30 min.
fn max_configured_watchdog_window_seconds(record: &SubmissionRecord) -> u64 {
    let base = record
        .config_snapshot_yaml
        .as_deref()
        .and_then(|yaml| crate::spec::EffectiveComposeConfig::snapshot_watchdog_config(yaml).ok())
        .flatten()
        .or_else(|| {
            let paths = record.compose_files();
            crate::spec::ComposeSpec::load_many_with_interpolation_vars(&paths, &BTreeMap::new())
                .ok()
                .and_then(|spec| spec.slurm.effective_watchdog_config())
        })
        .filter(|cfg| cfg.enabled)
        .map_or(0, |cfg| cfg.gpu.window.max(cfg.cpu.window));
    if base == 0 {
        return 0;
    }
    let phase_max = crate::job::measurements::load_declared_phases_for_record(None, record, false)
        .into_iter()
        .filter_map(|phase| phase.watchdog)
        .flat_map(|wd| [wd.gpu, wd.cpu])
        .flatten()
        .filter_map(|res| res.window.map(crate::spec::SpecDuration::as_seconds))
        .max()
        .unwrap_or(0);
    base.max(phase_max)
}

fn spec_sampler_interval(record: &SubmissionRecord) -> Option<u64> {
    record
        .config_snapshot_yaml
        .as_deref()
        .and_then(crate::spec::EffectiveComposeConfig::snapshot_metrics_interval_seconds)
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

/// Compact per-node telemetry silence state (`O(nodes)`), streamed from the
/// background worker's [`SamplerTail`] so the UI thread computes live uptime
/// gaps without opening sampler files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SamplerGapState {
    pub(super) interval_seconds: u64,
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
    /// Last expected allocation node count observed from `coverage.jsonl`.
    last_expected_nodes: usize,
    /// Per-node silence tracking and sampler cadence.
    pub(super) gap_state: SamplerGapState,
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
            last_expected_nodes: 0,
            gap_state: SamplerGapState::new(interval_seconds),
        }
    }

    /// Snapshot of the `O(nodes)` per-node gap tracker for the UI thread.
    pub(super) fn gap_state(&self) -> SamplerGapState {
        self.gap_state.clone()
    }

    fn coalesce_tolerance(&self) -> u64 {
        self.gap_state.interval_seconds / 2
    }

    /// Longest per-node telemetry silence observed so far (`O(nodes)`,
    /// survives history compaction), including any node currently silent at
    /// `current_ts`.
    #[cfg(test)]
    pub(super) fn max_per_node_gap_seconds(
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
    pub(super) fn poll(&mut self, flush: bool) -> Vec<TelemetryTickSample> {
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

#[cfg(test)]
mod tests {
    use super::WatchMetricsTail;
    use crate::job::measurements::StatsOptions;
    use crate::job::observations::{JobObservation, SchedulerStatus};
    use crate::job::repository::{
        SchedulerSource, SubmissionBackend, SubmissionKind, SubmissionRecord,
    };
    use crate::tracked_paths::MetricsFile;
    use std::collections::BTreeMap;
    use std::fs::{self, OpenOptions};
    use std::io::Write;

    #[test]
    fn watch_metrics_tail_reads_only_appended_bytes_and_updates_live_stats() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let metrics_dir = root.join(".hpc-compose/88001/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            MetricsFile::Meta.path_in(&metrics_dir),
            r#"{"sampler_protocol":1,"interval_seconds":5,"coverage_summary_complete":true,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .expect("meta");
        let gpu_path = MetricsFile::Gpu.path_in(&metrics_dir);
        let first_line = "{\"sampled_at\":\"2026-06-01T00:00:00Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"1024\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"150\"}\n";
        fs::write(&gpu_path, first_line).expect("gpu 1");

        let record = SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "88001".to_string(),
            submitted_at: 1_780_272_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log: root.join("batch.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        let obs = JobObservation::for_polling(&record, 1_780_272_010);
        let sched = SchedulerStatus {
            state: "RUNNING".to_string(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };

        let mut tail = WatchMetricsTail::new(record);
        let snap1 = tail
            .poll_live_stats(1_780_272_010, &StatsOptions::default(), sched.clone(), &obs)
            .expect("poll 1");
        assert_eq!(tail.gpu.offset, first_line.len() as u64);
        assert_eq!(
            snap1
                .sampler
                .as_ref()
                .and_then(|s| s.gpu.as_ref())
                .map(|g| g.sampled_at.as_str()),
            Some("2026-06-01T00:00:00Z")
        );

        // Append a second tick; offset advances by ONLY the newly appended bytes.
        let second_line = "{\"sampled_at\":\"2026-06-01T00:00:05Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"95\",\"memory_used_mib\":\"2048\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"280\"}\n";
        let mut f = OpenOptions::new().append(true).open(&gpu_path).unwrap();
        f.write_all(second_line.as_bytes()).unwrap();
        let snap2 = tail
            .poll_live_stats(1_780_272_015, &StatsOptions::default(), sched, &obs)
            .expect("poll 2");
        assert_eq!(
            tail.gpu.offset,
            (first_line.len() + second_line.len()) as u64
        );
        let gpu2 = snap2
            .sampler
            .as_ref()
            .and_then(|s| s.gpu.as_ref())
            .expect("gpu2");
        assert_eq!(gpu2.sampled_at, "2026-06-01T00:00:05Z");
        assert_eq!(gpu2.gpus[0].utilization_gpu.as_deref(), Some("95"));
    }

    #[test]
    fn watch_metrics_tail_retains_long_watchdog_windows_and_catches_up_large_files_on_attach() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let metrics_dir = root.join(".hpc-compose/88002/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            MetricsFile::Meta.path_in(&metrics_dir),
            r#"{"sampler_protocol":1,"interval_seconds":5,"coverage_summary_complete":true,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .expect("meta");
        let gpu_path = MetricsFile::Gpu.path_in(&metrics_dir);
        // Write 30 old lines (hour 0) plus a final current line (hour 1),
        // totaling well over a 1 KiB test read cap so attach must seek to EOF.
        let mut content = String::new();
        for i in 0..30u64 {
            content.push_str(&format!(
                "{{\"sampled_at\":\"2026-06-01T00:00:{:02}Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"10\",\"memory_used_mib\":\"1024\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"100\"}}\n",
                i % 60
            ));
        }
        // Sample 45 minutes before now_unix (within a 2h watchdog window, outside 30m).
        content.push_str("{\"sampled_at\":\"2026-06-01T00:15:00Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"55\",\"memory_used_mib\":\"2048\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"210\"}\n");
        // Final current sample at hour 1.
        content.push_str("{\"sampled_at\":\"2026-06-01T01:00:00Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"310\"}\n");
        fs::write(&gpu_path, &content).expect("gpu large");

        let record = SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "88002".to_string(),
            submitted_at: 1_780_272_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log: root.join("batch.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: Some(
                "version: \"2\"\nslurm:\n  watchdog:\n    enabled: true\n    action: warn\n    grace_period: 600\n    gpu:\n      window: 7200\n      compute_below_pct: 2\n      memory_resident_above_pct: 20\n    cpu:\n      window: 1800\n      compute_below_pct: 5\n      memory_resident_above_pct: 20\nservices:\n  app:\n    image: busybox\n"
                    .to_string(),
            ),
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        let now_unix = 1_780_275_600; // 2026-06-01T01:00:00Z
        let obs = JobObservation::for_polling(&record, now_unix);
        let sched = SchedulerStatus {
            state: "RUNNING".to_string(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };

        let mut tail = WatchMetricsTail::new(record);
        assert_eq!(tail.watchdog_window_seconds, 7_200);
        // Force a small per-read byte budget (< file size) so attach exercises
        // tail-seek catch-up to EOF while fitting the recent two lines cleanly.
        tail.max_read_bytes = 700;
        let snap = tail
            .poll_live_stats(now_unix, &StatsOptions::default(), sched, &obs)
            .expect("poll on large file attach");
        let gpu = snap
            .sampler
            .as_ref()
            .and_then(|s| s.gpu.as_ref())
            .expect("gpu snapshot");
        assert_eq!(
            gpu.sampled_at, "2026-06-01T01:00:00Z",
            "initial attach to a large file must catch up to current EOF telemetry"
        );
        assert_eq!(gpu.gpus[0].utilization_gpu.as_deref(), Some("99"));
        assert!(tail.gpu.at_end);
        // The 45-minute-old sample (within the 2h watchdog window) was retained!
        assert!(
            tail.telemetry
                .gpu_rows
                .iter()
                .any(|row| row.sampled_at == "2026-06-01T00:15:00Z"),
            "watchdog windows > 30m must keep samples older than 30 minutes"
        );
    }

    #[test]
    fn sampler_tail_aggregate_matches_canonical_mig_dedup_across_fractional_timestamps_and_partial_slices()
     {
        use super::{PendingSamplerTick, SamplerTail};
        use crate::job::measurements::{GpuDeviceSampleRow, summarize_gpu_rows};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let record = SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "88003".to_string(),
            submitted_at: 1_780_272_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log: root.join("batch.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };

        let build_tick = |slice_ts: &str| {
            let gpu_rows = vec![
                GpuDeviceSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-06-01T00:00:00Z","node":"n1","device_kind":"physical","index":"0","uuid":"GPU-P","utilization_gpu":"95","memory_used_mib":"70000","memory_total_mib":"81920","power_draw_w":"260","power_limit_w":"400"}"#,
                )
                .unwrap(),
                GpuDeviceSampleRow::from_json_line(&format!(
                    r#"{{"sampled_at":"{slice_ts}","node":"n1","device_kind":"mig","parent_uuid":"GPU-P","index":"0:0","uuid":"MIG-0","utilization_gpu":"35","power_draw_w":"260","power_limit_w":"400"}}"#
                ))
                .unwrap(),
                GpuDeviceSampleRow::from_json_line(&format!(
                    r#"{{"sampled_at":"{slice_ts}","node":"n1","device_kind":"mig","parent_uuid":"GPU-P","index":"0:1","uuid":"MIG-1","memory_used_mib":"14000","power_draw_w":"260","power_limit_w":"400"}}"#
                ))
                .unwrap(),
                GpuDeviceSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-06-01T00:00:00Z","node":"n1","device_kind":"physical","index":"1","uuid":"","utilization_gpu":"65","memory_used_mib":"2000","memory_total_mib":"40960","power_draw_w":"140","power_limit_w":"300"}"#,
                )
                .unwrap(),
            ];
            PendingSamplerTick {
                gpu_rows,
                ..PendingSamplerTick::default()
            }
        };

        let tick_z = build_tick("2026-06-01T00:00:00Z");
        let tick_ms = build_tick("2026-06-01T00:00:00.000Z");
        let nodes = summarize_gpu_rows(tick_ms.gpu_rows.clone());

        let mut tail_z = SamplerTail::new(record.clone());
        let mut tail_ms = SamplerTail::new(record);
        let sample_z = tail_z.aggregate(1_780_272_000, &tick_z);
        let sample_ms = tail_ms.aggregate(1_780_272_000, &tick_ms);

        assert_eq!(sample_ms, sample_z);
        assert_eq!(sample_ms.gpu_util_pct, Some(50.0));
        assert_eq!(sample_ms.vram_used_mib, Some(16_000.0));
        assert_eq!(sample_ms.vram_total_mib, Some(122_880.0));
        assert_eq!(sample_ms.power_w, Some(400.0));
        assert_eq!(sample_ms.power_limit_w, Some(700.0));
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].avg_utilization_gpu, sample_ms.gpu_util_pct);
        assert_eq!(nodes[0].memory_used_mib, Some(16_000));
        assert_eq!(nodes[0].memory_total_mib, Some(122_880));
        assert_eq!(nodes[0].power_draw_w, sample_ms.power_w);
    }
}
