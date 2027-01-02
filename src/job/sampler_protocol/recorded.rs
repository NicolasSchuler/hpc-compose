//! Full-history and incremental sampler telemetry buffers, sticky coverage
//! reconciliation across retention eviction, and historical GPU row compaction.

use std::collections::BTreeMap;
use std::path::Path;

use crate::job::metadata_io::read_json;
use crate::job::model::SubmissionRecord;
use crate::job::record::is_regular_file_within_boundary;
#[cfg(any(test, feature = "fuzzing"))]
use crate::job::telemetry::parse_telemetry_jsonl_bytes;
use crate::job::telemetry::{
    CollectorCoverage, CollectorCoverageScope, CollectorCoverageSummary, CollectorStatus,
    CoverageEvent, append_telemetry_row, collector_coverage_summaries,
    coverage_event_is_incomplete, load_coverage_events_bounded, metrics_dir_for_record_bounded,
    read_telemetry_jsonl, reconcile_coverage_with_events,
};
use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;
use crate::tracked_paths::MetricsFile;

use super::CURRENT_SAMPLER_PROTOCOL;
use super::slurm::{
    RecordedSlurm, SlurmPeakRss, peak_rss_from_slurm_rows, resolve_requested_cpus,
    total_slurm_step_cpu_seconds,
};
use super::wire::{CpuSampleRow, GpuDeviceSampleRow, SamplerMetaFile, coverage_summary_is_current};

/// One parse of the sampler data for a selected attempt. Keep the original
/// rows so integrations can use samples on both sides of a display window.
#[derive(Debug, Default)]
pub(crate) struct RecordedTelemetry {
    pub(in crate::job) meta: Option<SamplerMetaFile>,
    pub(in crate::job) meta_error: Option<String>,
    pub(crate) gpu_rows: Vec<GpuDeviceSampleRow>,
    pub(crate) cpu_rows: Vec<CpuSampleRow>,
    pub(crate) coverage_events: Vec<CoverageEvent>,
    /// Full-history readers and the watch worker also consume step metrics.
    /// Fleet status can defer them unless the watchdog needs memory evidence.
    pub(in crate::job) slurm: Option<RecordedSlurm>,
    pub(in crate::job) skipped_gpu: usize,
    pub(in crate::job) skipped_cpu: usize,
    pub(in crate::job) skipped_coverage: usize,
    /// Sticky degraded counts and earliest reason preserved across rolling
    /// `coverage_events` eviction in live incremental watch mode.
    pub(in crate::job) evicted_degraded_coverage: BTreeMap<String, (u64, Option<String>)>,
}

impl RecordedTelemetry {
    pub(in crate::job) fn load(metrics_dir: &Path, boundary: Option<&Path>) -> Self {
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
    pub(in crate::job) fn from_in_memory_bytes(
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

    /// Creates an empty incremental telemetry buffer for live `watch` polling,
    /// avoiding per-refresh full-file tail re-reads.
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
    /// retaining the newest timestamp group of each stream.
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
    pub(in crate::job) fn from_lines(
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

    /// Total host core count across distinct nodes seen in `cpu.jsonl`.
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
    /// clipped to `window`).
    #[must_use]
    pub(crate) fn total_step_cpu_seconds(&self, window: Option<(u64, u64)>) -> Option<f64> {
        let slurm = self.slurm.as_ref()?;
        total_slurm_step_cpu_seconds(&slurm.rows, window)
    }

    /// Resolves requested CPU cores for the job from recorded `AllocTRES` or
    /// the config snapshot.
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

    pub(in crate::job) fn reconciled_collectors(&self) -> Vec<CollectorStatus> {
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

    pub(in crate::job) fn latest_timestamp(&self) -> Option<u64> {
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

    pub(in crate::job) fn skipped(&self) -> usize {
        self.skipped_gpu + self.skipped_cpu + self.skipped_coverage
    }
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
/// already carries up-to-date sticky coverage counters.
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
/// before the newest `sampled_at` group) to cut peak telemetry RAM. Every
/// rollup, pattern detector, integrator, and chart reads only the fields
/// retained here; `stats` reads snapshot-only fields solely from the last tick.
pub(super) fn compact_historical_gpu_rows(rows: &mut [GpuDeviceSampleRow]) {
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
