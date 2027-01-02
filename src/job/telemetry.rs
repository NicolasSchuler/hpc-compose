//! Shared telemetry coverage and step-metrics models.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::spec::{EffectiveComposeConfig, MetricsCollector};
use crate::tracked_paths;

use super::model::SubmissionRecord;
use super::record::{
    is_regular_file_within_boundary, latest_or_attempt_child_bounded, load_recorded_spec,
    runtime_job_root_for_record,
};

/// One Slurm step metrics row as presented by `hpc-compose stats`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct StepStats {
    pub step_id: String,
    pub ntasks: String,
    pub ave_cpu: String,
    pub ave_rss: String,
    pub max_rss: String,
    pub alloc_tres: String,
    pub tres_usage_in_ave: String,
    pub alloc_tres_map: BTreeMap<String, String>,
    pub usage_tres_in_ave_map: BTreeMap<String, String>,
    pub gpu_count: Option<String>,
    pub gpu_util: Option<String>,
    pub gpu_mem: Option<String>,
}

impl StepStats {
    pub(super) fn has_live_gpu_metrics(&self) -> bool {
        self.gpu_util.is_some() || self.gpu_mem.is_some()
    }
}

/// Availability metadata for one configured metrics collector.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CollectorStatus {
    pub name: String,
    pub enabled: bool,
    pub available: bool,
    pub note: Option<String>,
    pub last_sampled_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage: Option<CollectorCoverage>,
}

impl CollectorStatus {
    /// Parses `self.name` into a known [`MetricsCollector`].
    #[must_use]
    pub(crate) fn collector_kind(&self) -> Option<MetricsCollector> {
        MetricsCollector::from_wire_name(&self.name)
    }
}

/// Node scope covered by one job-local metrics collector.
#[allow(missing_docs)]
#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum CollectorCoverageScope {
    Allocation,
    BatchNode,
    #[default]
    Unknown,
}

impl CollectorCoverageScope {
    /// Stable snake-case label used by human-readable output.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Allocation => "allocation",
            Self::BatchNode => "batch_node",
            Self::Unknown => "unknown",
        }
    }
}

/// Evidence completeness for one node-scoped metrics collector.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct CollectorCoverage {
    #[serde(default)]
    pub scope: CollectorCoverageScope,
    #[serde(default)]
    pub expected_nodes: u32,
    #[serde(default)]
    pub observed_nodes: u32,
    #[serde(default)]
    pub degraded: bool,
    /// Whether the most recent coverage ticks are still incomplete. `None` when no
    /// per-tick coverage events exist (legacy runs); `degraded` keeps meaning
    /// "was degraded at some point during the run".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub currently_degraded: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub degraded_ticks: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl CollectorCoverage {
    /// Returns whether this evidence can support allocation-wide conclusions.
    #[must_use]
    pub fn supports_allocation_conclusions(&self, expected_nodes: u32) -> bool {
        let expected_nodes = self.expected_nodes.max(expected_nodes).max(1);
        if self.degraded || self.scope == CollectorCoverageScope::BatchNode {
            return false;
        }
        expected_nodes == 1
            || (self.scope == CollectorCoverageScope::Allocation
                && self.observed_nodes >= expected_nodes)
    }

    /// Returns whether the latest coverage ticks are still incomplete, falling
    /// back to the run-wide `degraded` flag when no per-tick events exist.
    #[must_use]
    pub fn is_currently_degraded(&self) -> bool {
        self.currently_degraded.unwrap_or(self.degraded)
    }

    /// Whether the collector misses part of the allocation right now: its
    /// latest ticks are incomplete, it samples the batch node only, its node
    /// scope is unknown on a multi-node allocation, or only some nodes report.
    #[must_use]
    pub fn is_incomplete_now(&self) -> bool {
        let expected = self.expected_nodes.max(1);
        self.is_currently_degraded()
            || self.scope == CollectorCoverageScope::BatchNode
            || (self.scope == CollectorCoverageScope::Unknown && expected > 1)
            || (self.observed_nodes > 0 && self.observed_nodes < expected)
    }

    /// Returns a stable, non-color warning when the evidence for this run is
    /// incomplete, including gaps that have since recovered.
    #[must_use]
    pub fn warning(&self, collector: &str) -> Option<String> {
        let expected = self.expected_nodes.max(1);
        let collector = collector.to_ascii_uppercase();
        if !self.is_incomplete_now() {
            return self.degraded.then(|| {
                format!(
                    "TELEMETRY GAPS: {collector} telemetry was interrupted earlier ({}/{expected} nodes reporting)",
                    self.observed_nodes
                )
            });
        }
        let detail = match self.scope {
            CollectorCoverageScope::BatchNode => "covers batch node only",
            // Every node reports in the latest metadata, so only the per-tick
            // history says the collector is incomplete: its latest ticks when
            // per-tick events exist, otherwise the run-wide flag of a legacy
            // run, which cannot tell whether the collector recovered.
            CollectorCoverageScope::Allocation if self.observed_nodes >= expected => {
                if self.currently_degraded.is_some() {
                    "telemetry was interrupted in the latest samples"
                } else {
                    "telemetry was interrupted during the run"
                }
            }
            CollectorCoverageScope::Allocation if self.observed_nodes > 0 => {
                "covers only part of the allocation"
            }
            CollectorCoverageScope::Allocation => "has no allocation samples",
            CollectorCoverageScope::Unknown if self.observed_nodes == 0 => {
                "telemetry is unavailable"
            }
            CollectorCoverageScope::Unknown => "node scope is unknown",
        };
        Some(format!(
            "TELEMETRY DEGRADED: {collector} {detail} ({}/{expected})",
            self.observed_nodes
        ))
    }

    /// Returns the [`Self::warning`] text only while the collector is
    /// incomplete right now; a gap that has since recovered yields `None`.
    #[must_use]
    pub fn live_warning(&self, collector: &str) -> Option<String> {
        if !self.is_incomplete_now() {
            return None;
        }
        self.warning(collector)
    }

    /// Returns a concise explanation suitable for machine-readable report notes.
    #[must_use]
    pub fn confidence_note(&self, collector: &str) -> Option<String> {
        self.warning(collector).map(|warning| {
            let mut note = warning;
            if let Some(reason) = self.reason.as_deref()
                && !reason.trim().is_empty()
            {
                note.push_str(": ");
                note.push_str(reason);
            }
            note
        })
    }
}

/// Lightweight collector coverage row exposed by status and analysis reports.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct CollectorCoverageSummary {
    pub collector: String,
    pub coverage: CollectorCoverage,
}

impl CollectorCoverageSummary {
    /// Parses `self.collector` into a known [`MetricsCollector`].
    #[must_use]
    pub(crate) fn collector_kind(&self) -> Option<MetricsCollector> {
        MetricsCollector::from_wire_name(&self.collector)
    }
}

/// One per-interval coverage record appended to `<metrics-dir>/coverage.jsonl`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct CoverageEvent {
    pub ts: u64,
    pub collector: String,
    #[serde(default)]
    pub scope: CollectorCoverageScope,
    #[serde(default)]
    pub expected_nodes: u32,
    #[serde(default)]
    pub observed_nodes: u32,
    #[serde(default)]
    pub degraded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl CoverageEvent {
    /// Parses `self.collector` into a known [`MetricsCollector`].
    #[must_use]
    pub(crate) fn collector_kind(&self) -> Option<MetricsCollector> {
        MetricsCollector::from_wire_name(&self.collector)
    }
}

/// Allowlisted hardware/driver summary for one GPU recorded in `host.json`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct HostGpuFact {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vendor: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub driver_version: Option<String>,
    #[serde(default)]
    pub memory_total_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mig_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mig_profile: Option<String>,
}

/// Always-on redaction-safe hardware and runtime facts written to `<job>/host.json`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct HostFacts {
    #[serde(default = "default_host_facts_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub captured_at_unix: Option<u64>,
    #[serde(default)]
    pub nodelist: Option<String>,
    #[serde(default)]
    pub node_count: Option<u32>,
    #[serde(default)]
    pub primary_node: Option<String>,
    #[serde(default)]
    pub kernel: Option<String>,
    #[serde(default)]
    pub arch: Option<String>,
    #[serde(default)]
    pub slurm_version: Option<String>,
    #[serde(default)]
    pub runtime_backend: Option<String>,
    #[serde(default)]
    pub runtime_version: Option<String>,
    #[serde(default)]
    pub gpus: Vec<HostGpuFact>,
}

fn default_host_facts_schema_version() -> u32 {
    1
}

/// Returns the tracked metrics directory for a submission record.
pub fn metrics_dir_for_record(record: &SubmissionRecord) -> PathBuf {
    metrics_dir_for_record_bounded(record, None)
}

/// Returns the tracked metrics directory bounded by an optional canonical archive root.
pub(crate) fn metrics_dir_for_record_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> PathBuf {
    latest_or_attempt_child_bounded(
        &runtime_job_root_for_record(record),
        archive_boundary,
        tracked_paths::METRICS_DIR_NAME,
    )
}

/// Returns the tracked `host.json` path for a submission record.
pub fn host_facts_path_for_record(record: &SubmissionRecord) -> PathBuf {
    host_facts_path_for_record_bounded(record, None)
}

/// Returns the tracked `host.json` path bounded by an optional canonical archive root.
pub(crate) fn host_facts_path_for_record_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> PathBuf {
    latest_or_attempt_child_bounded(
        &runtime_job_root_for_record(record),
        archive_boundary,
        tracked_paths::HOST_FACTS_FILE_NAME,
    )
}

/// Loads always-on hardware/runtime facts from `<job>/host.json` if present and readable.
#[must_use]
pub fn load_host_facts(record: &SubmissionRecord) -> Option<HostFacts> {
    load_host_facts_bounded(record, None)
}

/// Loads always-on hardware/runtime facts strictly within `archive_boundary` when set.
#[must_use]
pub(crate) fn load_host_facts_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> Option<HostFacts> {
    let path = host_facts_path_for_record_bounded(record, archive_boundary);
    if !is_regular_file_within_boundary(&path, archive_boundary) {
        return None;
    }
    let raw = std::fs::read_to_string(path).ok()?;
    serde_json::from_str::<HostFacts>(&raw).ok()
}

/// Loads per-interval coverage events from `<metrics-dir>/coverage.jsonl`.
#[must_use]
pub fn load_coverage_events(record: &SubmissionRecord) -> Vec<CoverageEvent> {
    load_coverage_events_bounded(record, None)
}

/// Loads per-interval coverage events strictly within `archive_boundary` when set.
#[must_use]
pub(crate) fn load_coverage_events_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> Vec<CoverageEvent> {
    load_coverage_events_with_skips_bounded(record, archive_boundary).0
}

/// Loads per-interval coverage events strictly within `archive_boundary` when set,
/// returning `(events, skipped_malformed_lines)` so callers can disclose corrupt rows.
#[must_use]
pub(crate) fn load_coverage_events_with_skips_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> (Vec<CoverageEvent>, usize) {
    let path = tracked_paths::coverage_metrics_path(&metrics_dir_for_record_bounded(
        record,
        archive_boundary,
    ));
    read_telemetry_jsonl(&path, archive_boundary)
}

/// Maximum bytes streamed from a single telemetry JSONL file by bounded
/// readers such as `slurm.jsonl` peak-RSS scanning.
pub(crate) const MAX_BOUNDED_TELEMETRY_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum JSONL lines streamed from a single telemetry file by bounded readers.
pub(crate) const MAX_BOUNDED_TELEMETRY_LINES: usize = 500_000;

/// Maximum bytes buffered for a single JSONL line before that line is skipped.
const MAX_BOUNDED_TELEMETRY_LINE_BYTES: usize = 1024 * 1024;

/// Parses newline-delimited telemetry records directly from an in-memory byte
/// slice using the same per-line skip rules as [`read_telemetry_jsonl`].
#[cfg(any(test, feature = "fuzzing"))]
pub(super) fn parse_telemetry_jsonl_bytes<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
) -> (Vec<T>, usize) {
    let mut rows = Vec::new();
    let mut skipped = 0usize;
    for raw_line in bytes.split(|&b| b == b'\n') {
        match std::str::from_utf8(raw_line) {
            Ok(line) => append_telemetry_row(line, &mut rows, &mut skipped),
            Err(_) => skipped += 1,
        }
    }
    (rows, skipped)
}

/// Read recorded telemetry one row at a time. A malformed JSON or UTF-8 line
/// contributes one skip and does not invalidate observations on either side.
pub(crate) fn read_telemetry_jsonl<T: serde::de::DeserializeOwned>(
    path: &Path,
    archive_boundary: Option<&Path>,
) -> (Vec<T>, usize) {
    if !is_regular_file_within_boundary(path, archive_boundary) {
        return (Vec::new(), 0);
    }
    let Ok(file) = std::fs::File::open(path) else {
        return (Vec::new(), 0);
    };
    #[cfg(test)]
    telemetry_io::opened(path);
    let mut reader = BufReader::new(file);
    let mut buffer = Vec::new();
    let mut rows = Vec::new();
    let mut skipped = 0usize;
    loop {
        buffer.clear();
        match reader.read_until(b'\n', &mut buffer) {
            Ok(0) => break,
            Ok(_bytes) => {
                #[cfg(test)]
                telemetry_io::read(_bytes);
                match std::str::from_utf8(&buffer) {
                    Ok(line) => append_telemetry_row(line, &mut rows, &mut skipped),
                    Err(_) => skipped += 1,
                }
            }
            Err(_) => break,
        }
    }
    (rows, skipped)
}

/// Reads one newline-terminated line into `out`, capping buffered memory at
/// `max_line_bytes` while draining any overflow bytes through the next `\n`.
fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    out: &mut Vec<u8>,
    max_line_bytes: usize,
) -> std::io::Result<(usize, bool)> {
    out.clear();
    let mut consumed = 0usize;
    let mut exceeded = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok((consumed, exceeded));
        }
        let (take, found_newline) = match available.iter().position(|&b| b == b'\n') {
            Some(pos) => (pos + 1, true),
            None => (available.len(), false),
        };
        if !exceeded {
            if out.len().saturating_add(take) <= max_line_bytes {
                out.extend_from_slice(&available[..take]);
            } else {
                out.clear();
                exceeded = true;
            }
        }
        reader.consume(take);
        consumed = consumed.saturating_add(take);
        if found_newline {
            return Ok((consumed, exceeded));
        }
    }
}

/// Streams JSONL records from `path` with strict symlink rejection
/// (`symlink_metadata`), optional canonical `archive_boundary` confinement,
/// and hard byte/line caps.
///
/// Returns `Some((visited_rows, skipped_lines, truncated))` or `None` when
/// `path` is missing, a symlink, not a regular file, or escapes
/// `archive_boundary`.
pub(crate) fn visit_telemetry_jsonl_bounded<T, F>(
    path: &Path,
    archive_boundary: Option<&Path>,
    max_bytes: u64,
    max_lines: usize,
    mut on_row: F,
) -> Option<(usize, usize, bool)>
where
    T: serde::de::DeserializeOwned,
    F: FnMut(T),
{
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return None;
    }
    if archive_boundary.is_some() && !is_regular_file_within_boundary(path, archive_boundary) {
        return None;
    }
    let file = std::fs::File::open(path).ok()?;
    #[cfg(test)]
    telemetry_io::opened(path);
    let mut reader = BufReader::new(std::io::Read::take(file, max_bytes));
    let mut buffer = Vec::new();
    let mut visited = 0usize;
    let mut skipped = 0usize;
    let mut lines_read = 0usize;
    let mut bytes_read = 0u64;
    let mut truncated = meta.len() > max_bytes;
    loop {
        if lines_read >= max_lines {
            if reader.fill_buf().is_ok_and(|buf| !buf.is_empty()) {
                truncated = true;
            }
            break;
        }
        match read_bounded_line(&mut reader, &mut buffer, MAX_BOUNDED_TELEMETRY_LINE_BYTES) {
            Ok((0, _)) => break,
            Ok((consumed, exceeded_line_cap)) => {
                #[cfg(test)]
                telemetry_io::read(consumed);
                bytes_read = bytes_read.saturating_add(consumed as u64);
                lines_read += 1;
                if exceeded_line_cap {
                    skipped += 1;
                    continue;
                }
                if bytes_read >= max_bytes && !buffer.ends_with(b"\n") && meta.len() > max_bytes {
                    // Drop the torn trailing line cut off by the byte cap.
                    truncated = true;
                    break;
                }
                match std::str::from_utf8(&buffer) {
                    Ok(line) => {
                        let trimmed = line.trim();
                        if !trimmed.is_empty() {
                            match serde_json::from_str::<T>(trimmed) {
                                Ok(row) => {
                                    on_row(row);
                                    visited += 1;
                                }
                                Err(_) => skipped += 1,
                            }
                        }
                    }
                    Err(_) => skipped += 1,
                }
            }
            Err(_) => break,
        }
    }
    Some((visited, skipped, truncated))
}

pub(super) fn append_telemetry_row<T: serde::de::DeserializeOwned>(
    line: &str,
    rows: &mut Vec<T>,
    skipped: &mut usize,
) {
    let line = line.trim();
    if !line.is_empty() {
        match serde_json::from_str(line) {
            Ok(row) => rows.push(row),
            Err(_) => *skipped += 1,
        }
    }
}

#[cfg(test)]
pub(crate) mod telemetry_io {
    use std::cell::RefCell;
    use std::path::{Path, PathBuf};

    #[derive(Default)]
    pub(crate) struct Reads {
        pub(crate) opened: Vec<PathBuf>,
        pub(crate) bytes: usize,
    }

    thread_local! {
        static READS: RefCell<Reads> = RefCell::default();
    }

    pub(super) fn opened(path: &Path) {
        READS.with_borrow_mut(|reads| reads.opened.push(path.to_owned()));
    }

    pub(super) fn read(bytes: usize) {
        READS.with_borrow_mut(|reads| reads.bytes += bytes);
    }

    pub(crate) fn take() -> Reads {
        READS.take()
    }
}

/// Number of most recent coverage ticks that must all be complete before a
/// collector counts as recovered (`currently_degraded == Some(false)`).
pub(crate) const COVERAGE_RECOVERY_CLEAN_TICKS: usize = 3;

/// Whether one coverage tick missed part of the allocation: it was flagged
/// degraded, observed no node or fewer nodes than expected, fell back to
/// batch-node-only scope on a multi-node allocation, or could not tell which
/// nodes a multi-node allocation covered.
pub(crate) fn coverage_event_is_incomplete(event: &CoverageEvent) -> bool {
    event.degraded
        || event.observed_nodes == 0
        || event.observed_nodes < event.expected_nodes
        || (event.expected_nodes > 1
            && matches!(
                event.scope,
                CollectorCoverageScope::Unknown | CollectorCoverageScope::BatchNode
            ))
}

/// Whether `collector` observed the whole allocation on every tick it recorded
/// at or after `since_unix`: `None` when it recorded no coverage event since
/// then (for example a run without per-tick events), otherwise `Some(true)`
/// iff none of those events is incomplete ([`coverage_event_is_incomplete`])
/// or observed fewer nodes than `expected_nodes`, the allocation size the
/// caller expects.
///
/// There is deliberately no upper bound. The sampler stamps a tick's samples
/// when collection starts and appends the tick's event when collection ends;
/// that can be more than one sampling interval later when a node times out,
/// and a tick that produced no sample at all still appends its event. Ticks
/// never overlap, so a caller that passes the timestamp of its oldest sample
/// sees every tick from that sample onwards, including the newest one and any
/// later tick without samples, and no tick before it.
pub(crate) fn coverage_complete_since(
    events: &[CoverageEvent],
    collector: &str,
    since_unix: u64,
    expected_nodes: u32,
) -> Option<bool> {
    let mut since = events
        .iter()
        .filter(|event| event.collector == collector && event.ts >= since_unix)
        .peekable();
    since.peek()?;
    Some(
        !since.any(|event| {
            coverage_event_is_incomplete(event) || event.observed_nodes < expected_nodes
        }),
    )
}

/// Whether `collector` observed all `expected_nodes` on every tick recorded
/// strictly within `[start_unix, end_unix]`: `None` when no coverage event for
/// `collector` falls in that range, otherwise `Some(true)` iff none of those
/// events is incomplete or observed fewer nodes than `expected_nodes`.
///
/// Retrospective terminal watchdog evaluation uses this bounded range so a
/// late node-teardown coverage drop after `end_unix` never retroactively
/// erases an earlier complete idle warning.
pub(crate) fn coverage_complete_in_range(
    events: &[CoverageEvent],
    collector: &str,
    start_unix: u64,
    end_unix: u64,
    expected_nodes: u32,
) -> Option<bool> {
    let mut in_range = events
        .iter()
        .filter(|event| {
            event.collector == collector && event.ts >= start_unix && event.ts <= end_unix
        })
        .peekable();
    in_range.peek()?;
    Some(
        !in_range.any(|event| {
            coverage_event_is_incomplete(event) || event.observed_nodes < expected_nodes
        }),
    )
}

/// Reconciles collector coverage metadata with persisted `coverage.jsonl`
/// events and produces two views per collector:
///
/// - run-wide: transient degradation stays sticky in `degraded`,
///   `degraded_ticks`, and `reason` even if a later tick or the teardown
///   snapshot overwrote `meta.json`;
/// - current: `currently_degraded` is set for every collector with at least
///   one event (and a coverage entry) to whether any of its last
///   [`COVERAGE_RECOVERY_CLEAN_TICKS`] events, in file order, is incomplete.
pub(crate) fn reconcile_coverage_with_events(
    collectors: &mut [CollectorStatus],
    events: &[CoverageEvent],
) {
    if events.is_empty() {
        return;
    }
    let mut degraded_counts: BTreeMap<&str, u64> = BTreeMap::new();
    let mut first_reasons: BTreeMap<&str, String> = BTreeMap::new();
    let mut events_by_collector: BTreeMap<&str, Vec<&CoverageEvent>> = BTreeMap::new();
    for event in events {
        events_by_collector
            .entry(event.collector.as_str())
            .or_default()
            .push(event);
        if coverage_event_is_incomplete(event) {
            *degraded_counts.entry(event.collector.as_str()).or_insert(0) += 1;
            if let Some(reason) = event.reason.as_deref().filter(|r| !r.trim().is_empty()) {
                first_reasons
                    .entry(event.collector.as_str())
                    .or_insert_with(|| reason.to_string());
            }
        }
    }
    for collector in collectors.iter_mut() {
        let Some(collector_events) = events_by_collector.get(collector.name.as_str()) else {
            continue;
        };
        let recent = &collector_events[collector_events
            .len()
            .saturating_sub(COVERAGE_RECOVERY_CLEAN_TICKS)..];
        let currently_degraded = recent
            .iter()
            .any(|event| coverage_event_is_incomplete(event));
        let ticks = degraded_counts
            .get(collector.name.as_str())
            .copied()
            .unwrap_or(0);
        if ticks > 0 {
            let cov = collector.coverage.get_or_insert(CollectorCoverage {
                scope: CollectorCoverageScope::Unknown,
                expected_nodes: 1,
                observed_nodes: 0,
                degraded: true,
                currently_degraded: Some(currently_degraded),
                degraded_ticks: Some(ticks),
                reason: None,
            });
            cov.degraded = true;
            cov.degraded_ticks = Some(cov.degraded_ticks.unwrap_or(0).max(ticks));
            if cov.reason.as_deref().is_none_or(|r| r.trim().is_empty()) {
                cov.reason = first_reasons
                    .get(collector.name.as_str())
                    .cloned()
                    .or_else(|| Some("interruption recorded without a reason".to_string()));
            }
        }
        if let Some(cov) = collector.coverage.as_mut() {
            cov.currently_degraded = Some(currently_degraded);
        }
    }
}

pub(crate) fn expected_nodes_for_record(spec_path: &Path, record: &SubmissionRecord) -> u32 {
    expected_nodes_for_record_with_mode(spec_path, record, false)
}

pub(crate) fn expected_nodes_for_record_with_mode(
    spec_path: &Path,
    record: &SubmissionRecord,
    archive_mode: bool,
) -> u32 {
    record
        .config_snapshot_yaml
        .as_deref()
        .and_then(EffectiveComposeConfig::snapshot_allocation_nodes)
        .or_else(|| {
            (!archive_mode)
                .then(|| load_recorded_spec(spec_path, record).ok())
                .flatten()
                .map(|spec| spec.slurm.allocation_nodes())
        })
        .unwrap_or(1)
        .max(1)
}

pub(crate) fn effective_collector_coverage(
    collectors: &[CollectorStatus],
    collector: &str,
    expected_nodes: u32,
) -> CollectorCoverage {
    let expected_nodes = expected_nodes.max(1);
    let mut coverage = collectors
        .iter()
        .find(|status| status.name == collector)
        .and_then(|status| status.coverage.clone())
        .unwrap_or_else(|| CollectorCoverage {
            scope: CollectorCoverageScope::Unknown,
            expected_nodes,
            observed_nodes: 0,
            degraded: expected_nodes > 1,
            currently_degraded: None,
            degraded_ticks: None,
            reason: Some(
                "legacy collector metadata does not report which nodes were sampled".to_string(),
            ),
        });
    coverage.expected_nodes = coverage.expected_nodes.max(expected_nodes);
    if coverage.degraded_ticks.unwrap_or(0) > 0 {
        coverage.degraded = true;
    }
    if coverage.expected_nodes > 1
        && (matches!(
            coverage.scope,
            CollectorCoverageScope::Unknown | CollectorCoverageScope::BatchNode
        ) || coverage.observed_nodes < coverage.expected_nodes)
    {
        coverage.degraded = true;
        if coverage.currently_degraded.is_some() {
            coverage.currently_degraded = Some(true);
        }
    }
    coverage
}

/// Builds lightweight coverage rows for enabled node-scoped collectors.
#[must_use]
pub fn collector_coverage_summaries(
    collectors: &[CollectorStatus],
    expected_nodes: u32,
) -> Vec<CollectorCoverageSummary> {
    let mut summaries = collectors
        .iter()
        .filter(|collector| collector.enabled)
        .filter(|collector| {
            collector
                .collector_kind()
                .is_some_and(MetricsCollector::is_node_scoped)
        })
        .map(|collector| CollectorCoverageSummary {
            collector: collector.name.clone(),
            coverage: effective_collector_coverage(collectors, &collector.name, expected_nodes),
        })
        .collect::<Vec<_>>();
    summaries.sort_by(|left, right| left.collector.cmp(&right.collector));
    summaries
}

/// Formats all incomplete-coverage warnings in deterministic collector order.
#[must_use]
pub fn telemetry_coverage_warnings(summaries: &[CollectorCoverageSummary]) -> Vec<String> {
    summaries
        .iter()
        .filter_map(|summary| summary.coverage.warning(&summary.collector))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collector_coverage_distinguishes_complete_fallback_unavailable_and_legacy() {
        let complete = CollectorCoverage {
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 4,
            observed_nodes: 4,
            degraded: false,
            currently_degraded: None,
            degraded_ticks: None,
            reason: None,
        };
        assert!(complete.supports_allocation_conclusions(4));
        assert_eq!(complete.warning("gpu"), None);

        let fallback = CollectorCoverage {
            scope: CollectorCoverageScope::BatchNode,
            expected_nodes: 4,
            observed_nodes: 1,
            degraded: true,
            currently_degraded: None,
            degraded_ticks: Some(1),
            reason: Some("multi-node GPU fanout failed through srun".into()),
        };
        assert!(!fallback.supports_allocation_conclusions(4));
        assert_eq!(
            fallback.warning("gpu").as_deref(),
            Some("TELEMETRY DEGRADED: GPU covers batch node only (1/4)")
        );

        let unavailable = CollectorCoverage {
            scope: CollectorCoverageScope::Unknown,
            expected_nodes: 4,
            observed_nodes: 0,
            degraded: true,
            currently_degraded: None,
            degraded_ticks: Some(1),
            reason: Some("nvidia-smi unavailable".into()),
        };
        assert_eq!(
            unavailable.warning("gpu").as_deref(),
            Some("TELEMETRY DEGRADED: GPU telemetry is unavailable (0/4)")
        );

        let unknown_scope = CollectorCoverage {
            scope: CollectorCoverageScope::Unknown,
            expected_nodes: 4,
            observed_nodes: 2,
            degraded: true,
            currently_degraded: None,
            degraded_ticks: None,
            reason: None,
        };
        assert_eq!(
            unknown_scope.warning("gpu").as_deref(),
            Some("TELEMETRY DEGRADED: GPU node scope is unknown (2/4)")
        );

        let sticky_degraded = CollectorCoverage {
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes: 2,
            degraded: true,
            currently_degraded: None,
            degraded_ticks: Some(1),
            reason: Some("sampler_timeout".into()),
        };
        // No per-tick events (legacy run): the run-wide flag cannot tell
        // whether the collector recovered, so the wording says "during the run".
        assert_eq!(
            sticky_degraded.warning("cpu").as_deref(),
            Some("TELEMETRY DEGRADED: CPU telemetry was interrupted during the run (2/2)")
        );
        assert_eq!(
            sticky_degraded.live_warning("cpu"),
            sticky_degraded.warning("cpu")
        );
        for warning in [
            fallback.warning("gpu"),
            unavailable.warning("gpu"),
            unknown_scope.warning("gpu"),
            sticky_degraded.warning("cpu"),
        ] {
            let warning = warning.expect("warning");
            assert!(
                !warning.to_ascii_lowercase().contains("coverage"),
                "user-facing warnings name telemetry, not coverage: {warning}"
            );
        }

        let legacy: CollectorStatus = serde_json::from_str(
            r#"{"name":"gpu","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:00Z"}"#,
        )
        .expect("legacy collector metadata");
        assert!(legacy.coverage.is_none());
        let synthesized = effective_collector_coverage(&[legacy], "gpu", 4);
        assert_eq!(synthesized.scope, CollectorCoverageScope::Unknown);
        assert!(synthesized.degraded);
        assert!(!synthesized.supports_allocation_conclusions(4));
    }

    #[test]
    fn collector_coverage_summaries_are_deterministic() {
        let status = |name: &str, enabled: bool| CollectorStatus {
            name: name.to_string(),
            enabled,
            available: true,
            note: None,
            last_sampled_at: None,
            coverage: Some(CollectorCoverage {
                scope: CollectorCoverageScope::BatchNode,
                expected_nodes: 4,
                observed_nodes: 1,
                degraded: true,
                currently_degraded: None,
                degraded_ticks: Some(1),
                reason: None,
            }),
        };

        let summaries = collector_coverage_summaries(
            &[
                status("gpu", true),
                status("cpu", true),
                status("gpu", false),
            ],
            4,
        );

        assert_eq!(
            summaries
                .iter()
                .map(|summary| summary.collector.as_str())
                .collect::<Vec<_>>(),
            vec!["cpu", "gpu"]
        );
    }

    fn two_node_coverage_event(
        ts: u64,
        collector: &str,
        observed_nodes: u32,
        degraded: bool,
    ) -> CoverageEvent {
        CoverageEvent {
            ts,
            collector: collector.to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes,
            degraded,
            reason: degraded.then(|| "sampler_timeout".to_string()),
        }
    }

    fn two_node_collector(name: &str) -> CollectorStatus {
        CollectorStatus {
            name: name.to_string(),
            enabled: true,
            available: true,
            note: None,
            last_sampled_at: None,
            coverage: Some(CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 2,
                degraded: false,
                currently_degraded: None,
                degraded_ticks: None,
                reason: None,
            }),
        }
    }

    fn reconciled_coverage(name: &str, events: &[CoverageEvent]) -> CollectorCoverage {
        let mut collectors = vec![two_node_collector(name)];
        reconcile_coverage_with_events(&mut collectors, events);
        collectors
            .remove(0)
            .coverage
            .expect("reconciled collector keeps its coverage")
    }

    #[test]
    fn coverage_event_is_incomplete_flags_missing_or_unscoped_nodes() {
        let complete = two_node_coverage_event(100, "cpu", 2, false);
        assert!(!coverage_event_is_incomplete(&complete));
        assert!(coverage_event_is_incomplete(&two_node_coverage_event(
            100, "cpu", 2, true
        )));
        assert!(coverage_event_is_incomplete(&two_node_coverage_event(
            100, "cpu", 1, false
        )));
        assert!(coverage_event_is_incomplete(&two_node_coverage_event(
            100, "cpu", 0, false
        )));
        let unscoped = CoverageEvent {
            scope: CollectorCoverageScope::Unknown,
            ..complete.clone()
        };
        assert!(coverage_event_is_incomplete(&unscoped));
        let single_node_unscoped = CoverageEvent {
            scope: CollectorCoverageScope::Unknown,
            expected_nodes: 1,
            observed_nodes: 1,
            ..complete
        };
        assert!(!coverage_event_is_incomplete(&single_node_unscoped));
    }

    #[test]
    fn currently_degraded_needs_three_clean_ticks_while_degraded_stays_sticky() {
        let mut events = vec![
            two_node_coverage_event(100, "cpu", 1, true),
            two_node_coverage_event(110, "cpu", 2, false),
            two_node_coverage_event(120, "cpu", 2, false),
        ];
        let after_two_clean_ticks = reconciled_coverage("cpu", &events);
        assert!(after_two_clean_ticks.degraded);
        assert_eq!(after_two_clean_ticks.degraded_ticks, Some(1));
        assert_eq!(after_two_clean_ticks.currently_degraded, Some(true));
        assert!(after_two_clean_ticks.is_currently_degraded());

        events.push(two_node_coverage_event(130, "cpu", 2, false));
        let after_three_clean_ticks = reconciled_coverage("cpu", &events);
        assert!(
            after_three_clean_ticks.degraded,
            "run-wide degradation stays sticky after recovery"
        );
        assert_eq!(after_three_clean_ticks.degraded_ticks, Some(1));
        assert_eq!(
            after_three_clean_ticks.reason.as_deref(),
            Some("sampler_timeout")
        );
        assert_eq!(after_three_clean_ticks.currently_degraded, Some(false));
        assert!(!after_three_clean_ticks.is_currently_degraded());

        events.push(two_node_coverage_event(140, "cpu", 1, false));
        let after_unflagged_partial_tick = reconciled_coverage("cpu", &events);
        assert_eq!(
            after_unflagged_partial_tick.currently_degraded,
            Some(true),
            "a tick that misses a node counts as incomplete even without the degraded flag"
        );
    }

    #[test]
    fn currently_degraded_is_false_when_every_tick_was_complete() {
        let events = vec![
            two_node_coverage_event(100, "cpu", 2, false),
            two_node_coverage_event(110, "cpu", 2, false),
        ];
        let coverage = reconciled_coverage("cpu", &events);
        assert!(!coverage.degraded);
        assert_eq!(coverage.degraded_ticks, None);
        assert_eq!(coverage.currently_degraded, Some(false));

        let mut without_coverage = two_node_collector("cpu");
        without_coverage.coverage = None;
        let mut collectors = vec![without_coverage];
        reconcile_coverage_with_events(&mut collectors, &events);
        assert_eq!(
            collectors[0].coverage, None,
            "clean ticks do not invent coverage for collectors without metadata"
        );
    }

    #[test]
    fn reconcile_creates_coverage_with_current_state_for_collectors_without_metadata() {
        let mut without_coverage = two_node_collector("gpu");
        without_coverage.coverage = None;
        let mut collectors = vec![without_coverage];
        reconcile_coverage_with_events(
            &mut collectors,
            &[
                two_node_coverage_event(100, "gpu", 0, true),
                two_node_coverage_event(110, "gpu", 2, false),
            ],
        );
        let coverage = collectors[0].coverage.as_ref().expect("created coverage");
        assert_eq!(coverage.scope, CollectorCoverageScope::Unknown);
        assert!(coverage.degraded);
        assert_eq!(coverage.degraded_ticks, Some(1));
        assert_eq!(coverage.reason.as_deref(), Some("sampler_timeout"));
        assert_eq!(coverage.currently_degraded, Some(true));
    }

    #[test]
    fn currently_degraded_falls_back_to_degraded_without_coverage_events() {
        let other_collector_only = [two_node_coverage_event(100, "gpu", 1, true)];
        for events in [&[][..], &other_collector_only[..]] {
            let clean = reconciled_coverage("cpu", events);
            assert_eq!(clean.currently_degraded, None);
            assert!(!clean.is_currently_degraded());
        }

        let mut legacy_degraded = two_node_collector("cpu");
        if let Some(coverage) = legacy_degraded.coverage.as_mut() {
            coverage.degraded = true;
        }
        let mut collectors = vec![legacy_degraded];
        reconcile_coverage_with_events(&mut collectors, &[]);
        let coverage = collectors[0].coverage.as_ref().expect("coverage");
        assert_eq!(coverage.currently_degraded, None);
        assert!(coverage.is_currently_degraded());
    }

    #[test]
    fn live_warning_clears_after_recovery_while_warning_reports_the_earlier_gap() {
        let mut events = vec![
            two_node_coverage_event(100, "cpu", 1, true),
            two_node_coverage_event(110, "cpu", 2, false),
            two_node_coverage_event(120, "cpu", 2, false),
        ];
        let still_recovering = reconciled_coverage("cpu", &events);
        assert_eq!(
            still_recovering.live_warning("cpu").as_deref(),
            Some("TELEMETRY DEGRADED: CPU telemetry was interrupted in the latest samples (2/2)")
        );

        events.push(two_node_coverage_event(130, "cpu", 2, false));
        let recovered = reconciled_coverage("cpu", &events);
        assert_eq!(recovered.live_warning("cpu"), None);
        assert_eq!(
            recovered.warning("cpu").as_deref(),
            Some("TELEMETRY GAPS: CPU telemetry was interrupted earlier (2/2 nodes reporting)")
        );
        assert_eq!(
            recovered.confidence_note("cpu").as_deref(),
            Some(
                "TELEMETRY GAPS: CPU telemetry was interrupted earlier (2/2 nodes reporting): sampler_timeout"
            )
        );

        let batch_node_only = CollectorCoverage {
            scope: CollectorCoverageScope::BatchNode,
            expected_nodes: 4,
            observed_nodes: 1,
            degraded: true,
            currently_degraded: Some(false),
            degraded_ticks: Some(1),
            reason: None,
        };
        assert_eq!(
            batch_node_only.live_warning("gpu").as_deref(),
            Some("TELEMETRY DEGRADED: GPU covers batch node only (1/4)")
        );
    }

    #[test]
    fn coverage_complete_since_ignores_earlier_ticks_and_has_no_upper_bound() {
        let mut events = vec![
            two_node_coverage_event(100, "gpu", 1, true),
            two_node_coverage_event(110, "gpu", 2, false),
            two_node_coverage_event(115, "cpu", 0, true),
            two_node_coverage_event(120, "gpu", 2, false),
        ];
        assert_eq!(
            coverage_complete_since(&events, "gpu", 101, 2),
            Some(true),
            "the gap at 100 ended before the start"
        );
        assert_eq!(
            coverage_complete_since(&events, "gpu", 100, 2),
            Some(false),
            "the start is inclusive"
        );
        assert_eq!(coverage_complete_since(&events, "gpu", 121, 2), None);
        assert_eq!(coverage_complete_since(&events, "cpu", 101, 2), Some(false));
        assert_eq!(coverage_complete_since(&events, "mem", 0, 2), None);

        // A later incomplete tick always counts, however late its event lands.
        events.push(two_node_coverage_event(100_000, "gpu", 1, false));
        assert_eq!(coverage_complete_since(&events, "gpu", 101, 2), Some(false));
    }

    #[test]
    fn coverage_complete_since_requires_the_expected_allocation_size() {
        // The sampler believed in a two-node allocation and saw both nodes.
        let events = [two_node_coverage_event(100, "gpu", 2, false)];
        assert_eq!(coverage_complete_since(&events, "gpu", 100, 2), Some(true));
        assert_eq!(coverage_complete_since(&events, "gpu", 100, 1), Some(true));
        assert_eq!(
            coverage_complete_since(&events, "gpu", 100, 4),
            Some(false),
            "two observed nodes cannot speak for a four-node allocation"
        );
    }

    #[test]
    fn unflagged_partial_and_batch_node_ticks_and_spec_expected_nodes_update_current_degradation() {
        let multi_batch = CoverageEvent {
            ts: 100,
            collector: "gpu".into(),
            scope: CollectorCoverageScope::BatchNode,
            expected_nodes: 2,
            observed_nodes: 2,
            degraded: false,
            reason: None,
        };
        assert!(coverage_event_is_incomplete(&multi_batch));

        // Unflagged partial tick must increment degraded_ticks and set sticky degraded.
        let unflagged_partial = vec![two_node_coverage_event(100, "gpu", 1, false)];
        let reconciled = reconciled_coverage("gpu", &unflagged_partial);
        assert!(reconciled.degraded);
        assert_eq!(reconciled.degraded_ticks, Some(1));
        assert_eq!(reconciled.currently_degraded, Some(true));
        assert!(reconciled.is_incomplete_now());

        // Spec expecting more nodes than observed flips currently_degraded to Some(true).
        let mut collector = two_node_collector("gpu");
        if let Some(cov) = collector.coverage.as_mut() {
            cov.expected_nodes = 1;
            cov.observed_nodes = 1;
            cov.currently_degraded = Some(false);
        }
        let eff = effective_collector_coverage(&[collector], "gpu", 4);
        assert!(eff.degraded);
        assert_eq!(eff.currently_degraded, Some(true));
        assert!(eff.is_incomplete_now());
    }

    #[test]
    fn coverage_complete_in_range_ignores_events_outside_bounds() {
        let events = vec![
            two_node_coverage_event(90, "gpu", 1, true),
            two_node_coverage_event(100, "gpu", 2, false),
            two_node_coverage_event(120, "gpu", 2, false),
            two_node_coverage_event(150, "gpu", 1, true),
        ];
        // Late teardown degradation at ts=150 does not invalidate [100, 120].
        assert_eq!(
            coverage_complete_in_range(&events, "gpu", 100, 120, 2),
            Some(true)
        );
        // Degradation inside [100, 150] returns Some(false).
        assert_eq!(
            coverage_complete_in_range(&events, "gpu", 100, 150, 2),
            Some(false)
        );
        // Range with no events returns None.
        assert_eq!(
            coverage_complete_in_range(&events, "gpu", 125, 145, 2),
            None
        );
    }

    #[test]
    fn visit_telemetry_jsonl_bounded_enforces_symlinks_boundaries_and_caps() {
        #[derive(Debug, Deserialize, PartialEq, Eq)]
        struct Row {
            n: u64,
        }

        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path().join("archive");
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        let file = root.join("rows.jsonl");
        let content = "{\"n\":1}\nnot-json\n{\"n\":2}\n{\"n\":3}\n";
        std::fs::write(&file, content).unwrap();

        // Full bounded read counts visited rows, skips malformed lines, and records telemetry_io.
        let _ = telemetry_io::take();
        let mut seen = Vec::new();
        let res = visit_telemetry_jsonl_bounded::<Row, _>(
            &file,
            Some(&root),
            MAX_BOUNDED_TELEMETRY_BYTES,
            MAX_BOUNDED_TELEMETRY_LINES,
            |row| seen.push(row.n),
        );
        assert_eq!(res, Some((3, 1, false)));
        assert_eq!(seen, vec![1, 2, 3]);
        let reads = telemetry_io::take();
        assert_eq!(reads.opened, vec![file.clone()]);
        assert_eq!(reads.bytes, content.len());

        // Line cap stops cleanly and marks truncated.
        let mut capped_lines = Vec::new();
        let res = visit_telemetry_jsonl_bounded::<Row, _>(&file, Some(&root), 4096, 2, |row| {
            capped_lines.push(row.n)
        });
        assert_eq!(res, Some((1, 1, true)));
        assert_eq!(capped_lines, vec![1]);

        // Byte cap drops torn trailing line and marks truncated.
        let mut capped_bytes = Vec::new();
        let res = visit_telemetry_jsonl_bounded::<Row, _>(&file, Some(&root), 12, 100, |row| {
            capped_bytes.push(row.n)
        });
        assert_eq!(res, Some((1, 0, true)));
        assert_eq!(capped_bytes, vec![1]);

        // Rejects directories and outside-archive files.
        assert_eq!(
            visit_telemetry_jsonl_bounded::<Row, _>(&root, None, 4096, 100, |_| {}),
            None
        );
        let ext = outside.join("ext.jsonl");
        std::fs::write(&ext, "{\"n\":9}\n").unwrap();
        assert_eq!(
            visit_telemetry_jsonl_bounded::<Row, _>(&ext, Some(&root), 4096, 100, |_| {}),
            None
        );

        // Rejects symlinks even in live mode (`archive_boundary == None`).
        #[cfg(unix)]
        {
            let link = root.join("link.jsonl");
            std::os::unix::fs::symlink(&file, &link).unwrap();
            assert_eq!(
                visit_telemetry_jsonl_bounded::<Row, _>(&link, None, 4096, 100, |_| {}),
                None
            );
            assert_eq!(
                visit_telemetry_jsonl_bounded::<Row, _>(&link, Some(&root), 4096, 100, |_| {}),
                None
            );
        }
    }

    #[test]
    fn parse_telemetry_jsonl_bytes_skips_malformed_and_invalid_utf8_lines() {
        #[derive(Debug, PartialEq, serde::Deserialize)]
        struct Row {
            n: u32,
        }
        let mut payload = b"{\"n\":1}\nnot-json\n\n".to_vec();
        payload.extend_from_slice(&[0xff, 0xfe, b'\n']);
        payload.extend_from_slice(b"{\"n\":2}");
        let (rows, skipped) = parse_telemetry_jsonl_bytes::<Row>(&payload);
        assert_eq!(rows, vec![Row { n: 1 }, Row { n: 2 }]);
        assert_eq!(skipped, 2);
    }
}
