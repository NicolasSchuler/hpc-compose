//! Shared telemetry coverage and step-metrics models.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::spec::{ComposeSpec, EffectiveComposeConfig};
use crate::tracked_paths;

use super::model::SubmissionRecord;
use super::record::{
    latest_or_attempt_child_bounded, path_within_boundary, runtime_job_root_for_record,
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

    /// Returns a stable, non-color warning when coverage is incomplete.
    #[must_use]
    pub fn warning(&self, collector: &str) -> Option<String> {
        let expected = self.expected_nodes.max(1);
        let incomplete = self.degraded
            || self.scope == CollectorCoverageScope::BatchNode
            || (self.scope == CollectorCoverageScope::Unknown && expected > 1)
            || self.observed_nodes < expected && self.observed_nodes > 0;
        if !incomplete {
            return None;
        }
        let collector = collector.to_ascii_uppercase();
        let detail = match self.scope {
            CollectorCoverageScope::BatchNode => "covers batch node only".to_string(),
            CollectorCoverageScope::Allocation if self.observed_nodes >= expected => {
                "had degraded coverage intervals".to_string()
            }
            CollectorCoverageScope::Allocation if self.observed_nodes > 0 => {
                "covers only part of the allocation".to_string()
            }
            CollectorCoverageScope::Allocation => "has no allocation samples".to_string(),
            CollectorCoverageScope::Unknown if self.observed_nodes == 0 => {
                "coverage is unavailable".to_string()
            }
            CollectorCoverageScope::Unknown => "coverage is unknown".to_string(),
        };
        Some(format!(
            "TELEMETRY DEGRADED: {collector} {detail} ({}/{expected})",
            self.observed_nodes
        ))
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
    if !path_within_boundary(&path, archive_boundary) {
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
    let path = tracked_paths::coverage_metrics_path(&metrics_dir_for_record_bounded(
        record,
        archive_boundary,
    ));
    if !path_within_boundary(&path, archive_boundary) {
        return Vec::new();
    }
    let Ok(raw) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    raw.lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                return None;
            }
            serde_json::from_str::<CoverageEvent>(trimmed).ok()
        })
        .collect()
}

/// Reconciles collector coverage metadata with persisted `coverage.jsonl` events
/// so transient degradation recorded in `coverage.jsonl` remains sticky even if
/// a later tick or teardown snapshot overwrote `meta.json`.
pub(crate) fn reconcile_coverage_with_events(
    collectors: &mut [CollectorStatus],
    events: &[CoverageEvent],
) {
    if events.is_empty() {
        return;
    }
    let mut degraded_counts: BTreeMap<&str, u64> = BTreeMap::new();
    let mut first_reasons: BTreeMap<&str, String> = BTreeMap::new();
    for event in events {
        if event.degraded {
            *degraded_counts.entry(event.collector.as_str()).or_insert(0) += 1;
            if let Some(reason) = event.reason.as_deref().filter(|r| !r.trim().is_empty()) {
                first_reasons
                    .entry(event.collector.as_str())
                    .or_insert_with(|| reason.to_string());
            }
        }
    }
    for collector in collectors.iter_mut() {
        let Some(&ticks) = degraded_counts.get(collector.name.as_str()) else {
            continue;
        };
        if ticks == 0 {
            continue;
        }
        let cov = collector.coverage.get_or_insert(CollectorCoverage {
            scope: CollectorCoverageScope::Unknown,
            expected_nodes: 1,
            observed_nodes: 0,
            degraded: true,
            degraded_ticks: Some(ticks),
            reason: None,
        });
        cov.degraded = true;
        cov.degraded_ticks = Some(cov.degraded_ticks.unwrap_or(0).max(ticks));
        if cov.reason.as_deref().is_none_or(|r| r.trim().is_empty()) {
            cov.reason = first_reasons
                .get(collector.name.as_str())
                .cloned()
                .or_else(|| Some("transient degraded coverage recorded".to_string()));
        }
    }
}

pub(crate) fn expected_nodes_for_record(spec_path: &Path, record: &SubmissionRecord) -> u32 {
    record
        .config_snapshot_yaml
        .as_deref()
        .and_then(|yaml| serde_norway::from_str::<EffectiveComposeConfig>(yaml).ok())
        .map(|config| config.slurm.nodes.unwrap_or(1))
        .or_else(|| {
            ComposeSpec::load(spec_path)
                .ok()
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
            degraded_ticks: None,
            reason: Some("legacy collector metadata does not report node coverage".to_string()),
        });
    coverage.expected_nodes = coverage.expected_nodes.max(expected_nodes);
    if coverage.degraded_ticks.unwrap_or(0) > 0 {
        coverage.degraded = true;
    }
    if coverage.expected_nodes > 1
        && (coverage.scope == CollectorCoverageScope::Unknown
            || coverage.observed_nodes < coverage.expected_nodes)
    {
        coverage.degraded = true;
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
        .filter(|collector| matches!(collector.name.as_str(), "gpu" | "cpu"))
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
            degraded_ticks: Some(1),
            reason: Some("nvidia-smi unavailable".into()),
        };
        assert_eq!(
            unavailable.warning("gpu").as_deref(),
            Some("TELEMETRY DEGRADED: GPU coverage is unavailable (0/4)")
        );

        let sticky_degraded = CollectorCoverage {
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes: 2,
            degraded: true,
            degraded_ticks: Some(1),
            reason: Some("sampler_timeout".into()),
        };
        assert_eq!(
            sticky_degraded.warning("cpu").as_deref(),
            Some("TELEMETRY DEGRADED: CPU had degraded coverage intervals (2/2)")
        );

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
}
