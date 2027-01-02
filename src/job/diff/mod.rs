//! Pairwise job comparison, N-way comparison matrix, and spec-against-snapshot diffing.

mod matrix;
mod pairwise;
mod sections;
mod spec_diff;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use serde::Serialize;
use serde_json::Value;

use super::measurement::MeasuredRun;
use super::model::{SubmissionBackend, SubmissionKind, SubmissionRecord};
use super::phases::PhaseTelemetryReport;
use super::provenance::JobProvenance;
use super::runtime_state::FirstFailure;
use super::scheduler::{
    QueueDiagnostics, SchedulerOptions, SchedulerStatus, probe_scheduler_status_many,
};
use super::status::StatusSnapshot;
use super::telemetry::{CollectorCoverageSummary, collector_coverage_summaries};
use super::telemetry_summary::{
    AllocationEvidence, RunTelemetrySummary, primary_collector_sample_count,
    undersampled_comparison_reason,
};

pub(crate) use matrix::build_job_matrix_and_project;
pub use matrix::{
    build_job_matrix_report, build_job_matrix_report_with_archive_mode,
    build_job_matrix_report_with_options,
};
pub use pairwise::{build_job_diff_report, build_job_diff_report_with_archive_mode};
pub(crate) use spec_diff::is_structural_shell_drift_path;
pub use spec_diff::{
    build_spec_diff_report, build_spec_diff_report_with_options, remote_comparison_yaml,
};

/// Documented tolerance for comparing telemetry uptime across runs (5 pp),
/// aligned with `report::comparison::TELEMETRY_UPTIME_SPREAD_TOLERANCE`.
const DIFF_UPTIME_SPREAD_TOLERANCE: f64 = 0.05;

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero_usize(value: &usize) -> bool {
    *value == 0
}

/// Compact comparison between two tracked job submissions.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct JobDiffReport {
    /// Summary metadata for the baseline (left) submission.
    pub left: JobDiffSide,
    /// Summary metadata for the candidate (right) submission.
    pub right: JobDiffSide,
    /// Differences in scheduler outcome, first failure, or per-service exit state.
    pub outcome_changes: Vec<JobDiffChange>,
    /// Differences in tool version, git state, image digests, wrappers, or script digest.
    pub provenance_changes: Vec<JobDiffChange>,
    /// Differences in recorded compute-host hardware and software facts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub host_changes: Vec<JobDiffChange>,
    /// Differences in top-level and per-service Slurm resource requests.
    pub resource_changes: Vec<JobDiffChange>,
    /// Differences across effective Compose configuration fields.
    pub config_changes: Vec<JobDiffChange>,
    /// Runtime, GPU, energy, and application-reported metric comparisons
    /// between the two runs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metric_changes: Vec<JobDiffMetricChange>,
    /// Advisory notes flagging confounders, missing data, or redaction boundaries.
    pub notes: Vec<String>,
}

/// Numeric comparison of one runtime, telemetry, or application metric
/// between two jobs in [`JobDiffReport`].
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct JobDiffMetricChange {
    /// Stable metric identifier (e.g. `wall_seconds`, `gpu_energy_wh`,
    /// `gpu_util_mean_pct`, `idle_gpu_seconds`, `time_to_ready_seconds`,
    /// `peak_gpu_memory_mib`, or `app.<name>`).
    pub metric: String,
    /// Human-readable metric label (e.g. `wall time`, `GPU energy`).
    pub label: String,
    /// Optional display unit (`s`, `Wh`, `%`, `GPU-s`, `MiB`, `tok/s`, etc.).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// `true` when sourced from application-reported metrics.
    #[serde(default, skip_serializing_if = "is_false")]
    pub app_reported: bool,
    /// Value on the left (baseline) run, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left: Option<f64>,
    /// Value on the right (candidate) run, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right: Option<f64>,
    /// `true` when the left value is a lower bound (`≥`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub left_lower_bound: bool,
    /// `true` when the right value is a lower bound (`≥`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub right_lower_bound: bool,
    /// Signed difference (`right - left`), when both sides are present and comparable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<f64>,
    /// Relative percentage change (`(right - left) / |left| * 100`), when
    /// `left` is non-zero and the metric is not itself a percentage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_pct: Option<f64>,
    /// Explanation when the two values should not be compared directly
    /// (e.g. different sampling intervals or telemetry uptime spread > 5 pp).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_comparable_reason: Option<String>,
}

/// One side of a tracked job diff.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct JobDiffSide {
    /// Tracked scheduler job identifier.
    pub job_id: String,
    /// Unix timestamp (seconds) when the job was submitted.
    pub submitted_at: u64,
    /// Primary Compose specification file path for the submission.
    pub compose_file: PathBuf,
    /// Execution backend (`slurm` or `local`).
    pub backend: SubmissionBackend,
    /// Submission kind (`main`, `run`, or `notebook`).
    pub kind: SubmissionKind,
    /// Observed scheduler state string when available.
    pub scheduler_state: Option<String>,
    /// Whether the scheduler or local supervisor reported job failure.
    pub scheduler_failed: Option<bool>,
    /// Chronologically first service failure observed by the supervisor, if any.
    pub first_failure: Option<FirstFailure>,
    /// Per-service status summary projected into the diff report.
    pub services: Vec<JobDiffServiceStatus>,
    /// Redaction-safe submit-time provenance when recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provenance: Option<JobProvenance>,
}

/// Service status projected into a diff report.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobDiffServiceStatus {
    /// Service name as declared in the Compose specification.
    pub service_name: String,
    /// Derived runtime status string, when known.
    pub status: Option<String>,
    /// Last recorded process exit code for this service, if any.
    pub last_exit_code: Option<i32>,
}

/// One value-level difference.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobDiffChange {
    /// Dotted field path identifying the differing attribute.
    pub path: String,
    /// Formatted value on the left (baseline) side, or `None` when absent.
    pub left: Option<String>,
    /// Formatted value on the right (candidate) side, or `None` when absent.
    pub right: Option<String>,
}

/// Comparison of the current compose file's effective config against the
/// config snapshot recorded on one tracked run (`diff --against-spec`).
///
/// Both sides are resolved effective configs (interpolated, profile-merged,
/// secrets redacted): left is the tracked run's snapshot and right is the
/// current spec. Because secret values are redacted on both sides, a changed
/// secret does not appear as a change.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct SpecDiffReport {
    /// The tracked run whose recorded snapshot forms the left side.
    pub job_id: String,
    /// Unix timestamp (seconds) when the baseline tracked job was submitted.
    pub submitted_at: u64,
    /// The compose file whose effective config forms the right (current) side.
    pub compose_file: PathBuf,
    /// Differences across effective Compose configuration fields.
    pub config_changes: Vec<JobDiffChange>,
    /// Differences across top-level and per-service resource fields.
    pub resource_changes: Vec<JobDiffChange>,
    /// Count of fields omitted from comparison because they were redacted or
    /// stripped when the archived run was exported.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub redacted_uncomparable_count: usize,
    /// Paths of fields omitted from comparison because they were redacted or
    /// stripped in the archive snapshot.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub redacted_uncomparable_paths: Vec<String>,
    /// Advisory notes explaining normalization or redaction boundaries.
    pub notes: Vec<String>,
}

impl SpecDiffReport {
    /// Returns `true` when any config or resource change was found.
    #[must_use]
    pub fn has_changes(&self) -> bool {
        !self.config_changes.is_empty() || !self.resource_changes.is_empty()
    }
}

/// Options controlling normalization in [`build_spec_diff_report_with_options`].
#[derive(Debug, Clone, Default)]
pub struct SpecDiffOptions {
    /// When `true`, normalizes host-specific default `slurm.cache_dir` values
    /// (paths ending in `/.cache/hpc-compose` or matching a stage-relative path)
    /// so cross-host `diff --remote --against-spec` comparisons do not emit
    /// spurious laptop-vs-cluster `$HOME` diffs when the spec omits
    /// `slurm.cache_dir`.
    pub normalize_implicit_cache_dir: bool,
    /// Optional project-relative suffix of the local `cache_dir` (when resolved
    /// under `project_dir`) paired with the remote stage path, allowing relative
    /// `cache_dir` paths to normalize cleanly across laptop vs. remote stage.
    pub relative_cache_dir_suffix: Option<(String, String)>,
}

/// N-way comparison matrix across several tracked job submissions.
///
/// One column per run (positionally aligned to [`Self::runs`]) and one row per
/// field that differs in at least one run; fields identical across every run are
/// collapsed (omitted).
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct JobMatrixReport {
    /// Column metadata for each compared job submission.
    pub runs: Vec<JobMatrixRun>,
    /// Sectioned comparison rows aligned positionally to [`Self::runs`].
    pub rows: Vec<JobMatrixRow>,
    /// Per-run phase telemetry summaries attached when `--by-phase` is requested.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub phase_summaries: Vec<JobMatrixRunPhases>,
    /// Advisory notes flagging confounders, missing data, or telemetry caveats.
    pub notes: Vec<String>,
    /// The numbers behind the `evidence` rows, one entry per run
    /// (positionally aligned to [`Self::runs`]). The rows carry display
    /// strings; a consumer that has to judge how much two runs differ in
    /// measurement quality reads the numbers here. Not part of the serialized
    /// report.
    #[serde(skip)]
    #[schemars(skip)]
    pub evidence: Vec<JobMatrixRunEvidence>,
}

/// Measurement-quality facts of one run as numbers: what the `evidence` rows
/// of a [`JobMatrixReport`] state as display strings. A `None` is a fact the
/// run's records do not hold, never a zero.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct JobMatrixRunEvidence {
    /// Share of the run the sampler observed (`0.0..=1.0`).
    pub telemetry_uptime_ratio: Option<f64>,
    /// Wall time of the run in seconds.
    pub wall_seconds: Option<u64>,
    /// Sampling interval the sampler was configured with, in seconds.
    pub sampler_interval_seconds: Option<u64>,
    /// Distinct sample timestamps recorded by the primary collector (GPU, else CPU).
    pub sample_count: Option<usize>,
    /// Seconds between the last telemetry sample and the end of the job;
    /// zero when the last sample is not older than the end. `None` when the
    /// run has no telemetry summary.
    pub unobserved_tail_seconds: Option<u64>,
    /// Valid telemetry JSONL lines read. `None` when the run has no telemetry
    /// summary.
    pub parsed_jsonl_lines: Option<u64>,
    /// Malformed telemetry JSONL lines skipped. `None` when the run has no
    /// telemetry summary.
    pub skipped_jsonl_lines: Option<u64>,
    /// One entry per collector the sampler recorded.
    pub collectors: Vec<JobMatrixCollectorEvidence>,
    /// Evidence class for allocation-wide GPU energy totals (`gpu_energy_j`, `gpu_energy_wh`).
    pub gpu_energy_evidence: Option<AllocationEvidence>,
    /// Evidence class for allocation-wide idle GPU seconds (`idle_gpu_s`).
    pub idle_gpu_evidence: Option<AllocationEvidence>,
}

/// Node coverage of one collector of one run as numbers (see
/// [`JobMatrixRunEvidence`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobMatrixCollectorEvidence {
    /// Collector name, such as `gpu` or `cpu`.
    pub collector: String,
    /// Node scope the collector sampled, as the `<collector>.scope` row
    /// states it.
    pub scope: String,
    /// Nodes the allocation has (at least one).
    pub expected_nodes: u32,
    /// Nodes the collector observed.
    pub observed_nodes: u32,
    /// Whether the collector missed part of the allocation at some point.
    pub degraded: bool,
    /// Sampling ticks on which the collector missed part of the allocation;
    /// `None` when no per-tick records exist.
    pub degraded_ticks: Option<u64>,
}

/// Per-run phase telemetry rollup attached to [`JobMatrixReport`] when
/// `diff --jobs --by-phase` is requested.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct JobMatrixRunPhases {
    /// Tracked job identifier for this phase rollup.
    pub job_id: String,
    /// Computed phase-aligned telemetry breakdown for this run.
    pub phases: PhaseTelemetryReport,
}

/// Metadata for one column (run) of a [`JobMatrixReport`].
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobMatrixRun {
    /// Tracked scheduler job identifier.
    pub job_id: String,
    /// Unix timestamp (seconds) when the job was submitted.
    pub submitted_at: u64,
    /// Primary Compose specification file path for the submission.
    pub compose_file: PathBuf,
    /// Execution backend (`slurm` or `local`).
    pub backend: SubmissionBackend,
    /// Submission kind (`main`, `run`, or `notebook`).
    pub kind: SubmissionKind,
    /// Observed scheduler state string when available.
    pub scheduler_state: Option<String>,
    /// Whether the scheduler or local supervisor reported job failure.
    pub scheduler_failed: Option<bool>,
}

/// One differing field projected across every run; `values` is positionally
/// aligned to [`JobMatrixReport::runs`] (one cell per run, `None` when absent).
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobMatrixRow {
    /// Logical comparison section (e.g. `outcome`, `provenance`, `host`, `resources`, `config`, `evidence`, `metrics`, `phases`).
    pub section: String,
    /// Dotted field or metric path within the section.
    pub path: String,
    /// Per-run formatted cell values aligned with [`JobMatrixReport::runs`].
    pub values: Vec<Option<String>>,
}

/// Batches the raw scheduler probe over the Slurm-backed records in `records`
/// (one squeue + one gated sacct total). Local records probe no scheduler, so
/// they are excluded; the returned map is keyed by job id.
fn batch_scheduler_probes(
    records: &[&SubmissionRecord],
    options: &SchedulerOptions,
) -> BTreeMap<String, (SchedulerStatus, Option<QueueDiagnostics>)> {
    let job_ids = records
        .iter()
        .filter(|record| record.backend == SubmissionBackend::Slurm)
        .map(|record| record.job_id.as_str())
        .collect::<Vec<_>>();
    probe_scheduler_status_many(&job_ids, options)
}

fn diff_side(record: &SubmissionRecord, status: Option<&StatusSnapshot>) -> JobDiffSide {
    let first_failure = status
        .and_then(|status| status.attention.first_failure.as_ref())
        .and_then(FirstFailure::from_attention);
    let services = status
        .map(|status| {
            status
                .services
                .iter()
                .map(|service| JobDiffServiceStatus {
                    service_name: service.service_name.clone(),
                    status: service.status.clone(),
                    last_exit_code: service.last_exit_code,
                })
                .collect()
        })
        .unwrap_or_default();
    JobDiffSide {
        job_id: record.job_id.clone(),
        submitted_at: record.submitted_at,
        compose_file: record.compose_file.clone(),
        backend: record.backend,
        kind: record.kind,
        scheduler_state: status.map(|status| status.scheduler.state.clone()),
        scheduler_failed: status.map(|status| status.scheduler.failed),
        first_failure,
        services,
        provenance: record.provenance.as_ref().map(|p| JobProvenance {
            tool_version: p.tool_version.clone(),
            git: p.git.clone().map(|mut git| {
                git.branch = None;
                git
            }),
            image_refs: BTreeMap::new(),
            image_digests: p.image_digests.clone(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: p.source_content_hash.clone(),
            service_wraps: p.service_wraps.clone(),
        }),
    }
}

fn parse_config_snapshot(record: &SubmissionRecord, notes: &mut Vec<String>) -> Option<Value> {
    let Some(raw) = record.config_snapshot_yaml.as_deref() else {
        notes.push(format!(
            "config snapshot unavailable for job {}",
            record.job_id
        ));
        return None;
    };
    match crate::spec::parse_upgraded_snapshot_yaml(raw)
        .ok()
        .and_then(|yaml| serde_json::to_value(yaml).ok())
    {
        Some(value) => Some(value),
        None => {
            notes.push(format!(
                "config snapshot for job {} could not be parsed",
                record.job_id
            ));
            None
        }
    }
}

/// Collector coverage, expected node count, configured sampling interval
/// (`None` without sampler metadata), and primary sample count (`None` when
/// no sample series was recorded).
struct MatrixCoverage {
    collectors: Vec<CollectorCoverageSummary>,
    expected_nodes: u32,
    interval_seconds: Option<u64>,
    sample_count: Option<usize>,
}

fn primary_sample_count(run: &MeasuredRun) -> Option<usize> {
    let count = primary_collector_sample_count(&run.samples.gpu_rows, &run.samples.cpu_rows);
    if count > 0 {
        return Some(count);
    }
    run.summary
        .as_ref()
        .filter(|s| {
            s.gpu_energy_wh.is_some()
                || s.gpu_util_pct.is_some()
                || s.idle_gpu_seconds.is_some()
                || s.cpu_util_pct.is_some()
        })
        .map(|_| 0)
}

fn measured_coverage(run: &MeasuredRun) -> MatrixCoverage {
    let sample_count = primary_sample_count(run);
    let Some(meta) = &run.samples.meta else {
        return MatrixCoverage {
            collectors: Vec::new(),
            expected_nodes: run.expected_nodes,
            interval_seconds: None,
            sample_count,
        };
    };
    MatrixCoverage {
        collectors: collector_coverage_summaries(&meta.collectors, run.expected_nodes),
        expected_nodes: run.expected_nodes,
        interval_seconds: (meta.interval_seconds > 0).then_some(meta.interval_seconds),
        sample_count,
    }
}

fn summary_has_sampling_sensitive_gpu_metric(summary: Option<&RunTelemetrySummary>) -> bool {
    summary.is_some_and(|s| {
        s.gpu_energy_wh.is_some()
            || s.gpu_util_pct.as_ref().and_then(|u| u.mean).is_some()
            || s.idle_gpu_seconds.is_some()
    })
}

fn sampling_comparison_note_for_gpu_runs<'a>(
    runs: impl IntoIterator<
        Item = (
            Option<&'a RunTelemetrySummary>,
            Option<usize>,
            Option<u64>,
            Option<u64>,
        ),
    >,
) -> Option<String> {
    let gpu_runs: Vec<(Option<usize>, Option<u64>, Option<u64>)> = runs
        .into_iter()
        .filter(|(summary, _, _, _)| summary_has_sampling_sensitive_gpu_metric(*summary))
        .map(|(_, sample_count, interval_seconds, wall_seconds)| {
            (sample_count, interval_seconds, wall_seconds)
        })
        .collect();
    if gpu_runs.is_empty() {
        return None;
    }
    let distinct_intervals: BTreeSet<u64> = gpu_runs.iter().filter_map(|&(_, dt, _)| dt).collect();
    if distinct_intervals.len() >= 2 {
        let listed: Vec<String> = distinct_intervals.iter().map(|s| format!("{s}s")).collect();
        return Some(format!(
            "measured with different sampling ({}): energy and idle time are not comparable",
            listed.join(" vs ")
        ));
    }
    undersampled_comparison_reason(gpu_runs)
}

/// Detects when compared runs come from different spec names or disjoint
/// service sets and returns a clear non-comparable warning.
pub(crate) fn non_comparable_workloads_warning(configs: &[Option<&Value>]) -> Option<String> {
    let mut spec_names: BTreeSet<&str> = BTreeSet::new();
    let mut service_sets: Vec<BTreeSet<String>> = Vec::new();
    for cfg in configs.iter().flatten() {
        if let Some(name) = cfg
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            spec_names.insert(name);
        }
        let svcs = sections::service_names(cfg);
        if !svcs.is_empty() {
            service_sets.push(svcs);
        }
    }
    let has_disjoint_services = (0..service_sets.len()).any(|i| {
        ((i + 1)..service_sets.len()).any(|j| service_sets[i].is_disjoint(&service_sets[j]))
    });
    if spec_names.len() >= 2 {
        let names: Vec<&str> = spec_names.into_iter().collect();
        return Some(format!(
            "these runs come from different projects/specs ({}); differences reflect different workloads",
            names.join(" vs ")
        ));
    }
    if has_disjoint_services {
        return Some(
            "these runs come from different projects/specs (disjoint service sets); differences reflect different workloads"
                .to_string(),
        );
    }
    None
}
