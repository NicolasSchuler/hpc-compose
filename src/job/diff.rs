use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::Value;

use super::app_metrics::load_app_metrics_for_record;
use super::measurement::MeasuredRun;
use super::model::{
    RESOURCE_FIELDS, SERVICE_RESOURCE_FIELDS, SubmissionBackend, SubmissionKind, SubmissionRecord,
    public_config_value,
};
use super::phases::PhaseTelemetryReport;
use super::provenance::JobProvenance;
use super::runtime_state::{FirstFailure, RuntimeStateRead};
use super::scheduler::{
    QueueDiagnostics, SchedulerOptions, SchedulerStatus, probe_scheduler_status_many,
};
use super::status::{StatusSnapshot, build_status_snapshot_from_observation};
use super::telemetry::{
    CollectorCoverageSummary, HostFacts, collector_coverage_summaries, load_host_facts_bounded,
};
use super::telemetry_summary::{
    AllocationEvidence, RunTelemetrySummary, allocation_totals_evidence, format_coverage_ratio,
    primary_collector_sample_count, round2, round4, undersampled_comparison_reason,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct JobDiffReport {
    pub left: JobDiffSide,
    pub right: JobDiffSide,
    pub outcome_changes: Vec<JobDiffChange>,
    pub provenance_changes: Vec<JobDiffChange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub host_changes: Vec<JobDiffChange>,
    pub resource_changes: Vec<JobDiffChange>,
    pub config_changes: Vec<JobDiffChange>,
    /// Runtime, GPU, energy, and application-reported metric comparisons
    /// between the two runs (`ANA-05`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metric_changes: Vec<JobDiffMetricChange>,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct JobDiffSide {
    pub job_id: String,
    pub submitted_at: u64,
    pub compose_file: PathBuf,
    pub backend: SubmissionBackend,
    pub kind: SubmissionKind,
    pub scheduler_state: Option<String>,
    pub scheduler_failed: Option<bool>,
    pub first_failure: Option<FirstFailure>,
    pub services: Vec<JobDiffServiceStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provenance: Option<JobProvenance>,
}

/// Service status projected into a diff report.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobDiffServiceStatus {
    pub service_name: String,
    pub status: Option<String>,
    pub last_exit_code: Option<i32>,
}

/// One value-level difference.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobDiffChange {
    pub path: String,
    pub left: Option<String>,
    pub right: Option<String>,
}

/// Comparison of the current compose file's effective config against the
/// config snapshot recorded on one tracked run (`diff --against-spec`).
///
/// Both sides are resolved effective configs (interpolated, profile-merged,
/// secrets redacted): left is the tracked run's snapshot and right is the
/// current spec. Because secret values are redacted on both sides, a changed
/// secret does not appear as a change.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct SpecDiffReport {
    /// The tracked run whose recorded snapshot forms the left side.
    pub job_id: String,
    pub submitted_at: u64,
    /// The compose file whose effective config forms the right (current) side.
    pub compose_file: PathBuf,
    pub config_changes: Vec<JobDiffChange>,
    pub resource_changes: Vec<JobDiffChange>,
    /// Count of fields omitted from comparison because they were redacted or
    /// stripped when the archived run was exported (`FEAT-25`).
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub redacted_uncomparable_count: usize,
    /// Paths of fields omitted from comparison because they were redacted or
    /// stripped in the archive snapshot (`FEAT-25`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub redacted_uncomparable_paths: Vec<String>,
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

/// Returns `true` when `path` (a dotted diff path emitted by
/// [`build_spec_diff_report`]) affects structural container-launch settings for
/// `service_name` — runtime backend, shared cache/scratch paths, image,
/// volumes, working directory, or image-prepare recipe — where launching a
/// sibling shell against the drifted local spec would mismatch the live job.
#[must_use]
pub(crate) fn is_structural_shell_drift_path(path: &str, service_name: &str) -> bool {
    if matches!(
        path,
        "runtime"
            | "x-runtime"
            | "x-runtime.backend"
            | "slurm.cache_dir"
            | "slurm.scratch"
            | "x-slurm.cache_dir"
            | "x-slurm.scratch"
    ) || path.starts_with("runtime.")
        || path.starts_with("x-runtime.")
        || path.starts_with("slurm.scratch.")
        || path.starts_with("x-slurm.scratch.")
    {
        return true;
    }
    let service_prefix = format!("services.{service_name}");
    if path == service_prefix {
        return true;
    }
    let Some(rest) = path.strip_prefix(&format!("{service_prefix}.")) else {
        return false;
    };
    matches!(
        rest,
        "image" | "volumes" | "working_dir" | "prepare" | "x-runtime" | "x-enroot"
    ) || rest.starts_with("volumes[")
        || rest.starts_with("volumes.")
        || rest.starts_with("prepare.")
        || rest.starts_with("x-runtime.")
        || rest.starts_with("x-enroot.")
}

/// Builds a semantic diff of the current effective config (`current_yaml`)
/// against the config snapshot recorded on a tracked run (`snapshot_yaml`).
/// Left = the past run's snapshot, right = the current spec.
pub fn build_spec_diff_report(
    job_id: &str,
    submitted_at: u64,
    compose_file: &Path,
    snapshot_yaml: &str,
    current_yaml: &str,
) -> Result<SpecDiffReport> {
    build_spec_diff_report_with_options(
        job_id,
        submitted_at,
        compose_file,
        snapshot_yaml,
        current_yaml,
        &SpecDiffOptions::default(),
    )
}

fn parse_upgraded_snapshot_json(raw: &str) -> Result<Value> {
    let yaml = crate::spec::parse_upgraded_snapshot_yaml(raw)
        .or_else(|_| serde_norway::from_str::<serde_norway::Value>(raw))?;
    serde_json::to_value(yaml).map_err(Into::into)
}

/// Builds a semantic diff like [`build_spec_diff_report`] with optional
/// cross-host normalization controls.
pub fn build_spec_diff_report_with_options(
    job_id: &str,
    submitted_at: u64,
    compose_file: &Path,
    snapshot_yaml: &str,
    current_yaml: &str,
    options: &SpecDiffOptions,
) -> Result<SpecDiffReport> {
    let mut snapshot: Value = parse_upgraded_snapshot_json(snapshot_yaml)
        .with_context(|| format!("config snapshot for job {job_id} could not be parsed as yaml"))?;
    let mut current: Value = parse_upgraded_snapshot_json(current_yaml)
        .context("current effective config could not be parsed as yaml")?;
    let mut notes = Vec::new();
    let archive_redacted = snapshot_is_publish_redacted(&snapshot, Some(snapshot_yaml));
    if archive_redacted && let Some(map) = snapshot.as_object_mut() {
        map.remove("redacted_fingerprints");
    }
    if normalize_spec_diff_cache_dir(&mut snapshot, &mut current, options) {
        notes.push(
            "normalized host-default slurm.cache_dir across laptop and remote cluster; pin an absolute slurm.cache_dir to diff cache paths"
                .to_string(),
        );
    }
    let mut config_changes = config_changes(&snapshot, &current);
    let mut resource_changes = resource_changes(&snapshot, &current);
    let mut redacted_paths: BTreeSet<String> = BTreeSet::new();
    if archive_redacted {
        config_changes.retain(|change| {
            if is_uncomparable_archive_change(change) {
                redacted_paths.insert(change.path.clone());
                false
            } else {
                true
            }
        });
        resource_changes.retain(|change| {
            if is_uncomparable_archive_change(change) {
                redacted_paths.insert(change.path.clone());
                false
            } else {
                true
            }
        });
    }
    let redacted_uncomparable_paths: Vec<String> = redacted_paths.into_iter().collect();
    let redacted_uncomparable_count = redacted_uncomparable_paths.len();
    if redacted_uncomparable_count > 0 {
        notes.push(format!(
            "{redacted_uncomparable_count} field{} not comparable (redacted in archive)",
            if redacted_uncomparable_count == 1 {
                ""
            } else {
                "s"
            }
        ));
    }
    if snapshot_yaml.contains(crate::redaction::REDACTED_PLACEHOLDER)
        || current_yaml.contains(crate::redaction::REDACTED_PLACEHOLDER)
    {
        notes.push(
            "secret values are redacted on both sides; a changed secret does not appear here"
                .to_string(),
        );
    }
    Ok(SpecDiffReport {
        job_id: job_id.to_string(),
        submitted_at,
        compose_file: compose_file.to_path_buf(),
        config_changes,
        resource_changes,
        redacted_uncomparable_count,
        redacted_uncomparable_paths,
        notes,
    })
}

fn is_redacted_fingerprint_token(value: &str) -> bool {
    value
        .strip_prefix("<redacted:")
        .and_then(|rest| rest.strip_suffix('>'))
        .is_some_and(|hex| {
            hex.len() == 8 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

fn is_redacted_placeholder_value(value: &str) -> bool {
    value == crate::redaction::REDACTED_PLACEHOLDER
        || value == "<redacted-cache-dir>"
        || value.starts_with("<redacted-")
        || is_redacted_fingerprint_token(value)
}

fn snapshot_is_publish_redacted(val: &Value, raw_yaml: Option<&str>) -> bool {
    if val.get("redacted_fingerprints").is_some() {
        return true;
    }
    raw_yaml.is_some_and(|raw| {
        raw.contains("<redacted-cache-dir>")
            || raw.contains("<redacted-image:")
            || raw.contains("<redacted-wrap:")
            || raw.contains("<redacted:")
    })
}

fn is_publish_stripped_path(path: &str) -> bool {
    if matches!(path, "slurm.cache_dir" | "x-slurm.cache_dir") {
        return true;
    }
    if let Some(rest) = path.strip_prefix("services.") {
        let stripped_suffixes = [
            ".command",
            ".entrypoint",
            ".script",
            ".volumes",
            ".prepare",
            ".working_dir",
            ".readiness.url",
            ".readiness.pattern",
            ".readiness.command",
        ];
        if stripped_suffixes.iter().any(|suf| rest.ends_with(suf)) {
            return true;
        }
        if rest.contains(".environment.") || rest.ends_with(".environment") {
            return true;
        }
    }
    false
}

fn is_uncomparable_archive_change(change: &JobDiffChange) -> bool {
    if change
        .left
        .as_deref()
        .is_some_and(is_redacted_placeholder_value)
    {
        return true;
    }
    if change.left.is_none()
        && (change.right.as_deref() == Some(crate::redaction::REDACTED_PLACEHOLDER)
            || is_publish_stripped_path(&change.path))
    {
        return true;
    }
    false
}

fn is_builtin_default_cache_dir_path(path: &str) -> bool {
    let normalized = path.replace('\\', "/");
    normalized.ends_with("/.cache/hpc-compose") || normalized == ".cache/hpc-compose"
}

fn normalize_spec_diff_cache_dir(
    snapshot: &mut Value,
    current: &mut Value,
    options: &SpecDiffOptions,
) -> bool {
    let snap_key = if snapshot.get("slurm").is_some() {
        "slurm"
    } else {
        "x-slurm"
    };
    let curr_key = if current.get("slurm").is_some() {
        "slurm"
    } else {
        "x-slurm"
    };
    let Some(snap_cache) = snapshot
        .get(snap_key)
        .and_then(|s| s.get("cache_dir"))
        .and_then(Value::as_str)
        .map(str::to_string)
    else {
        return false;
    };
    let Some(curr_cache) = current
        .get(curr_key)
        .and_then(|s| s.get("cache_dir"))
        .and_then(Value::as_str)
        .map(str::to_string)
    else {
        return false;
    };
    if snap_cache == curr_cache {
        return false;
    }

    let should_normalize = if options.normalize_implicit_cache_dir
        && is_builtin_default_cache_dir_path(&snap_cache)
        && is_builtin_default_cache_dir_path(&curr_cache)
    {
        true
    } else if let Some((stage, rel)) = &options.relative_cache_dir_suffix {
        let stage_trimmed = stage.trim_end_matches('/');
        let rel_trimmed = rel.trim_start_matches('/');
        let expected_remote_suffix = format!("/{stage_trimmed}/{rel_trimmed}");
        let snap_norm = snap_cache.replace('\\', "/");
        snap_norm.ends_with(&expected_remote_suffix)
            || snap_norm == format!("{stage_trimmed}/{rel_trimmed}")
    } else {
        false
    };

    if !should_normalize {
        return false;
    }

    let placeholder = Value::String("<host-default-cache-dir>".to_string());
    if let Some(slot) = snapshot
        .get_mut(snap_key)
        .and_then(Value::as_object_mut)
        .and_then(|m| m.get_mut("cache_dir"))
    {
        *slot = placeholder.clone();
    }
    if let Some(slot) = current
        .get_mut(curr_key)
        .and_then(Value::as_object_mut)
        .and_then(|m| m.get_mut("cache_dir"))
    {
        *slot = placeholder;
    }
    true
}

/// N-way comparison matrix across several tracked job submissions.
///
/// One column per run (positionally aligned to [`Self::runs`]) and one row per
/// field that differs in at least one run; fields identical across every run are
/// collapsed (omitted).
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct JobMatrixReport {
    pub runs: Vec<JobMatrixRun>,
    pub rows: Vec<JobMatrixRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub phase_summaries: Vec<JobMatrixRunPhases>,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct JobMatrixRunPhases {
    pub job_id: String,
    pub phases: PhaseTelemetryReport,
}

/// Metadata for one column (run) of a [`JobMatrixReport`].
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobMatrixRun {
    pub job_id: String,
    pub submitted_at: u64,
    pub compose_file: PathBuf,
    pub backend: SubmissionBackend,
    pub kind: SubmissionKind,
    pub scheduler_state: Option<String>,
    pub scheduler_failed: Option<bool>,
}

/// One differing field projected across every run; `values` is positionally
/// aligned to [`JobMatrixReport::runs`] (one cell per run, `None` when absent).
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobMatrixRow {
    pub section: String,
    pub path: String,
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

/// Builds a compact diff report for two tracked jobs.
pub fn build_job_diff_report(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
    options: &SchedulerOptions,
) -> JobDiffReport {
    build_job_diff_report_with_archive_mode(left, right, options, false)
}

/// Builds a compact diff report for two tracked jobs, optionally using
/// read-only `--archive-root` fallback semantics.
pub fn build_job_diff_report_with_archive_mode(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
    options: &SchedulerOptions,
    archive_mode: bool,
) -> JobDiffReport {
    let mut notes = Vec::new();
    // One squeue + (when needed) one sacct for both jobs instead of a probe pair
    // per side; archive replay never contacts the live scheduler.
    let probes = if archive_mode {
        BTreeMap::new()
    } else {
        batch_scheduler_probes(&[left, right], options)
    };
    let left_boundary = archive_mode.then_some(left.submit_dir.as_path());
    let right_boundary = archive_mode.then_some(right.submit_dir.as_path());
    let left_measured = MeasuredRun::load(left, archive_mode, left_boundary, false, None);
    let right_measured = MeasuredRun::load(right, archive_mode, right_boundary, false, None);
    let load_status = |record: &SubmissionRecord, measured: &MeasuredRun| {
        build_status_snapshot_from_observation(
            record.clone(),
            options,
            probes.get(&record.job_id).cloned(),
            &measured.observation,
            &measured.samples,
        )
    };
    let left_status = match load_status(left, &left_measured) {
        Ok(snapshot) => Some(snapshot),
        Err(err) => {
            notes.push(format!("status unavailable for job {}: {err}", left.job_id));
            None
        }
    };
    let right_status = match load_status(right, &right_measured) {
        Ok(snapshot) => Some(snapshot),
        Err(err) => {
            notes.push(format!(
                "status unavailable for job {}: {err}",
                right.job_id
            ));
            None
        }
    };
    let left_side = diff_side(left, left_status.as_ref());
    let right_side = diff_side(right, right_status.as_ref());
    let outcome_changes = outcome_changes(&left_side, &right_side);
    let (left_config, right_config) = parse_config_snapshots(left, right, &mut notes);
    let resource_changes = match (left_config.as_ref(), right_config.as_ref()) {
        (Some(left_config), Some(right_config)) => resource_changes(left_config, right_config),
        _ => Vec::new(),
    };
    let config_changes = match (left_config.as_ref(), right_config.as_ref()) {
        (Some(left_config), Some(right_config)) => config_changes(left_config, right_config),
        _ => Vec::new(),
    };

    let provenance_changes = provenance_changes(left, right);
    if provenance_changes
        .iter()
        .any(|change| change.path == "provenance.git.sha")
    {
        notes.push("jobs were built from different commits".to_string());
    }
    let wrap_confounders = collect_pairwise_wrap_confounders(&provenance_changes, &config_changes);
    if !wrap_confounders.is_empty() {
        notes.push(format!(
            "profiler confounder detected across compared runs ({})",
            wrap_confounders.join(", ")
        ));
    }
    let host_changes = host_changes(left, right, archive_mode, &mut notes);
    let metric_changes = build_pairwise_metric_changes(
        &PairwiseRunSide {
            record: left,
            run: &left_measured,
            boundary: left_boundary,
        },
        &PairwiseRunSide {
            record: right,
            run: &right_measured,
            boundary: right_boundary,
        },
        &mut notes,
    );

    // ANA-18: warn when comparing runs from different specs or disjoint service sets.
    if let Some(warning) =
        non_comparable_workloads_warning(&[left_config.as_ref(), right_config.as_ref()])
    {
        notes.push(warning);
    }

    // ANA-04 / FEAT-25: never mislead with "no config changes" when export
    // redaction stripped fields or script_sha256 differs.
    let any_publish_redacted = [
        (left_config.as_ref(), left.config_snapshot_yaml.as_deref()),
        (right_config.as_ref(), right.config_snapshot_yaml.as_deref()),
    ]
    .into_iter()
    .any(|(cfg, raw)| cfg.is_some_and(|v| snapshot_is_publish_redacted(v, raw)));
    let script_differs = provenance_changes
        .iter()
        .any(|change| change.path == "script_sha256");
    let has_fingerprint_changes = config_changes
        .iter()
        .any(|change| change.path.starts_with("redacted_fingerprints."));
    if has_fingerprint_changes {
        notes.push(
            "redacted fields (environment, commands, scripts) differ by fingerprint; raw values are hidden in exported archives"
                .to_string(),
        );
    } else if config_changes.is_empty() && any_publish_redacted {
        if script_differs {
            notes.push(
                "no difference in recorded settings, but redacted fields (environment, commands, scripts) were omitted during export and script_sha256 differs — something outside visible settings changed"
                    .to_string(),
            );
        } else {
            notes.push(
                "environment, commands, and scripts were omitted during export and could not be compared"
                    .to_string(),
            );
        }
    } else if config_changes.is_empty() && resource_changes.is_empty() && script_differs {
        notes.push(
            "rendered script_sha256 differs even though visible settings match; something outside recorded settings changed"
                .to_string(),
        );
    }

    JobDiffReport {
        left: left_side,
        right: right_side,
        outcome_changes,
        provenance_changes,
        host_changes,
        resource_changes,
        config_changes,
        metric_changes,
        notes,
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

struct PairwiseRunSide<'a> {
    record: &'a SubmissionRecord,
    run: &'a MeasuredRun,
    boundary: Option<&'a Path>,
}

struct MetricComparisonSpec<'a> {
    metric: &'a str,
    label: &'a str,
    unit: Option<&'a str>,
    app_reported: bool,
    left_val: Option<f64>,
    right_val: Option<f64>,
    left_lower_bound: bool,
    right_lower_bound: bool,
    not_comparable_reason: Option<String>,
    decimals: usize,
}

fn push_metric_change(out: &mut Vec<JobDiffMetricChange>, spec: MetricComparisonSpec<'_>) {
    if spec.left_val.is_none() && spec.right_val.is_none() {
        return;
    }
    let round = |v: f64| {
        if spec.decimals >= 4 {
            round4(v)
        } else {
            round2(v)
        }
    };
    let l = spec.left_val.map(round);
    let r = spec.right_val.map(round);
    let is_pct = spec.unit == Some("%");
    let (delta, delta_pct) = match (l, r, spec.not_comparable_reason.as_ref()) {
        (Some(lv), Some(rv), None) => {
            let d = round(rv - lv);
            let dp = (!is_pct && lv.abs() > 1e-12).then(|| round2((rv - lv) / lv.abs() * 100.0));
            (Some(d), dp)
        }
        _ => (None, None),
    };
    out.push(JobDiffMetricChange {
        metric: spec.metric.to_string(),
        label: spec.label.to_string(),
        unit: spec.unit.map(str::to_string),
        app_reported: spec.app_reported,
        left: l,
        right: r,
        left_lower_bound: spec.left_lower_bound,
        right_lower_bound: spec.right_lower_bound,
        delta,
        delta_pct,
        not_comparable_reason: spec.not_comparable_reason,
    });
}

fn build_pairwise_metric_changes(
    left: &PairwiseRunSide<'_>,
    right: &PairwiseRunSide<'_>,
    notes: &mut Vec<String>,
) -> Vec<JobDiffMetricChange> {
    let mut out = Vec::new();
    let left_cov = measured_coverage(left.run);
    let right_cov = measured_coverage(right.run);
    let left_gpu_covers = left_cov
        .collectors
        .iter()
        .find(|c| c.collector == "gpu")
        .is_none_or(|c| {
            c.coverage
                .supports_allocation_conclusions(left_cov.expected_nodes)
        });
    let right_gpu_covers = right_cov
        .collectors
        .iter()
        .find(|c| c.collector == "gpu")
        .is_none_or(|c| {
            c.coverage
                .supports_allocation_conclusions(right_cov.expected_nodes)
        });
    let left_summary = left.run.summary.as_ref();
    let right_summary = right.run.summary.as_ref();
    let (left_energy_ev, left_idle_ev) = allocation_totals_evidence(left_summary, left_gpu_covers);
    let (right_energy_ev, right_idle_ev) =
        allocation_totals_evidence(right_summary, right_gpu_covers);

    let sampling_mismatch_reason = sampling_comparison_note_for_gpu_runs([
        (
            left_summary,
            left_cov.sample_count,
            left_cov.interval_seconds,
            left_summary.and_then(|s| s.wall_seconds),
        ),
        (
            right_summary,
            right_cov.sample_count,
            right_cov.interval_seconds,
            right_summary.and_then(|s| s.wall_seconds),
        ),
    ])
    .inspect(|msg| notes.push(msg.clone()));
    let uptime_mismatch_reason = match (
        left_summary.and_then(|s| s.coverage_ratio),
        right_summary.and_then(|s| s.coverage_ratio),
    ) {
        (Some(a), Some(b)) if (a - b).abs() > DIFF_UPTIME_SPREAD_TOLERANCE + f64::EPSILON => {
            Some(format!(
                "telemetry uptime differs beyond 5 pp ({:.1}% vs {:.1}%)",
                a * 100.0,
                b * 100.0
            ))
        }
        _ => None,
    };

    let wall_of = |side: &PairwiseRunSide<'_>| -> Option<f64> {
        side.run
            .summary
            .as_ref()
            .and_then(|s| s.wall_seconds)
            .or_else(|| match &side.run.observation.state {
                RuntimeStateRead::Readable { state, .. } => {
                    let start = state.job_started_at.unwrap_or(side.record.submitted_at);
                    state.job_finished_at.map(|end| end.saturating_sub(start))
                }
                _ => None,
            })
            .map(|s| s as f64)
    };
    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "wall_seconds",
            label: "wall time",
            unit: Some("s"),
            app_reported: false,
            left_val: wall_of(left),
            right_val: wall_of(right),
            left_lower_bound: false,
            right_lower_bound: false,
            not_comparable_reason: None,
            decimals: 2,
        },
    );
    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "time_to_ready_seconds",
            label: "time to ready",
            unit: Some("s"),
            app_reported: false,
            left_val: left_summary
                .and_then(|s| s.time_to_ready_seconds)
                .map(|v| v as f64),
            right_val: right_summary
                .and_then(|s| s.time_to_ready_seconds)
                .map(|v| v as f64),
            left_lower_bound: false,
            right_lower_bound: false,
            not_comparable_reason: None,
            decimals: 2,
        },
    );

    let integrated_reason = sampling_mismatch_reason
        .clone()
        .or_else(|| uptime_mismatch_reason.clone());
    let left_energy = left_summary
        .and_then(|s| s.gpu_energy_wh)
        .filter(|_| left_energy_ev != AllocationEvidence::PartialNodeScope);
    let right_energy = right_summary
        .and_then(|s| s.gpu_energy_wh)
        .filter(|_| right_energy_ev != AllocationEvidence::PartialNodeScope);
    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "gpu_energy_wh",
            label: "GPU energy",
            unit: Some("Wh"),
            app_reported: false,
            left_val: left_energy,
            right_val: right_energy,
            left_lower_bound: left_energy.is_some()
                && left_energy_ev == AllocationEvidence::LowerBound,
            right_lower_bound: right_energy.is_some()
                && right_energy_ev == AllocationEvidence::LowerBound,
            not_comparable_reason: integrated_reason.clone(),
            decimals: 4,
        },
    );

    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "gpu_util_mean_pct",
            label: "GPU utilization",
            unit: Some("%"),
            app_reported: false,
            left_val: left_summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.mean),
            right_val: right_summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.mean),
            left_lower_bound: false,
            right_lower_bound: false,
            not_comparable_reason: sampling_mismatch_reason,
            decimals: 2,
        },
    );

    let left_idle = left_summary
        .and_then(|s| s.idle_gpu_seconds)
        .filter(|_| left_idle_ev != AllocationEvidence::PartialNodeScope);
    let right_idle = right_summary
        .and_then(|s| s.idle_gpu_seconds)
        .filter(|_| right_idle_ev != AllocationEvidence::PartialNodeScope);
    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "idle_gpu_seconds",
            label: "idle GPU time",
            unit: Some("GPU-s"),
            app_reported: false,
            left_val: left_idle,
            right_val: right_idle,
            left_lower_bound: left_idle.is_some() && left_idle_ev == AllocationEvidence::LowerBound,
            right_lower_bound: right_idle.is_some()
                && right_idle_ev == AllocationEvidence::LowerBound,
            not_comparable_reason: integrated_reason,
            decimals: 2,
        },
    );

    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "peak_gpu_memory_mib",
            label: "peak VRAM",
            unit: Some("MiB"),
            app_reported: false,
            left_val: left_summary
                .and_then(|s| s.peak_gpu_memory_mib)
                .map(|v| v as f64),
            right_val: right_summary
                .and_then(|s| s.peak_gpu_memory_mib)
                .map(|v| v as f64),
            left_lower_bound: false,
            right_lower_bound: false,
            not_comparable_reason: None,
            decimals: 2,
        },
    );

    let load_app = |side: &PairwiseRunSide<'_>| {
        let t0 = match &side.run.observation.state {
            RuntimeStateRead::Readable { state, .. } => {
                state.job_started_at.unwrap_or(side.record.submitted_at)
            }
            _ => side.record.submitted_at,
        };
        let span = side
            .run
            .summary
            .as_ref()
            .and_then(|s| s.wall_seconds)
            .unwrap_or(0) as f64;
        let mut map: BTreeMap<String, (f64, Option<String>)> = BTreeMap::new();
        for series in load_app_metrics_for_record(side.record, t0, span, None, side.boundary) {
            map.insert(series.name, (series.last, series.unit));
        }
        map
    };
    let left_app = load_app(left);
    let right_app = load_app(right);
    let app_names: BTreeSet<&str> = left_app
        .keys()
        .chain(right_app.keys())
        .map(String::as_str)
        .collect();
    for name in app_names {
        let l = left_app.get(name);
        let r = right_app.get(name);
        let unit = r
            .and_then(|(_, u)| u.as_deref())
            .or_else(|| l.and_then(|(_, u)| u.as_deref()));
        let metric_key = format!("app.{name}");
        push_metric_change(
            &mut out,
            MetricComparisonSpec {
                metric: &metric_key,
                label: name,
                unit,
                app_reported: true,
                left_val: l.map(|(v, _)| *v),
                right_val: r.map(|(v, _)| *v),
                left_lower_bound: false,
                right_lower_bound: false,
                not_comparable_reason: None,
                decimals: 4,
            },
        );
    }

    out
}

/// Detects when compared runs come from different spec names or disjoint
/// service sets and returns a clear non-comparable warning (`ANA-18`).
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
        let svcs = service_names(cfg);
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

/// Builds an N-way comparison matrix across several tracked job submissions.
///
/// This is a pure projection over already-persisted records (the same surface
/// the pairwise [`build_job_diff_report`] reads) and reuses its field-derivation
/// primitives. Rows are emitted only for fields that differ in at least one run;
/// fields identical across every run are collapsed. Cells are positionally
/// aligned to the returned `runs`.
pub fn build_job_matrix_report(
    records: &[SubmissionRecord],
    options: &SchedulerOptions,
) -> JobMatrixReport {
    build_job_matrix_report_with_archive_mode(records, options, false)
}

/// Builds an N-way comparison matrix across tracked jobs, optionally using
/// read-only `--archive-root` fallback semantics.
pub fn build_job_matrix_report_with_archive_mode(
    records: &[SubmissionRecord],
    options: &SchedulerOptions,
    archive_mode: bool,
) -> JobMatrixReport {
    build_job_matrix_report_with_options(records, options, archive_mode, false)
}

/// Builds an N-way comparison matrix across tracked jobs with optional
/// `--archive-root` replay semantics and `--by-phase` phase-aligned rows.
pub fn build_job_matrix_report_with_options(
    records: &[SubmissionRecord],
    options: &SchedulerOptions,
    archive_mode: bool,
    by_phase: bool,
) -> JobMatrixReport {
    build_job_matrix_and_project(records, options, archive_mode, by_phase, |_, _| ()).0
}

/// Hand off the same observation to a caller that needs additional views
/// such as chart series. Consume each history before loading the next run.
pub(crate) fn build_job_matrix_and_project<T>(
    records: &[SubmissionRecord],
    options: &SchedulerOptions,
    archive_mode: bool,
    by_phase: bool,
    mut project: impl FnMut(&SubmissionRecord, MeasuredRun) -> T,
) -> (JobMatrixReport, Vec<T>) {
    let mut notes = Vec::new();

    // Project each record into the same per-side view the pairwise diff uses,
    // and parse its config snapshot once. Both reuse the existing primitives.
    // One squeue + (when needed) one sacct across every run instead of a probe
    // pair per record; archive replay never contacts the live scheduler.
    let probes = if archive_mode {
        BTreeMap::new()
    } else {
        batch_scheduler_probes(&records.iter().collect::<Vec<_>>(), options)
    };
    let mut sides = Vec::with_capacity(records.len());
    let mut configs = Vec::with_capacity(records.len());
    let mut summaries = Vec::with_capacity(records.len());
    let mut phase_reports = Vec::with_capacity(records.len());
    let mut coverage = Vec::with_capacity(records.len());
    let mut host_facts = Vec::with_capacity(records.len());
    let mut projections = Vec::with_capacity(records.len());
    for record in records {
        let boundary = archive_mode.then_some(record.submit_dir.as_path());
        let run = MeasuredRun::load(record, archive_mode, boundary, by_phase, None);
        let status_result = build_status_snapshot_from_observation(
            record.clone(),
            options,
            probes.get(&record.job_id).cloned(),
            &run.observation,
            &run.samples,
        );
        let status = match status_result {
            Ok(snapshot) => Some(snapshot),
            Err(err) => {
                notes.push(format!(
                    "status unavailable for job {}: {err}",
                    record.job_id
                ));
                None
            }
        };
        sides.push(diff_side(record, status.as_ref()));
        configs.push(parse_config_snapshot(record, &mut notes));
        summaries.push(run.summary.clone());
        phase_reports.push(run.phases.clone());
        host_facts.push(run.host_facts.clone());
        coverage.push(measured_coverage(&run));
        projections.push(project(record, run));
    }

    let mut rows = Vec::new();
    matrix_outcome_rows(&sides, &mut rows);
    matrix_provenance_rows(records, &mut rows);
    matrix_host_rows(&host_facts, &mut rows, &mut notes);
    matrix_resource_rows(&configs, &mut rows);
    matrix_config_rows(&configs, &mut rows);
    let gpu_covers_per_run: Vec<bool> = coverage
        .iter()
        .map(|cov| {
            cov.collectors
                .iter()
                .find(|c| c.collector == "gpu")
                .is_none_or(|c| {
                    c.coverage
                        .supports_allocation_conclusions(cov.expected_nodes)
                })
        })
        .collect();
    let run_totals_evidence: Vec<(AllocationEvidence, AllocationEvidence)> = summaries
        .iter()
        .zip(&gpu_covers_per_run)
        .map(|(summary, &gpu_covers)| allocation_totals_evidence(summary.as_ref(), gpu_covers))
        .collect();
    let evidence = matrix_evidence_rows(
        records,
        &summaries,
        &run_totals_evidence,
        coverage,
        &mut rows,
        &mut notes,
    );
    matrix_metrics_rows(&summaries, &mut rows);
    let mut phase_summaries = Vec::new();
    if by_phase {
        matrix_phase_rows(&phase_reports, &run_totals_evidence, &mut rows);
        for (rec, report) in records.iter().zip(phase_reports) {
            if let Some(phases) = report {
                phase_summaries.push(JobMatrixRunPhases {
                    job_id: rec.job_id.clone(),
                    phases,
                });
            }
        }
    }

    if rows
        .iter()
        .any(|row| row.path == "provenance.git.sha" && row.section == "provenance")
    {
        notes.push("jobs were built from different commits".to_string());
    }
    let wrap_confounders = collect_matrix_wrap_confounders(&rows);
    if !wrap_confounders.is_empty() {
        notes.push(format!(
            "profiler confounder detected across compared runs ({})",
            wrap_confounders.join(", ")
        ));
    }

    // ANA-18: warn when comparing runs from different spec names or disjoint service sets.
    let cfg_refs: Vec<Option<&Value>> = configs.iter().map(Option::as_ref).collect();
    if let Some(warning) = non_comparable_workloads_warning(&cfg_refs) {
        notes.push(warning);
    }

    // ANA-04 / FEAT-25: surface when export redaction hid fields or script_sha256 differs.
    let has_config_or_resource_diff = rows
        .iter()
        .any(|row| matches!(row.section.as_str(), "config" | "resources"));
    let any_publish_redacted = configs.iter().zip(records.iter()).any(|(cfg, rec)| {
        cfg.as_ref()
            .is_some_and(|v| snapshot_is_publish_redacted(v, rec.config_snapshot_yaml.as_deref()))
    });
    let distinct_scripts: BTreeSet<&str> = records
        .iter()
        .filter_map(|r| r.script_sha256.as_deref())
        .collect();
    let has_fingerprint_diff = rows
        .iter()
        .any(|row| row.section == "config" && row.path.starts_with("redacted_fingerprints."));
    if has_fingerprint_diff {
        notes.push(
            "redacted fields (environment, commands, scripts) differ by fingerprint; raw values are hidden in exported archives"
                .to_string(),
        );
    } else if !has_config_or_resource_diff && any_publish_redacted {
        if distinct_scripts.len() >= 2 {
            notes.push(format!(
                "no difference in recorded settings, but redacted fields (environment, commands, scripts) were omitted during export and the generated script differs ({} versions) — something outside visible settings changed; group by --factor script_sha256",
                distinct_scripts.len()
            ));
        } else {
            notes.push(
                "environment, commands, and scripts were omitted during export and could not be compared"
                    .to_string(),
            );
        }
    } else if !has_config_or_resource_diff && distinct_scripts.len() >= 2 {
        notes.push(format!(
            "no difference in visible settings, but the generated script differs ({} versions) — something outside recorded settings changed; group by --factor script_sha256",
            distinct_scripts.len()
        ));
    }

    (
        JobMatrixReport {
            runs: sides.iter().map(matrix_run_from_side).collect(),
            rows,
            phase_summaries,
            notes,
            evidence,
        },
        projections,
    )
}

fn clean_zero(v: f64) -> f64 {
    if v.abs() < 1e-9 { 0.0 } else { v }
}

fn format_evidenced_f64(
    value: Option<f64>,
    evidence: AllocationEvidence,
    decimals: usize,
) -> Option<String> {
    if evidence == AllocationEvidence::PartialNodeScope {
        return None;
    }
    let v = clean_zero(value?);
    let formatted = if decimals >= 4 {
        format!("{v:.4}")
    } else {
        format!("{v:.2}")
    };
    if evidence == AllocationEvidence::LowerBound {
        Some(format!("≥{formatted}"))
    } else {
        Some(formatted)
    }
}

fn phase_cell_evidence(
    run_evidence: AllocationEvidence,
    phase: &super::phases::PhaseTelemetryRow,
) -> AllocationEvidence {
    if run_evidence == AllocationEvidence::PartialNodeScope {
        return AllocationEvidence::PartialNodeScope;
    }
    if run_evidence == AllocationEvidence::LowerBound
        || phase.degraded_coverage
        || phase.uncovered_seconds > 0.0
        || phase.coverage_ratio.is_some_and(|r| r < 1.0 - 1e-6)
    {
        AllocationEvidence::LowerBound
    } else {
        AllocationEvidence::Complete
    }
}

fn matrix_phase_rows(
    phase_reports: &[Option<PhaseTelemetryReport>],
    run_totals_evidence: &[(AllocationEvidence, AllocationEvidence)],
    rows: &mut Vec<JobMatrixRow>,
) {
    fn find_phase<'a>(
        report: &'a Option<PhaseTelemetryReport>,
        name: &str,
    ) -> Option<&'a super::phases::PhaseTelemetryRow> {
        report
            .as_ref()
            .and_then(|r| r.phases.iter().find(|p| p.name == name))
    }

    let mut phase_names: Vec<String> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for report in phase_reports.iter().flatten() {
        for phase in &report.phases {
            if seen.insert(phase.name.clone()) {
                phase_names.push(phase.name.clone());
            }
        }
    }

    for name in &phase_names {
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.duration_seconds"),
            phase_reports
                .iter()
                .map(|r| {
                    find_phase(r, name).map(|p| format!("{:.2}", clean_zero(p.duration_seconds)))
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.coverage_ratio"),
            phase_reports
                .iter()
                .map(|r| {
                    find_phase(r, name)
                        .and_then(|p| p.coverage_ratio)
                        .map(format_coverage_ratio)
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.gpu_util_mean_pct"),
            phase_reports
                .iter()
                .map(|r| {
                    find_phase(r, name)
                        .and_then(|p| p.gpu_util_pct.as_ref())
                        .and_then(|u| u.mean)
                        .map(|v| format!("{:.2}", clean_zero(v)))
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.declared_idle_gpu_seconds"),
            phase_reports
                .iter()
                .enumerate()
                .map(|(idx, r)| {
                    let idle_ev = run_totals_evidence
                        .get(idx)
                        .map_or(AllocationEvidence::Complete, |&(_, idle)| idle);
                    find_phase(r, name).and_then(|p| {
                        format_evidenced_f64(
                            p.declared_idle_gpu_seconds,
                            phase_cell_evidence(idle_ev, p),
                            2,
                        )
                    })
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.undeclared_idle_gpu_seconds"),
            phase_reports
                .iter()
                .enumerate()
                .map(|(idx, r)| {
                    let idle_ev = run_totals_evidence
                        .get(idx)
                        .map_or(AllocationEvidence::Complete, |&(_, idle)| idle);
                    find_phase(r, name).and_then(|p| {
                        format_evidenced_f64(
                            p.undeclared_idle_gpu_seconds,
                            phase_cell_evidence(idle_ev, p),
                            2,
                        )
                    })
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.gpu_energy_wh"),
            phase_reports
                .iter()
                .enumerate()
                .map(|(idx, r)| {
                    let energy_ev = run_totals_evidence
                        .get(idx)
                        .map_or(AllocationEvidence::Complete, |&(energy, _)| energy);
                    find_phase(r, name).and_then(|p| {
                        format_evidenced_f64(p.gpu_energy_wh, phase_cell_evidence(energy_ev, p), 4)
                    })
                })
                .collect(),
        );
    }
}

fn matrix_run_from_side(side: &JobDiffSide) -> JobMatrixRun {
    JobMatrixRun {
        job_id: side.job_id.clone(),
        submitted_at: side.submitted_at,
        compose_file: side.compose_file.clone(),
        backend: side.backend,
        kind: side.kind,
        scheduler_state: side.scheduler_state.clone(),
        scheduler_failed: side.scheduler_failed,
    }
}

/// Returns `true` when every cell holds the same value (so the row is dropped).
fn collapse_identical(values: &[Option<String>]) -> bool {
    values
        .first()
        .is_none_or(|first| values.iter().all(|value| value == first))
}

/// Appends a row for the field unless all cells are identical.
fn push_matrix_row_if_different(
    rows: &mut Vec<JobMatrixRow>,
    section: &str,
    path: String,
    mut values: Vec<Option<String>>,
) {
    if collapse_identical(&values) {
        return;
    }
    if section == "provenance" {
        mask_private_cells(&mut values, |label| public_provenance_value(&path, label));
    }
    rows.push(JobMatrixRow {
        section: section.to_string(),
        path,
        values,
    });
}

fn push_matrix_row_if_any_present(
    rows: &mut Vec<JobMatrixRow>,
    section: &str,
    path: &str,
    values: Vec<Option<String>>,
) {
    if values.iter().all(Option::is_none) {
        return;
    }
    rows.push(JobMatrixRow {
        section: section.to_string(),
        path: path.to_string(),
        values,
    });
}

const HARDWARE_CONFOUNDER_HOST_PATHS: &[&str] = &[
    "host.gpu_model",
    "host.gpu_count",
    "host.gpu_driver",
    "host.gpu_memory_mib",
    "host.gpu_mig_mode",
    "host.gpu_mig_profile",
    "host.node_count",
    "host.arch",
];

fn archive_boundary_for_record(record: &SubmissionRecord, archive_mode: bool) -> Option<PathBuf> {
    if !archive_mode {
        return None;
    }
    Some(std::fs::canonicalize(&record.submit_dir).unwrap_or_else(|_| record.submit_dir.clone()))
}

fn distinct_joined<I>(values: I) -> Option<String>
where
    I: IntoIterator<Item = String>,
{
    let set: BTreeSet<String> = values
        .into_iter()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .collect();
    if set.is_empty() {
        None
    } else {
        Some(set.into_iter().collect::<Vec<_>>().join(", "))
    }
}

fn normalized_runtime_version(facts: &HostFacts) -> Option<String> {
    let trimmed = facts
        .runtime_version
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let is_pyxis = facts
        .runtime_backend
        .as_deref()
        .map(str::trim)
        .is_some_and(|b| b.eq_ignore_ascii_case("pyxis"));
    if is_pyxis
        && !trimmed
            .get(..6)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("enroot"))
    {
        Some(format!("enroot {trimmed}"))
    } else {
        Some(trimmed.to_string())
    }
}

fn normalized_host_fields(facts: &HostFacts) -> Vec<(&'static str, Option<String>)> {
    vec![
        (
            "host.gpu_model",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.name.clone())),
        ),
        (
            "host.gpu_count",
            (!facts.gpus.is_empty()).then(|| facts.gpus.len().to_string()),
        ),
        (
            "host.gpu_vendor",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.vendor.clone())),
        ),
        (
            "host.gpu_driver",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.driver_version.clone())),
        ),
        (
            "host.gpu_memory_mib",
            distinct_joined(
                facts
                    .gpus
                    .iter()
                    .filter_map(|g| g.memory_total_mib.map(|m| m.to_string())),
            ),
        ),
        (
            "host.gpu_mig_mode",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.mig_mode.clone())),
        ),
        (
            "host.gpu_mig_profile",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.mig_profile.clone())),
        ),
        (
            "host.node_count",
            facts.node_count.map(|count| count.to_string()),
        ),
        ("host.nodelist", facts.nodelist.clone()),
        ("host.arch", facts.arch.clone()),
        ("host.kernel", facts.kernel.clone()),
        ("host.slurm_version", facts.slurm_version.clone()),
        ("host.runtime_backend", facts.runtime_backend.clone()),
        ("host.runtime_version", normalized_runtime_version(facts)),
    ]
}

fn host_changes(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
    archive_mode: bool,
    notes: &mut Vec<String>,
) -> Vec<JobDiffChange> {
    let left_boundary = archive_boundary_for_record(left, archive_mode);
    let right_boundary = archive_boundary_for_record(right, archive_mode);
    let left_facts = load_host_facts_bounded(left, left_boundary.as_deref());
    let right_facts = load_host_facts_bounded(right, right_boundary.as_deref());
    if left_facts.is_none() && right_facts.is_none() {
        return Vec::new();
    }
    let left_map: BTreeMap<&str, Option<String>> = left_facts
        .as_ref()
        .map(normalized_host_fields)
        .unwrap_or_default()
        .into_iter()
        .collect();
    let right_map: BTreeMap<&str, Option<String>> = right_facts
        .as_ref()
        .map(normalized_host_fields)
        .unwrap_or_default()
        .into_iter()
        .collect();
    let mut changes = Vec::new();
    let mut confounders = Vec::new();
    let mut missing_host_paths = Vec::new();
    for path in [
        "host.gpu_model",
        "host.gpu_count",
        "host.gpu_vendor",
        "host.gpu_driver",
        "host.gpu_memory_mib",
        "host.gpu_mig_mode",
        "host.gpu_mig_profile",
        "host.node_count",
        "host.nodelist",
        "host.arch",
        "host.kernel",
        "host.slurm_version",
        "host.runtime_backend",
        "host.runtime_version",
    ] {
        let l = left_map.get(path).cloned().flatten();
        let r = right_map.get(path).cloned().flatten();
        if l != r {
            if HARDWARE_CONFOUNDER_HOST_PATHS.contains(&path) {
                match (&l, &r) {
                    (Some(_), Some(_)) => confounders.push(path),
                    (Some(_), None) | (None, Some(_)) => missing_host_paths.push(path),
                    (None, None) => {}
                }
            }
            changes.push(JobDiffChange {
                path: path.to_string(),
                left: l,
                right: r,
            });
        }
    }
    if !confounders.is_empty() {
        notes.push(format!(
            "hardware confounder detected across compared runs ({})",
            confounders.join(", ")
        ));
    }
    if !missing_host_paths.is_empty() {
        notes.push(format!(
            "host facts missing on one or more compared runs; hardware parity unverified ({})",
            missing_host_paths.join(", ")
        ));
    }
    changes
}

fn matrix_host_rows(
    facts: &[Option<HostFacts>],
    rows: &mut Vec<JobMatrixRow>,
    notes: &mut Vec<String>,
) {
    let host_maps: Vec<Option<BTreeMap<&'static str, Option<String>>>> = facts
        .iter()
        .map(|facts| {
            facts
                .as_ref()
                .map(|facts| normalized_host_fields(facts).into_iter().collect())
        })
        .collect();
    if host_maps.iter().all(Option::is_none) {
        return;
    }
    let mut confounders = Vec::new();
    let mut missing_host_paths = Vec::new();
    for path in [
        "host.gpu_model",
        "host.gpu_count",
        "host.gpu_vendor",
        "host.gpu_driver",
        "host.gpu_memory_mib",
        "host.gpu_mig_mode",
        "host.gpu_mig_profile",
        "host.node_count",
        "host.nodelist",
        "host.arch",
        "host.kernel",
        "host.slurm_version",
        "host.runtime_backend",
        "host.runtime_version",
    ] {
        let values: Vec<Option<String>> = host_maps
            .iter()
            .map(|map| map.as_ref().and_then(|m| m.get(path).cloned().flatten()))
            .collect();
        if !collapse_identical(&values) {
            if HARDWARE_CONFOUNDER_HOST_PATHS.contains(&path) {
                let distinct_present: BTreeSet<&str> =
                    values.iter().filter_map(Option::as_deref).collect();
                let has_missing = values.iter().any(Option::is_none);
                if distinct_present.len() >= 2 {
                    confounders.push(path);
                } else if has_missing && !distinct_present.is_empty() {
                    missing_host_paths.push(path);
                }
            }
            rows.push(JobMatrixRow {
                section: "host".to_string(),
                path: path.to_string(),
                values,
            });
        }
    }
    if !confounders.is_empty() {
        notes.push(format!(
            "hardware confounder detected across compared runs ({})",
            confounders.join(", ")
        ));
    }
    if !missing_host_paths.is_empty() {
        notes.push(format!(
            "host facts missing on one or more compared runs; hardware parity unverified ({})",
            missing_host_paths.join(", ")
        ));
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

/// Appends the `evidence` rows and their notes, and returns the numbers the
/// rows are formatted from, one entry per record.
fn matrix_evidence_rows(
    records: &[SubmissionRecord],
    summaries: &[Option<RunTelemetrySummary>],
    run_totals_evidence: &[(AllocationEvidence, AllocationEvidence)],
    loaded: Vec<MatrixCoverage>,
    rows: &mut Vec<JobMatrixRow>,
    notes: &mut Vec<String>,
) -> Vec<JobMatrixRunEvidence> {
    let evidence: Vec<JobMatrixRunEvidence> = loaded
        .iter()
        .zip(summaries)
        .enumerate()
        .map(|(idx, (cov, summary))| {
            let summary = summary.as_ref();
            let (gpu_energy_evidence, idle_gpu_evidence) =
                match (summary, run_totals_evidence.get(idx)) {
                    (Some(_), Some(&(energy_ev, idle_ev))) => (Some(energy_ev), Some(idle_ev)),
                    _ => (None, None),
                };
            JobMatrixRunEvidence {
                telemetry_uptime_ratio: summary.and_then(|m| m.coverage_ratio),
                wall_seconds: summary.and_then(|m| m.wall_seconds),
                sampler_interval_seconds: cov.interval_seconds,
                sample_count: cov.sample_count,
                // An absent tail means "no tail" only when the summary knew the
                // job end and the last sample; otherwise it stays unknown, which
                // the comparison's tolerance rules never accept.
                unobserved_tail_seconds: summary.and_then(|m| {
                    m.unobserved_tail_seconds
                        .or(m.unobserved_tail_known.then_some(0))
                }),
                parsed_jsonl_lines: summary.map(|m| m.parsed_jsonl_lines as u64),
                skipped_jsonl_lines: summary.map(|m| m.skipped_jsonl_lines as u64),
                collectors: cov
                    .collectors
                    .iter()
                    .map(|c| JobMatrixCollectorEvidence {
                        collector: c.collector.clone(),
                        scope: c.coverage.scope.as_str().to_string(),
                        expected_nodes: c.coverage.expected_nodes.max(cov.expected_nodes).max(1),
                        observed_nodes: c.coverage.observed_nodes,
                        degraded: c.coverage.degraded,
                        degraded_ticks: c.coverage.degraded_ticks,
                    })
                    .collect(),
                gpu_energy_evidence,
                idle_gpu_evidence,
            }
        })
        .collect();
    let coverages: Vec<(Vec<CollectorCoverageSummary>, u32)> = loaded
        .into_iter()
        .map(|cov| (cov.collectors, cov.expected_nodes))
        .collect();
    let has_any_summary = summaries.iter().any(Option::is_some);
    let has_any_coverage = coverages.iter().any(|(list, _)| !list.is_empty());
    if !has_any_summary && !has_any_coverage {
        return evidence;
    }

    let coverage_ratios: Vec<Option<String>> = summaries
        .iter()
        .map(|s| {
            s.as_ref()
                .and_then(|m| m.coverage_ratio)
                .map(format_coverage_ratio)
        })
        .collect();
    push_matrix_row_if_any_present(rows, "evidence", "coverage_ratio", coverage_ratios.clone());

    push_matrix_row_if_any_present(
        rows,
        "evidence",
        "attempt_scope",
        summaries
            .iter()
            .map(|s| s.as_ref().and_then(|m| m.attempt_scope.clone()))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "evidence",
        "unobserved_tail_s",
        summaries
            .iter()
            .map(|s| {
                s.as_ref()
                    .and_then(|m| m.unobserved_tail_seconds.filter(|&v| v > 0))
                    .map(|v| v.to_string())
            })
            .collect(),
    );
    if summaries
        .iter()
        .any(|s| s.as_ref().is_some_and(|m| m.skipped_jsonl_lines > 0))
    {
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            "skipped_jsonl_lines",
            summaries
                .iter()
                .map(|s| s.as_ref().map(|m| m.skipped_jsonl_lines.to_string()))
                .collect(),
        );
    }

    let collector_names: BTreeSet<String> = coverages
        .iter()
        .flat_map(|(list, _)| list.iter().map(|c| c.collector.clone()))
        .collect();
    for collector in collector_names {
        let per_run: Vec<_> = coverages
            .iter()
            .map(|(list, expected)| {
                list.iter()
                    .find(|c| c.collector == collector)
                    .map(|c| (&c.coverage, *expected))
            })
            .collect();
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.scope"),
            per_run
                .iter()
                .map(|entry| entry.map(|(c, _)| c.scope.as_str().to_string()))
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.nodes"),
            per_run
                .iter()
                .map(|entry| {
                    entry.map(|(c, _)| format!("{}/{}", c.observed_nodes, c.expected_nodes.max(1)))
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.degraded"),
            per_run
                .iter()
                .map(|entry| entry.map(|(c, _)| c.degraded.to_string()))
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.degraded_ticks"),
            per_run
                .iter()
                .map(|entry| entry.map(|(c, _)| c.degraded_ticks.unwrap_or(0).to_string()))
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.supports_allocation_conclusions"),
            per_run
                .iter()
                .map(|entry| {
                    entry.map(|(c, expected)| {
                        c.supports_allocation_conclusions(expected).to_string()
                    })
                })
                .collect(),
        );
    }

    // ANA-14: align incomplete-telemetry and unequal-uptime alarm notes with
    // `allocation_totals_evidence` and the documented 5-pp uptime tolerance.
    let mut incomplete_jobs = Vec::new();
    for (idx, record) in records.iter().enumerate() {
        let gpu_covers_allocation = coverages
            .get(idx)
            .and_then(|(list, expected)| {
                list.iter()
                    .find(|c| c.collector == "gpu")
                    .map(|c| c.coverage.supports_allocation_conclusions(*expected))
            })
            .unwrap_or(true);
        let summary = summaries.get(idx).and_then(Option::as_ref);
        let (energy_ev, idle_ev) = allocation_totals_evidence(summary, gpu_covers_allocation);
        let evidence_incomplete = summary.is_some()
            && (energy_ev != AllocationEvidence::Complete
                || idle_ev != AllocationEvidence::Complete);
        let collector_degraded = coverages
            .get(idx)
            .is_some_and(|(list, _)| list.iter().any(|c| c.coverage.degraded));
        if evidence_incomplete || collector_degraded {
            incomplete_jobs.push(record.job_id.as_str());
        }
    }
    if !incomplete_jobs.is_empty() {
        notes.push(format!(
            "{INCOMPLETE_TELEMETRY_NOTE_START}{}; treat integrated metrics on degraded runs as lower bounds",
            incomplete_jobs.join(", ")
        ));
    }
    let numeric_ratios: Vec<Option<f64>> = summaries
        .iter()
        .map(|s| s.as_ref().and_then(|m| m.coverage_ratio))
        .collect();
    let present_ratios: Vec<f64> = numeric_ratios.iter().flatten().copied().collect();
    if !present_ratios.is_empty() {
        let missing_on_some = present_ratios.len() < numeric_ratios.len();
        let (min_r, max_r) = present_ratios
            .iter()
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), &v| {
                (lo.min(v), hi.max(v))
            });
        let exceeds_tolerance = (max_r - min_r) > DIFF_UPTIME_SPREAD_TOLERANCE + f64::EPSILON;
        if missing_on_some || exceeds_tolerance {
            notes.push(UNEQUAL_TELEMETRY_NOTE.to_string());
        }
    }
    if let Some(msg) = sampling_comparison_note_for_gpu_runs(
        summaries.iter().zip(evidence.iter()).map(|(summary, ev)| {
            (
                summary.as_ref(),
                ev.sample_count,
                ev.sampler_interval_seconds,
                ev.wall_seconds,
            )
        }),
    ) {
        notes.push(msg);
    }
    evidence
}

/// Start of the comparison note that lists the runs whose telemetry is
/// incomplete; the job ids and the advice follow it.
const INCOMPLETE_TELEMETRY_NOTE_START: &str = "incomplete telemetry on job(s) ";
/// Comparison note for runs whose samplers observed different shares of the
/// run. Every surface (plain text, `diff --format json`, the comparison
/// report) names that share "telemetry uptime", as `stats` does.
const UNEQUAL_TELEMETRY_NOTE: &str = "unequal telemetry uptime across compared runs";

fn matrix_metrics_rows(summaries: &[Option<RunTelemetrySummary>], rows: &mut Vec<JobMatrixRow>) {
    if summaries.iter().all(Option::is_none) {
        return;
    }
    let fmt_u64 = |opt: Option<u64>| opt.map(|v| v.to_string());
    let fmt_f64 = |opt: Option<f64>| opt.map(|v| format!("{:.2}", clean_zero(v)));
    let fmt_f64_4 = |opt: Option<f64>| opt.map(|v| format!("{:.4}", clean_zero(v)));

    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "queue_wait_s",
        summaries
            .iter()
            .map(|s| fmt_u64(s.as_ref().and_then(|m| m.queue_wait_seconds)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "time_to_ready_s",
        summaries
            .iter()
            .map(|s| fmt_u64(s.as_ref().and_then(|m| m.time_to_ready_seconds)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "wall_s",
        summaries
            .iter()
            .map(|s| fmt_u64(s.as_ref().and_then(|m| m.wall_seconds)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "gpu_util_mean_pct",
        summaries
            .iter()
            .map(|s| {
                fmt_f64(
                    s.as_ref()
                        .and_then(|m| m.gpu_util_pct.as_ref())
                        .and_then(|g| g.mean),
                )
            })
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "gpu_mem_peak_mib",
        summaries
            .iter()
            .map(|s| fmt_u64(s.as_ref().and_then(|m| m.peak_gpu_memory_mib)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "idle_gpu_s",
        summaries
            .iter()
            .map(|s| fmt_f64(s.as_ref().and_then(|m| m.idle_gpu_seconds)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "observed_s",
        summaries
            .iter()
            .map(|s| {
                s.as_ref().and_then(|m| {
                    (m.observed_seconds > 0.0 || m.uncovered_seconds > 0.0)
                        .then(|| format!("{:.2}", clean_zero(m.observed_seconds)))
                })
            })
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "uncovered_s",
        summaries
            .iter()
            .map(|s| {
                s.as_ref().and_then(|m| {
                    (m.observed_seconds > 0.0 || m.uncovered_seconds > 0.0)
                        .then(|| format!("{:.2}", clean_zero(m.uncovered_seconds)))
                })
            })
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "gpu_energy_j",
        summaries
            .iter()
            .map(|s| fmt_f64(s.as_ref().and_then(|m| m.gpu_energy_joules)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "gpu_energy_wh",
        summaries
            .iter()
            .map(|s| fmt_f64_4(s.as_ref().and_then(|m| m.gpu_energy_wh)))
            .collect(),
    );
}

/// Outcome rows mirror [`outcome_changes`]: scheduler.state/failed,
/// first_failure.service/exit_code, and per-service status/last_exit_code.
fn matrix_outcome_rows(sides: &[JobDiffSide], rows: &mut Vec<JobMatrixRow>) {
    push_matrix_row_if_different(
        rows,
        "outcome",
        "scheduler.state".to_string(),
        sides
            .iter()
            .map(|side| side.scheduler_state.clone())
            .collect(),
    );
    push_matrix_row_if_different(
        rows,
        "outcome",
        "scheduler.failed".to_string(),
        sides
            .iter()
            .map(|side| side.scheduler_failed.map(|value| value.to_string()))
            .collect(),
    );
    push_matrix_row_if_different(
        rows,
        "outcome",
        "first_failure.service".to_string(),
        sides
            .iter()
            .map(|side| {
                side.first_failure
                    .as_ref()
                    .map(|failure| failure.service.clone())
            })
            .collect(),
    );
    push_matrix_row_if_different(
        rows,
        "outcome",
        "first_failure.exit_code".to_string(),
        sides
            .iter()
            .map(|side| {
                side.first_failure
                    .as_ref()
                    .map(|failure| failure.exit_code.to_string())
            })
            .collect(),
    );

    let service_names = sides
        .iter()
        .flat_map(|side| {
            side.services
                .iter()
                .map(|service| service.service_name.clone())
        })
        .collect::<BTreeSet<_>>();
    for service_name in service_names {
        let find = |side: &JobDiffSide| {
            side.services
                .iter()
                .find(|service| service.service_name == service_name)
                .cloned()
        };
        push_matrix_row_if_different(
            rows,
            "outcome",
            format!("services.{service_name}.status"),
            sides
                .iter()
                .map(|side| find(side).and_then(|service| service.status))
                .collect(),
        );
        push_matrix_row_if_different(
            rows,
            "outcome",
            format!("services.{service_name}.last_exit_code"),
            sides
                .iter()
                .map(|side| {
                    find(side)
                        .and_then(|service| service.last_exit_code)
                        .map(|value| value.to_string())
                })
                .collect(),
        );
    }
}

/// Provenance rows mirror [`provenance_changes`]: tool version, git sha/dirty/
/// branch, and per-service image refs.
fn matrix_provenance_rows(records: &[SubmissionRecord], rows: &mut Vec<JobMatrixRow>) {
    let provenances: Vec<Option<&JobProvenance>> = records
        .iter()
        .map(|record| record.provenance.as_ref())
        .collect();
    push_matrix_row_if_different(
        rows,
        "provenance",
        "provenance.tool_version".to_string(),
        provenances
            .iter()
            .map(|prov| prov.map(|prov| prov.tool_version.clone()))
            .collect(),
    );
    push_matrix_row_if_different(
        rows,
        "provenance",
        "provenance.git.sha".to_string(),
        provenances
            .iter()
            .map(|prov| {
                prov.and_then(|prov| prov.git.as_ref())
                    .map(|git| git.sha.clone())
            })
            .collect(),
    );
    push_matrix_row_if_different(
        rows,
        "provenance",
        "provenance.git.dirty".to_string(),
        provenances
            .iter()
            .map(|prov| {
                prov.and_then(|prov| prov.git.as_ref())
                    .map(|git| git.dirty.to_string())
            })
            .collect(),
    );
    push_matrix_row_if_different(
        rows,
        "provenance",
        "provenance.git.branch".to_string(),
        provenances
            .iter()
            .map(|prov| {
                prov.and_then(|prov| prov.git.as_ref())
                    .and_then(|git| git.branch.clone())
            })
            .collect(),
    );
    push_matrix_row_if_different(
        rows,
        "provenance",
        "provenance.source_content_hash".to_string(),
        provenances
            .iter()
            .map(|prov| prov.and_then(|prov| prov.source_content_hash.clone()))
            .collect(),
    );
    let services = provenances
        .iter()
        .flatten()
        .flat_map(|prov| prov.image_refs.keys().cloned())
        .collect::<BTreeSet<_>>();
    for service in services {
        push_matrix_row_if_different(
            rows,
            "provenance",
            format!("provenance.image_refs.{service}"),
            provenances
                .iter()
                .map(|prov| prov.and_then(|prov| prov.image_refs.get(&service).cloned()))
                .collect(),
        );
    }
    let digest_services = provenances
        .iter()
        .flatten()
        .flat_map(|prov| prov.image_digests.keys().cloned())
        .collect::<BTreeSet<_>>();
    for service in digest_services {
        push_matrix_row_if_different(
            rows,
            "provenance",
            format!("provenance.image_digests.{service}.artifact_sha256"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.image_digests.get(&service))
                        .and_then(|d| d.artifact_sha256.clone())
                })
                .collect(),
        );
        push_matrix_row_if_different(
            rows,
            "provenance",
            format!("provenance.image_digests.{service}.registry_digest"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.image_digests.get(&service))
                        .and_then(|d| d.registry_digest.clone())
                })
                .collect(),
        );
        push_matrix_row_if_different(
            rows,
            "provenance",
            format!("provenance.image_digests.{service}.base_artifact_sha256"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.image_digests.get(&service))
                        .and_then(|d| d.base_artifact_sha256.clone())
                })
                .collect(),
        );
        push_matrix_row_if_different(
            rows,
            "provenance",
            format!("provenance.image_digests.{service}.prepare_recipe_sha256"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.image_digests.get(&service))
                        .and_then(|d| d.prepare_recipe_sha256.clone())
                })
                .collect(),
        );
    }
    let wrap_services = provenances
        .iter()
        .flatten()
        .flat_map(|prov| prov.service_wraps.keys().cloned())
        .collect::<BTreeSet<_>>();
    for service in wrap_services {
        push_matrix_row_if_different(
            rows,
            "provenance",
            format!("provenance.service_wraps.{service}.label"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.service_wraps.get(&service))
                        .map(|wrap| wrap.label.clone())
                })
                .collect(),
        );
        push_matrix_row_if_different(
            rows,
            "provenance",
            format!("provenance.service_wraps.{service}.argv_sha256"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.service_wraps.get(&service))
                        .map(|wrap| wrap.argv_sha256.clone())
                })
                .collect(),
        );
    }
    let staged_keys = provenances
        .iter()
        .flatten()
        .flat_map(|prov| prov.staged_inputs.keys().cloned())
        .collect::<BTreeSet<_>>();
    for (index, uri) in staged_keys.into_iter().enumerate() {
        push_matrix_row_if_different(
            rows,
            "provenance",
            format!("provenance.staged_inputs.input-{}", index + 1),
            provenances
                .iter()
                .map(|prov| prov.and_then(|prov| prov.staged_inputs.get(&uri).cloned()))
                .collect(),
        );
    }
    push_matrix_row_if_different(
        rows,
        "provenance",
        "script_sha256".to_string(),
        records
            .iter()
            .map(|record| record.script_sha256.clone())
            .collect(),
    );
    push_matrix_row_if_different(
        rows,
        "provenance",
        "lineage.parent_job_id".to_string(),
        records
            .iter()
            .map(|record| record.lineage.as_ref().map(|l| l.parent_job_id.clone()))
            .collect(),
    );
}

/// Resource rows reuse [`RESOURCE_FIELDS`]/[`SERVICE_RESOURCE_FIELDS`] projected
/// across each record's parsed config snapshot. Records whose config snapshot
/// could not be parsed contribute `None` cells.
fn matrix_resource_rows(configs: &[Option<Value>], rows: &mut Vec<JobMatrixRow>) {
    for path in RESOURCE_FIELDS {
        push_config_row("resources", configs, path, rows);
    }
    let service_names = configs
        .iter()
        .flatten()
        .flat_map(service_names)
        .collect::<BTreeSet<_>>();
    for service_name in service_names {
        for field_path in SERVICE_RESOURCE_FIELDS {
            let mut full_path = vec!["services", service_name.as_str()];
            full_path.extend(field_path.iter().copied());
            push_config_row("resources", configs, &full_path, rows);
        }
    }
}

/// Config rows enumerate the union of dotted config paths that differ across any
/// pair of records (excluding paths already surfaced in the `"resources"`
/// section so changing one resource key such as `slurm.gpus` yields a single
/// candidate factor row), then project each path across all runs.
fn matrix_config_rows(configs: &[Option<Value>], rows: &mut Vec<JobMatrixRow>) {
    let resource_paths: BTreeSet<String> = rows
        .iter()
        .filter(|row| row.section == "resources")
        .map(|row| row.path.clone())
        .collect();
    let mut candidate_paths: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for index in 0..configs.len() {
        for other in (index + 1)..configs.len() {
            if let (Some(left), Some(right)) = (configs[index].as_ref(), configs[other].as_ref()) {
                let mut current = Vec::new();
                collect_diff_json_paths(left, right, &mut current, &mut candidate_paths);
            }
        }
    }
    for (path, segments) in candidate_paths {
        if resource_paths.iter().any(|rp| {
            path == *rp
                || path
                    .strip_prefix(rp.as_str())
                    .is_some_and(|rest| rest.starts_with('.'))
        }) {
            continue;
        }
        let segment_refs: Vec<&str> = segments.iter().map(String::as_str).collect();
        push_config_row("config", configs, &segment_refs, rows);
    }
}

fn collect_diff_json_paths(
    left: &Value,
    right: &Value,
    prefix: &mut Vec<String>,
    out: &mut BTreeMap<String, Vec<String>>,
) {
    if left == right {
        return;
    }
    match (left, right) {
        (Value::Object(left_map), Value::Object(right_map)) => {
            let keys = left_map
                .keys()
                .chain(right_map.keys())
                .cloned()
                .collect::<BTreeSet<_>>();
            for key in keys {
                prefix.push(key.clone());
                match (left_map.get(&key), right_map.get(&key)) {
                    (Some(left_child), Some(right_child)) => {
                        collect_diff_json_paths(left_child, right_child, prefix, out);
                    }
                    (Some(_), None) | (None, Some(_)) => {
                        out.entry(prefix.join("."))
                            .or_insert_with(|| prefix.clone());
                    }
                    (None, None) => {}
                }
                prefix.pop();
            }
        }
        _ => {
            out.entry(prefix.join("."))
                .or_insert_with(|| prefix.clone());
        }
    }
}

/// Compare private values before projecting them. Equal values share a
/// per-field label so grouping in a comparison report remains meaningful.
fn push_config_row(
    section: &str,
    configs: &[Option<Value>],
    path: &[&str],
    rows: &mut Vec<JobMatrixRow>,
) {
    let mut values: Vec<_> = configs
        .iter()
        .map(|config| {
            config
                .as_ref()
                .and_then(|config| get_path(config, path))
                .map(value_label)
        })
        .collect();
    mask_private_cells(&mut values, |label| {
        public_config_value(path, label) || is_redacted_fingerprint_token(label)
    });
    push_matrix_row_if_different(rows, section, path.join("."), values);
}

fn mask_private_cells(values: &mut [Option<String>], visible: impl Fn(&str) -> bool) {
    let mut labels = BTreeMap::new();
    for cell in values.iter_mut().flatten() {
        if !visible(cell) {
            let next = labels.len() + 1;
            let index = labels.entry(std::mem::take(cell)).or_insert(next);
            *cell = format!("<redacted {index}>");
        }
    }
}

fn public_provenance_value(path: &str, value: &str) -> bool {
    path != "provenance.git.branch"
        && (!path.starts_with("provenance.image_refs.")
            || super::model::public_image_reference(value))
}

/// Builds value-level differences between the two records' pinned provenance:
/// tool version, git sha/dirty/branch, and per-service image refs.
fn provenance_changes(left: &SubmissionRecord, right: &SubmissionRecord) -> Vec<JobDiffChange> {
    let mut changes = Vec::new();
    let left_prov = left.provenance.as_ref();
    let right_prov = right.provenance.as_ref();
    push_change_if_different(
        &mut changes,
        "provenance.tool_version",
        left_prov.map(|prov| prov.tool_version.clone()),
        right_prov.map(|prov| prov.tool_version.clone()),
    );
    push_change_if_different(
        &mut changes,
        "provenance.git.sha",
        left_prov
            .and_then(|prov| prov.git.as_ref())
            .map(|git| git.sha.clone()),
        right_prov
            .and_then(|prov| prov.git.as_ref())
            .map(|git| git.sha.clone()),
    );
    push_change_if_different(
        &mut changes,
        "provenance.git.dirty",
        left_prov
            .and_then(|prov| prov.git.as_ref())
            .map(|git| git.dirty.to_string()),
        right_prov
            .and_then(|prov| prov.git.as_ref())
            .map(|git| git.dirty.to_string()),
    );
    push_change_if_different(
        &mut changes,
        "provenance.git.branch",
        left_prov
            .and_then(|prov| prov.git.as_ref())
            .and_then(|git| git.branch.clone()),
        right_prov
            .and_then(|prov| prov.git.as_ref())
            .and_then(|git| git.branch.clone()),
    );
    push_change_if_different(
        &mut changes,
        "provenance.source_content_hash",
        left_prov.and_then(|prov| prov.source_content_hash.clone()),
        right_prov.and_then(|prov| prov.source_content_hash.clone()),
    );
    let mut services: BTreeSet<&str> = BTreeSet::new();
    if let Some(prov) = left_prov {
        services.extend(prov.image_refs.keys().map(String::as_str));
    }
    if let Some(prov) = right_prov {
        services.extend(prov.image_refs.keys().map(String::as_str));
    }
    for service in services {
        push_change_if_different(
            &mut changes,
            &format!("provenance.image_refs.{service}"),
            left_prov.and_then(|prov| prov.image_refs.get(service).cloned()),
            right_prov.and_then(|prov| prov.image_refs.get(service).cloned()),
        );
    }
    let mut digest_services: BTreeSet<&str> = BTreeSet::new();
    if let Some(prov) = left_prov {
        digest_services.extend(prov.image_digests.keys().map(String::as_str));
    }
    if let Some(prov) = right_prov {
        digest_services.extend(prov.image_digests.keys().map(String::as_str));
    }
    for service in digest_services {
        push_change_if_different(
            &mut changes,
            &format!("provenance.image_digests.{service}.artifact_sha256"),
            left_prov
                .and_then(|prov| prov.image_digests.get(service))
                .and_then(|d| d.artifact_sha256.clone()),
            right_prov
                .and_then(|prov| prov.image_digests.get(service))
                .and_then(|d| d.artifact_sha256.clone()),
        );
        push_change_if_different(
            &mut changes,
            &format!("provenance.image_digests.{service}.registry_digest"),
            left_prov
                .and_then(|prov| prov.image_digests.get(service))
                .and_then(|d| d.registry_digest.clone()),
            right_prov
                .and_then(|prov| prov.image_digests.get(service))
                .and_then(|d| d.registry_digest.clone()),
        );
        push_change_if_different(
            &mut changes,
            &format!("provenance.image_digests.{service}.base_artifact_sha256"),
            left_prov
                .and_then(|prov| prov.image_digests.get(service))
                .and_then(|d| d.base_artifact_sha256.clone()),
            right_prov
                .and_then(|prov| prov.image_digests.get(service))
                .and_then(|d| d.base_artifact_sha256.clone()),
        );
        push_change_if_different(
            &mut changes,
            &format!("provenance.image_digests.{service}.prepare_recipe_sha256"),
            left_prov
                .and_then(|prov| prov.image_digests.get(service))
                .and_then(|d| d.prepare_recipe_sha256.clone()),
            right_prov
                .and_then(|prov| prov.image_digests.get(service))
                .and_then(|d| d.prepare_recipe_sha256.clone()),
        );
    }
    let mut wrap_services: BTreeSet<&str> = BTreeSet::new();
    if let Some(prov) = left_prov {
        wrap_services.extend(prov.service_wraps.keys().map(String::as_str));
    }
    if let Some(prov) = right_prov {
        wrap_services.extend(prov.service_wraps.keys().map(String::as_str));
    }
    for service in wrap_services {
        push_change_if_different(
            &mut changes,
            &format!("provenance.service_wraps.{service}.label"),
            left_prov
                .and_then(|prov| prov.service_wraps.get(service))
                .map(|wrap| wrap.label.clone()),
            right_prov
                .and_then(|prov| prov.service_wraps.get(service))
                .map(|wrap| wrap.label.clone()),
        );
        push_change_if_different(
            &mut changes,
            &format!("provenance.service_wraps.{service}.argv_sha256"),
            left_prov
                .and_then(|prov| prov.service_wraps.get(service))
                .map(|wrap| wrap.argv_sha256.clone()),
            right_prov
                .and_then(|prov| prov.service_wraps.get(service))
                .map(|wrap| wrap.argv_sha256.clone()),
        );
    }
    let mut staged_keys: BTreeSet<&str> = BTreeSet::new();
    if let Some(prov) = left_prov {
        staged_keys.extend(prov.staged_inputs.keys().map(String::as_str));
    }
    if let Some(prov) = right_prov {
        staged_keys.extend(prov.staged_inputs.keys().map(String::as_str));
    }
    for (index, uri) in staged_keys.into_iter().enumerate() {
        push_change_if_different(
            &mut changes,
            &format!("provenance.staged_inputs.input-{}", index + 1),
            left_prov.and_then(|prov| prov.staged_inputs.get(uri).cloned()),
            right_prov.and_then(|prov| prov.staged_inputs.get(uri).cloned()),
        );
    }
    push_change_if_different(
        &mut changes,
        "script_sha256",
        left.script_sha256.clone(),
        right.script_sha256.clone(),
    );
    push_change_if_different(
        &mut changes,
        "lineage.parent_job_id",
        left.lineage.as_ref().map(|l| l.parent_job_id.clone()),
        right.lineage.as_ref().map(|l| l.parent_job_id.clone()),
    );
    changes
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

fn collect_pairwise_wrap_confounders(
    provenance_changes: &[JobDiffChange],
    config_changes: &[JobDiffChange],
) -> Vec<String> {
    let mut paths: BTreeSet<String> = BTreeSet::new();
    for change in provenance_changes {
        if let Some(rest) = change.path.strip_prefix("provenance.service_wraps.")
            && let Some((svc, _)) = rest.rsplit_once('.')
        {
            paths.insert(format!("provenance.service_wraps.{svc}"));
        }
    }
    if paths.is_empty() {
        for change in config_changes {
            if change.path.starts_with("services.") && change.path.ends_with(".wrap") {
                paths.insert(change.path.clone());
            }
        }
    }
    paths.into_iter().collect()
}

fn collect_matrix_wrap_confounders(rows: &[JobMatrixRow]) -> Vec<String> {
    let mut paths: BTreeSet<String> = BTreeSet::new();
    for row in rows {
        if row.section == "provenance"
            && let Some(rest) = row.path.strip_prefix("provenance.service_wraps.")
            && let Some((svc, _)) = rest.rsplit_once('.')
        {
            paths.insert(format!("provenance.service_wraps.{svc}"));
        }
    }
    if paths.is_empty() {
        for row in rows {
            if row.section == "config"
                && row.path.starts_with("services.")
                && row.path.ends_with(".wrap")
            {
                paths.insert(row.path.clone());
            }
        }
    }
    paths.into_iter().collect()
}

fn outcome_changes(left: &JobDiffSide, right: &JobDiffSide) -> Vec<JobDiffChange> {
    let mut changes = Vec::new();
    push_change_if_different(
        &mut changes,
        "scheduler.state",
        left.scheduler_state.clone(),
        right.scheduler_state.clone(),
    );
    push_change_if_different(
        &mut changes,
        "scheduler.failed",
        left.scheduler_failed.map(|value| value.to_string()),
        right.scheduler_failed.map(|value| value.to_string()),
    );
    push_change_if_different(
        &mut changes,
        "first_failure.service",
        left.first_failure
            .as_ref()
            .map(|failure| failure.service.clone()),
        right
            .first_failure
            .as_ref()
            .map(|failure| failure.service.clone()),
    );
    push_change_if_different(
        &mut changes,
        "first_failure.exit_code",
        left.first_failure
            .as_ref()
            .map(|failure| failure.exit_code.to_string()),
        right
            .first_failure
            .as_ref()
            .map(|failure| failure.exit_code.to_string()),
    );

    let service_names = left
        .services
        .iter()
        .map(|service| service.service_name.clone())
        .chain(
            right
                .services
                .iter()
                .map(|service| service.service_name.clone()),
        )
        .collect::<BTreeSet<_>>();
    for service_name in service_names {
        let left_service = left
            .services
            .iter()
            .find(|service| service.service_name == service_name);
        let right_service = right
            .services
            .iter()
            .find(|service| service.service_name == service_name);
        push_change_if_different(
            &mut changes,
            &format!("services.{service_name}.status"),
            left_service.and_then(|service| service.status.clone()),
            right_service.and_then(|service| service.status.clone()),
        );
        push_change_if_different(
            &mut changes,
            &format!("services.{service_name}.last_exit_code"),
            left_service
                .and_then(|service| service.last_exit_code)
                .map(|value| value.to_string()),
            right_service
                .and_then(|service| service.last_exit_code)
                .map(|value| value.to_string()),
        );
    }
    changes
}

fn parse_config_snapshots(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
    notes: &mut Vec<String>,
) -> (Option<Value>, Option<Value>) {
    let left_config = parse_config_snapshot(left, notes);
    let right_config = parse_config_snapshot(right, notes);
    (left_config, right_config)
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

fn resource_changes(left: &Value, right: &Value) -> Vec<JobDiffChange> {
    let mut changes = Vec::new();
    for path in RESOURCE_FIELDS {
        push_value_change_if_different(
            &mut changes,
            path,
            get_path(left, path),
            get_path(right, path),
        );
    }

    let service_names = service_names(left)
        .into_iter()
        .chain(service_names(right))
        .collect::<BTreeSet<_>>();
    for service_name in service_names {
        for field_path in SERVICE_RESOURCE_FIELDS {
            let mut full_path = vec!["services", service_name.as_str()];
            full_path.extend(field_path.iter().copied());
            push_value_change_if_different(
                &mut changes,
                &full_path,
                get_path(left, &full_path),
                get_path(right, &full_path),
            );
        }
    }
    changes
}

fn service_names(value: &Value) -> BTreeSet<String> {
    value
        .get("services")
        .and_then(Value::as_object)
        .map(|services| services.keys().cloned().collect())
        .unwrap_or_default()
}

/// Use the same path traversal as the matrix, including dotted service names.
/// A whole added or removed service can contain a private environment.
fn config_changes(left: &Value, right: &Value) -> Vec<JobDiffChange> {
    let mut paths = BTreeMap::new();
    collect_diff_json_paths(left, right, &mut Vec::new(), &mut paths);
    let mut changes = Vec::new();
    for segments in paths.values() {
        let path: Vec<_> = segments.iter().map(String::as_str).collect();
        push_value_change_if_different(
            &mut changes,
            &path,
            get_path(left, &path),
            get_path(right, &path),
        );
    }
    changes
}

/// Prepare an effective configuration for the private SSH comparison protocol.
/// Both peers project the same values. Keep the cache path for cross-host
/// normalization and compare private leaves by digest so a legacy command or
/// environment value never crosses the wire in plaintext. Keep this payload
/// inside the comparison process, as digests disclose equality.
pub fn remote_comparison_yaml(snapshot: &str) -> Result<String> {
    fn project<'a>(value: &'a mut Value, path: &mut Vec<&'a str>) -> Result<()> {
        if let Value::Object(map) = value {
            for (key, child) in map {
                path.push(key);
                project(child, path)?;
                path.pop();
            }
        } else if path.as_slice() != ["slurm", "cache_dir"]
            && path.as_slice() != ["x-slurm", "cache_dir"]
            && value.as_str() != Some(crate::redaction::REDACTED_PLACEHOLDER)
            && !public_config_value(path, &value_label(value))
        {
            let digest = super::file_digest::sha256_bytes(&serde_json::to_vec(value)?);
            *value = Value::String(format!("#private-{digest}"));
        }
        Ok(())
    }

    let mut value: Value = parse_upgraded_snapshot_json(snapshot)
        .map_err(|_| anyhow::anyhow!("could not parse configuration for remote comparison"))?;
    project(&mut value, &mut Vec::new())?;
    Ok(serde_norway::to_string(&value)?)
}

fn get_path<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut current = value;
    for key in path {
        current = current.get(*key)?;
    }
    Some(current)
}

fn push_value_change_if_different(
    changes: &mut Vec<JobDiffChange>,
    path: &[&str],
    left: Option<&Value>,
    right: Option<&Value>,
) {
    if left == right {
        return;
    }
    let project = |value: &Value| {
        let label = value_label(value);
        if public_config_value(path, &label) || is_redacted_fingerprint_token(&label) {
            label
        } else {
            crate::redaction::REDACTED_PLACEHOLDER.to_owned()
        }
    };
    changes.push(JobDiffChange {
        path: path.join("."),
        left: left.map(project),
        right: right.map(project),
    });
}

fn push_change_if_different(
    changes: &mut Vec<JobDiffChange>,
    path: &str,
    left: Option<String>,
    right: Option<String>,
) {
    if left == right {
        return;
    }
    let project = |value: String| {
        if public_provenance_value(path, &value) {
            value
        } else {
            crate::redaction::REDACTED_PLACEHOLDER.to_owned()
        }
    };
    changes.push(JobDiffChange {
        path: path.to_string(),
        left: left.map(project),
        right: right.map(project),
    });
}

fn value_label(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        Value::String(value) => value.clone(),
        Value::Array(_) | Value::Object(_) => {
            serde_json::to_string(value).unwrap_or_else(|_| "<unprintable>".to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::super::SUBMISSION_SCHEMA_VERSION;
    use super::super::provenance::GitProvenance;
    use super::super::record::{state_path_for_record, write_submission_record};
    use super::*;

    fn local_diff_record(
        root: &Path,
        job_id: &str,
        config_snapshot_yaml: &str,
    ) -> SubmissionRecord {
        let mut service_logs = BTreeMap::new();
        service_logs.insert(
            "app".to_string(),
            root.join(format!(".hpc-compose/{job_id}/logs/app.log")),
        );
        SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Local,
            kind: SubmissionKind::Main,
            job_id: job_id.to_string(),
            submitted_at: 100,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join(format!("{job_id}.sbatch")),
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log: root.join(format!("job-{job_id}.out")),
            batch_log_managed: false,
            service_logs,
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: Some(config_snapshot_yaml.to_string()),
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        }
    }

    fn write_local_diff_record(record: &SubmissionRecord, state_json: &str) {
        fs::write(
            &record.compose_file,
            "services:\n  app:\n    image: app.sqsh\n",
        )
        .expect("compose");
        write_submission_record(record).expect("record");
        let state_path = state_path_for_record(record);
        if let Some(parent) = state_path.parent() {
            fs::create_dir_all(parent).expect("state dir");
        }
        fs::write(state_path, state_json).expect("state");
    }

    #[test]
    fn remote_comparison_detects_private_changes_without_returning_their_values() {
        let config = "services:\n  app:\n    command: [echo, private-canary]\n    environment:\n      LABEL: private-canary\n";
        let left = remote_comparison_yaml(config).unwrap();
        let right =
            remote_comparison_yaml(&config.replace("private-canary", "other-canary")).unwrap();
        assert!(!left.contains("private-canary"));
        let report =
            build_spec_diff_report("123", 1, Path::new("compose.yaml"), &left, &right).unwrap();
        assert_eq!(report.config_changes.len(), 2);
        let output = serde_json::to_string(&report).unwrap();
        assert!(!output.contains("canary"));
        assert!(!output.contains("#private-"));
        assert!(
            !build_spec_diff_report("123", 1, Path::new("compose.yaml"), &left, &left)
                .unwrap()
                .has_changes()
        );
    }

    #[test]
    fn provenance_changes_reports_tool_git_and_image_deltas() {
        let tmp = tempfile::tempdir().expect("tmp");
        let mut left = local_diff_record(tmp.path(), "1", "name: x");
        let mut right = local_diff_record(tmp.path(), "2", "name: x");
        left.provenance = Some(JobProvenance {
            tool_version: "0.1.0".to_string(),
            git: Some(GitProvenance {
                sha: "aaa".to_string(),
                dirty: false,
                branch: Some("main".to_string()),
            }),
            image_refs: [("app".to_string(), "img:1".to_string())]
                .into_iter()
                .collect(),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: None,
            service_wraps: std::collections::BTreeMap::new(),
        });
        right.provenance = Some(JobProvenance {
            tool_version: "0.2.0".to_string(),
            git: Some(GitProvenance {
                sha: "bbb".to_string(),
                dirty: true,
                branch: Some("main".to_string()),
            }),
            image_refs: [("app".to_string(), "img:2".to_string())]
                .into_iter()
                .collect(),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: None,
            service_wraps: std::collections::BTreeMap::new(),
        });
        let changes = provenance_changes(&left, &right);
        let paths: Vec<&str> = changes.iter().map(|change| change.path.as_str()).collect();
        assert!(paths.contains(&"provenance.tool_version"));
        assert!(paths.contains(&"provenance.git.sha"));
        assert!(paths.contains(&"provenance.git.dirty"));
        assert!(paths.contains(&"provenance.image_refs.app"));
        // An identical field (branch) is not reported.
        assert!(!paths.contains(&"provenance.git.branch"));

        // Identical provenance yields no changes; one-sided Some/None does.
        right.provenance = left.provenance.clone();
        assert!(provenance_changes(&left, &right).is_empty());
        right.provenance = None;
        assert!(
            provenance_changes(&left, &right)
                .iter()
                .any(|change| change.path == "provenance.tool_version")
        );
    }

    #[test]
    fn comparisons_keep_legacy_private_values_out_of_changes_and_matrix_cells() {
        let project = tempfile::tempdir().unwrap();
        let config = |secret: &str| {
            format!(
                concat!(
                    "slurm:\n  mem: 64G\nservices:\n  api.worker:\n",
                    "    command: [train, {}]\n    entrypoint: {}\n",
                    "    environment:\n      LABEL: {}\n      TP_SIZE: 2\n",
                ),
                secret, secret, secret
            )
        };
        let first = config("private-canary-alpha");
        let second = config("private-canary-beta");
        let mut left = local_diff_record(project.path(), "111", &first);
        let right = local_diff_record(project.path(), "222", &second);
        left.provenance = Some(JobProvenance {
            tool_version: "test".into(),
            git: Some(GitProvenance {
                sha: "abc".into(),
                dirty: false,
                branch: Some("private-canary".into()),
            }),
            image_refs: BTreeMap::from([(
                "app".into(),
                "docker://private-canary@registry/app".into(),
            )]),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::from([("hf://private-canary".into(), "digest".into())]),
            source_content_hash: None,
            service_wraps: std::collections::BTreeMap::new(),
        });
        for record in [&left, &right] {
            write_local_diff_record(
                record,
                r#"{"backend":"local","job_status":"COMPLETED","services":[]}"#,
            );
        }
        let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
        let current =
            build_spec_diff_report("111", 0, Path::new("compose.yaml"), &first, &second).unwrap();
        let removed =
            build_spec_diff_report("111", 0, Path::new("compose.yaml"), &first, "services: {}")
                .unwrap();
        let matrix =
            build_job_matrix_report(&[left.clone(), right, left], &SchedulerOptions::default());
        for data in [
            serde_json::to_string(&pair),
            serde_json::to_string(&current),
            serde_json::to_string(&removed),
            serde_json::to_string(&matrix),
        ] {
            assert!(!data.unwrap().contains("private-canary"));
        }
        assert_eq!(current.config_changes, pair.config_changes);
        for field in ["command", "entrypoint", "environment.LABEL"] {
            let path = format!("services.api.worker.{field}");
            assert!(
                current
                    .config_changes
                    .iter()
                    .any(|entry| entry.path == path)
            );
            let row = row_for(&matrix, &path).unwrap();
            assert_ne!(row.values[0], row.values[1]);
            assert_eq!(row.values[0], row.values[2]);
        }
        assert!(public_config_value(&["slurm", "mem"], "64G"));
        assert!(public_config_value(
            &["x-slurm", "job_name"],
            "s3-lmeval-40"
        ));
        assert!(public_config_value(&["slurm", "job_name"], "s3-lmeval-40"));
        assert!(!public_config_value(
            &["services", "app", "environment", "TP_SIZE"],
            "private-canary"
        ));
    }

    #[test]
    fn diff_notes_malformed_config_snapshots_but_preserves_outcome_changes() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let left = local_diff_record(tmpdir.path(), "111", "slurm: [not valid");
        let right = local_diff_record(
            tmpdir.path(),
            "222",
            "slurm:\n  time: 00:20:00\nservices:\n  app:\n    image: app.sqsh\n",
        );
        write_local_diff_record(
            &left,
            r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
        );
        write_local_diff_record(
            &right,
            r#"{"backend":"local","job_status":"FAILED","job_exit_code":7,"services":[{"service_name":"app","last_exit_code":7}]}"#,
        );

        let report = build_job_diff_report(&left, &right, &SchedulerOptions::default());
        assert!(
            report
                .notes
                .iter()
                .any(|note| note.contains("config snapshot for job 111 could not be parsed"))
        );
        assert!(
            report
                .outcome_changes
                .iter()
                .any(|change| change.path == "scheduler.state")
        );
        assert!(
            report
                .outcome_changes
                .iter()
                .any(|change| change.path == "services.app.last_exit_code")
        );
    }

    #[test]
    fn diff_first_failure_skips_services_stopped_on_purpose() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let snapshot = "services:\n  app:\n    image: app.sqsh\n";
        let crashed = local_diff_record(tmpdir.path(), "111", snapshot);
        let stopped = local_diff_record(tmpdir.path(), "222", snapshot);
        write_local_diff_record(
            &crashed,
            r#"{"backend":"local","job_status":"FAILED","job_exit_code":143,"services":[{"service_name":"app","last_exit_code":143}]}"#,
        );
        // A companion stopped after a `complete_on` trigger exits 143 too.
        write_local_diff_record(
            &stopped,
            r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","last_exit_code":143,"stop_reason":"completed_trigger"}]}"#,
        );

        let report = build_job_diff_report(&crashed, &stopped, &SchedulerOptions::default());
        let crashed_failure = report.left.first_failure.expect("crashed service");
        assert_eq!(crashed_failure.service, "app");
        assert_eq!(crashed_failure.exit_code, 143);
        assert!(
            report.right.first_failure.is_none(),
            "a service stopped on purpose is not a failure: {:?}",
            report.right.first_failure
        );
    }

    #[test]
    fn diff_json_values_reports_nested_changes() {
        let left =
            serde_json::json!({"slurm": {"time": "00:10:00"}, "services": {"app": {"image": "a"}}});
        let right =
            serde_json::json!({"slurm": {"time": "00:20:00"}, "services": {"app": {"image": "b"}}});
        let changes = resource_changes(&left, &right);
        assert!(changes.iter().any(|change| change.path == "slurm.time"));
        assert!(
            changes
                .iter()
                .any(|change| change.path == "services.app.image")
        );
    }

    #[test]
    fn diff_resource_changes_reports_reservation_and_licenses() {
        let left = serde_json::json!({
            "slurm": {"reservation": "maint_2026", "licenses": "ansys:2"}
        });
        let right = serde_json::json!({
            "slurm": {"reservation": "maint_2027", "licenses": "ansys:4,comsol:1"}
        });
        let changes = resource_changes(&left, &right);
        assert!(changes.iter().any(|change| {
            change.path == "slurm.reservation"
                && change.left.as_deref() == Some("maint_2026")
                && change.right.as_deref() == Some("maint_2027")
        }));
        assert!(changes.iter().any(|change| {
            change.path == "slurm.licenses"
                && change.left.as_deref() == Some("ansys:2")
                && change.right.as_deref() == Some("ansys:4,comsol:1")
        }));
    }

    #[test]
    fn diff_resource_changes_reports_requeue_and_signal_updates() {
        let left = serde_json::json!({
            "slurm": {"requeue": false, "signal": {"name": "USR1", "at": 60}}
        });
        let right = serde_json::json!({
            "slurm": {"requeue": true, "signal": {"name": "USR1", "at": 120}}
        });
        let changes = resource_changes(&left, &right);
        assert!(changes.iter().any(|change| {
            change.path == "slurm.requeue"
                && change.left.as_deref() == Some("false")
                && change.right.as_deref() == Some("true")
        }));
        assert!(changes.iter().any(|change| change.path == "slurm.signal"));
    }

    #[test]
    fn diff_resource_changes_reports_added_and_removed_services() {
        let left = serde_json::json!({
            "services": {
                "app": {"image": "app:1"},
                "sidecar": {"image": "sidecar:1"}
            }
        });
        let right = serde_json::json!({
            "services": {
                "app": {"image": "app:1"},
                "worker": {"image": "worker:1"}
            }
        });

        let changes = resource_changes(&left, &right);
        assert!(changes.iter().any(|change| {
            change.path == "services.worker.image"
                && change.left.is_none()
                && change.right.as_deref() == Some("worker:1")
        }));
        assert!(changes.iter().any(|change| {
            change.path == "services.sidecar.image"
                && change.left.as_deref() == Some("sidecar:1")
                && change.right.is_none()
        }));
    }

    #[test]
    fn diff_uses_resolved_records_when_metadata_and_scheduler_are_unavailable() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let mut left = local_diff_record(
            tmpdir.path(),
            "111",
            "slurm:\n  time: 00:10:00\nservices:\n  app:\n    image: app.sqsh\n",
        );
        left.backend = SubmissionBackend::Slurm;
        let mut right = local_diff_record(
            tmpdir.path(),
            "222",
            "slurm:\n  time: 00:20:00\nservices:\n  app:\n    image: app.sqsh\n",
        );
        right.backend = SubmissionBackend::Slurm;
        fs::write(
            &left.compose_file,
            "services:\n  app:\n    image: app.sqsh\n",
        )
        .expect("compose");

        let report = build_job_diff_report(
            &left,
            &right,
            &SchedulerOptions {
                squeue_bin: "/definitely/not/squeue".into(),
                sacct_bin: "/definitely/not/sacct".into(),
            },
        );

        // The caller already supplied both records. No second metadata lookup
        // should discard the per-service state when jobs/*.json is absent.
        assert!(report.left.scheduler_state.is_some());
        assert!(report.right.scheduler_state.is_some());
        assert_eq!(report.left.services[0].service_name, "app");
        assert_eq!(report.right.services[0].service_name, "app");
        assert!(
            report
                .resource_changes
                .iter()
                .any(|change| change.path == "slurm.time")
        );
    }

    #[test]
    fn collapse_identical_detects_uniform_and_mixed_cells() {
        assert!(collapse_identical(&[]));
        assert!(collapse_identical(&[Some("a".to_string())]));
        assert!(collapse_identical(&[
            Some("a".to_string()),
            Some("a".to_string()),
        ]));
        assert!(collapse_identical(&[None, None]));
        assert!(!collapse_identical(&[
            Some("a".to_string()),
            Some("b".to_string()),
        ]));
        assert!(!collapse_identical(&[Some("a".to_string()), None]));
    }

    fn row_for<'a>(report: &'a JobMatrixReport, path: &str) -> Option<&'a JobMatrixRow> {
        report.rows.iter().find(|row| row.path == path)
    }

    #[test]
    fn matrix_keeps_differing_rows_and_collapses_identical_ones() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        // Same partition across all three; differing time and per-service image.
        let records: Vec<SubmissionRecord> = ["1", "2", "3"]
            .into_iter()
            .enumerate()
            .map(|(index, job_id)| {
                let time = format!("00:1{index}:00");
                let image = format!("app:{index}");
                let record = local_diff_record(
                    tmpdir.path(),
                    job_id,
                    &format!(
                        "slurm:\n  partition: gpu\n  time: {time}\nservices:\n  app:\n    image: {image}\n",
                    ),
                );
                write_local_diff_record(
                    &record,
                    r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
                );
                record
            })
            .collect();

        let report = build_job_matrix_report(&records, &SchedulerOptions::default());
        assert_eq!(report.runs.len(), 3);
        assert_eq!(
            report
                .runs
                .iter()
                .map(|run| run.job_id.as_str())
                .collect::<Vec<_>>(),
            ["1", "2", "3"]
        );

        // Differing fields are kept, one positionally-aligned cell per run.
        let time_row = row_for(&report, "slurm.time").expect("time row present");
        assert_eq!(time_row.section, "resources");
        assert_eq!(
            time_row.values,
            vec![
                Some("00:10:00".to_string()),
                Some("00:11:00".to_string()),
                Some("00:12:00".to_string()),
            ]
        );
        let image_row = row_for(&report, "services.app.image").expect("image row present");
        assert_eq!(
            image_row.values,
            vec![
                Some("app:0".to_string()),
                Some("app:1".to_string()),
                Some("app:2".to_string()),
            ]
        );

        // An identical field (partition) is collapsed (no row).
        assert!(row_for(&report, "slurm.partition").is_none());
    }

    #[test]
    fn matrix_two_records_matches_pairwise_resource_and_config_paths() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let left = local_diff_record(
            tmpdir.path(),
            "111",
            "slurm:\n  time: 00:10:00\nservices:\n  app:\n    image: app.sqsh\n    command: train\n    environment:\n      BATCH_SIZE: \"32\"\n",
        );
        let right = local_diff_record(
            tmpdir.path(),
            "222",
            "slurm:\n  time: 00:20:00\nservices:\n  app:\n    image: app.sqsh\n    command: eval\n    environment:\n      BATCH_SIZE: \"64\"\n",
        );
        write_local_diff_record(
            &left,
            r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
        );
        write_local_diff_record(
            &right,
            r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
        );

        let pairwise = build_job_diff_report(&left, &right, &SchedulerOptions::default());
        let matrix =
            build_job_matrix_report(&[left.clone(), right.clone()], &SchedulerOptions::default());

        // The resource paths the matrix surfaces match the pairwise diff exactly.
        let pairwise_resource: BTreeSet<&str> = pairwise
            .resource_changes
            .iter()
            .map(|change| change.path.as_str())
            .collect();
        let matrix_resource: BTreeSet<&str> = matrix
            .rows
            .iter()
            .filter(|row| row.section == "resources")
            .map(|row| row.path.as_str())
            .collect();
        assert_eq!(pairwise_resource, matrix_resource);

        // Matrix config rows are deduplicated against resource rows so resource
        // keys are never double-counted as candidate factors, while the union of
        // resource + config rows covers all pairwise config changes.
        let pairwise_config: BTreeSet<&str> = pairwise
            .config_changes
            .iter()
            .map(|change| change.path.as_str())
            .collect();
        let matrix_config: BTreeSet<&str> = matrix
            .rows
            .iter()
            .filter(|row| row.section == "config")
            .map(|row| row.path.as_str())
            .collect();
        assert!(matrix_config.is_disjoint(&matrix_resource));
        assert_eq!(
            matrix_config,
            BTreeSet::from(["services.app.environment.BATCH_SIZE"])
        );
        let union: BTreeSet<&str> = matrix_resource.union(&matrix_config).copied().collect();
        assert_eq!(union, pairwise_config);
    }

    #[test]
    fn matrix_surfaces_provenance_rows_when_git_sha_differs() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let mut first = local_diff_record(tmpdir.path(), "1", "name: x");
        let mut second = local_diff_record(tmpdir.path(), "2", "name: x");
        let mut third = local_diff_record(tmpdir.path(), "3", "name: x");
        let provenance = |sha: &str, tool: &str| {
            Some(JobProvenance {
                tool_version: tool.to_string(),
                git: Some(GitProvenance {
                    sha: sha.to_string(),
                    dirty: false,
                    branch: Some("main".to_string()),
                }),
                image_refs: [("app".to_string(), "img:1".to_string())]
                    .into_iter()
                    .collect(),
                image_digests: BTreeMap::new(),
                staged_inputs: BTreeMap::new(),
                source_content_hash: None,
                service_wraps: std::collections::BTreeMap::new(),
            })
        };
        first.provenance = provenance("aaa", "0.1.0");
        second.provenance = provenance("bbb", "0.1.0");
        third.provenance = provenance("ccc", "0.1.0");
        for record in [&first, &second, &third] {
            write_local_diff_record(
                record,
                r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
            );
        }

        let report = build_job_matrix_report(&[first, second, third], &SchedulerOptions::default());
        let sha_row = row_for(&report, "provenance.git.sha").expect("git sha row");
        assert_eq!(sha_row.section, "provenance");
        assert_eq!(
            sha_row.values,
            vec![
                Some("aaa".to_string()),
                Some("bbb".to_string()),
                Some("ccc".to_string()),
            ]
        );
        // tool_version is identical across all runs -> collapsed.
        assert!(row_for(&report, "provenance.tool_version").is_none());
        // git.branch identical -> collapsed; image refs identical -> collapsed.
        assert!(row_for(&report, "provenance.git.branch").is_none());
        assert!(row_for(&report, "provenance.image_refs.app").is_none());
        // The differing-commit note is surfaced.
        assert!(
            report
                .notes
                .iter()
                .any(|note| note == "jobs were built from different commits")
        );
    }

    #[test]
    fn spec_diff_reports_nested_config_and_resource_changes() {
        let snapshot = "slurm:\n  time: \"00:10:00\"\nservices:\n  app:\n    image: app:1\n    environment:\n      LEARNING_RATE: \"0.001\"\n";
        let current = "slurm:\n  time: \"00:10:00\"\nservices:\n  app:\n    image: app:2\n    environment:\n      LEARNING_RATE: \"0.002\"\n";
        let report =
            build_spec_diff_report("12345", 100, Path::new("compose.yaml"), snapshot, current)
                .expect("report");
        assert_eq!(report.job_id, "12345");
        assert_eq!(report.submitted_at, 100);
        assert!(report.has_changes());
        // A nested value change is keyed by its dotted path; left is the past
        // run's snapshot, right is the current spec.
        assert!(report.config_changes.iter().any(|change| {
            change.path == "services.app.environment.LEARNING_RATE"
                && change.left.as_deref() == Some("0.001")
                && change.right.as_deref() == Some("0.002")
        }));
        // The image change is surfaced both in the resource projection and in
        // the full config diff; the unchanged time field is not.
        assert!(
            report
                .resource_changes
                .iter()
                .any(|change| change.path == "services.app.image")
        );
        assert!(
            report
                .config_changes
                .iter()
                .any(|change| change.path == "services.app.image")
        );
        assert!(
            !report
                .resource_changes
                .iter()
                .any(|change| change.path == "slurm.time")
        );
    }

    #[test]
    fn spec_diff_identical_inputs_yield_empty_report() {
        let yaml = "slurm:\n  time: \"00:10:00\"\nservices:\n  app:\n    image: app:1\n";
        let report =
            build_spec_diff_report("1", 1, Path::new("compose.yaml"), yaml, yaml).expect("report");
        assert!(report.config_changes.is_empty());
        assert!(report.resource_changes.is_empty());
        assert!(!report.has_changes());
        assert!(report.notes.is_empty());
    }

    #[test]
    fn spec_diff_malformed_snapshot_yaml_is_an_error() {
        let err = build_spec_diff_report(
            "9",
            1,
            Path::new("compose.yaml"),
            "slurm: [not valid",
            "services: {}",
        )
        .expect_err("malformed snapshot must fail");
        assert!(
            err.to_string()
                .contains("config snapshot for job 9 could not be parsed"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn spec_diff_notes_redacted_values_on_either_side() {
        let snapshot = "services:\n  app:\n    environment:\n      API_TOKEN: \"<redacted>\"\n";
        let current = "services:\n  app:\n    environment:\n      API_TOKEN: \"<redacted>\"\n";
        let report = build_spec_diff_report("7", 1, Path::new("compose.yaml"), snapshot, current)
            .expect("report");
        // Both sides read `<redacted>`, so a changed secret is invisible; the
        // report says so explicitly.
        assert!(!report.has_changes());
        assert!(
            report
                .notes
                .iter()
                .any(|note| note.contains("secret values are redacted on both sides"))
        );
    }

    #[test]
    fn matrix_preserves_dotted_service_names_and_source_content_hash() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let mut left = local_diff_record(
            tmpdir.path(),
            "101",
            "services:\n  api.worker-1:\n    image: app:1\n",
        );
        left.provenance = Some(crate::job::JobProvenance {
            tool_version: "0.2.4".into(),
            git: None,
            image_refs: BTreeMap::new(),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: Some("sha256:aaa".into()),
            service_wraps: std::collections::BTreeMap::new(),
        });
        let mut right = local_diff_record(
            tmpdir.path(),
            "102",
            "services:\n  api.worker-1:\n    image: app:2\n",
        );
        right.provenance = Some(crate::job::JobProvenance {
            tool_version: "0.2.4".into(),
            git: None,
            image_refs: BTreeMap::new(),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: Some("sha256:bbb".into()),
            service_wraps: std::collections::BTreeMap::new(),
        });

        let report = build_job_matrix_report(
            &[left, right],
            &SchedulerOptions {
                squeue_bin: "/definitely/not/squeue".into(),
                sacct_bin: "/definitely/not/sacct".into(),
            },
        );
        let image_row =
            row_for(&report, "services.api.worker-1.image").expect("dotted service image row");
        assert_eq!(
            image_row.values,
            vec![Some("app:1".to_string()), Some("app:2".to_string())]
        );
        let hash_row =
            row_for(&report, "provenance.source_content_hash").expect("source_content_hash row");
        assert_eq!(
            hash_row.values,
            vec![
                Some("sha256:aaa".to_string()),
                Some("sha256:bbb".to_string())
            ]
        );
    }

    #[test]
    fn matrix_surfaces_host_confounders_and_evidence_completeness() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let left = local_diff_record(
            tmpdir.path(),
            "201",
            "slurm:\n  nodes: 2\nservices:\n  app:\n    image: app:1\n",
        );
        let right = local_diff_record(
            tmpdir.path(),
            "202",
            "slurm:\n  nodes: 2\nservices:\n  app:\n    image: app:1\n",
        );
        write_local_diff_record(
            &left,
            r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","started_at":1765093600,"finished_at":1765093620,"completed_successfully":true,"last_exit_code":0}]}"#,
        );
        write_local_diff_record(
            &right,
            r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"attempt":1,"is_resume":true,"job_finished_at":1765093630,"services":[{"service_name":"app","started_at":1765093600,"finished_at":1765093620,"completed_successfully":true,"last_exit_code":0}]}"#,
        );

        let left_root = super::super::record::runtime_job_root_for_record(&left);
        let right_root = super::super::record::runtime_job_root_for_record(&right);
        std::fs::write(
            left_root.join("host.json"),
            r#"{"schema_version":1,"node_count":2,"nodelist":"node[01-02]","arch":"x86_64","gpus":[{"name":"NVIDIA A100-SXM4-80GB","driver_version":"550.54","memory_total_mib":81920}]}"#,
        )
        .expect("left host.json");
        std::fs::write(
            right_root.join("host.json"),
            r#"{"schema_version":1,"node_count":2,"nodelist":"node[03-04]","arch":"x86_64","gpus":[{"name":"NVIDIA H100 80GB HBM3","driver_version":"550.54","memory_total_mib":81559}]}"#,
        )
        .expect("right host.json");

        std::fs::create_dir_all(left_root.join("metrics")).expect("left metrics");
        std::fs::create_dir_all(right_root.join("metrics")).expect("right metrics");
        std::fs::write(
            left_root.join("metrics/meta.json"),
            r#"{"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false,"degraded_ticks":0}}]}"#,
        )
        .expect("left meta");
        std::fs::write(
            left_root.join("metrics/coverage.jsonl"),
            "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
        )
        .expect("left cov");
        std::fs::write(
            right_root.join("metrics/meta.json"),
            r#"{"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"batch_node","expected_nodes":2,"observed_nodes":1,"degraded":true,"degraded_ticks":2}}]}"#,
        )
        .expect("right meta");
        std::fs::write(
            right_root.join("metrics/coverage.jsonl"),
            "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true}\n{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true}\n",
        )
        .expect("right cov");

        let report =
            build_job_matrix_report(&[left.clone(), right.clone()], &SchedulerOptions::default());
        let gpu_model = row_for(&report, "host.gpu_model").expect("host.gpu_model row");
        assert_eq!(gpu_model.section, "host");
        assert_eq!(
            gpu_model.values,
            vec![
                Some("NVIDIA A100-SXM4-80GB".to_string()),
                Some("NVIDIA H100 80GB HBM3".to_string()),
            ]
        );
        assert!(row_for(&report, "host.gpu_driver").is_none());
        assert!(
            report
                .notes
                .iter()
                .any(|n| n.contains("hardware confounder") && n.contains("host.gpu_model")),
            "{:?}",
            report.notes
        );

        let scope = row_for(&report, "gpu.scope").expect("gpu.scope evidence row");
        assert_eq!(scope.section, "evidence");
        assert_eq!(
            scope.values,
            vec![
                Some("allocation".to_string()),
                Some("batch_node".to_string())
            ]
        );
        let attempt = row_for(&report, "attempt_scope").expect("attempt_scope row");
        assert_eq!(
            attempt.values,
            vec![None, Some("attempt 2 of 2 only".to_string())]
        );
        let tail = row_for(&report, "unobserved_tail_s").expect("unobserved_tail_s row");
        assert_eq!(tail.values, vec![None, Some("10".to_string())]);
        // Every surface (plain text, JSON, the comparison report) carries the
        // notes as recorded here, and they name telemetry uptime.
        assert!(
            report
                .notes
                .iter()
                .any(|n| n.starts_with("incomplete telemetry on job(s) ")
                    && n.ends_with("; treat integrated metrics on degraded runs as lower bounds")),
            "{:?}",
            report.notes
        );
        assert!(
            report
                .notes
                .iter()
                .any(|n| n == "unequal telemetry uptime across compared runs"),
            "{:?}",
            report.notes
        );
        assert!(
            !report.notes.iter().any(|n| n.contains("coverage")),
            "notes name telemetry uptime, not coverage: {:?}",
            report.notes
        );

        // The numbers behind the evidence rows, one entry per run.
        assert_eq!(report.evidence.len(), 2);
        let (clean, partial) = (&report.evidence[0], &report.evidence[1]);
        assert_eq!(clean.sampler_interval_seconds, Some(10));
        // The clean run ends at its last sample: a known tail of zero (its
        // display row shows no tail), never an unknown one.
        assert_eq!(clean.unobserved_tail_seconds, Some(0));
        assert_eq!(partial.unobserved_tail_seconds, Some(10));
        assert_eq!(
            clean.collectors,
            [JobMatrixCollectorEvidence {
                collector: "gpu".to_string(),
                scope: "allocation".to_string(),
                expected_nodes: 2,
                observed_nodes: 2,
                degraded: false,
                degraded_ticks: clean.collectors[0].degraded_ticks,
            }]
        );
        let gpu = &partial.collectors[0];
        assert_eq!(
            (gpu.scope.as_str(), gpu.expected_nodes, gpu.observed_nodes),
            ("batch_node", 2, 1)
        );
        assert!(gpu.degraded);
        assert!(gpu.degraded_ticks.is_some_and(|ticks| ticks >= 2));
        assert!(
            partial
                .telemetry_uptime_ratio
                .zip(clean.telemetry_uptime_ratio)
                .is_some_and(|(partial, clean)| partial < clean),
            "{:?}",
            report.evidence
        );

        // Pairwise diff also reports host_changes and confounder note.
        let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
        assert!(pair.host_changes.iter().any(|c| c.path == "host.gpu_model"));
        assert!(pair.notes.iter().any(|n| n.contains("hardware confounder")));
    }

    #[test]
    fn matrix_nodelist_variation_alone_is_not_flagged_as_hardware_confounder() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let left = local_diff_record(
            tmpdir.path(),
            "301",
            "services:\n  app:\n    image: app:1\n",
        );
        let right = local_diff_record(
            tmpdir.path(),
            "302",
            "services:\n  app:\n    image: app:1\n",
        );
        let left_root = super::super::record::runtime_job_root_for_record(&left);
        let right_root = super::super::record::runtime_job_root_for_record(&right);
        std::fs::create_dir_all(&left_root).expect("left root");
        std::fs::create_dir_all(&right_root).expect("right root");
        std::fs::write(
            left_root.join("host.json"),
            r#"{"schema_version":1,"node_count":1,"nodelist":"gpu01","arch":"x86_64","gpus":[{"name":"NVIDIA A100-SXM4-80GB","memory_total_mib":81920}]}"#,
        )
        .expect("left host");
        std::fs::write(
            right_root.join("host.json"),
            r#"{"schema_version":1,"node_count":1,"nodelist":"gpu02","arch":"x86_64","gpus":[{"name":"NVIDIA A100-SXM4-80GB","memory_total_mib":81920}]}"#,
        )
        .expect("right host");

        let report = build_job_matrix_report(&[left, right], &SchedulerOptions::default());
        assert!(row_for(&report, "host.nodelist").is_some());
        assert!(row_for(&report, "host.gpu_model").is_none());
        assert!(
            !report
                .notes
                .iter()
                .any(|n| n.contains("hardware confounder")),
            "expected nodelist variation should not flag hardware confounder: {:?}",
            report.notes
        );
    }

    #[test]
    fn matrix_deduplicates_gpus_resource_factor_and_separates_missing_host_facts_from_confounders()
    {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let left = local_diff_record(
            tmpdir.path(),
            "401",
            "slurm:\n  gpus: 1\nservices:\n  app:\n    image: app:1\n",
        );
        let right = local_diff_record(
            tmpdir.path(),
            "402",
            "slurm:\n  gpus: 2\nservices:\n  app:\n    image: app:1\n",
        );
        // Only `left` has host.json; `right` is missing host facts altogether.
        let left_root = super::super::record::runtime_job_root_for_record(&left);
        std::fs::create_dir_all(&left_root).expect("left root");
        std::fs::write(
            left_root.join("host.json"),
            r#"{"schema_version":1,"node_count":1,"nodelist":"gpu01","arch":"x86_64","gpus":[{"name":"NVIDIA A100-SXM4-80GB","memory_total_mib":81920}]}"#,
        )
        .expect("left host");

        let matrix =
            build_job_matrix_report(&[left.clone(), right.clone()], &SchedulerOptions::default());
        let factor_rows: Vec<&JobMatrixRow> = matrix
            .rows
            .iter()
            .filter(|r| matches!(r.section.as_str(), "resources" | "config"))
            .collect();
        assert_eq!(
            factor_rows.len(),
            1,
            "slurm.gpus must yield 1 factor row: {factor_rows:?}"
        );
        assert_eq!(factor_rows[0].section, "resources");
        assert_eq!(factor_rows[0].path, "slurm.gpus");

        // Missing host facts on right must NOT claim a detected hardware confounder.
        assert!(
            !matrix
                .notes
                .iter()
                .any(|n| n.contains("hardware confounder detected")),
            "missing host facts should not claim confounder: {:?}",
            matrix.notes
        );
        assert!(
            matrix
                .notes
                .iter()
                .any(|n| n.contains("host facts missing")
                    && n.contains("hardware parity unverified")),
            "expected missing host facts note: {:?}",
            matrix.notes
        );

        let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
        assert!(
            !pair
                .notes
                .iter()
                .any(|n| n.contains("hardware confounder detected")),
            "pairwise diff should not claim confounder on missing host.json: {:?}",
            pair.notes
        );
        assert!(
            pair.notes
                .iter()
                .any(|n| n.contains("host facts missing")
                    && n.contains("hardware parity unverified")),
            "expected missing host facts note in pairwise diff: {:?}",
            pair.notes
        );
    }

    #[test]
    fn remote_comparison_and_spec_diff_keep_service_placement_leaves_public() {
        let left_yaml = concat!(
            "slurm:\n",
            "  nodes: 4\n",
            "services:\n",
            "  worker:\n",
            "    image: docker://nvcr.io/nvidia/pytorch:24.08-py3\n",
            "    slurm:\n",
            "      placement:\n",
            "        node_range: \"0-1\"\n",
            "        node_count: 2\n",
            "        allow_overlap: false\n",
            "  legacy:\n",
            "    image: ubuntu:24.04\n",
            "    slurm:\n",
            "      placement:\n",
            "        share_with: worker\n",
        );
        let right_yaml = concat!(
            "slurm:\n",
            "  nodes: 4\n",
            "services:\n",
            "  worker:\n",
            "    image: docker://nvcr.io/nvidia/pytorch:24.08-py3\n",
            "    slurm:\n",
            "      placement:\n",
            "        node_range: \"0-2\"\n",
            "        node_count: 3\n",
            "        allow_overlap: true\n",
            "  legacy:\n",
            "    image: ubuntu:24.04\n",
            "    slurm:\n",
            "      placement:\n",
            "        share_with: trainer\n",
        );

        let left_projected = remote_comparison_yaml(left_yaml).expect("left remote yaml");
        let right_projected = remote_comparison_yaml(right_yaml).expect("right remote yaml");
        assert!(
            !left_projected.contains("#private-"),
            "placement leaves must stay public: {left_projected}"
        );
        assert!(
            !right_projected.contains("#private-"),
            "placement leaves must stay public: {right_projected}"
        );

        let report = build_spec_diff_report(
            "501",
            1_700_000_000,
            Path::new("compose.yaml"),
            &left_projected,
            &right_projected,
        )
        .expect("spec diff report");
        let serialized = serde_json::to_string(&report).expect("serialize report");
        assert!(
            !serialized.contains("#private-"),
            "report must not contain hashed placement values: {serialized}"
        );
        assert!(report.config_changes.iter().any(|change| {
            change.path == "services.worker.slurm.placement.node_count"
                && change.left.as_deref() == Some("2")
                && change.right.as_deref() == Some("3")
        }));
        assert!(report.config_changes.iter().any(|change| {
            change.path == "services.worker.slurm.placement.node_range"
                && change.left.as_deref() == Some("0-1")
                && change.right.as_deref() == Some("0-2")
        }));
        assert!(report.config_changes.iter().any(|change| {
            change.path == "services.worker.slurm.placement.allow_overlap"
                && change.left.as_deref() == Some("false")
                && change.right.as_deref() == Some("true")
        }));
        assert!(report.config_changes.iter().any(|change| {
            change.path == "services.legacy.slurm.placement.share_with"
                && change.left.as_deref() == Some("worker")
                && change.right.as_deref() == Some("trainer")
        }));
        assert!(report.resource_changes.iter().any(|change| {
            change.path == "services.worker.slurm.placement"
                && change
                    .left
                    .as_deref()
                    .is_some_and(|v| v.contains("\"node_count\":2"))
                && change
                    .right
                    .as_deref()
                    .is_some_and(|v| v.contains("\"node_count\":3"))
        }));
    }

    #[test]
    fn service_wrap_provenance_uses_basename_only_and_flags_profiler_confounder() {
        let nsys_a = crate::job::provenance::service_wrap_provenance(&[
            "/opt/nvidia/nsight-systems/2025.1/bin/nsys".to_string(),
            "profile".to_string(),
            "--trace=cuda,nvtx".to_string(),
        ]);
        let nsys_b = crate::job::provenance::service_wrap_provenance(&[
            "/opt/nvidia/nsight-systems/2025.1/bin/nsys".to_string(),
            "profile".to_string(),
            "--trace=cuda,nvtx,osrt".to_string(),
        ]);
        assert_eq!(nsys_a.label, "nsys");
        assert!(!nsys_a.label.contains('/'));
        assert_eq!(nsys_a.argv_sha256.len(), 64);
        assert_ne!(nsys_a.argv_sha256, nsys_b.argv_sha256);

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let mut baseline = local_diff_record(
            tmpdir.path(),
            "101",
            "services:\n  train:\n    image: app:1\n",
        );
        baseline.provenance = Some(JobProvenance {
            tool_version: "0.5.0".into(),
            git: None,
            image_refs: BTreeMap::new(),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: None,
            service_wraps: BTreeMap::new(),
        });
        let mut profiled = local_diff_record(
            tmpdir.path(),
            "102",
            "services:\n  train:\n    image: app:1\n",
        );
        profiled.provenance = Some(JobProvenance {
            tool_version: "0.5.0".into(),
            git: None,
            image_refs: BTreeMap::new(),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: None,
            service_wraps: BTreeMap::from([("train".to_string(), nsys_a.clone())]),
        });
        let scheduler = SchedulerOptions {
            squeue_bin: "/definitely/not/squeue".into(),
            sacct_bin: "/definitely/not/sacct".into(),
        };

        let pair = build_job_diff_report(&baseline, &profiled, &scheduler);
        assert!(
            pair.provenance_changes.iter().any(|change| {
                change.path == "provenance.service_wraps.train.label"
                    && change.left.is_none()
                    && change.right.as_deref() == Some("nsys")
            }),
            "expected label diff: {:?}",
            pair.provenance_changes
        );
        assert!(
            pair.notes.iter().any(|note| {
                note.contains("profiler confounder")
                    && note.contains("provenance.service_wraps.train")
            }),
            "expected profiler confounder note: {:?}",
            pair.notes
        );

        let matrix = build_job_matrix_report(&[baseline, profiled], &scheduler);
        assert!(
            matrix.rows.iter().any(|row| {
                row.section == "provenance"
                    && row.path == "provenance.service_wraps.train.label"
                    && row.values == vec![None, Some("nsys".to_string())]
            }),
            "expected matrix row: {:?}",
            matrix.rows
        );
        assert!(
            matrix.notes.iter().any(|note| {
                note.contains("profiler confounder")
                    && note.contains("provenance.service_wraps.train")
            }),
            "expected matrix profiler confounder note: {:?}",
            matrix.notes
        );
    }

    #[test]
    fn ana05_pairwise_diff_populates_runtime_gpu_energy_and_app_metrics() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let left = local_diff_record(
            tmpdir.path(),
            "201",
            "name: eval-bench\nservices:\n  app:\n    image: app:1\n",
        );
        let right = local_diff_record(
            tmpdir.path(),
            "202",
            "name: eval-bench\nservices:\n  app:\n    image: app:1\n",
        );
        let write_run = |rec: &SubmissionRecord, wall: u64, util: u32, power: u32, acc: f64| {
            let start = 1_765_093_600u64;
            let end = start + wall;
            write_local_diff_record(
                rec,
                &format!(
                    r#"{{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"job_started_at":{start},"job_finished_at":{end},"services":[{{"service_name":"app","started_at":{start},"finished_at":{end},"completed_successfully":true,"last_exit_code":0}}]}}"#
                ),
            );
            let root = super::super::record::runtime_job_root_for_record(rec);
            let metrics = root.join("metrics");
            fs::create_dir_all(&metrics).unwrap();
            fs::write(
                metrics.join("meta.json"),
                r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}}]}"#,
            )
            .unwrap();
            let mut gpu = String::new();
            let mut cov = String::new();
            for step in (0..=wall).step_by(5) {
                let ts = start + step;
                let iso = crate::time_util::format_unix_rfc3339_utc(ts);
                gpu.push_str(&format!(
                    r#"{{"sampled_at":"{iso}","node":"n0","index":"0","uuid":"gpu-0","utilization_gpu":"{util}","memory_used_mib":"12000","memory_total_mib":"24564","power_draw_w":"{power}.0"}}"#
                ));
                gpu.push('\n');
                cov.push_str(&format!(
                    r#"{{"ts":{ts},"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}}"#
                ));
                cov.push('\n');
            }
            fs::write(metrics.join("gpu.jsonl"), gpu).unwrap();
            fs::write(metrics.join("coverage.jsonl"), cov).unwrap();
            fs::write(
                root.join("app_metrics.jsonl"),
                format!(
                    r#"{{"ts":{end},"metric":"lm_eval_acc","value":{acc},"unit":"ratio","direction":"higher_is_better"}}"#
                ) + "\n",
            )
            .unwrap();
        };
        write_run(&left, 200, 80, 300, 0.688);
        write_run(&right, 100, 60, 200, 0.560);

        let report = build_job_diff_report(&left, &right, &SchedulerOptions::default());
        let find_metric = |id: &str| {
            report
                .metric_changes
                .iter()
                .find(|m| m.metric == id)
                .unwrap_or_else(|| panic!("missing metric {id}: {:?}", report.metric_changes))
        };
        let wall = find_metric("wall_seconds");
        assert_eq!(wall.left, Some(200.0));
        assert_eq!(wall.right, Some(100.0));
        assert_eq!(wall.delta, Some(-100.0));
        assert_eq!(wall.delta_pct, Some(-50.0));

        let energy = find_metric("gpu_energy_wh");
        assert!(energy.left.unwrap() > energy.right.unwrap());
        assert!(energy.delta_pct.unwrap() < 0.0);

        let acc = find_metric("app.lm_eval_acc");
        assert!(acc.app_reported);
        assert_eq!(acc.left, Some(0.688));
        assert_eq!(acc.right, Some(0.56));
    }

    #[test]
    fn ana14_matrix_notes_respect_complete_allocation_evidence_and_5pp_uptime_tolerance() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let r1 = local_diff_record(
            tmpdir.path(),
            "221",
            "name: port-bench\nservices:\n  app:\n    image: app:1\n",
        );
        let r2 = local_diff_record(
            tmpdir.path(),
            "222",
            "name: port-bench\nservices:\n  app:\n    image: app:1\n",
        );
        // Both runs have a short 3s post-sampler tail (<= 1 sampling interval of 5s):
        // allocation_evidence is Complete, uptime is 97.6% vs 97.3% (0.3 pp apart <= 5 pp).
        for (rec, wall, tail) in [(&r1, 125u64, 3u64), (&r2, 110u64, 3u64)] {
            let start = 1_765_093_600u64;
            let end = start + wall;
            write_local_diff_record(
                rec,
                &format!(
                    r#"{{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"job_started_at":{start},"job_finished_at":{end},"services":[{{"service_name":"app","started_at":{start},"finished_at":{end},"completed_successfully":true,"last_exit_code":0}}]}}"#
                ),
            );
            let root = super::super::record::runtime_job_root_for_record(rec);
            let metrics = root.join("metrics");
            fs::create_dir_all(&metrics).unwrap();
            fs::write(
                metrics.join("meta.json"),
                r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}}]}"#,
            )
            .unwrap();
            let last_sample = wall - tail;
            let mut cov = String::new();
            for step in (0..=last_sample).step_by(5) {
                cov.push_str(&format!(
                    r#"{{"ts":{},"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}}"#,
                    start + step
                ));
                cov.push('\n');
            }
            fs::write(metrics.join("coverage.jsonl"), cov).unwrap();
        }
        let report = build_job_matrix_report(&[r1, r2], &SchedulerOptions::default());
        assert!(
            !report
                .notes
                .iter()
                .any(|n| n.starts_with(INCOMPLETE_TELEMETRY_NOTE_START)),
            "complete runs with 3s tail must not trigger incomplete telemetry alarm: {:?}",
            report.notes
        );
        assert!(
            !report.notes.iter().any(|n| n == UNEQUAL_TELEMETRY_NOTE),
            "runs within 5 pp uptime tolerance must not trigger unequal uptime alarm: {:?}",
            report.notes
        );
    }

    #[test]
    fn ana18_diff_warns_on_different_spec_names_or_disjoint_services() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let left = local_diff_record(
            tmpdir.path(),
            "194",
            "name: benchmark-blackout\nservices:\n  driver:\n    image: app:1\n",
        );
        let right = local_diff_record(
            tmpdir.path(),
            "205",
            "name: benchmark-vllm-eval\nservices:\n  vllm:\n    image: vllm:1\n  client:\n    image: python:3.11\n",
        );
        let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
        assert!(
            pair.notes.iter().any(|n| {
                n.contains("different projects/specs")
                    && n.contains("differences reflect different workloads")
            }),
            "expected non-comparable workload warning: {:?}",
            pair.notes
        );
        let matrix = build_job_matrix_report(&[left, right], &SchedulerOptions::default());
        assert!(
            matrix
                .notes
                .iter()
                .any(|n| n.contains("different projects/specs")),
            "expected non-comparable workload warning in matrix: {:?}",
            matrix.notes
        );
    }

    #[test]
    fn feat25_spec_diff_summarizes_redacted_archive_fields_and_preserves_real_changes() {
        let archived_snapshot = concat!(
            "name: bench-eval\n",
            "slurm:\n",
            "  time: \"00:30:00\"\n",
            "  mem: 48G\n",
            "  cache_dir: <redacted-cache-dir>\n",
            "redacted_fingerprints:\n",
            "  services.client.command: <redacted:a1b2c3d4>\n",
            "  services.client.environment: <redacted:11223344>\n",
            "services:\n",
            "  client:\n",
            "    image: python:3.11\n",
        );
        let current_spec = concat!(
            "name: bench-eval\n",
            "slurm:\n",
            "  time: \"01:00:00\"\n",
            "  mem: 48G\n",
            "  cache_dir: /home/user/cache\n",
            "services:\n",
            "  client:\n",
            "    image: python:3.11\n",
            "    command: [python, eval.py]\n",
            "    volumes: [/data:/data:ro]\n",
            "    environment:\n",
            "      LM_EVAL_LIMIT: \"80\"\n",
        );
        let report = build_spec_diff_report(
            "205",
            100,
            Path::new("compose.yaml"),
            archived_snapshot,
            current_spec,
        )
        .expect("spec diff");

        // Only the real slurm.time change appears in config/resource changes.
        assert_eq!(
            report.resource_changes.len(),
            1,
            "{:?}",
            report.resource_changes
        );
        assert_eq!(report.resource_changes[0].path, "slurm.time");
        assert_eq!(
            report.config_changes.len(),
            1,
            "{:?}",
            report.config_changes
        );
        assert_eq!(report.config_changes[0].path, "slurm.time");

        // Redacted archive fields are summarized instead of listed as <missing> -> <redacted>.
        assert!(
            report.redacted_uncomparable_count >= 4,
            "expected redacted count >= 4, got {}: {:?}",
            report.redacted_uncomparable_count,
            report.redacted_uncomparable_paths
        );
        assert!(
            report
                .notes
                .iter()
                .any(|n| n.contains("not comparable (redacted in archive)")),
            "{:?}",
            report.notes
        );
    }

    #[test]
    fn ana04_diff_notes_redacted_export_and_differing_script_sha256() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let snapshot = concat!(
            "name: bench-eval\n",
            "slurm:\n",
            "  cache_dir: <redacted-cache-dir>\n",
            "services:\n",
            "  client:\n",
            "    image: python:3.11\n",
        );
        let mut left = local_diff_record(tmpdir.path(), "201", snapshot);
        let mut right = local_diff_record(tmpdir.path(), "202", snapshot);
        left.script_sha256 = Some("a".repeat(64));
        right.script_sha256 = Some("b".repeat(64));

        let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
        assert!(
            pair.notes.iter().any(|n| {
                n.contains("omitted during export") && n.contains("script_sha256 differs")
            }),
            "{:?}",
            pair.notes
        );
        let matrix = build_job_matrix_report(&[left, right], &SchedulerOptions::default());
        assert!(
            matrix.notes.iter().any(|n| {
                n.contains("omitted during export") && n.contains("--factor script_sha256")
            }),
            "{:?}",
            matrix.notes
        );
    }

    #[test]
    fn spec_diff_and_remote_comparison_upgrade_v1_snapshots_to_v2_before_diffing() {
        let v1 = concat!(
            "name: demo\n",
            "x-slurm:\n",
            "  partition: gpu\n",
            "  nodes: 2\n",
            "services:\n",
            "  train:\n",
            "    image: pytorch:2.5\n",
            "    x-slurm:\n",
            "      gpus: 4\n",
        );
        let v2 = concat!(
            "name: demo\n",
            "slurm:\n",
            "  partition: gpu\n",
            "  nodes: 2\n",
            "services:\n",
            "  train:\n",
            "    image: pytorch:2.5\n",
            "    slurm:\n",
            "      gpus: 4\n",
        );
        let diff = build_spec_diff_report_with_options(
            "301",
            1_700_000_000,
            Path::new("/work/compose.yaml"),
            v1,
            v2,
            &SpecDiffOptions::default(),
        )
        .expect("spec diff");
        assert!(
            diff.config_changes.is_empty(),
            "equivalent v1 and v2 snapshots must have zero config changes: {:?}",
            diff.config_changes
        );
        assert!(
            diff.resource_changes.is_empty(),
            "equivalent v1 and v2 snapshots must have zero resource changes: {:?}",
            diff.resource_changes
        );

        let remote_v1 = remote_comparison_yaml(v1).expect("remote v1");
        let remote_v2 = remote_comparison_yaml(v2).expect("remote v2");
        assert_eq!(
            remote_v1, remote_v2,
            "remote comparison YAML must canonicalize v1 snapshots to v2"
        );
    }

    #[test]
    fn matrix_metrics_and_phase_rows_prefix_lower_bounds_and_omit_partial_node_scope() {
        let make_summary = |ev: AllocationEvidence, wh: f64, idle: f64| RunTelemetrySummary {
            observed_seconds: 60.0,
            uncovered_seconds: if ev == AllocationEvidence::Complete {
                0.0
            } else {
                20.0
            },
            coverage_ratio: Some(if ev == AllocationEvidence::Complete {
                1.0
            } else {
                0.75
            }),
            allocation_evidence: Some(ev),
            cpu_util_pct: None,
            gpu_util_pct: None,
            peak_gpu_memory_mib: None,
            peak_fleet_gpu_memory_mib: None,
            idle_gpu_seconds: Some(idle),
            idle_gpu_threshold_pct: 5.0,
            idle_gpu_basis: None,
            gpu_energy_joules: Some(wh * 3600.0),
            gpu_energy_wh: Some(wh),
            gpu_power_mean_w: Some(200.0),
            gpu_power_paired_wall_seconds: Some(60.0),
            gpu_energy_basis: None,
            queue_wait_seconds: None,
            time_to_ready_seconds: None,
            wall_seconds: Some(60),
            parsed_jsonl_lines: 10,
            skipped_jsonl_lines: 0,
            unobserved_tail_seconds: None,
            unobserved_tail_known: true,
            summarized_attempt: None,
            total_attempts: None,
            attempt_scope: None,
        };
        let summaries = vec![
            Some(make_summary(AllocationEvidence::Complete, 10.0, 5.0)),
            Some(make_summary(AllocationEvidence::LowerBound, 8.0, 4.0)),
            Some(make_summary(AllocationEvidence::PartialNodeScope, 6.0, 3.0)),
        ];
        let evidence = vec![
            (AllocationEvidence::Complete, AllocationEvidence::Complete),
            (
                AllocationEvidence::LowerBound,
                AllocationEvidence::LowerBound,
            ),
            (
                AllocationEvidence::PartialNodeScope,
                AllocationEvidence::PartialNodeScope,
            ),
        ];
        let mut rows = Vec::new();
        // Run-level matrix_metrics_rows preserves parseable numeric values for
        // CSV/JSON; human text/markdown renderers qualify cells using
        // `JobMatrixRunEvidence::{gpu_energy_evidence, idle_gpu_evidence}`.
        matrix_metrics_rows(&summaries, &mut rows);
        let energy_row = rows
            .iter()
            .find(|r| r.path == "gpu_energy_wh")
            .expect("gpu_energy_wh row");
        assert_eq!(
            energy_row.values,
            vec![
                Some("10.0000".to_string()),
                Some("8.0000".to_string()),
                Some("6.0000".to_string()),
            ]
        );
        let idle_row = rows
            .iter()
            .find(|r| r.path == "idle_gpu_s")
            .expect("idle_gpu_s row");
        assert_eq!(
            idle_row.values,
            vec![
                Some("5.00".to_string()),
                Some("4.00".to_string()),
                Some("3.00".to_string()),
            ]
        );

        let make_phase_report = |degraded: bool, wh: f64, idle: f64| PhaseTelemetryReport {
            source: super::super::phases::PhaseSourceKind::Declared,
            sampler_interval_seconds: 5,
            phases: vec![super::super::phases::PhaseTelemetryRow {
                name: "train".to_string(),
                track: "main".to_string(),
                kind: "declared".to_string(),
                iteration_count: 1,
                expected_count: None,
                start_unix: None,
                end_unix: None,
                not_before_unix: None,
                boundary_uncertainty_seconds: None,
                boundary_energy_uncertainty_wh: None,
                active: false,
                overrun: false,
                too_short: false,
                expect_seconds: None,
                warn_after_seconds: None,
                min_seconds: None,
                expect_idle: Vec::new(),
                duration_seconds: 60.0,
                observed_seconds: if degraded { 40.0 } else { 60.0 },
                uncovered_seconds: if degraded { 20.0 } else { 0.0 },
                coverage_ratio: Some(if degraded { 0.67 } else { 1.0 }),
                degraded_coverage: degraded,
                unobserved: false,
                sub_interval: false,
                cpu_util_pct: None,
                gpu_util_pct: None,
                peak_gpu_memory_mib: None,
                idle_gpu_seconds: Some(idle),
                declared_idle_gpu_seconds: Some(0.0),
                undeclared_idle_gpu_seconds: Some(idle),
                gpu_energy_joules: Some(wh * 3600.0),
                gpu_energy_wh: Some(wh),
                gpu_power_mean_w: Some(200.0),
            }],
            conservation: super::super::phases::PhaseConservationSummary {
                wall_seconds_total: Some(60),
                main_track_duration_seconds: 60.0,
                unattributed_duration_seconds: 0.0,
                idle_gpu_seconds_total: Some(idle),
                main_track_idle_gpu_seconds: Some(idle),
                declared_idle_gpu_seconds_total: Some(0.0),
                undeclared_idle_gpu_seconds_total: Some(idle),
                unattributed_idle_gpu_seconds: Some(0.0),
                idle_gpu_residual_seconds: Some(0.0),
                gpu_energy_wh_total: Some(wh),
                main_track_gpu_energy_wh: Some(wh),
                unattributed_gpu_energy_wh: Some(0.0),
                withheld_sub_interval_gpu_energy_wh: None,
                partial_coverage_residual_gpu_energy_wh: None,
                conserved_within_tolerance: true,
            },
        };
        let phase_reports = vec![
            Some(make_phase_report(false, 10.0, 5.0)),
            Some(make_phase_report(true, 8.0, 4.0)),
            Some(make_phase_report(false, 6.0, 3.0)),
        ];
        let mut phase_rows = Vec::new();
        matrix_phase_rows(&phase_reports, &evidence, &mut phase_rows);
        let phase_energy = phase_rows
            .iter()
            .find(|r| r.path == "phases.train.gpu_energy_wh")
            .expect("phase energy row");
        assert_eq!(
            phase_energy.values,
            vec![
                Some("10.0000".to_string()),
                Some("≥8.0000".to_string()),
                None
            ]
        );
        let phase_idle = phase_rows
            .iter()
            .find(|r| r.path == "phases.train.undeclared_idle_gpu_seconds")
            .expect("phase idle row");
        assert_eq!(
            phase_idle.values,
            vec![Some("5.00".to_string()), Some("≥4.00".to_string()), None]
        );
    }

    #[test]
    fn cpu_only_short_runs_do_not_emit_false_gpu_undersampling_notes() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let write_cpu_run = |job_id: &str, interval: u64, wall_s: u64| {
            let rec = local_diff_record(
                tmpdir.path(),
                job_id,
                "name: cpu-bench\nservices:\n  app:\n    image: python:3.11\n",
            );
            let root = super::super::record::runtime_job_root_for_record(&rec);
            let metrics = root.join("metrics");
            std::fs::create_dir_all(&metrics).expect("metrics dir");
            let mut cpu_lines = String::new();
            let mut cov_lines = String::new();
            let t0: u64 = 1_765_100_000;
            for step in (0..=wall_s).step_by(interval as usize) {
                let at = format!(
                    "2025-12-07T09:{:02}:{:02}Z",
                    33 + (20 + step) / 60,
                    (20 + step) % 60
                );
                cpu_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{at}\",\"node\":\"cpu01\",\"cpu_util_pct\":45.0,\"core_count\":8}}\n"
                ));
                cov_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{at}\",\"ts\":{},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                    t0 + step
                ));
            }
            std::fs::write(metrics.join("cpu.jsonl"), cpu_lines).expect("cpu.jsonl");
            std::fs::write(metrics.join("coverage.jsonl"), cov_lines).expect("coverage.jsonl");
            std::fs::write(
                metrics.join("meta.json"),
                format!(
                    "{{\"interval_seconds\":{interval},\"collectors\":[{{\"name\":\"cpu\",\"enabled\":true,\"available\":true,\"coverage\":{{\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}}}]}}"
                ),
            )
            .expect("meta.json");
            std::fs::write(
                root.join("state.json"),
                format!(
                    "{{\"schema_version\":1,\"job_id\":\"{job_id}\",\"job_started_at\":{t0},\"job_finished_at\":{},\"services\":[]}}",
                    t0 + wall_s
                ),
            )
            .expect("state.json");
            rec
        };

        // Short 15s CPU-only runs with 4 samples every 5s (< 11 samples, ratio 5/15 >= 0.15).
        let left = write_cpu_run("81001", 5, 15);
        let right = write_cpu_run("81002", 5, 15);
        let pair = build_job_diff_report_with_archive_mode(
            &left,
            &right,
            &SchedulerOptions::default(),
            true,
        );
        assert!(
            !pair.notes.iter().any(
                |n| n.contains("too few telemetry samples") || n.contains("different sampling")
            ),
            "CPU-only runs must not emit GPU undersampling notes in pairwise diff: {:?}",
            pair.notes
        );

        let matrix = build_job_matrix_report_with_archive_mode(
            &[left, right],
            &SchedulerOptions::default(),
            true,
        );
        assert!(
            !matrix.notes.iter().any(
                |n| n.contains("too few telemetry samples") || n.contains("different sampling")
            ),
            "CPU-only runs must not emit GPU undersampling notes in matrix diff: {:?}",
            matrix.notes
        );
    }

    #[test]
    fn mixed_interval_precedence_same_interval_single_undersampled_and_multinode_staggered_diff() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let write_gpu_run = |job_id: &str,
                             interval: u64,
                             samples_per_node: u64,
                             nodes: u64,
                             stagger: bool| {
            let rec = local_diff_record(
                tmpdir.path(),
                job_id,
                &format!(
                    "name: gpu-bench\nslurm:\n  nodes: {nodes}\nservices:\n  app:\n    image: app:1\n"
                ),
            );
            let root = super::super::record::runtime_job_root_for_record(&rec);
            let metrics = root.join("metrics");
            std::fs::create_dir_all(&metrics).expect("metrics dir");
            let t0: u64 = 1_765_100_000;
            let wall_s = samples_per_node.saturating_sub(1) * interval;
            let mut gpu_lines = String::new();
            let mut cov_lines = String::new();
            for tick in 0..samples_per_node {
                let base_step = tick * interval;
                let base_at = format!(
                    "2025-12-07T09:{:02}:{:02}Z",
                    33 + (20 + base_step) / 60,
                    (20 + base_step) % 60
                );
                cov_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{base_at}\",\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":{nodes},\"observed_nodes\":{nodes},\"degraded\":false}}\n",
                    t0 + base_step
                ));
                for node_idx in 0..nodes {
                    let step = base_step + if stagger { node_idx } else { 0 };
                    let at = format!(
                        "2025-12-07T09:{:02}:{:02}Z",
                        33 + (20 + step) / 60,
                        (20 + step) % 60
                    );
                    gpu_lines.push_str(&format!(
                        "{{\"sampled_at\":\"{at}\",\"node\":\"gpu-{node_idx:02}\",\"index\":\"0\",\"uuid\":\"GPU-{node_idx}\",\"utilization_gpu\":\"75\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"220.0\",\"power_limit_w\":\"450.0\"}}\n"
                    ));
                }
            }
            std::fs::write(metrics.join("gpu.jsonl"), gpu_lines).expect("gpu.jsonl");
            std::fs::write(metrics.join("coverage.jsonl"), cov_lines).expect("coverage.jsonl");
            std::fs::write(
                metrics.join("meta.json"),
                format!(
                    "{{\"interval_seconds\":{interval},\"collectors\":[{{\"name\":\"gpu\",\"enabled\":true,\"available\":true,\"coverage\":{{\"scope\":\"allocation\",\"expected_nodes\":{nodes},\"observed_nodes\":{nodes},\"degraded\":false}}}}]}}"
                ),
            )
            .expect("meta.json");
            std::fs::write(
                root.join("state.json"),
                format!(
                    "{{\"schema_version\":1,\"job_id\":\"{job_id}\",\"job_started_at\":{t0},\"job_finished_at\":{},\"services\":[]}}",
                    t0 + wall_s
                ),
            )
            .expect("state.json");
            rec
        };

        let fine_5s = write_gpu_run("82001", 5, 27, 1, false);
        let coarse_30s = write_gpu_run("82002", 30, 6, 1, false);
        let short_5s = write_gpu_run("82003", 5, 6, 1, false);
        let staggered_4n = write_gpu_run("82004", 30, 8, 4, true);
        let staggered_4n_b = write_gpu_run("82005", 30, 8, 4, true);

        // 1. Mixed-interval (5s/27 vs 30s/6) emits the different-sampling reason (precedence over undersampling).
        let mixed = build_job_diff_report_with_archive_mode(
            &fine_5s,
            &coarse_30s,
            &SchedulerOptions::default(),
            true,
        );
        assert!(
            mixed.notes.iter().any(|n| n == "measured with different sampling (5s vs 30s): energy and idle time are not comparable"),
            "expected mixed-interval precedence note: {:?}",
            mixed.notes
        );

        // 2. 1 adequate (5s/27) vs 1 undersampled (5s/6) at the same interval emits undersampling note.
        let one_short = build_job_diff_report_with_archive_mode(
            &fine_5s,
            &short_5s,
            &SchedulerOptions::default(),
            true,
        );
        assert!(
            one_short.notes.iter().any(|n| n == "too few telemetry samples (6 samples, every 5s): energy and idle time are not comparable"),
            "expected undersampling note for 1 adequate vs 1 short at same interval: {:?}",
            one_short.notes
        );

        // 3. Multi-node staggered timestamps: 4 nodes × 8 staggered samples => min_per_node = 8 < 11.
        let multi = build_job_matrix_report_with_archive_mode(
            &[staggered_4n, staggered_4n_b],
            &SchedulerOptions::default(),
            true,
        );
        assert_eq!(multi.evidence[0].sample_count, Some(8));
        assert_eq!(multi.evidence[1].sample_count, Some(8));
        assert!(
            multi.notes.iter().any(|n| n == "too few telemetry samples (8 samples, every 30s): energy and idle time are not comparable"),
            "expected staggered 4x8 multi-node undersampling note: {:?}",
            multi.notes
        );
    }

    #[test]
    fn legacy_bare_pyxis_runtime_version_normalizes_to_enroot_without_false_confounder() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let write_host_run = |job_id: &str, backend: &str, version: &str| {
            let rec = local_diff_record(
                tmpdir.path(),
                job_id,
                "name: runtime-compat\nservices:\n  app:\n    image: app:1\n",
            );
            let root = super::super::record::runtime_job_root_for_record(&rec);
            std::fs::create_dir_all(&root).expect("job root");
            std::fs::write(
                root.join("host.json"),
                format!(
                    "{{\"schema_version\":1,\"node_count\":1,\"nodelist\":\"gpu01\",\"arch\":\"x86_64\",\"runtime_backend\":\"{backend}\",\"runtime_version\":\"{version}\",\"gpus\":[{{\"vendor\":\"nvidia\",\"name\":\"NVIDIA H100\",\"driver_version\":\"570.124.06\",\"memory_total_mib\":81920}}]}}"
                ),
            )
            .expect("host.json");
            rec
        };

        // Pre-fix v0.5.2 bare Pyxis `"4.2.0"` vs post-fix `"enroot 4.2.0"` must match identically.
        let legacy = write_host_run("83001", "pyxis", "4.2.0");
        let modern = write_host_run("83002", "pyxis", "enroot 4.2.0");
        let pair = build_job_diff_report_with_archive_mode(
            &legacy,
            &modern,
            &SchedulerOptions::default(),
            true,
        );
        assert!(
            !pair
                .host_changes
                .iter()
                .any(|c| c.path == "host.runtime_version"),
            "legacy bare pyxis runtime_version must normalize to enroot 4.2.0: {:?}",
            pair.host_changes
        );
        let matrix = build_job_matrix_report_with_archive_mode(
            &[legacy.clone(), modern],
            &SchedulerOptions::default(),
            true,
        );
        assert!(
            !matrix.rows.iter().any(|r| r.path == "host.runtime_version"),
            "matrix must not emit host.runtime_version confounder for 4.2.0 vs enroot 4.2.0: {:?}",
            matrix.rows
        );

        // Actual version upgrade (`"4.2.0"` vs `"enroot 4.3.0"`) is still detected cleanly.
        let upgraded = write_host_run("83003", "pyxis", "enroot 4.3.0");
        let upgrade_pair = build_job_diff_report_with_archive_mode(
            &legacy,
            &upgraded,
            &SchedulerOptions::default(),
            true,
        );
        let rt_change = upgrade_pair
            .host_changes
            .iter()
            .find(|c| c.path == "host.runtime_version")
            .expect("version upgrade must still be reported");
        assert_eq!(rt_change.left.as_deref(), Some("enroot 4.2.0"));
        assert_eq!(rt_change.right.as_deref(), Some("enroot 4.3.0"));

        // Non-pyxis backend (apptainer) is never prefixed with "enroot ".
        let apptainer_a = write_host_run("83004", "apptainer", "1.3.4");
        let apptainer_b = write_host_run("83005", "apptainer", "enroot 1.3.4");
        let apptainer_pair = build_job_diff_report_with_archive_mode(
            &apptainer_a,
            &apptainer_b,
            &SchedulerOptions::default(),
            true,
        );
        let app_change = apptainer_pair
            .host_changes
            .iter()
            .find(|c| c.path == "host.runtime_version")
            .expect("apptainer bare version must not gain enroot prefix");
        assert_eq!(app_change.left.as_deref(), Some("1.3.4"));
        assert_eq!(app_change.right.as_deref(), Some("enroot 1.3.4"));
    }

    #[test]
    fn structural_shell_drift_path_classifies_global_service_and_non_structural_paths() {
        for structural in [
            "runtime",
            "runtime.backend",
            "x-runtime.backend",
            "slurm.cache_dir",
            "slurm.scratch",
            "slurm.scratch.base",
            "x-slurm.scratch.mount",
            "services.api",
            "services.api.image",
            "services.api.volumes",
            "services.api.volumes[0]",
            "services.api.working_dir",
            "services.api.prepare.pip",
            "services.api.x-enroot.writable",
        ] {
            assert!(
                is_structural_shell_drift_path(structural, "api"),
                "expected structural drift path: {structural}"
            );
        }
        for non_structural in [
            "slurm.time",
            "services.api.command",
            "services.api.environment.DEBUG",
            "services.other.image",
            "services.api_v2.image",
        ] {
            assert!(
                !is_structural_shell_drift_path(non_structural, "api"),
                "expected non-structural drift path: {non_structural}"
            );
        }
    }
}
