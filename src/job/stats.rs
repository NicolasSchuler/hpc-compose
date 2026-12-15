use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::time_util::unix_timestamp_now;

use super::accounting::{AccountingSnapshot, build_accounting_snapshot};
use super::analytics::{find_tres_value, parse_f64, parse_tres_map, parse_u64};
use super::measurement::MeasuredRun;
use super::metadata_io::read_json;
use super::model::{SubmissionBackend, SubmissionRecord};
use super::observation::JobObservation;
use super::phases::PhaseTelemetryReport;
use super::polling::{FleetMetrics, metrics_latest_tick_window_seconds, read_metrics_tail};
use super::record::{
    is_regular_file_within_boundary, load_submission_record, load_submission_record_optional,
    path_within_boundary,
};
use super::runtime_state::{
    FirstFailure, ServiceRuntimeStateFile, first_failure_from_runtime_state,
};
use super::sampler_protocol::{
    CpuSampleRow, GpuDeviceSampleRow, GpuProcessSampleRow, RecordedSlurm, RecordedTelemetry,
    SamplerMetaFile, SlurmSampleRow, step_from_slurm_sample_row,
};
use super::scheduler::{
    SchedulerOptions, SchedulerStatus, build_archive_scheduler_status,
    build_local_scheduler_status, probe_scheduler_status_live_components,
    reconcile_scheduler_status, stats_unavailable_reason,
};
use super::scheduler_command::{
    SchedulerCommandError, SchedulerCommandUnavailable, command_unavailable_detail,
    command_unavailable_error, run_scheduler_command,
};
use super::telemetry::{
    CollectorStatus, HostFacts, StepStats, collector_coverage_summaries,
    expected_nodes_for_record_with_mode, load_coverage_events_bounded,
    metrics_dir_for_record_bounded, reconcile_coverage_with_events,
};
use super::telemetry_summary::RunTelemetrySummary;
use super::watchdog::{
    HistorySource, WatchdogSnapshot, build_observed_watchdog, polling_window_seconds,
};

/// Combined metrics and scheduler view returned by the `stats` command.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct StatsSnapshot {
    pub job_id: String,
    #[schemars(with = "Option<super::model::PublicSubmission<'static>>")]
    #[serde(serialize_with = "SubmissionRecord::serialize_optional_observation")]
    pub record: Option<SubmissionRecord>,
    pub metrics_dir: Option<PathBuf>,
    pub scheduler: SchedulerStatus,
    pub available: bool,
    pub reason: Option<String>,
    pub source: String,
    pub notes: Vec<String>,
    pub sampler: Option<SamplerSnapshot>,
    pub steps: Vec<StepStats>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting: Option<AccountingSnapshot>,
    pub first_failure: Option<FirstFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchdog: Option<WatchdogSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<RunTelemetrySummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phases: Option<PhaseTelemetryReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_facts: Option<HostFacts>,
    pub attempt: Option<u32>,
    pub is_resume: Option<bool>,
    pub resume_dir: Option<PathBuf>,
}

/// Snapshot of the job-local metrics sampler outputs.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct SamplerSnapshot {
    pub interval_seconds: u64,
    pub collectors: Vec<CollectorStatus>,
    pub gpu: Option<GpuSnapshot>,
    pub slurm: Option<SlurmSamplerSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<CpuSnapshot>,
}

/// Sampled host CPU telemetry collected from `/proc/stat` by the job-local
/// sampler.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CpuSnapshot {
    pub sampled_at: String,
    pub nodes: Vec<CpuNodeSample>,
    pub summary: CpuSummary,
}

/// One node's latest sampled CPU utilization row.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct CpuNodeSample {
    pub node: Option<String>,
    pub cpu_util_pct: Option<f64>,
    pub core_count: Option<u64>,
    pub loadavg_1m: Option<f64>,
}

/// Cross-node rollup of the latest CPU utilization sample.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct CpuSummary {
    pub node_count: usize,
    pub mean_util_pct: Option<f64>,
    pub max_util_pct: Option<f64>,
    pub total_core_count: Option<u64>,
}

/// GPU telemetry snapshot collected by the job-local sampler.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct GpuSnapshot {
    pub sampled_at: String,
    pub nodes: Vec<GpuNodeSummary>,
    pub gpus: Vec<GpuDeviceSample>,
    pub processes: Vec<GpuProcessSample>,
}

/// Per-node GPU summary derived from the latest sampler rows.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct GpuNodeSummary {
    pub node: Option<String>,
    pub gpu_count: usize,
    pub avg_utilization_gpu: Option<f64>,
    pub memory_used_mib: Option<u64>,
    pub memory_total_mib: Option<u64>,
    pub power_draw_w: Option<f64>,
    pub power_limit_w: Option<f64>,
}

/// One sampled GPU device record.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct GpuDeviceSample {
    pub node: Option<String>,
    pub rank: Option<String>,
    pub local_rank: Option<String>,
    pub service: Option<String>,
    pub collector: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vendor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mig_gi_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mig_ci_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mig_profile: Option<String>,
    pub index: Option<String>,
    pub uuid: Option<String>,
    pub name: Option<String>,
    pub utilization_gpu: Option<String>,
    pub utilization_memory: Option<String>,
    pub memory_used_mib: Option<String>,
    pub memory_total_mib: Option<String>,
    pub temperature_c: Option<String>,
    pub power_draw_w: Option<String>,
    pub power_limit_w: Option<String>,
}

/// One sampled GPU process record.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct GpuProcessSample {
    pub node: Option<String>,
    pub rank: Option<String>,
    pub local_rank: Option<String>,
    pub service: Option<String>,
    pub collector: Option<String>,
    pub gpu_uuid: Option<String>,
    pub pid: Option<String>,
    pub process_name: Option<String>,
    pub used_memory_mib: Option<String>,
}

/// Slurm metrics sampler output for all observed steps.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct SlurmSamplerSnapshot {
    pub sampled_at: String,
    pub steps: Vec<StepStats>,
}

/// Options for building a metrics snapshot.
#[derive(Debug, Clone)]
pub struct StatsOptions {
    /// Scheduler binary overrides used when probing job status and accounting.
    pub scheduler: SchedulerOptions,
    /// Path or command name for `sstat`.
    pub sstat_bin: String,
    /// Include `sacct` accounting metrics alongside live/sampler stats.
    pub accounting: bool,
    /// Compute run-level telemetry rollups (`summary`) and attach `host_facts`.
    pub summary: bool,
    /// Compute per-phase boundary-clipped telemetry rollups (`phases`).
    pub by_phase: bool,
    /// Optional explicit `[start_unix, end_unix]` analysis window (`--window`).
    pub window: Option<(u64, u64)>,
}

impl Default for StatsOptions {
    fn default() -> Self {
        Self {
            scheduler: SchedulerOptions::default(),
            sstat_bin: "sstat".to_string(),
            accounting: false,
            summary: false,
            by_phase: false,
            window: None,
        }
    }
}

/// One `steps.jsonl` row: the live Slurm step-id -> step-name mapping the
/// sampler captured through `squeue` while the job was running.
#[derive(Debug, Deserialize)]
struct StepMapRow {
    #[serde(default)]
    step_id: Option<String>,
    #[serde(default)]
    step_name: Option<String>,
}

/// Inputs required to attribute sampled GPU processes back to the hpc-compose
/// service whose Slurm step owns them.
///
/// Built from the tracked job id plus the `state.json` step registry (each
/// service's `step_name` is the `--job-name` its `srun` step was launched
/// with). Attribution is strictly opt-out: any link that cannot be established
/// leaves the fields null — it never guesses.
#[derive(Debug, Clone)]
pub(crate) struct GpuAttributionContext {
    job_id: String,
    /// step name (`hpc-compose:<token>`) -> (service name, is_distributed).
    services_by_step_name: BTreeMap<String, (String, bool)>,
}

impl GpuAttributionContext {
    pub(super) fn from_runtime_state(job_id: &str, state: &ServiceRuntimeStateFile) -> Self {
        let mut services_by_step_name = BTreeMap::new();
        for service in &state.services {
            if let Some(step_name) = &service.step_name {
                let distributed = service.placement_mode.as_deref() == Some("distributed");
                services_by_step_name.insert(
                    step_name.clone(),
                    (service.service_name.clone(), distributed),
                );
            }
        }
        Self {
            job_id: job_id.to_string(),
            services_by_step_name,
        }
    }

    #[cfg(test)]
    fn new(job_id: &str, services: &[(&str, &str, bool)]) -> Self {
        Self {
            job_id: job_id.to_string(),
            services_by_step_name: services
                .iter()
                .map(|(step_name, service, distributed)| {
                    (step_name.to_string(), (service.to_string(), *distributed))
                })
                .collect(),
        }
    }

    /// Resolves one sampled GPU-process row to `(service, is_distributed)`.
    ///
    /// Returns `None` (=> null fields) whenever the chain breaks: no cgroup
    /// capture, an unrecognized cgroup layout, a foreign job's process visible
    /// on a shared node, a step missing from the captured step map, or a step
    /// whose name is not a registered hpc-compose service. That last case is
    /// intended to cover the sampler's own `srun` fanout steps and any
    /// user-spawned nested steps: their step names never match the
    /// `hpc-compose:<token>` registry, so they fall through to null.
    pub(super) fn resolve_service(
        &self,
        step_names: &BTreeMap<String, String>,
        cgroup: Option<&str>,
    ) -> Option<(String, bool)> {
        let (cgroup_job, cgroup_step) = parse_cgroup_step(cgroup?)?;
        if cgroup_job != self.job_id {
            return None;
        }
        let step_id = format!("{cgroup_job}.{cgroup_step}");
        let step_name = step_names.get(&step_id)?;
        self.services_by_step_name.get(step_name).cloned()
    }
}

/// Parses a condensed `/proc/<pid>/cgroup` capture (lines joined with `;`)
/// into the Slurm `(job id, step id)` the process belongs to.
///
/// Recognized layouts:
/// - cgroup v2: `0::/system.slice/slurmstepd.scope/job_123/step_7/user/task_0`
/// - cgroup v1: `10:devices:/slurm/uid_1000/job_123/step_7/task_0`
///
/// Any other layout (non-cgroup proctrack plugins, MIG-obscured PIDs, foreign
/// container layouts) returns `None`, which downstream means "leave the
/// service null" — the CUDA_VISIBLE_DEVICES fallback is deliberately not
/// attempted.
fn parse_cgroup_step(cgroup: &str) -> Option<(String, String)> {
    for line in cgroup.split(';') {
        // Each line is "<hierarchy-id>:<controllers>:<path>".
        let Some(path) = line.trim().splitn(3, ':').nth(2) else {
            continue;
        };
        let mut job: Option<&str> = None;
        for component in path.split('/') {
            if let Some(rest) = component.strip_prefix("job_")
                && !rest.is_empty()
                && rest.chars().all(|ch| ch.is_ascii_digit())
            {
                job = Some(rest);
                continue;
            }
            if let (Some(job), Some(step)) = (job, component.strip_prefix("step_"))
                && !step.is_empty()
            {
                return Some((job.to_string(), step.to_string()));
            }
        }
    }
    None
}

/// Loads the sampler's captured step-id -> step-name map from `steps.jsonl`.
///
/// Lenient by design: a missing file, a torn tail line (the sampler appends
/// while `stats` reads), or any malformed row degrades attribution to null
/// instead of erroring, matching the never-guess rule. Later rows win so a
/// re-used step id always maps to the newest observation.
pub(super) fn load_step_map(path: &Path) -> BTreeMap<String, String> {
    let Ok(content) = fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    step_map_from_lines(content.lines())
}

fn step_map_from_lines<'a>(lines: impl Iterator<Item = &'a str>) -> BTreeMap<String, String> {
    let mut step_name_by_id = BTreeMap::new();
    for line in lines {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Ok(row) = serde_json::from_str::<StepMapRow>(line)
            && let (Some(step_id), Some(step_name)) = (row.step_id, row.step_name)
        {
            step_name_by_id.insert(step_id, step_name);
        }
    }
    step_name_by_id
}

#[derive(Debug, Default)]
pub(super) struct SamplerLoadOutcome {
    pub(super) sampler: Option<SamplerSnapshot>,
    pub(super) notes: Vec<String>,
}

const JSONL_TAIL_CHUNK_SIZE: u64 = 64 * 1024;
/// Tail chunks a [`TailReadBudget::Bounded`] read may take from one file.
const JSONL_BOUNDED_TAIL_CHUNKS: usize = 4;

/// How far a tail reader may go back in a sampler file to find one complete
/// timestamp group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TailReadBudget {
    /// Reads back to the start of the file when it must, and numbers lines
    /// from the start of the file so a parse error names its line. That
    /// numbering scans everything before the tail once: right for a command
    /// a user runs on one job.
    WholeFile,
    /// Reads at most [`JSONL_BOUNDED_TAIL_CHUNKS`] chunks from the end of the
    /// file and never anything before them; lines are numbered from the start
    /// of that tail. A group that is not complete inside the budget is
    /// reported as absent, never cut. For surfaces that poll every tracked
    /// job.
    Bounded,
}

impl TailReadBudget {
    /// True when no further chunk may be read after `chunks_read`.
    fn exhausted(self, chunks_read: usize) -> bool {
        self == Self::Bounded && chunks_read >= JSONL_BOUNDED_TAIL_CHUNKS
    }
}

#[derive(Debug, Deserialize)]
struct JsonlSampleProbe {
    sampled_at: String,
}

#[derive(Debug, Clone)]
struct JsonlSampleLine {
    number: usize,
    text: String,
    sampled_at: String,
}

/// Builds the tracked metrics snapshot used by `hpc-compose stats`.
pub fn build_stats_snapshot(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &StatsOptions,
) -> Result<StatsSnapshot> {
    build_stats_snapshot_core(spec_path, job_id, options, None)
}

/// Builds the tracked metrics snapshot reusing an already-probed raw scheduler
/// status (from [`super::scheduler::probe_scheduler_status_many`]) instead of
/// re-probing.
///
/// The prefetched status is used only for Slurm-backed records; local records
/// derive their status from runtime state. Batched callers thread the
/// prefetched result through here so each snapshot avoids a per-job
/// squeue/sacct spawn (sstat is still probed per job).
pub fn build_stats_snapshot_with_status(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &StatsOptions,
    prefetched: Option<SchedulerStatus>,
) -> Result<StatsSnapshot> {
    build_stats_snapshot_core(spec_path, job_id, options, prefetched)
}

/// Builds the tracked metrics snapshot from an already-loaded submission record
/// (supporting read-only `--archive-root` replay).
pub fn build_stats_snapshot_from_record(
    record: SubmissionRecord,
    options: &StatsOptions,
    archive_mode: bool,
) -> Result<StatsSnapshot> {
    let boundary = archive_mode.then(|| record.submit_dir.clone());
    build_stats_snapshot_from_record_bounded(record, options, archive_mode, boundary.as_deref())
}

/// Builds the tracked metrics snapshot from an already-loaded submission
/// record, enforcing an optional canonical `archive_boundary` root and
/// offline/archive replay semantics.
pub fn build_stats_snapshot_from_record_bounded(
    record: SubmissionRecord,
    options: &StatsOptions,
    archive_mode: bool,
    archive_boundary: Option<&Path>,
) -> Result<StatsSnapshot> {
    let spec_path = record.compose_file.clone();
    let job_id = record.job_id.clone();
    build_stats_snapshot_for_record(
        &spec_path,
        job_id,
        Some(record),
        options,
        None,
        archive_mode,
        archive_boundary,
    )
}

/// Query an explicitly named scheduler job whose metadata lookup already
/// returned no record. Never switch to a concurrently published submission.
pub(crate) fn build_untracked_stats_snapshot(
    spec_path: &Path,
    job_id: &str,
    options: &StatsOptions,
) -> Result<StatsSnapshot> {
    build_stats_snapshot_for_record(
        spec_path,
        job_id.to_owned(),
        None,
        options,
        None,
        false,
        None,
    )
}

fn build_stats_snapshot_core(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &StatsOptions,
    prefetched: Option<SchedulerStatus>,
) -> Result<StatsSnapshot> {
    let (job_id, record) = match job_id {
        Some(job_id) => (
            job_id.to_string(),
            load_submission_record_optional(spec_path, Some(job_id)),
        ),
        None => {
            let record = load_submission_record(spec_path, None)?;
            (record.job_id.clone(), Some(record))
        }
    };
    build_stats_snapshot_for_record(spec_path, job_id, record, options, prefetched, false, None)
}

fn build_stats_snapshot_for_record(
    spec_path: &Path,
    job_id: String,
    record: Option<SubmissionRecord>,
    options: &StatsOptions,
    prefetched: Option<SchedulerStatus>,
    archive_mode: bool,
    explicit_archive_boundary: Option<&Path>,
) -> Result<StatsSnapshot> {
    let measurement = record
        .as_ref()
        .filter(|_| options.summary || options.by_phase || options.window.is_some())
        .map(|record| {
            MeasuredRun::load_with_archive_mode(
                record,
                archive_mode,
                archive_mode,
                explicit_archive_boundary,
                options.by_phase,
                options.window,
            )
        });
    let live_observation = record
        .as_ref()
        .filter(|_| measurement.is_none())
        .map(|record| {
            JobObservation::for_stats(
                record,
                archive_mode,
                archive_mode,
                explicit_archive_boundary,
            )
        });
    let input = match &measurement {
        Some(run) => StatsInput::Measured(run),
        None => StatsInput::Latest(live_observation.as_ref()),
    };
    stats_from_observation(spec_path, job_id, record, options, prefetched, input)
}

/// Latest samples for the live watch worker. The PS snapshot and this
/// projection use the same state, event cursor and clock.
pub(crate) fn live_stats_from_observation(
    record: &SubmissionRecord,
    options: &StatsOptions,
    prefetched: SchedulerStatus,
    observation: &JobObservation,
) -> Result<StatsSnapshot> {
    anyhow::ensure!(
        !options.summary
            && !options.by_phase
            && options.window.is_none()
            && !observation.offline
            && !observation.archive_mode
            && observation.boundary.is_none(),
        "live watch statistics require a live observation and latest-sample options"
    );
    let window = if prefetched.terminal {
        0
    } else {
        polling_window_seconds(record, observation)
    };
    let mut metrics = FleetMetrics::load(record, prefetched.terminal, window);
    if window > 0
        || metrics
            .data
            .meta
            .as_ref()
            .is_some_and(|meta| collector_enabled(&meta.collectors, "slurm"))
    {
        let path = metrics_dir_for_record_bounded(record, None).join("slurm.jsonl");
        let window =
            window.saturating_add(metrics_latest_tick_window_seconds(metrics.interval_seconds));
        let rows = read_metrics_tail(&path, window);
        metrics.data.slurm = Some(RecordedSlurm::from_lines(&rows.lines));
    }
    stats_from_observation(
        &record.compose_file,
        record.job_id.clone(),
        Some(record.clone()),
        options,
        Some(prefetched),
        StatsInput::Polled(observation, &metrics.data),
    )
}

/// Project an offline report or finished watch from the same observation as
/// its chart series and matrix evidence.
pub(crate) fn stats_from_measurement(
    record: &SubmissionRecord,
    measurement: &MeasuredRun,
) -> Result<StatsSnapshot> {
    let options = StatsOptions {
        summary: true,
        by_phase: true,
        window: measurement.window,
        ..StatsOptions::default()
    };
    stats_from_observation(
        &record.compose_file,
        record.job_id.clone(),
        Some(record.clone()),
        &options,
        None,
        StatsInput::Measured(measurement),
    )
}

enum StatsInput<'a> {
    Latest(Option<&'a JobObservation>),
    Measured(&'a MeasuredRun),
    Polled(&'a JobObservation, &'a RecordedTelemetry),
}

fn stats_from_observation(
    spec_path: &Path,
    job_id: String,
    record: Option<SubmissionRecord>,
    options: &StatsOptions,
    prefetched: Option<SchedulerStatus>,
    input: StatsInput<'_>,
) -> Result<StatsSnapshot> {
    let (observation, measurement, samples, budget) = match input {
        StatsInput::Latest(observation) => (observation, None, None, TailReadBudget::WholeFile),
        StatsInput::Measured(run) => (
            Some(&run.observation),
            Some(run),
            Some(&run.samples),
            TailReadBudget::WholeFile,
        ),
        StatsInput::Polled(observation, telemetry) => (
            Some(observation),
            None,
            Some(telemetry),
            TailReadBudget::Bounded,
        ),
    };
    let offline = observation.is_some_and(|o| o.offline);
    let archive_mode = observation.is_some_and(|o| o.archive_mode);
    let archive_boundary = observation.and_then(|o| o.boundary.as_deref());
    let runtime_state = observation.and_then(JobObservation::runtime_state);
    let now = observation.map_or_else(unix_timestamp_now, |o| o.observed_at);
    let (scheduler, queue_diagnostics) = if offline {
        (build_archive_scheduler_status(runtime_state), None)
    } else {
        let (raw_scheduler, queue_diagnostics) =
            match (record.as_ref().map(|record| record.backend), prefetched) {
                (Some(SubmissionBackend::Local), _) => {
                    (build_local_scheduler_status(runtime_state), None)
                }
                (_, Some(status)) => (status, None),
                (_, None) => probe_scheduler_status_live_components(&job_id, &options.scheduler),
            };
        let scheduler = if let Some(record) = &record {
            match record.backend {
                SubmissionBackend::Slurm => {
                    reconcile_scheduler_status(raw_scheduler, record.submitted_at, None, now)
                }
                SubmissionBackend::Local => raw_scheduler,
            }
        } else {
            raw_scheduler
        };
        (scheduler, queue_diagnostics)
    };
    let metrics_dir = record.as_ref().map(|rec| {
        measurement.map_or_else(
            || metrics_dir_for_record_bounded(rec, archive_boundary),
            |run| run.metrics_dir.clone(),
        )
    });
    let attribution =
        runtime_state.map(|state| GpuAttributionContext::from_runtime_state(&job_id, state));
    let SamplerLoadOutcome {
        mut sampler,
        mut notes,
    } = if let Some(metrics_dir) = metrics_dir
        .as_ref()
        .filter(|dir| path_within_boundary(dir, archive_boundary))
    {
        load_sampler_snapshot_bounded(
            metrics_dir,
            attribution.as_ref(),
            archive_boundary,
            samples,
            budget,
        )
    } else {
        SamplerLoadOutcome::default()
    };
    if let (Some(record), Some(sampler)) = (record.as_ref(), sampler.as_mut()) {
        let expected_nodes = if let Some(run) = measurement {
            run.expected_nodes
        } else {
            if samples.is_none() {
                let coverage = load_coverage_events_bounded(record, archive_boundary);
                reconcile_coverage_with_events(&mut sampler.collectors, &coverage);
            }
            expected_nodes_for_record_with_mode(spec_path, record, archive_mode)
        };
        let summaries = collector_coverage_summaries(&sampler.collectors, expected_nodes);
        for summary in summaries {
            if let Some(collector) = sampler
                .collectors
                .iter_mut()
                .find(|collector| collector.name == summary.collector)
            {
                collector.coverage = Some(summary.coverage);
            }
        }
    }
    let watchdog = record.as_ref().map(|record| {
        let watchdog_started_at = super::watchdog::resolve_watchdog_started_at(
            record,
            queue_diagnostics.as_ref(),
            runtime_state,
        );
        if let (Some(observation), Some(samples)) = (observation, samples) {
            let history = match budget {
                TailReadBudget::WholeFile => HistorySource::Recorded(samples),
                TailReadBudget::Bounded => HistorySource::Fleet(samples),
            };
            return build_observed_watchdog(
                spec_path,
                record,
                &scheduler,
                watchdog_started_at,
                observation,
                history,
            );
        }
        super::watchdog::build_watchdog_snapshot_bounded(
            spec_path,
            record,
            &scheduler,
            watchdog_started_at,
            now,
            archive_boundary,
            archive_mode,
        )
    });
    if let Some(outcome) = &watchdog {
        notes.extend(outcome.notes.clone());
    }

    let mut steps = sampler
        .as_ref()
        .and_then(|snapshot| snapshot.slurm.as_ref())
        .map(|snapshot| snapshot.steps.clone())
        .unwrap_or_default();
    let sampler_contributed = sampler.as_ref().is_some_and(|snapshot| {
        snapshot.gpu.is_some()
            || snapshot.cpu.is_some()
            || snapshot
                .slurm
                .as_ref()
                .is_some_and(|slurm| !slurm.steps.is_empty())
    });
    let used_sampler_steps = !steps.is_empty();
    let mut used_live_sstat = false;
    let mut sstat_unavailable_reason = None;

    if !offline
        && steps.is_empty()
        && record.as_ref().map(|record| record.backend) != Some(SubmissionBackend::Local)
    {
        match probe_step_stats(&job_id, &options.sstat_bin) {
            Ok(probed_steps) => {
                steps = probed_steps;
                used_live_sstat = !steps.is_empty();
            }
            Err(err) if sampler_contributed => {
                notes.push(format!(
                    "live sstat fallback failed while reading sampler-backed stats: {err}"
                ));
            }
            Err(err) if command_unavailable_anyhow(&err) => {
                let reason = command_unavailable_anyhow_detail("sstat", &options.sstat_bin, &err);
                notes.push(reason.clone());
                sstat_unavailable_reason = Some(reason);
            }
            Err(err) => return Err(err),
        }
    }

    // Sampler devices describe the allocation. A step may be CPU-only or use
    // just a subset, so its GPU count must come from step-specific evidence.
    let available = !steps.is_empty()
        || sampler
            .as_ref()
            .is_some_and(|snapshot| snapshot.gpu.is_some() || snapshot.cpu.is_some());
    if record.as_ref().map(|record| record.backend) == Some(SubmissionBackend::Local) {
        notes.push("Slurm step statistics are unavailable for locally launched jobs".to_string());
    }
    if available
        && sampler
            .as_ref()
            .and_then(|snapshot| snapshot.gpu.as_ref())
            .is_none()
        && !steps.is_empty()
        && steps.iter().all(|step| !step.has_live_gpu_metrics())
    {
        notes.push(
            "GPU accounting metrics are unavailable for this job; this cluster may not expose GPU TRES accounting via sstat".to_string(),
        );
    }
    let source = if record.as_ref().map(|record| record.backend) == Some(SubmissionBackend::Local) {
        "sampler"
    } else if sampler_contributed && (used_live_sstat || (!used_sampler_steps && !steps.is_empty()))
    {
        "sampler+sstat"
    } else if sampler_contributed {
        "sampler"
    } else if offline {
        "archive"
    } else {
        "sstat"
    };
    let reason = if !available && offline {
        Some("no archived runtime metrics were recorded for this job".to_string())
    } else if !available
        && record.as_ref().map(|record| record.backend) == Some(SubmissionBackend::Local)
    {
        Some("runtime metrics are not available because no local sampler data has been collected yet".to_string())
    } else if !available && sstat_unavailable_reason.is_some() {
        sstat_unavailable_reason
    } else {
        (!available).then(|| stats_unavailable_reason(&scheduler))
    };
    let accounting = if options.accounting && !offline {
        Some(build_accounting_snapshot(
            &job_id,
            record.as_ref(),
            &options.scheduler.sacct_bin,
        )?)
    } else {
        None
    };
    if let Some((w_start, w_end)) = options.window {
        notes.push(format!(
            "window clipped to {w_start}..{w_end} ({}s)",
            w_end.saturating_sub(w_start)
        ));
    }
    let phases = measurement.and_then(|run| run.phases.clone());
    let summary = measurement
        .filter(|_| options.summary)
        .and_then(|run| run.summary.clone());
    let host_facts = measurement
        .filter(|_| options.summary)
        .and_then(|run| run.host_facts.clone());
    if let Some(summary) = summary.as_ref() {
        if let Some(scope) = summary.attempt_scope.as_deref() {
            notes.push(format!(
                "telemetry summary covers {scope}; prior requeue attempts are not summed"
            ));
        }
        if summary.skipped_jsonl_lines > 0 {
            notes.push(format!(
                "skipped {} malformed telemetry JSONL line(s)",
                summary.skipped_jsonl_lines
            ));
        }
    }

    Ok(StatsSnapshot {
        job_id,
        record,
        metrics_dir,
        scheduler: scheduler.clone(),
        available,
        reason,
        source: source.to_string(),
        notes,
        sampler,
        steps,
        accounting,
        first_failure: runtime_state.and_then(first_failure_from_runtime_state),
        watchdog: watchdog.and_then(|outcome| outcome.snapshot),
        summary,
        phases,
        host_facts,
        attempt: runtime_state.and_then(|state| state.attempt),
        is_resume: runtime_state.and_then(|state| state.is_resume),
        resume_dir: runtime_state.and_then(|state| state.resume_dir.clone()),
    })
}

fn command_unavailable_anyhow(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<SchedulerCommandUnavailable>()
            .is_some()
            || cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(command_unavailable_error)
    })
}

fn command_unavailable_anyhow_detail(
    command_name: &str,
    binary: &str,
    err: &anyhow::Error,
) -> String {
    err.chain()
        .find_map(|cause| {
            cause
                .downcast_ref::<SchedulerCommandUnavailable>()
                .map(|err| err.detail().to_string())
        })
        .or_else(|| {
            err.chain()
                .find_map(|cause| cause.downcast_ref::<std::io::Error>())
                .map(|io| command_unavailable_detail(command_name, binary, io))
        })
        .unwrap_or_else(|| format!("{command_name} not available at '{binary}' ({err})"))
}

#[cfg(test)]
pub(crate) fn load_sampler_snapshot(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
) -> SamplerLoadOutcome {
    load_sampler_snapshot_bounded(
        metrics_dir,
        attribution,
        None,
        None,
        TailReadBudget::WholeFile,
    )
}

fn load_sampler_snapshot_bounded(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
    archive_boundary: Option<&Path>,
    recorded: Option<&RecordedTelemetry>,
    budget: TailReadBudget,
) -> SamplerLoadOutcome {
    if !metrics_dir.is_dir() || !path_within_boundary(metrics_dir, archive_boundary) {
        return SamplerLoadOutcome::default();
    }

    let meta = if let Some(samples) = recorded {
        let Some(meta) = samples.meta.clone() else {
            return SamplerLoadOutcome {
                sampler: None,
                notes: samples.meta_error.iter().cloned().collect(),
            };
        };
        meta
    } else {
        let meta_path = metrics_dir.join("meta.json");
        if !is_regular_file_within_boundary(&meta_path, archive_boundary) {
            return SamplerLoadOutcome::default();
        }
        let meta: SamplerMetaFile = match read_json(&meta_path) {
            Ok(meta) => meta,
            Err(err) => {
                return SamplerLoadOutcome {
                    sampler: None,
                    notes: vec![format!(
                        "failed to parse metrics sampler metadata at {}: {err}",
                        meta_path.display()
                    )],
                };
            }
        };

        meta
    };
    let mut notes = meta
        .collectors
        .iter()
        .filter(|collector| collector.enabled)
        .filter_map(|collector| {
            collector
                .note
                .as_ref()
                .map(|note| format!("metrics collector '{}': {note}", collector.name))
        })
        .collect::<Vec<_>>();

    let optional_regular_in_boundary = |file: &Path| {
        fs::symlink_metadata(file).is_err()
            || is_regular_file_within_boundary(file, archive_boundary)
    };
    let gpu_files_ok = optional_regular_in_boundary(&metrics_dir.join("gpu.jsonl"))
        && optional_regular_in_boundary(&metrics_dir.join("gpu_processes.jsonl"))
        && optional_regular_in_boundary(&metrics_dir.join("steps.jsonl"));
    let gpu = if collector_enabled(&meta.collectors, "gpu") && gpu_files_ok {
        let result = if let Some(samples) = recorded {
            gpu_snapshot_from_rows(metrics_dir, attribution, &samples.gpu_rows, budget)
        } else {
            load_gpu_snapshot(metrics_dir, attribution, budget)
        };
        match result {
            Ok(snapshot) => snapshot,
            Err(err) => {
                notes.push(format!(
                    "failed to parse GPU sampler data under {}: {err}",
                    metrics_dir.display()
                ));
                None
            }
        }
    } else {
        None
    };

    let slurm_file_ok = optional_regular_in_boundary(&metrics_dir.join("slurm.jsonl"));
    let slurm = if collector_enabled(&meta.collectors, "slurm") && slurm_file_ok {
        let result = if let Some(slurm) = recorded.and_then(|data| data.slurm.as_ref()) {
            if slurm.skipped > 0 {
                notes.push(format!(
                    "skipped {} malformed Slurm sampler row(s)",
                    slurm.skipped
                ));
            }
            slurm_snapshot_from_rows(&slurm.rows)
        } else {
            load_slurm_sampler_snapshot(metrics_dir, budget)
        };
        match result {
            Ok(snapshot) => snapshot,
            Err(err) => {
                notes.push(format!(
                    "failed to parse Slurm sampler data under {}: {err}",
                    metrics_dir.display()
                ));
                None
            }
        }
    } else {
        None
    };

    let cpu_file_ok = optional_regular_in_boundary(&metrics_dir.join("cpu.jsonl"));
    let cpu = if collector_enabled(&meta.collectors, "cpu") && cpu_file_ok {
        let result = if let Some(samples) = recorded {
            Ok(cpu_snapshot_from_rows(&samples.cpu_rows))
        } else {
            load_cpu_snapshot(metrics_dir)
        };
        match result {
            Ok(snapshot) => snapshot,
            Err(err) => {
                notes.push(format!(
                    "failed to parse CPU sampler data under {}: {err}",
                    metrics_dir.display()
                ));
                None
            }
        }
    } else {
        None
    };

    SamplerLoadOutcome {
        sampler: Some(SamplerSnapshot {
            interval_seconds: meta.interval_seconds,
            collectors: meta.collectors,
            gpu,
            slurm,
            cpu,
        }),
        notes,
    }
}

/// Loads the latest per-node CPU sample group from `cpu.jsonl` and rolls it up
/// into a cross-node summary. Multiple rows share the newest `sampled_at` (one
/// per node on multi-node jobs); the last row seen for a node wins.
fn load_cpu_snapshot(metrics_dir: &Path) -> Result<Option<CpuSnapshot>> {
    let path = metrics_dir.join("cpu.jsonl");
    let lines = latest_ordered_jsonl_group(&path, TailReadBudget::WholeFile)?;
    let mut rows = Vec::with_capacity(lines.len());
    for line in lines {
        rows.push(serde_json::from_str(&line.text).context(format!(
            "failed to parse {} line {}",
            path.display(),
            line.number
        ))?);
    }
    Ok(cpu_snapshot_from_rows(&rows))
}

fn cpu_snapshot_from_rows(rows: &[CpuSampleRow]) -> Option<CpuSnapshot> {
    let latest = rows
        .iter()
        .rev()
        .find_map(|row| row.sampled_at.as_deref())?;
    let mut nodes: BTreeMap<Option<String>, CpuNodeSample> = BTreeMap::new();
    for row in rows
        .iter()
        .rev()
        .filter(|row| row.sampled_at.is_some())
        .take_while(|row| row.sampled_at.as_deref() == Some(latest))
    {
        nodes
            .entry(row.node.clone())
            .or_insert_with(|| CpuNodeSample {
                node: row.node.clone(),
                cpu_util_pct: row.cpu_util_pct,
                core_count: row.core_count,
                loadavg_1m: row.loadavg_1m,
            });
    }
    let nodes: Vec<CpuNodeSample> = nodes.into_values().collect();
    let summary = summarize_cpu_nodes(&nodes);
    Some(CpuSnapshot {
        sampled_at: latest.to_owned(),
        nodes,
        summary,
    })
}

fn summarize_cpu_nodes(nodes: &[CpuNodeSample]) -> CpuSummary {
    let utils: Vec<f64> = nodes.iter().filter_map(|node| node.cpu_util_pct).collect();
    let mean_util_pct = (!utils.is_empty()).then(|| utils.iter().sum::<f64>() / utils.len() as f64);
    let max_util_pct = utils.iter().copied().fold(None, |acc, value| {
        Some(acc.map_or(value, |m: f64| m.max(value)))
    });
    let cores: Vec<u64> = nodes.iter().filter_map(|node| node.core_count).collect();
    let total_core_count = (!cores.is_empty()).then(|| cores.iter().sum());
    CpuSummary {
        node_count: nodes.len(),
        mean_util_pct,
        max_util_pct,
        total_core_count,
    }
}

fn collector_enabled(collectors: &[CollectorStatus], name: &str) -> bool {
    collectors
        .iter()
        .find(|collector| collector.name == name)
        .is_some_and(|collector| collector.enabled)
}

fn latest_ordered_jsonl_group(path: &Path, budget: TailReadBudget) -> Result<Vec<JsonlSampleLine>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let mut file = File::open(path).context(format!("failed to read {}", path.display()))?;
    let mut position = file
        .metadata()
        .context(format!("failed to stat {}", path.display()))?
        .len();
    if position == 0 {
        return Ok(Vec::new());
    }
    let mut chunks = Vec::new();

    while position > 0 {
        let read_len = position.min(JSONL_TAIL_CHUNK_SIZE);
        position -= read_len;
        file.seek(SeekFrom::Start(position))
            .context(format!("failed to seek {}", path.display()))?;
        let mut chunk = vec![0_u8; read_len as usize];
        file.read_exact(&mut chunk)
            .context(format!("failed to read {}", path.display()))?;
        #[cfg(test)]
        if budget == TailReadBudget::Bounded {
            super::polling::track_read(path, read_len, chunks.is_empty());
        }
        chunks.push(chunk);

        let lines = decode_ordered_jsonl_suffix(path, position, &chunks, budget)?;
        if let Some(latest) = lines.last() {
            let latest_sampled_at = latest.sampled_at.as_str();
            let mut group_start = lines.len() - 1;
            while group_start > 0 && lines[group_start - 1].sampled_at == latest_sampled_at {
                group_start -= 1;
            }
            if group_start > 0 || position == 0 {
                return Ok(lines[group_start..].to_vec());
            }
        }
        if budget.exhausted(chunks.len()) {
            break;
        }
    }

    Ok(Vec::new())
}

fn ordered_jsonl_group_for_timestamp(
    path: &Path,
    sampled_at: &str,
    budget: TailReadBudget,
) -> Result<Vec<JsonlSampleLine>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let mut file = File::open(path).context(format!("failed to read {}", path.display()))?;
    let mut position = file
        .metadata()
        .context(format!("failed to stat {}", path.display()))?
        .len();
    if position == 0 {
        return Ok(Vec::new());
    }
    let mut chunks = Vec::new();

    while position > 0 {
        let read_len = position.min(JSONL_TAIL_CHUNK_SIZE);
        position -= read_len;
        file.seek(SeekFrom::Start(position))
            .context(format!("failed to seek {}", path.display()))?;
        let mut chunk = vec![0_u8; read_len as usize];
        file.read_exact(&mut chunk)
            .context(format!("failed to read {}", path.display()))?;
        #[cfg(test)]
        if budget == TailReadBudget::Bounded {
            super::polling::track_read(path, read_len, chunks.is_empty());
        }
        chunks.push(chunk);

        let lines = decode_ordered_jsonl_suffix(path, position, &chunks, budget)?;
        if let Some(group_end) = lines.iter().rposition(|line| line.sampled_at == sampled_at) {
            let mut group_start = group_end;
            while group_start > 0 && lines[group_start - 1].sampled_at == sampled_at {
                group_start -= 1;
            }
            if group_start > 0 || position == 0 {
                return Ok(lines[group_start..=group_end].to_vec());
            }
        } else if lines
            .last()
            .is_some_and(|line| line.sampled_at.as_str() < sampled_at)
        {
            // The sampler appends monotonically timestamped groups. If the
            // newest process row is older than the GPU sample, no process rows
            // were collected for that sample.
            return Ok(Vec::new());
        }
        if budget.exhausted(chunks.len()) {
            break;
        }
    }

    Ok(Vec::new())
}

fn decode_ordered_jsonl_suffix(
    path: &Path,
    start_offset: u64,
    chunks_from_tail: &[Vec<u8>],
    budget: TailReadBudget,
) -> Result<Vec<JsonlSampleLine>> {
    let total_len = chunks_from_tail.iter().map(Vec::len).sum();
    let mut bytes = Vec::with_capacity(total_len);
    for chunk in chunks_from_tail.iter().rev() {
        bytes.extend_from_slice(chunk);
    }

    let mut first_line_number = match budget {
        TailReadBudget::WholeFile => count_newlines_before(path, start_offset)? + 1,
        TailReadBudget::Bounded => 1,
    };
    if start_offset > 0 {
        let Some(newline_index) = bytes.iter().position(|byte| *byte == b'\n') else {
            return Ok(Vec::new());
        };
        bytes.drain(..=newline_index);
        first_line_number += 1;
    }

    let text =
        std::str::from_utf8(&bytes).context(format!("failed to decode {}", path.display()))?;
    let mut lines = Vec::new();
    for (offset, raw_line) in text.lines().enumerate() {
        let line_number = first_line_number + offset;
        let line = raw_line.trim();
        if !line.is_empty() {
            let sampled_at = parse_sampled_at_probe(path, line_number, line)?;
            lines.push(JsonlSampleLine {
                number: line_number,
                text: line.to_string(),
                sampled_at,
            });
        }
    }
    Ok(lines)
}

fn count_newlines_before(path: &Path, byte_len: u64) -> Result<usize> {
    if byte_len == 0 {
        return Ok(0);
    }
    let mut file = File::open(path).context(format!("failed to read {}", path.display()))?;
    let mut remaining = byte_len;
    let mut count = 0;
    let mut buffer = [0_u8; 8192];
    while remaining > 0 {
        let limit = buffer.len().min(remaining as usize);
        let read = file
            .read(&mut buffer[..limit])
            .context(format!("failed to read {}", path.display()))?;
        if read == 0 {
            break;
        }
        count += buffer[..read].iter().filter(|byte| **byte == b'\n').count();
        remaining -= read as u64;
    }
    Ok(count)
}

fn parse_sampled_at_probe(path: &Path, line_number: usize, line: &str) -> Result<String> {
    let row: JsonlSampleProbe = serde_json::from_str(line).context(format!(
        "failed to parse {} line {}",
        path.display(),
        line_number
    ))?;
    Ok(row.sampled_at)
}

fn load_gpu_snapshot(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
    budget: TailReadBudget,
) -> Result<Option<GpuSnapshot>> {
    let gpu_path = metrics_dir.join("gpu.jsonl");
    let Some((sampled_at, devices)) = load_latest_gpu_devices(&gpu_path, budget)? else {
        return Ok(None);
    };
    gpu_snapshot_for_devices(metrics_dir, attribution, budget, sampled_at, devices)
}

fn gpu_snapshot_from_rows(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
    rows: &[GpuDeviceSampleRow],
    budget: TailReadBudget,
) -> Result<Option<GpuSnapshot>> {
    let Some(latest) = rows.last() else {
        return Ok(None);
    };
    let count = rows
        .iter()
        .rev()
        .take_while(|row| row.sampled_at == latest.sampled_at)
        .count();
    let devices = rows[rows.len() - count..]
        .iter()
        .cloned()
        .map(gpu_device_from_row)
        .collect();
    gpu_snapshot_for_devices(
        metrics_dir,
        attribution,
        budget,
        latest.sampled_at.clone(),
        deduplicate_gpu_devices(devices),
    )
}

fn gpu_snapshot_for_devices(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
    budget: TailReadBudget,
    sampled_at: String,
    mut devices: Vec<GpuDeviceSample>,
) -> Result<Option<GpuSnapshot>> {
    let step_path = metrics_dir.join("steps.jsonl");
    let step_names = match budget {
        TailReadBudget::WholeFile => load_step_map(&step_path),
        TailReadBudget::Bounded => {
            // The step map records changes only. Look back as far as the
            // fleet budget allows and leave unobserved bindings unknown.
            let rows = super::polling::read_metrics_tail(&step_path, u64::MAX);
            step_map_from_lines(rows.lines.iter().map(String::as_str))
        }
    };
    let processes = load_gpu_processes_for_timestamp(
        &metrics_dir.join("gpu_processes.jsonl"),
        &sampled_at,
        attribution,
        &step_names,
        budget,
    )?;
    inherit_device_attribution(&mut devices, &processes);
    let nodes = summarize_gpu_nodes(&devices);
    Ok(Some(GpuSnapshot {
        sampled_at,
        nodes,
        gpus: devices,
        processes,
    }))
}

/// Fills a device row's `service`/`rank`/`local_rank` from the process rows
/// observed on the same GPU UUID in the same sample, but only when the value
/// is unanimous across every process on that device.
///
/// The single-service-per-UUID rule keeps attribution honest: a GPU shared by
/// two services, by another job's process (visible via nvidia-smi on
/// non-exclusive nodes), by MPS, or by any unattributed process stays null —
/// mixed or empty evidence never picks a winner.
fn inherit_device_attribution(devices: &mut [GpuDeviceSample], processes: &[GpuProcessSample]) {
    for device in devices {
        let Some(uuid) = device
            .uuid
            .as_deref()
            .map(str::trim)
            .filter(|uuid| !uuid.is_empty())
        else {
            continue;
        };
        let device_processes: Vec<&GpuProcessSample> = processes
            .iter()
            .filter(|process| process.gpu_uuid.as_deref().map(str::trim) == Some(uuid))
            .collect();
        if device_processes.is_empty() {
            continue;
        }
        let services: BTreeSet<Option<&str>> = device_processes
            .iter()
            .map(|process| process.service.as_deref())
            .collect();
        let Some(Some(service)) = services.iter().next().filter(|_| services.len() == 1) else {
            continue;
        };
        device.service = Some(service.to_string());
        let ranks: BTreeSet<Option<&str>> = device_processes
            .iter()
            .map(|process| process.rank.as_deref())
            .collect();
        if ranks.len() == 1 {
            device.rank = device_processes[0].rank.clone();
        }
        let local_ranks: BTreeSet<Option<&str>> = device_processes
            .iter()
            .map(|process| process.local_rank.as_deref())
            .collect();
        if local_ranks.len() == 1 {
            device.local_rank = device_processes[0].local_rank.clone();
        }
    }
}

/// GPU use the sampler attributes to one service in its newest sample, see
/// [`latest_service_gpu_attribution`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ServiceGpuAttribution {
    /// GPU devices attributed to the service.
    pub gpu_count: u32,
    /// Mean utilization of those devices in percent; `None` when none of
    /// them reported a utilization reading.
    pub gpu_util_pct: Option<f64>,
}

/// Per-service GPU attribution of the newest GPU sample of `record`, keyed by
/// service name.
///
/// This is the per-device attribution `stats` reports, rolled up per service:
/// a device belongs to a service only when every process sampled on it
/// resolves to that service through the process cgroup, the captured step
/// map, and the step registry of `runtime_state`. A service without such a
/// device is absent and nothing is estimated: a job whose sampler recorded no
/// process rows, or whose rows cannot be attributed, yields an empty map.
///
/// Only a bounded tail of `gpu.jsonl` and `gpu_processes.jsonl` is read, so
/// the call is cheap enough for a surface that polls every tracked job.
#[must_use]
pub fn latest_service_gpu_attribution(
    record: &SubmissionRecord,
    runtime_state: &ServiceRuntimeStateFile,
) -> BTreeMap<String, ServiceGpuAttribution> {
    let context = GpuAttributionContext::from_runtime_state(&record.job_id, runtime_state);
    let metrics_dir = metrics_dir_for_record_bounded(record, None);
    match load_gpu_snapshot(&metrics_dir, Some(&context), TailReadBudget::Bounded) {
        Ok(Some(gpu)) => service_gpu_attribution(&gpu.gpus),
        _ => BTreeMap::new(),
    }
}

/// Reuse the already bounded GPU history from a fleet poll. Auxiliary
/// process and step files are read with independent hard byte limits.
pub(crate) fn latest_service_gpu_attribution_from_rows(
    record: &SubmissionRecord,
    runtime_state: &ServiceRuntimeStateFile,
    gpu_rows: &[GpuDeviceSampleRow],
) -> BTreeMap<String, ServiceGpuAttribution> {
    let context = GpuAttributionContext::from_runtime_state(&record.job_id, runtime_state);
    let metrics_dir = metrics_dir_for_record_bounded(record, None);
    match gpu_snapshot_from_rows(
        &metrics_dir,
        Some(&context),
        gpu_rows,
        TailReadBudget::Bounded,
    ) {
        Ok(Some(gpu)) => service_gpu_attribution(&gpu.gpus),
        _ => BTreeMap::new(),
    }
}

/// Rolls attributed device rows up per service.
fn service_gpu_attribution(devices: &[GpuDeviceSample]) -> BTreeMap<String, ServiceGpuAttribution> {
    let mut readings_by_service: BTreeMap<&str, Vec<Option<f64>>> = BTreeMap::new();
    for device in devices {
        if let Some(service) = device.service.as_deref().filter(|name| !name.is_empty()) {
            readings_by_service
                .entry(service)
                .or_default()
                .push(parse_utilization_pct(device.utilization_gpu.as_deref()));
        }
    }
    readings_by_service
        .into_iter()
        .map(|(service, readings)| {
            let utils: Vec<f64> = readings.iter().flatten().copied().collect();
            let attribution = ServiceGpuAttribution {
                gpu_count: readings.len() as u32,
                gpu_util_pct: (!utils.is_empty())
                    .then(|| utils.iter().sum::<f64>() / utils.len() as f64),
            };
            (service.to_string(), attribution)
        })
        .collect()
}

fn load_latest_gpu_devices(
    path: &Path,
    budget: TailReadBudget,
) -> Result<Option<(String, Vec<GpuDeviceSample>)>> {
    let lines = latest_ordered_jsonl_group(path, budget)?;
    let Some(first_line) = lines.first() else {
        return Ok(None);
    };
    let latest_sampled_at = first_line.sampled_at.clone();
    let mut devices = Vec::with_capacity(lines.len());

    for line in lines {
        let row: GpuDeviceSampleRow = serde_json::from_str(&line.text).context(format!(
            "failed to parse {} line {}",
            path.display(),
            line.number
        ))?;
        devices.push(gpu_device_from_row(row));
    }
    Ok(Some((latest_sampled_at, deduplicate_gpu_devices(devices))))
}

fn deduplicate_gpu_devices(devices: Vec<GpuDeviceSample>) -> Vec<GpuDeviceSample> {
    keep_last_row_per_key(devices, |device| {
        let identity = match (&device.uuid, &device.index) {
            (Some(uuid), _) => ("uuid", uuid.clone()),
            (None, Some(index)) => ("index", index.clone()),
            (None, None) => return None,
        };
        Some((device.node.clone(), device.device_kind.clone(), identity))
    })
}

/// Keeps the last row of each key, at the position of its first row; rows
/// without a key are all kept.
///
/// The sampler stamps rows to the second. Two ticks that fall into the same
/// second, typically the last periodic one and the final one at teardown,
/// therefore form a single timestamp group that holds every device and process
/// twice. Reporting them as they are would double the GPU count of a node.
fn keep_last_row_per_key<T, K: Ord>(rows: Vec<T>, key: impl Fn(&T) -> Option<K>) -> Vec<T> {
    let mut kept: Vec<T> = Vec::with_capacity(rows.len());
    let mut position_of: BTreeMap<K, usize> = BTreeMap::new();
    for row in rows {
        let Some(row_key) = key(&row) else {
            kept.push(row);
            continue;
        };
        match position_of.get(&row_key) {
            Some(&position) => kept[position] = row,
            None => {
                position_of.insert(row_key, kept.len());
                kept.push(row);
            }
        }
    }
    kept
}

fn gpu_device_from_row(row: GpuDeviceSampleRow) -> GpuDeviceSample {
    GpuDeviceSample {
        node: row.node,
        rank: row.rank,
        local_rank: row.local_rank,
        service: row.service,
        collector: row.collector,
        vendor: row.vendor,
        device_kind: row.device_kind,
        parent_uuid: row.parent_uuid,
        mig_gi_id: row.mig_gi_id,
        mig_ci_id: row.mig_ci_id,
        mig_profile: row.mig_profile,
        index: row.index,
        uuid: row.uuid,
        name: row.name,
        utilization_gpu: row.utilization_gpu,
        utilization_memory: row.utilization_memory,
        memory_used_mib: row.memory_used_mib,
        memory_total_mib: row.memory_total_mib,
        temperature_c: row.temperature_c,
        power_draw_w: row.power_draw_w,
        power_limit_w: row.power_limit_w,
    }
}

/// Parses a sampled GPU utilization reading such as `"88"`, `"88.0"`, or
/// `"88.5 %"`. Samplers differ in whether they emit integers, floats, or a
/// trailing percent sign; only finite, non-negative readings are accepted.
fn parse_utilization_pct(raw: Option<&str>) -> Option<f64> {
    let trimmed = raw?.trim();
    let number = trimmed.strip_suffix('%').unwrap_or(trimmed).trim();
    let value = number.parse::<f64>().ok()?;
    (value.is_finite() && value >= 0.0).then_some(value)
}

/// Per-node GPU summaries of one sampler tick's device rows, summarized the
/// way `stats` summarizes its newest tick (MIG slices counted once, power on
/// the physical board). `watch` reads its newest tick through this, so its
/// header and per-node rows agree with its telemetry panel.
pub(crate) fn summarize_gpu_rows(rows: Vec<GpuDeviceSampleRow>) -> Vec<GpuNodeSummary> {
    let devices = rows
        .into_iter()
        .map(gpu_device_from_row)
        .collect::<Vec<_>>();
    summarize_gpu_nodes(&devices)
}

fn summarize_gpu_nodes(devices: &[GpuDeviceSample]) -> Vec<GpuNodeSummary> {
    let mut grouped: BTreeMap<Option<String>, Vec<&GpuDeviceSample>> = BTreeMap::new();
    for device in devices {
        grouped.entry(device.node.clone()).or_default().push(device);
    }
    grouped
        .into_iter()
        .map(|(node, devices)| {
            let mig_parents: BTreeSet<&str> = devices
                .iter()
                .filter(|d| d.device_kind.as_deref() == Some("mig"))
                .filter_map(|d| d.parent_uuid.as_deref().filter(|s| !s.trim().is_empty()))
                .collect();
            let mig_parents_with_util: BTreeSet<&str> = devices
                .iter()
                .filter(|d| {
                    d.device_kind.as_deref() == Some("mig")
                        && parse_utilization_pct(d.utilization_gpu.as_deref()).is_some()
                })
                .filter_map(|d| d.parent_uuid.as_deref().filter(|s| !s.trim().is_empty()))
                .collect();
            let mig_parents_with_mem: BTreeSet<&str> = devices
                .iter()
                .filter(|d| {
                    d.device_kind.as_deref() == Some("mig")
                        && parse_u64(d.memory_used_mib.as_deref()).is_some()
                })
                .filter_map(|d| d.parent_uuid.as_deref().filter(|s| !s.trim().is_empty()))
                .collect();
            let mig_parents_with_mem_total: BTreeSet<&str> = devices
                .iter()
                .filter(|d| {
                    d.device_kind.as_deref() == Some("mig")
                        && parse_u64(d.memory_total_mib.as_deref()).is_some()
                })
                .filter_map(|d| d.parent_uuid.as_deref().filter(|s| !s.trim().is_empty()))
                .collect();
            let compute_devices: Vec<&GpuDeviceSample> = devices
                .iter()
                .copied()
                .filter(|d| {
                    !(d.device_kind.as_deref() != Some("mig")
                        && d.uuid
                            .as_deref()
                            .is_some_and(|uuid| mig_parents.contains(uuid)))
                })
                .collect();
            let physical_devices: Vec<&GpuDeviceSample> = devices
                .iter()
                .copied()
                .filter(|d| d.device_kind.as_deref() != Some("mig"))
                .collect();
            let gpu_count = compute_devices.len();
            let util_values = devices
                .iter()
                .copied()
                .filter(|d| {
                    !(d.device_kind.as_deref() != Some("mig")
                        && d.uuid
                            .as_deref()
                            .is_some_and(|uuid| mig_parents_with_util.contains(uuid)))
                })
                .filter_map(|device| parse_utilization_pct(device.utilization_gpu.as_deref()))
                .collect::<Vec<_>>();
            let avg_utilization_gpu = (!util_values.is_empty())
                .then(|| util_values.iter().sum::<f64>() / util_values.len() as f64);
            let memory_used_mib = sum_optional_stats(
                devices
                    .iter()
                    .copied()
                    .filter(|d| {
                        !(d.device_kind.as_deref() != Some("mig")
                            && d.uuid
                                .as_deref()
                                .is_some_and(|uuid| mig_parents_with_mem.contains(uuid)))
                    })
                    .map(|device| device.memory_used_mib.as_deref()),
            );
            let memory_total_mib = sum_optional_stats(
                devices
                    .iter()
                    .copied()
                    .filter(|d| {
                        !(d.device_kind.as_deref() != Some("mig")
                            && d.uuid
                                .as_deref()
                                .is_some_and(|uuid| mig_parents_with_mem_total.contains(uuid)))
                    })
                    .map(|device| device.memory_total_mib.as_deref()),
            );
            let power_draw_w = sum_optional_f64_stats(
                physical_devices
                    .iter()
                    .map(|device| device.power_draw_w.as_deref()),
            );
            let power_limit_w = sum_optional_f64_stats(
                physical_devices
                    .iter()
                    .map(|device| device.power_limit_w.as_deref()),
            );
            GpuNodeSummary {
                node,
                gpu_count,
                avg_utilization_gpu,
                memory_used_mib,
                memory_total_mib,
                power_draw_w,
                power_limit_w,
            }
        })
        .collect()
}

fn sum_optional_stats<'a>(values: impl Iterator<Item = Option<&'a str>>) -> Option<u64> {
    let parsed = values.filter_map(parse_u64).collect::<Vec<_>>();
    (!parsed.is_empty()).then(|| parsed.iter().sum())
}

fn sum_optional_f64_stats<'a>(values: impl Iterator<Item = Option<&'a str>>) -> Option<f64> {
    let parsed = values.filter_map(parse_f64).collect::<Vec<_>>();
    (!parsed.is_empty()).then(|| parsed.iter().sum())
}

fn load_gpu_processes_for_timestamp(
    path: &Path,
    sampled_at: &str,
    attribution: Option<&GpuAttributionContext>,
    step_names: &BTreeMap<String, String>,
    budget: TailReadBudget,
) -> Result<Vec<GpuProcessSample>> {
    let lines = ordered_jsonl_group_for_timestamp(path, sampled_at, budget)?;
    let mut processes = Vec::with_capacity(lines.len());

    for line in lines {
        let row: GpuProcessSampleRow = serde_json::from_str(&line.text).context(format!(
            "failed to parse {} line {}",
            path.display(),
            line.number
        ))?;
        let resolved = attribution
            .and_then(|context| context.resolve_service(step_names, row.cgroup.as_deref()));
        let (service, distributed) = match &resolved {
            Some((service, distributed)) => (Some(service.clone()), *distributed),
            None => (row.service, false),
        };
        // rank/local_rank are surfaced only for distributed services, where a
        // Slurm task rank is meaningful; single-task services stay null.
        let rank = if distributed {
            row.slurm_procid.filter(|value| !value.trim().is_empty())
        } else {
            row.rank
        };
        let local_rank = if distributed {
            row.slurm_localid.filter(|value| !value.trim().is_empty())
        } else {
            row.local_rank
        };
        processes.push(GpuProcessSample {
            node: row.node,
            rank,
            local_rank,
            service,
            collector: row.collector,
            gpu_uuid: row.gpu_uuid,
            pid: row.pid,
            process_name: row.process_name,
            used_memory_mib: row.used_memory_mib,
        });
    }

    Ok(keep_last_row_per_key(processes, |process| {
        let pid = process.pid.clone()?;
        Some((process.node.clone(), process.gpu_uuid.clone(), pid))
    }))
}

fn slurm_snapshot_from_rows(rows: &[SlurmSampleRow]) -> Result<Option<SlurmSamplerSnapshot>> {
    let Some(latest) = rows.last() else {
        return Ok(None);
    };
    let count = rows
        .iter()
        .rev()
        .take_while(|row| row.sampled_at == latest.sampled_at)
        .count();
    let steps = rows[rows.len() - count..]
        .iter()
        .cloned()
        .map(step_from_slurm_sample_row)
        .collect::<Result<Vec<_>>>()?;
    Ok(Some(SlurmSamplerSnapshot {
        sampled_at: latest.sampled_at.clone(),
        steps: keep_last_row_per_key(steps, |step| Some(step.step_id.clone())),
    }))
}

fn load_slurm_sampler_snapshot(
    metrics_dir: &Path,
    budget: TailReadBudget,
) -> Result<Option<SlurmSamplerSnapshot>> {
    let path = metrics_dir.join("slurm.jsonl");
    let lines = latest_ordered_jsonl_group(&path, budget)?;
    let Some(first_line) = lines.first() else {
        return Ok(None);
    };
    let latest_sampled_at = first_line.sampled_at.clone();
    let mut steps = Vec::with_capacity(lines.len());

    for line in lines {
        let row: SlurmSampleRow = serde_json::from_str(&line.text).context(format!(
            "failed to parse {} line {}",
            path.display(),
            line.number
        ))?;
        let step = step_from_slurm_sample_row(row).context(format!(
            "failed to parse {} line {}",
            path.display(),
            line.number
        ))?;
        steps.push(step);
    }

    Ok(Some(SlurmSamplerSnapshot {
        sampled_at: latest_sampled_at,
        steps: keep_last_row_per_key(steps, |step| Some(step.step_id.clone())),
    }))
}

pub(crate) fn probe_step_stats(job_id: &str, binary: &str) -> Result<Vec<StepStats>> {
    let mut command = Command::new(binary);
    command.args([
        "--allsteps",
        "--jobs",
        job_id,
        "--parsable2",
        "--noconvert",
        // AllocTRES is a sacct (allocation) field that sstat rejects
        // ("Invalid field requested"); sstat reports live step usage only.
        // Allocation is sourced from accounting/the plan instead.
        "--format=JobID,NTasks,AveCPU,AveRSS,MaxRSS,TRESUsageInAve",
    ]);
    let output = run_scheduler_command(&mut command, "sstat", binary)
        .map_err(SchedulerCommandError::into_anyhow)
        .with_context(|| format!("failed to execute '{binary}'"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        if detail.is_empty() {
            bail!("sstat failed for job {job_id}");
        }
        bail!("sstat failed for job {job_id}: {detail}");
    }

    parse_sstat_output(job_id, &String::from_utf8_lossy(&output.stdout))
}

pub(crate) fn parse_sstat_output(job_id: &str, stdout: &str) -> Result<Vec<StepStats>> {
    let mut steps = Vec::new();

    for (index, raw_line) in stdout.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }

        let fields = line.split('|').map(str::trim).collect::<Vec<_>>();
        if fields
            .first()
            .is_some_and(|field| field.eq_ignore_ascii_case("JobID"))
        {
            continue;
        }
        if fields.len() != 6 {
            bail!(
                "malformed sstat output on line {}: expected 6 fields, found {}",
                index + 1,
                fields.len()
            );
        }

        let step_id = fields[0];
        if !is_numbered_step(job_id, step_id) {
            continue;
        }

        // sstat reports live step usage only; allocation (AllocTRES) is a sacct
        // field, so alloc_tres / gpu_count are left empty here and resolved from
        // accounting downstream.
        let usage_tres_in_ave_map = parse_tres_map(fields[5]).context(format!(
            "failed to parse TRESUsageInAve for step '{step_id}'"
        ))?;
        steps.push(StepStats {
            step_id: step_id.to_string(),
            ntasks: fields[1].to_string(),
            ave_cpu: fields[2].to_string(),
            ave_rss: fields[3].to_string(),
            max_rss: fields[4].to_string(),
            alloc_tres: String::new(),
            tres_usage_in_ave: fields[5].to_string(),
            gpu_count: None,
            gpu_util: find_tres_value(&usage_tres_in_ave_map, "gres/gpuutil"),
            gpu_mem: find_tres_value(&usage_tres_in_ave_map, "gres/gpumem"),
            alloc_tres_map: BTreeMap::new(),
            usage_tres_in_ave_map,
        });
    }

    Ok(steps)
}

fn is_numbered_step(job_id: &str, step_id: &str) -> bool {
    let Some(suffix) = step_id
        .strip_prefix(job_id)
        .and_then(|rest| rest.strip_prefix('.'))
    else {
        return false;
    };
    !suffix.is_empty() && suffix.chars().all(|ch| ch.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watch_stats_reuse_state_and_one_bounded_read_of_each_sampler_file() {
        let tmp = tempfile::tempdir().unwrap();
        let mut record = super::super::record::tracked_record(
            &tmp.path().join("compose.yaml"),
            "123",
            0,
            "main",
        );
        record.backend = SubmissionBackend::Local;
        let root = crate::job::runtime_job_root_for_record(&record);
        let metrics = root.join("metrics");
        fs::create_dir_all(&metrics).unwrap();
        let state = root.join("state.json");
        fs::write(
            &state,
            r#"{"attempt":2,"job_status":"RUNNING","services":[]}"#,
        )
        .unwrap();
        let observation = JobObservation::for_polling(&record, 1_765_100_005);
        fs::write(
            &state,
            r#"{"attempt":3,"job_status":"RUNNING","services":[]}"#,
        )
        .unwrap();
        fs::write(
            metrics.join("meta.json"),
            r#"{"interval_seconds":5,"collectors":[
            {"name":"slurm","enabled":true,"available":true},
            {"name":"cpu","enabled":true,"available":true},
            {"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .unwrap();
        for (file, row) in [
            (
                "gpu.jsonl",
                r#"{"sampled_at":"2025-12-07T09:33:25Z","node":"n0","index":"0","uuid":"gpu-a","utilization_gpu":"80"}"#,
            ),
            (
                "cpu.jsonl",
                r#"{"sampled_at":"2025-12-07T09:33:25Z","node":"n0","cpu_util_pct":71.0}"#,
            ),
            (
                "coverage.jsonl",
                r#"{"ts":1765100005,"collector":"gpu","scope":"allocation","observed_nodes":1,"expected_nodes":1,"degraded":false}"#,
            ),
            (
                "slurm.jsonl",
                r#"{"sampled_at":"2025-12-07T09:33:25Z","step_id":"123.0","ntasks":"1"}"#,
            ),
        ] {
            let mut rows = vec![0xff, b'\n'];
            rows.extend_from_slice(row.as_bytes());
            rows.extend_from_slice(b"\n{\"truncated\":");
            fs::write(metrics.join(file), rows).unwrap();
        }
        super::super::polling::take_reads();
        crate::job::telemetry_io::take();
        let scheduler = build_local_scheduler_status(observation.runtime_state());
        let snapshot =
            live_stats_from_observation(&record, &StatsOptions::default(), scheduler, &observation)
                .unwrap();
        assert_eq!(snapshot.attempt, Some(2));
        let sampler = snapshot.sampler.unwrap();
        assert_eq!(sampler.gpu.unwrap().gpus.len(), 1);
        assert_eq!(sampler.cpu.unwrap().summary.mean_util_pct, Some(71.0));
        assert_eq!(snapshot.steps[0].step_id, "123.0");
        assert!(crate::job::telemetry_io::take().opened.is_empty());
        let reads = super::super::polling::take_reads();
        for file in [
            "meta.json",
            "gpu.jsonl",
            "cpu.jsonl",
            "coverage.jsonl",
            "slurm.jsonl",
        ] {
            let path = metrics.join(file);
            assert_eq!(reads[&path], (1, fs::metadata(path).unwrap().len()));
        }
    }

    #[test]
    fn sampler_helpers_cover_latest_rows_and_missing_files() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = load_sampler_snapshot(&tmpdir.path().join("missing"), None);
        assert!(missing.sampler.is_none());
        assert!(missing.notes.is_empty());

        let metrics_dir = tmpdir.path().join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "interval_seconds": 5,
                "collectors": [
                    {"name": "gpu", "enabled": true, "available": true, "note": "nvidia-smi", "last_sampled_at": "2026-04-10T10:00:00Z"},
                    {"name": "slurm", "enabled": true, "available": true, "note": null, "last_sampled_at": "2026-04-10T10:00:00Z"}
                ]
            }))
            .expect("meta json"),
        )
        .expect("write meta");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "\n",
                "{\"sampled_at\":\"2026-04-10T09:59:00Z\",\"index\":\"0\",\"uuid\":\"gpu-old\",\"name\":\"A100\",\"utilization_gpu\":\"10\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"index\":\"0\",\"uuid\":\"gpu-new-0\",\"name\":\"A100\",\"utilization_gpu\":\"80\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"index\":\"1\",\"uuid\":\"gpu-new-1\",\"name\":\"A100\",\"utilization_gpu\":\"75\"}\n"
            ),
        )
        .expect("write gpu");
        fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T09:59:00Z\",\"gpu_uuid\":\"gpu-old\",\"pid\":\"1\",\"process_name\":\"old\",\"used_memory_mib\":\"64\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"gpu_uuid\":\"gpu-new-0\",\"pid\":\"42\",\"process_name\":\"python\",\"used_memory_mib\":\"512\"}\n"
            ),
        )
        .expect("write gpu processes");
        fs::write(
            metrics_dir.join("slurm.jsonl"),
            concat!(
                "\n",
                "{\"sampled_at\":\"2026-04-10T09:59:00Z\",\"step_id\":\"123.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:01\",\"alloc_tres\":\"cpu=1\",\"tres_usage_in_ave\":\"cpu=00:00:01\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"123.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:02\",\"alloc_tres\":\"cpu=1,gres/gpu:tesla=2\",\"tres_usage_in_ave\":\"cpu=00:00:02,gres/gpuutil:tesla=80\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"123.1\",\"ntasks\":\"2\",\"ave_cpu\":\"00:00:03\",\"alloc_tres\":\"cpu=2\",\"tres_usage_in_ave\":\"cpu=00:00:03\"}\n"
            ),
        )
        .expect("write slurm");

        let loaded = load_sampler_snapshot(&metrics_dir, None);
        let sampler = loaded.sampler.expect("sampler");
        assert_eq!(sampler.interval_seconds, 5);
        assert!(loaded.notes.iter().any(|note| note.contains("nvidia-smi")));
        let gpu = sampler.gpu.expect("gpu snapshot");
        assert_eq!(gpu.sampled_at, "2026-04-10T10:00:00Z");
        assert_eq!(gpu.gpus.len(), 2);
        assert_eq!(gpu.gpus[0].node, None);
        assert_eq!(gpu.nodes.len(), 1);
        assert_eq!(gpu.nodes[0].node, None);
        assert_eq!(gpu.nodes[0].gpu_count, 2);
        assert_eq!(gpu.nodes[0].avg_utilization_gpu, Some(77.5));
        assert_eq!(gpu.processes.len(), 1);
        let slurm = sampler.slurm.expect("slurm snapshot");
        assert_eq!(slurm.sampled_at, "2026-04-10T10:00:00Z");
        assert_eq!(slurm.steps.len(), 2);
    }

    #[test]
    fn cgroup_step_parser_covers_v1_v2_and_unrecognized_layouts() {
        // cgroup v2 (unified): slurmstepd scope layout.
        assert_eq!(
            parse_cgroup_step("0::/system.slice/slurmstepd.scope/job_123/step_7/user/task_0"),
            Some(("123".to_string(), "7".to_string()))
        );
        // cgroup v1: multiple controller lines condensed with ';' by the
        // sampler; only the slurm hierarchy carries the job/step path.
        assert_eq!(
            parse_cgroup_step(concat!(
                "12:pids:/user.slice;",
                "11:cpuset:/;",
                "10:devices:/slurm/uid_1000/job_456/step_2/task_3;",
                "1:name=systemd:/system.slice/slurmd.service"
            )),
            Some(("456".to_string(), "2".to_string()))
        );
        // Special step names (batch/extern) parse but never resolve to a
        // service because squeue step ids for them are non-numeric too.
        assert_eq!(
            parse_cgroup_step("0::/system.slice/slurmstepd.scope/job_123/step_extern"),
            Some(("123".to_string(), "extern".to_string()))
        );
        // Unrecognized layouts (non-cgroup proctrack, plain host cgroups,
        // malformed captures) must return None -> fields stay null.
        assert_eq!(parse_cgroup_step("0::/user.slice/user-1000.slice"), None);
        assert_eq!(parse_cgroup_step("0::/system.slice/job_abc/step_1"), None);
        assert_eq!(parse_cgroup_step("garbage-without-colons"), None);
        assert_eq!(parse_cgroup_step(""), None);
        // job_ with no following step_ component.
        assert_eq!(
            parse_cgroup_step("0::/system.slice/slurmstepd.scope/job_123"),
            None
        );
    }

    #[test]
    fn gpu_attribution_resolver_maps_steps_to_services_and_nulls_the_rest() {
        let context = GpuAttributionContext::new(
            "123",
            &[
                ("hpc-compose:trainer", "trainer", true),
                ("hpc-compose:sidecar", "sidecar", false),
            ],
        );
        let mut step_names = BTreeMap::new();
        step_names.insert("123.0".to_string(), "hpc-compose:trainer".to_string());
        step_names.insert("123.1".to_string(), "hpc-compose:sidecar".to_string());
        // The sampler's own srun fanout steps carry the launched command as
        // their step name; falling through to null is intended.
        step_names.insert("123.2".to_string(), "bash".to_string());
        step_names.insert("123.batch".to_string(), "hpc-job".to_string());

        let cgroup_for_step = |step: &str| {
            format!("0::/system.slice/slurmstepd.scope/job_123/step_{step}/user/task_0")
        };
        assert_eq!(
            context.resolve_service(&step_names, Some(&cgroup_for_step("0"))),
            Some(("trainer".to_string(), true))
        );
        assert_eq!(
            context.resolve_service(&step_names, Some(&cgroup_for_step("1"))),
            Some(("sidecar".to_string(), false))
        );
        // Sampler fanout / non-hpc-compose step -> null (intended).
        assert_eq!(
            context.resolve_service(&step_names, Some(&cgroup_for_step("2"))),
            None
        );
        // Step missing from the captured map -> null.
        assert_eq!(
            context.resolve_service(&step_names, Some(&cgroup_for_step("9"))),
            None
        );
        // Foreign job's process visible on a shared node -> null.
        assert_eq!(
            context.resolve_service(
                &step_names,
                Some("0::/system.slice/slurmstepd.scope/job_999/step_0")
            ),
            None
        );
        // No cgroup capture -> null.
        assert_eq!(context.resolve_service(&step_names, None), None);
    }

    #[test]
    fn step_map_loader_is_lenient_and_last_row_wins() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = tmpdir.path().join("steps.jsonl");
        assert!(load_step_map(&path).is_empty());
        fs::write(
            &path,
            concat!(
                "{\"sampled_at\":\"t\",\"step_id\":\"123.0\",\"step_name\":\"hpc-compose:a\"}\n",
                "not-json torn tail line\n",
                "{\"sampled_at\":\"t\",\"step_id\":null,\"step_name\":\"orphan\"}\n",
                "{\"sampled_at\":\"t\",\"step_id\":\"123.0\",\"step_name\":\"hpc-compose:b\"}\n"
            ),
        )
        .expect("write steps");
        let map = load_step_map(&path);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("123.0").map(String::as_str), Some("hpc-compose:b"));
    }

    #[test]
    fn device_inheritance_requires_a_single_unanimous_service_per_uuid() {
        fn device(uuid: &str) -> GpuDeviceSample {
            GpuDeviceSample {
                node: Some("node01".to_string()),
                rank: None,
                local_rank: None,
                service: None,
                collector: None,
                vendor: None,
                device_kind: None,
                parent_uuid: None,
                mig_gi_id: None,
                mig_ci_id: None,
                mig_profile: None,
                index: Some("0".to_string()),
                uuid: Some(uuid.to_string()),
                name: None,
                utilization_gpu: None,
                utilization_memory: None,
                memory_used_mib: None,
                memory_total_mib: None,
                temperature_c: None,
                power_draw_w: None,
                power_limit_w: None,
            }
        }
        fn process(uuid: &str, service: Option<&str>, rank: Option<&str>) -> GpuProcessSample {
            GpuProcessSample {
                node: Some("node01".to_string()),
                rank: rank.map(str::to_string),
                local_rank: rank.map(str::to_string),
                service: service.map(str::to_string),
                collector: None,
                gpu_uuid: Some(uuid.to_string()),
                pid: Some("1".to_string()),
                process_name: Some("python".to_string()),
                used_memory_mib: None,
            }
        }

        let mut devices = vec![
            device("gpu-clean"),      // one attributed process -> inherits
            device("gpu-shared"),     // two services -> stays null
            device("gpu-mixed"),      // attributed + unattributed -> stays null
            device("gpu-idle"),       // no processes -> stays null
            device("gpu-multi-rank"), // one service, two ranks -> service only
        ];
        let processes = vec![
            process("gpu-clean", Some("trainer"), Some("3")),
            process("gpu-shared", Some("trainer"), None),
            process("gpu-shared", Some("sidecar"), None),
            process("gpu-mixed", Some("trainer"), None),
            process("gpu-mixed", None, None),
            process("gpu-multi-rank", Some("trainer"), Some("0")),
            process("gpu-multi-rank", Some("trainer"), Some("1")),
        ];
        inherit_device_attribution(&mut devices, &processes);
        assert_eq!(devices[0].service.as_deref(), Some("trainer"));
        assert_eq!(devices[0].rank.as_deref(), Some("3"));
        assert_eq!(devices[0].local_rank.as_deref(), Some("3"));
        assert_eq!(devices[1].service, None);
        assert_eq!(devices[2].service, None);
        assert_eq!(devices[3].service, None);
        assert_eq!(devices[4].service.as_deref(), Some("trainer"));
        assert_eq!(devices[4].rank, None);
        assert_eq!(devices[4].local_rank, None);
    }

    #[test]
    fn sampler_snapshot_attributes_gpu_rows_through_step_ids() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let metrics_dir = tmpdir.path().join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "interval_seconds": 5,
                "collectors": [
                    {"name": "gpu", "enabled": true, "available": true, "note": null, "last_sampled_at": "2026-04-10T10:00:00Z"}
                ]
            }))
            .expect("meta json"),
        )
        .expect("write meta");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"index\":\"0\",\"uuid\":\"gpu-a\",\"name\":\"A100\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"index\":\"1\",\"uuid\":\"gpu-b\",\"name\":\"A100\"}\n"
            ),
        )
        .expect("write gpu");
        // gpu-a is used by the distributed trainer step (cgroup v2); gpu-b is
        // shared with a process whose cgroup capture failed -> stays null.
        fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"gpu_uuid\":\"gpu-a\",\"pid\":\"42\",\"process_name\":\"python\",\"used_memory_mib\":\"512\",\"cgroup\":\"0::/system.slice/slurmstepd.scope/job_123/step_0/user/task_1\",\"slurm_procid\":\"1\",\"slurm_localid\":\"1\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"gpu_uuid\":\"gpu-b\",\"pid\":\"43\",\"process_name\":\"python\",\"used_memory_mib\":\"256\",\"cgroup\":\"0::/system.slice/slurmstepd.scope/job_123/step_1/user/task_0\",\"slurm_procid\":\"0\",\"slurm_localid\":\"0\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"gpu_uuid\":\"gpu-b\",\"pid\":\"44\",\"process_name\":\"mystery\",\"used_memory_mib\":\"64\"}\n"
            ),
        )
        .expect("write gpu processes");
        fs::write(
            metrics_dir.join("steps.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"123.0\",\"step_name\":\"hpc-compose:trainer\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"123.1\",\"step_name\":\"hpc-compose:sidecar\"}\n"
            ),
        )
        .expect("write steps");

        let context = GpuAttributionContext::new(
            "123",
            &[
                ("hpc-compose:trainer", "trainer", true),
                ("hpc-compose:sidecar", "sidecar", false),
            ],
        );
        let loaded = load_sampler_snapshot(&metrics_dir, Some(&context));
        let gpu = loaded.sampler.expect("sampler").gpu.expect("gpu snapshot");

        let trainer_proc = &gpu.processes[0];
        assert_eq!(trainer_proc.service.as_deref(), Some("trainer"));
        // Distributed service -> rank/local_rank surfaced from the live
        // SLURM_PROCID/SLURM_LOCALID environment capture.
        assert_eq!(trainer_proc.rank.as_deref(), Some("1"));
        assert_eq!(trainer_proc.local_rank.as_deref(), Some("1"));
        let sidecar_proc = &gpu.processes[1];
        assert_eq!(sidecar_proc.service.as_deref(), Some("sidecar"));
        // Non-distributed service -> rank stays null even though captured.
        assert_eq!(sidecar_proc.rank, None);
        assert_eq!(sidecar_proc.local_rank, None);
        // No cgroup capture -> null.
        assert_eq!(gpu.processes[2].service, None);

        // Device inheritance: gpu-a is unanimous, gpu-b has an unattributed
        // co-tenant so it stays null (never guess).
        assert_eq!(gpu.gpus[0].service.as_deref(), Some("trainer"));
        assert_eq!(gpu.gpus[0].rank.as_deref(), Some("1"));
        assert_eq!(gpu.gpus[1].service, None);

        // Without attribution inputs everything stays null (legacy behavior).
        let unattributed = load_sampler_snapshot(&metrics_dir, None);
        let gpu = unattributed
            .sampler
            .expect("sampler")
            .gpu
            .expect("gpu snapshot");
        assert!(
            gpu.processes
                .iter()
                .all(|process| process.service.is_none())
        );
        assert!(gpu.gpus.iter().all(|device| device.service.is_none()));
    }

    #[test]
    fn latest_service_gpu_attribution_rolls_up_only_what_the_sampler_measured() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path();
        let metrics_dir = root.join(".hpc-compose").join("123").join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "backend": "slurm",
            "kind": "main",
            "job_id": "123",
            "submitted_at": 1,
            "compose_file": root.join("compose.yaml"),
            "submit_dir": root,
            "script_path": root.join("job.sbatch"),
            "cache_dir": root.join("cache"),
            "batch_log": root.join("batch.out"),
            "service_logs": {}
        }))
        .expect("record");
        assert_eq!(metrics_dir_for_record_bounded(&record, None), metrics_dir);
        let state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
            "services": [
                {"service_name": "trainer", "step_name": "hpc-compose:trainer"},
                {"service_name": "sidecar", "step_name": "hpc-compose:sidecar"},
                {"service_name": "prep", "step_name": "hpc-compose:prep"}
            ]
        }))
        .expect("runtime state");

        let device = |at: &str, uuid: &str, util: Option<&str>| {
            let row = serde_json::json!({
                "sampled_at": at, "node": "node01", "device_kind": "physical",
                "uuid": uuid, "utilization_gpu": util, "service": null
            });
            format!("{row}\n")
        };
        let old = "2026-04-10T10:00:00Z";
        let new = "2026-04-10T10:00:05Z";
        let gpu_rows = [
            // Only the newest sample counts.
            device(old, "gpu-a", Some("5")),
            device(old, "gpu-b", Some("5")),
            device(new, "gpu-a", Some("90")),
            device(new, "gpu-b", Some("70 %")),
            device(new, "gpu-c", Some("40")),
            device(new, "gpu-d", None),
            device(new, "gpu-e", Some("33")),
        ]
        .concat();
        fs::write(metrics_dir.join("gpu.jsonl"), &gpu_rows).expect("write gpu");
        let process = |uuid: &str, pid: u32, step: Option<u32>| {
            let row = serde_json::json!({
                "sampled_at": new, "node": "node01", "gpu_uuid": uuid, "pid": pid.to_string(),
                "cgroup": step.map(|step| {
                    format!("0::/system.slice/slurmstepd.scope/job_123/step_{step}/user/task_0")
                })
            });
            format!("{row}\n")
        };
        let process_rows = [
            process("gpu-a", 42, Some(0)),
            process("gpu-b", 43, Some(0)),
            // gpu-c is shared with a process of unknown origin: it stays
            // unattributed, never guessed.
            process("gpu-c", 44, Some(1)),
            process("gpu-c", 45, None),
            // gpu-d belongs to the sidecar but reported no utilization.
            process("gpu-d", 46, Some(1)),
            // gpu-e has no process row at all.
        ]
        .concat();
        fs::write(metrics_dir.join("gpu_processes.jsonl"), &process_rows).expect("write processes");
        let steps = concat!(
            "{\"step_id\":\"123.0\",\"step_name\":\"hpc-compose:trainer\"}\n",
            "{\"step_id\":\"123.1\",\"step_name\":\"hpc-compose:sidecar\"}\n"
        );
        fs::write(metrics_dir.join("steps.jsonl"), steps).expect("write steps");

        let attribution = latest_service_gpu_attribution(&record, &state);
        assert_eq!(
            attribution,
            BTreeMap::from([
                (
                    "sidecar".to_string(),
                    ServiceGpuAttribution {
                        gpu_count: 1,
                        gpu_util_pct: None
                    }
                ),
                (
                    "trainer".to_string(),
                    ServiceGpuAttribution {
                        gpu_count: 2,
                        gpu_util_pct: Some(80.0)
                    }
                ),
            ]),
            "a service without an attributed device (prep) is absent"
        );

        // The same rollup `stats` reports per device, behind megabytes of
        // older samples that a bounded read never touches.
        let mut long_history = device(old, "gpu-a", Some("5")).repeat(20_000);
        assert!(long_history.len() as u64 > 8 * JSONL_TAIL_CHUNK_SIZE);
        long_history.push_str(&gpu_rows);
        fs::write(metrics_dir.join("gpu.jsonl"), long_history).expect("write long gpu");
        assert_eq!(latest_service_gpu_attribution(&record, &state), attribution);

        // Without the step map no process resolves to a service.
        fs::remove_file(metrics_dir.join("steps.jsonl")).expect("remove steps");
        assert!(latest_service_gpu_attribution(&record, &state).is_empty());
        fs::write(metrics_dir.join("steps.jsonl"), steps).expect("write steps");
        // Without process rows there is nothing to attribute.
        fs::remove_file(metrics_dir.join("gpu_processes.jsonl")).expect("remove processes");
        assert!(latest_service_gpu_attribution(&record, &state).is_empty());
        // Without GPU samples there is nothing at all.
        fs::remove_file(metrics_dir.join("gpu.jsonl")).expect("remove gpu");
        assert!(latest_service_gpu_attribution(&record, &state).is_empty());
    }

    #[test]
    fn bounded_tail_reads_report_an_oversized_group_as_absent_instead_of_cut() {
        use std::fmt::Write as _;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = tmpdir.path().join("gpu.jsonl");
        let mut rows = String::new();
        for index in 0..10 {
            writeln!(
                rows,
                r#"{{"sampled_at":"2026-04-10T09:59:00Z","index":"{index}","uuid":"gpu-old-{index}"}}"#
            )
            .expect("write old row");
        }
        // One timestamp group larger than the whole bounded budget.
        let budget_bytes = JSONL_BOUNDED_TAIL_CHUNKS as u64 * JSONL_TAIL_CHUNK_SIZE;
        let mut group_rows = 0;
        while (rows.len() as u64) < budget_bytes + JSONL_TAIL_CHUNK_SIZE {
            writeln!(
                rows,
                r#"{{"sampled_at":"2026-04-10T10:00:00Z","index":"{group_rows}","uuid":"gpu-new-{group_rows}"}}"#
            )
            .expect("write new row");
            group_rows += 1;
        }
        fs::write(&path, &rows).expect("write gpu");

        let whole = latest_ordered_jsonl_group(&path, TailReadBudget::WholeFile).expect("whole");
        assert_eq!(whole.len(), group_rows);
        assert_eq!(whole[0].number, 11, "numbered from the start of the file");
        let bounded = latest_ordered_jsonl_group(&path, TailReadBudget::Bounded).expect("bounded");
        assert!(bounded.is_empty(), "a group that does not fit is not cut");

        // A group that fits is returned whole, numbered from the tail start.
        writeln!(
            rows,
            r#"{{"sampled_at":"2026-04-10T10:00:05Z","index":"0","uuid":"gpu-new-0"}}"#
        )
        .expect("write newest row");
        fs::write(&path, &rows).expect("write gpu");
        let bounded = latest_ordered_jsonl_group(&path, TailReadBudget::Bounded).expect("bounded");
        assert_eq!(bounded.len(), 1);
        assert_eq!(bounded[0].sampled_at, "2026-04-10T10:00:05Z");
        assert!(bounded[0].number < group_rows);

        // A timestamp whose group lies before the budget is not searched for
        // beyond it.
        let missing = ordered_jsonl_group_for_timestamp(
            &path,
            "2026-04-10T09:59:00Z",
            TailReadBudget::Bounded,
        )
        .expect("bounded lookup");
        assert!(missing.is_empty());
        let found = ordered_jsonl_group_for_timestamp(
            &path,
            "2026-04-10T09:59:00Z",
            TailReadBudget::WholeFile,
        )
        .expect("whole lookup");
        assert_eq!(found.len(), 10);
    }

    #[test]
    fn sampled_devices_do_not_supply_missing_step_allocations() {
        let temp = tempfile::tempdir().expect("tempdir");
        let record = super::super::record::tracked_record(
            &temp.path().join("compose.yaml"),
            "123",
            0,
            "main",
        );
        let metrics = crate::job::runtime_job_root_for_record(&record).join("metrics");
        fs::create_dir_all(&metrics).unwrap();
        fs::write(
            metrics.join("meta.json"),
            r#"{"interval_seconds":5,"collectors":[
                {"name":"slurm","enabled":true,"available":true},
                {"name":"gpu","enabled":true,"available":true}
            ]}"#,
        )
        .unwrap();
        fs::write(metrics.join("gpu.jsonl"),
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"gpu-a","utilization_gpu":"80"}"#).unwrap();
        fs::write(metrics.join("slurm.jsonl"),
            r#"{"sampled_at":"2026-04-10T10:00:00Z","step_id":"123.0","alloc_tres":"cpu=1,gres/gpu=1"}
{"sampled_at":"2026-04-10T10:00:00Z","step_id":"123.1","alloc_tres":"cpu=2"}
"#).unwrap();
        let stats = build_stats_snapshot_from_record_bounded(
            record,
            &StatsOptions::default(),
            true,
            Some(temp.path()),
        )
        .unwrap();
        assert_eq!(stats.sampler.unwrap().gpu.unwrap().gpus.len(), 1);
        assert_eq!(stats.steps.len(), 2);
        assert_eq!(stats.steps[0].gpu_count.as_deref(), Some("1"));
        assert_eq!(stats.steps[1].gpu_count, None);
    }

    /// Two sampler ticks in the same second share one `sampled_at`. These are
    /// the rows the local dev cluster recorded for a two-GPU node whose last
    /// periodic tick and final tick both carried 19:02:09.
    #[test]
    fn gpu_snapshot_counts_each_device_once_when_two_ticks_share_a_second() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let metrics_dir = tmpdir.path();
        let device_row = |sampled_at: &str, index: u32, utilization: u32, memory: u32| {
            format!(
                r#"{{"sampled_at":"{sampled_at}","node":"node2","collector":"nvidia-smi","vendor":"nvidia","device_kind":"physical","index":"{index}","uuid":"GPU-SIMULATED-node2-{index}","name":"hpc-compose simulated GPU","utilization_gpu":"{utilization}","memory_used_mib":"{memory}","memory_total_mib":"16384"}}"#
            )
        };
        let gpu_rows = [
            device_row("2026-12-08T19:02:07Z", 0, 85, 6144),
            device_row("2026-12-08T19:02:07Z", 1, 0, 0),
            device_row("2026-12-08T19:02:09Z", 0, 85, 6144),
            device_row("2026-12-08T19:02:09Z", 1, 0, 0),
            device_row("2026-12-08T19:02:09Z", 0, 0, 0),
            device_row("2026-12-08T19:02:09Z", 1, 0, 0),
        ]
        .join("\n");
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_rows + "\n").expect("write gpu");
        let process_row = |memory: u32| {
            format!(
                r#"{{"sampled_at":"2026-12-08T19:02:09Z","node":"node2","collector":"nvidia-smi","gpu_uuid":"GPU-SIMULATED-node2-0","pid":"544","process_name":"/usr/bin/dash","used_memory_mib":"{memory}"}}"#
            )
        };
        fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            format!("{}\n{}\n", process_row(6144), process_row(4096)),
        )
        .expect("write gpu processes");

        let snapshot = load_gpu_snapshot(metrics_dir, None, TailReadBudget::WholeFile)
            .expect("gpu snapshot")
            .expect("rows");

        assert_eq!(snapshot.sampled_at, "2026-12-08T19:02:09Z");
        let devices = snapshot
            .gpus
            .iter()
            .map(|device| (device.index.as_deref(), device.utilization_gpu.as_deref()))
            .collect::<Vec<_>>();
        assert_eq!(
            devices,
            [(Some("0"), Some("0")), (Some("1"), Some("0"))],
            "each device once, with the values of the later tick"
        );
        assert_eq!(snapshot.nodes.len(), 1);
        assert_eq!(snapshot.nodes[0].gpu_count, 2);
        assert_eq!(snapshot.nodes[0].memory_total_mib, Some(32768));
        assert_eq!(snapshot.processes.len(), 1, "the process once as well");
        assert_eq!(
            snapshot.processes[0].used_memory_mib.as_deref(),
            Some("4096")
        );
    }

    #[test]
    fn sampler_jsonl_loaders_read_complete_latest_tail_group() {
        use std::fmt::Write as _;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let metrics_dir = tmpdir.path();
        let old_sampled_at = "2026-04-10T09:59:00Z";
        let latest_sampled_at = "2026-04-10T10:00:00Z";

        let mut gpu_rows = String::new();
        for index in 0..1_500 {
            writeln!(
                gpu_rows,
                r#"{{"sampled_at":"{old_sampled_at}","index":"{index}","uuid":"gpu-old-{index}","name":"A100","utilization_gpu":"10"}}"#
            )
            .expect("write old gpu row");
        }
        for index in 0..900 {
            writeln!(
                gpu_rows,
                r#"{{"sampled_at":"{latest_sampled_at}","index":"{index}","uuid":"gpu-new-{index}","name":"A100","utilization_gpu":"80"}}"#
            )
            .expect("write latest gpu row");
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_rows).expect("write gpu");

        let (sampled_at, devices) =
            load_latest_gpu_devices(&metrics_dir.join("gpu.jsonl"), TailReadBudget::WholeFile)
                .expect("gpu")
                .expect("rows");
        assert_eq!(sampled_at, latest_sampled_at);
        assert_eq!(devices.len(), 900);
        assert_eq!(devices[0].uuid.as_deref(), Some("gpu-new-0"));
        assert_eq!(devices[899].uuid.as_deref(), Some("gpu-new-899"));

        let mut process_rows = String::new();
        for index in 0..1_000 {
            writeln!(
                process_rows,
                r#"{{"sampled_at":"{old_sampled_at}","gpu_uuid":"gpu-old-{index}","pid":"{index}","process_name":"old","used_memory_mib":"64"}}"#
            )
            .expect("write old process row");
        }
        for index in 0..700 {
            writeln!(
                process_rows,
                r#"{{"sampled_at":"{latest_sampled_at}","gpu_uuid":"gpu-new-{index}","pid":"{index}","process_name":"python","used_memory_mib":"512"}}"#
            )
            .expect("write latest process row");
        }
        fs::write(metrics_dir.join("gpu_processes.jsonl"), process_rows)
            .expect("write gpu processes");
        let processes = load_gpu_processes_for_timestamp(
            &metrics_dir.join("gpu_processes.jsonl"),
            latest_sampled_at,
            None,
            &BTreeMap::new(),
            TailReadBudget::WholeFile,
        )
        .expect("processes");
        assert_eq!(processes.len(), 700);
        assert_eq!(processes[0].gpu_uuid.as_deref(), Some("gpu-new-0"));
        assert_eq!(processes[699].gpu_uuid.as_deref(), Some("gpu-new-699"));

        let mut slurm_rows = String::new();
        for index in 0..1_500 {
            writeln!(
                slurm_rows,
                r#"{{"sampled_at":"{old_sampled_at}","step_id":"123.{index}","ntasks":"1","ave_cpu":"00:00:01","alloc_tres":"cpu=1","tres_usage_in_ave":"cpu=00:00:01"}}"#
            )
            .expect("write old slurm row");
        }
        for index in 0..800 {
            writeln!(
                slurm_rows,
                r#"{{"sampled_at":"{latest_sampled_at}","step_id":"123.{index}","ntasks":"2","ave_cpu":"00:00:02","alloc_tres":"cpu=2","tres_usage_in_ave":"cpu=00:00:02"}}"#
            )
            .expect("write latest slurm row");
        }
        fs::write(metrics_dir.join("slurm.jsonl"), slurm_rows).expect("write slurm");
        let slurm = load_slurm_sampler_snapshot(metrics_dir, TailReadBudget::WholeFile)
            .expect("slurm")
            .expect("rows");
        assert_eq!(slurm.sampled_at, latest_sampled_at);
        assert_eq!(slurm.steps.len(), 800);
        assert_eq!(slurm.steps[0].step_id, "123.0");
        assert_eq!(slurm.steps[799].step_id, "123.799");
    }

    #[test]
    fn stats_parser_helpers_cover_error_and_prefix_paths() {
        let mut tres =
            parse_tres_map(" , cpu=1, gres/gpu:zeta=7, cpu=4, gres/gpu:alpha=2, ").expect("tres");
        assert_eq!(tres.get("cpu").map(String::as_str), Some("4"));
        assert_eq!(find_tres_value(&tres, "gres/gpu").as_deref(), Some("2"));
        tres.insert("gres/gpu".to_string(), "3".to_string());
        assert_eq!(find_tres_value(&tres, "gres/gpu").as_deref(), Some("3"));
        tres.remove("gres/gpu");
        assert_eq!(find_tres_value(&tres, "gres/gpu").as_deref(), Some("2"));
        assert!(!is_numbered_step("123", "123.batch"));
        assert!(is_numbered_step("123", "123.0"));

        let parsed = parse_tres_map(" , cpu=1 ,, gres/gpumem:tesla=8192M ").expect("tres");
        assert_eq!(parsed.get("cpu").map(String::as_str), Some("1"));
        assert_eq!(
            parse_tres_map(" cpu=1, broken-entry ")
                .expect_err("invalid tres")
                .to_string(),
            "invalid TRES entry 'broken-entry'"
        );

        let row = SlurmSampleRow {
            sampled_at: "2026-04-10T10:00:00Z".into(),
            step_id: Some("123.0".into()),
            ntasks: None,
            ave_cpu: None,
            ave_rss: None,
            max_rss: None,
            alloc_tres: Some("gres/gpu:tesla=2".into()),
            tres_usage_in_ave: Some("gres/gpumem:tesla=8192M".into()),
        };
        let step = step_from_slurm_sample_row(row).expect("step");
        assert_eq!(step.gpu_count.as_deref(), Some("2"));
        assert_eq!(step.gpu_mem.as_deref(), Some("8192M"));

        let device = gpu_device_from_row(
            serde_json::from_str::<GpuDeviceSampleRow>(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"node01","rank":"7","local_rank":"3","service":"trainer","collector":"nvidia-smi","index":"0","memory_used_mib":"1024","memory_total_mib":"8192"}"#,
            )
            .expect("gpu row"),
        );
        assert_eq!(device.node.as_deref(), Some("node01"));
        assert_eq!(device.rank.as_deref(), Some("7"));
        assert_eq!(device.local_rank.as_deref(), Some("3"));
        assert_eq!(device.service.as_deref(), Some("trainer"));
        assert_eq!(device.collector.as_deref(), Some("nvidia-smi"));
        assert!(
            step_from_slurm_sample_row(SlurmSampleRow {
                sampled_at: "2026-04-10T10:00:00Z".into(),
                step_id: None,
                ntasks: None,
                ave_cpu: None,
                ave_rss: None,
                max_rss: None,
                alloc_tres: None,
                tres_usage_in_ave: None,
            })
            .expect_err("missing step id")
            .to_string()
            .contains("missing required field 'step_id'")
        );

        let false_bin = ["/usr/bin/false", "/bin/false"]
            .into_iter()
            .find(|path| Path::new(path).exists())
            .unwrap_or("false");
        let sstat_err = probe_step_stats("123", false_bin).expect_err("sstat failure");
        assert!(sstat_err.to_string().contains("sstat failed for job 123"));
    }

    #[test]
    fn summarize_gpu_nodes_deduplicates_mig_slices_and_keeps_power_on_physical_board() {
        let physical = GpuDeviceSample {
            node: Some("gpu01".into()),
            rank: None,
            local_rank: None,
            service: None,
            collector: Some("nvidia-smi".into()),
            vendor: Some("nvidia".into()),
            device_kind: Some("physical".into()),
            parent_uuid: None,
            mig_gi_id: None,
            mig_ci_id: None,
            mig_profile: None,
            index: Some("0".into()),
            uuid: Some("GPU-0".into()),
            name: Some("NVIDIA A100-SXM4-80GB".into()),
            utilization_gpu: Some("55".into()),
            utilization_memory: None,
            memory_used_mib: Some("30000".into()),
            memory_total_mib: Some("81920".into()),
            temperature_c: Some("50".into()),
            power_draw_w: Some("240.0".into()),
            power_limit_w: Some("400.0".into()),
        };
        let mig = |idx: &str, uuid: &str| GpuDeviceSample {
            node: Some("gpu01".into()),
            rank: None,
            local_rank: None,
            service: None,
            collector: Some("nvidia-smi".into()),
            vendor: Some("nvidia".into()),
            device_kind: Some("mig".into()),
            parent_uuid: Some("GPU-0".into()),
            mig_gi_id: None,
            mig_ci_id: None,
            mig_profile: Some("3g.40gb".into()),
            index: Some(idx.into()),
            uuid: Some(uuid.into()),
            name: Some("NVIDIA A100-SXM4-80GB (MIG 3g.40gb)".into()),
            utilization_gpu: None,
            utilization_memory: None,
            memory_used_mib: None,
            memory_total_mib: None,
            temperature_c: None,
            power_draw_w: Some("240.0".into()),
            power_limit_w: Some("400.0".into()),
        };
        let devices = vec![physical, mig("0:0", "MIG-0"), mig("0:1", "MIG-1")];
        let nodes = summarize_gpu_nodes(&devices);
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].gpu_count, 2);
        // Physical power is never multiplied by MIG slices.
        assert_eq!(nodes[0].power_draw_w, Some(240.0));
        assert_eq!(nodes[0].power_limit_w, Some(400.0));
        // When MIG rows carry null compute/memory, physical values are retained rather than dropped.
        assert_eq!(nodes[0].avg_utilization_gpu, Some(55.0));
        assert_eq!(nodes[0].memory_used_mib, Some(30000));
    }

    #[test]
    fn summarize_gpu_nodes_averages_float_and_percent_utilization_readings() {
        let device = |index: &str, utilization: Option<&str>| GpuDeviceSample {
            node: Some("gpu01".into()),
            rank: None,
            local_rank: None,
            service: None,
            collector: Some("nvidia-smi".into()),
            vendor: Some("nvidia".into()),
            device_kind: Some("physical".into()),
            parent_uuid: None,
            mig_gi_id: None,
            mig_ci_id: None,
            mig_profile: None,
            index: Some(index.into()),
            uuid: Some(format!("GPU-{index}")),
            name: Some("NVIDIA H100".into()),
            utilization_gpu: utilization.map(str::to_string),
            utilization_memory: None,
            memory_used_mib: None,
            memory_total_mib: None,
            temperature_c: None,
            power_draw_w: None,
            power_limit_w: None,
        };
        let nodes = summarize_gpu_nodes(&[device("0", Some("88.0")), device("1", Some(" 88.5% "))]);
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].avg_utilization_gpu, Some(88.25));

        // Unparseable, negative, and non-finite readings are skipped rather than averaged.
        let nodes = summarize_gpu_nodes(&[
            device("0", Some("40")),
            device("1", Some("N/A")),
            device("2", Some("-5")),
            device("3", Some("NaN")),
            device("4", Some("inf%")),
            device("5", None),
        ]);
        assert_eq!(nodes[0].avg_utilization_gpu, Some(40.0));
        assert_eq!(nodes[0].gpu_count, 6);

        assert_eq!(parse_utilization_pct(Some("88.5 %")), Some(88.5));
        assert_eq!(parse_utilization_pct(Some("%")), None);
        assert_eq!(parse_utilization_pct(Some("")), None);
    }

    #[test]
    fn stats_from_record_bounded_clips_by_phase_window_and_uses_deterministic_archive_watchdog_time()
     {
        use crate::job::model::{SUBMISSION_SCHEMA_VERSION, SubmissionKind};

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path();
        let job_root = root.join(".hpc-compose/77101");
        let metrics_dir = job_root.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            concat!(
                "services:\n",
                "  app:\n",
                "    image: alpine:3.20\n",
                "    command: [\"sh\", \"-c\", \"true\"]\n",
                "x-slurm:\n",
                "  watchdog:\n",
                "    enabled: true\n",
                "    grace_period_seconds: 60\n",
                "  phases:\n",
                "    - name: load\n",
                "      enter: { type: marker }\n",
                "    - name: train\n",
                "      enter: { type: marker }\n"
            ),
        )
        .expect("compose");
        let snapshot_yaml = serde_norway::to_string(
            &crate::spec::ComposeSpec::load(&compose)
                .expect("load compose")
                .effective_config(&root.join("cache"), &BTreeMap::new())
                .expect("effective config"),
        )
        .expect("serialize snapshot");
        fs::remove_file(&compose).expect("remove compose so archive replay uses snapshot only");

        const START: u64 = 1_765_100_000;
        let record = SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "77101".into(),
            submitted_at: START,
            compose_file: compose,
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
            config_snapshot_yaml: Some(snapshot_yaml),
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        fs::write(
            job_root.join("state.json"),
            serde_json::json!({
                "backend": "slurm",
                "job_status": "RUNNING",
                "updated_at_unix": START + 20,
                "job_started_at": START,
                "services": [{ "service_name": "app", "started_at": START }]
            })
            .to_string(),
        )
        .expect("state.json");
        fs::write(
            job_root.join("events.jsonl"),
            format!(
                "{{\"seq\":1,\"ts_unix\":{},\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"load\",\"track\":\"main\"}}\n\
                 {{\"seq\":2,\"ts_unix\":{},\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"load\",\"track\":\"main\"}}\n\
                 {{\"seq\":3,\"ts_unix\":{},\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"train\",\"track\":\"main\"}}\n\
                 {{\"seq\":4,\"ts_unix\":{},\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"train\",\"track\":\"main\"}}\n",
                START,
                START + 10,
                START + 10,
                START + 20
            ),
        )
        .expect("events.jsonl");
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "interval_seconds": 5,
                "collectors": [{ "name": "gpu", "enabled": true, "available": true }]
            })
            .to_string(),
        )
        .expect("meta.json");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"10\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T09:33:30Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T09:33:40Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"power_draw_w\":\"200.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

        let opts = StatsOptions {
            summary: true,
            by_phase: true,
            window: Some((START + 10, START + 20)),
            ..StatsOptions::default()
        };
        let snap = build_stats_snapshot_from_record_bounded(record, &opts, true, Some(root))
            .expect("bounded stats snapshot");
        // Watchdog in archive_mode uses deterministic persisted timestamp (START + 20 => age 20/60s),
        // NOT live unix_timestamp_now().
        let wd = snap.watchdog.expect("watchdog");
        assert_eq!(wd.status, super::super::watchdog::WatchdogStatus::Pending);
        assert_eq!(wd.message, "watchdog grace period active (20/60s)");

        // --by-phase --window [START+10, START+20] excludes `load` [0, 10] and keeps only `train` [10, 20].
        let phases = snap.phases.expect("windowed phases");
        let names: Vec<&str> = phases.phases.iter().map(|p| p.name.as_str()).collect();
        assert_eq!(names, vec!["train"]);
        assert_eq!(phases.phases[0].duration_seconds, 10.0);
        assert!(phases.conservation.conserved_within_tolerance);
    }

    #[test]
    fn archive_mode_without_boundary_skips_host_spec_and_offline_live_measurement_is_consistent() {
        use super::super::model::SchedulerSource;
        use super::super::phases::PhaseSourceKind;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        const START: u64 = 1_765_100_000;

        let compose_path = root.join("compose.yaml");
        let overlay_path = root.join("overlay.yaml");
        fs::write(
            &compose_path,
            concat!(
                "services:\n",
                "  app:\n",
                "    image: alpine:3.20\n",
                "    command: [\"sh\", \"-c\", \"true\"]\n",
                "x-slurm:\n",
                "  nodes: 4\n",
                "  phases:\n",
                "    - name: disk_phase\n",
                "      enter: { type: marker }\n",
            ),
        )
        .expect("compose");
        fs::write(
            &overlay_path,
            concat!(
                "x-slurm:\n",
                "  watchdog:\n",
                "    enabled: true\n",
                "    grace_period_seconds: 60\n",
            ),
        )
        .expect("overlay");

        let mut record = super::super::record::tracked_record(&compose_path, "903", START, "main");
        record.overlay_files = vec![overlay_path];
        record.config_snapshot_yaml = None;

        let job_root = crate::job::runtime_job_root_for_record(&record);
        let metrics_dir = job_root.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            job_root.join("state.json"),
            serde_json::json!({
                "job_status": "RUNNING",
                "job_started_at": START,
                "services": [{ "service_name": "app", "started_at": START }]
            })
            .to_string(),
        )
        .expect("state.json");
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "interval_seconds": 5,
                "collectors": [{ "name": "gpu", "enabled": true, "available": true }]
            })
            .to_string(),
        )
        .expect("meta.json");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"50\",\"power_draw_w\":\"150.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T09:33:30Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"50\",\"power_draw_w\":\"150.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

        // archive_mode=true with explicit_archive_boundary=None must NOT read host Compose/overlay files.
        let opts = StatsOptions {
            summary: true,
            by_phase: true,
            ..StatsOptions::default()
        };
        let archive_snap =
            build_stats_snapshot_from_record_bounded(record.clone(), &opts, true, None)
                .expect("archive stats without boundary");
        assert!(
            archive_snap.watchdog.is_none(),
            "archive_mode=true without boundary must not read host watchdog overlay"
        );
        let archive_phases = archive_snap.phases.as_ref().expect("archive phases");
        assert_ne!(
            archive_phases.source,
            PhaseSourceKind::Declared,
            "archive_mode=true without boundary must not load declared phases from host compose"
        );
        let archive_gpu_cov = archive_snap
            .sampler
            .as_ref()
            .and_then(|s| s.collectors.iter().find(|c| c.name == "gpu"))
            .and_then(|c| c.coverage.as_ref())
            .expect("gpu coverage");
        assert_eq!(
            archive_gpu_cov.expected_nodes, 1,
            "archive_mode=true without boundary must not read nodes: 4 from host compose"
        );
        let archive_latest = build_stats_snapshot_from_record_bounded(
            record.clone(),
            &StatsOptions::default(),
            true,
            None,
        )
        .expect("archive latest stats without boundary");
        assert!(
            archive_latest.watchdog.is_none(),
            "archive_mode=true latest stats without boundary must not read host watchdog overlay"
        );

        // Live offline replay (MeasuredRun::load(..., offline=true, boundary=None) +
        // stats_from_measurement, as used by load_run_telemetry_in_window) must stay
        // consistent across phases, expected_nodes, and watchdog without contacting Slurm.
        let measured = MeasuredRun::load(&record, true, None, true, None);
        assert!(measured.observation.offline);
        assert!(!measured.observation.archive_mode);
        assert_eq!(measured.expected_nodes, 4);
        let live_offline = stats_from_measurement(&record, &measured).expect("live offline stats");
        assert_eq!(live_offline.scheduler.source, SchedulerSource::LocalOnly);
        assert_eq!(
            live_offline.phases.as_ref().map(|p| p.source),
            Some(PhaseSourceKind::Declared),
            "live offline phases should load host compose"
        );
        assert!(
            live_offline.watchdog.is_some(),
            "live offline watchdog must match phases and load host overlay"
        );
    }

    #[test]
    fn slurm_sampler_snapshot_deduplicates_same_second_step_rows() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        fs::write(
            tmpdir.path().join("slurm.jsonl"),
            r#"{"sampled_at":"2026-12-15T15:25:15Z","step_id":"13.0","ntasks":"1","ave_cpu":"00:01:38","ave_rss":"100","max_rss":"200","alloc_tres":null,"tres_usage_in_ave":"cpu=00:01:38"}
{"sampled_at":"2026-12-15T15:25:15Z","step_id":"13.1","ntasks":"1","ave_cpu":"00:00:02","ave_rss":"50","max_rss":"60","alloc_tres":null,"tres_usage_in_ave":"cpu=00:00:02"}
{"sampled_at":"2026-12-15T15:25:15Z","step_id":"13.0","ntasks":"1","ave_cpu":"00:01:39","ave_rss":"110","max_rss":"210","alloc_tres":null,"tres_usage_in_ave":"cpu=00:01:39"}
"#,
        )
        .expect("write slurm.jsonl");

        let snap = load_slurm_sampler_snapshot(tmpdir.path(), TailReadBudget::WholeFile)
            .expect("load slurm snapshot")
            .expect("some snapshot");
        assert_eq!(
            snap.steps.len(),
            2,
            "duplicate same-second 13.0 must be deduplicated"
        );
        assert_eq!(snap.steps[0].step_id, "13.0");
        assert_eq!(snap.steps[0].ave_cpu, "00:01:39");
        assert_eq!(snap.steps[1].step_id, "13.1");
    }
}
