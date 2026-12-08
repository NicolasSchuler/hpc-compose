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
use super::metadata_io::read_json;
use super::model::{SubmissionBackend, SubmissionRecord};
use super::record::{
    load_submission_record, load_submission_record_optional, path_within_boundary,
};
use super::runtime_state::{
    FirstFailure, ServiceRuntimeStateFile, first_failure_from_runtime_state,
    load_runtime_state_bounded,
};
use super::sampler_protocol::{
    CpuSampleRow, GpuDeviceSampleRow, GpuProcessSampleRow, SamplerMetaFile, SlurmSampleRow,
    step_from_slurm_sample_row,
};
use super::scheduler::{
    SchedulerOptions, SchedulerStatus, build_archive_scheduler_status,
    build_local_scheduler_status, probe_scheduler_status, reconcile_scheduler_status,
    stats_unavailable_reason,
};
use super::scheduler_command::{
    SchedulerCommandError, SchedulerCommandUnavailable, command_unavailable_detail,
    command_unavailable_error, run_scheduler_command,
};
use super::telemetry::{
    CollectorStatus, HostFacts, StepStats, collector_coverage_summaries, expected_nodes_for_record,
    load_coverage_events_bounded, load_host_facts_bounded, metrics_dir_for_record_bounded,
    reconcile_coverage_with_events,
};
use super::telemetry_summary::{RunTelemetrySummary, build_run_telemetry_summary_bounded};
use super::watchdog::WatchdogSnapshot;

/// Combined metrics and scheduler view returned by the `stats` command.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct StatsSnapshot {
    pub job_id: String,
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
}

impl Default for StatsOptions {
    fn default() -> Self {
        Self {
            scheduler: SchedulerOptions::default(),
            sstat_bin: "sstat".to_string(),
            accounting: false,
            summary: false,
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
    let mut step_name_by_id = BTreeMap::new();
    for line in content.lines() {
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
    let spec_path = record.compose_file.clone();
    let job_id = record.job_id.clone();
    build_stats_snapshot_for_record(
        &spec_path,
        job_id,
        Some(record),
        options,
        None,
        archive_mode,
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
    build_stats_snapshot_for_record(spec_path, job_id, record, options, prefetched, false)
}

fn build_stats_snapshot_for_record(
    spec_path: &Path,
    job_id: String,
    record: Option<SubmissionRecord>,
    options: &StatsOptions,
    prefetched: Option<SchedulerStatus>,
    archive_mode: bool,
) -> Result<StatsSnapshot> {
    let archive_boundary = if archive_mode {
        record.as_ref().map(|r| r.submit_dir.as_path())
    } else {
        None
    };
    let runtime_state = record
        .as_ref()
        .and_then(|rec| load_runtime_state_bounded(rec, archive_boundary));
    let scheduler = if archive_mode {
        build_archive_scheduler_status(runtime_state.as_ref())
    } else {
        let raw_scheduler = match (record.as_ref().map(|record| record.backend), prefetched) {
            (Some(SubmissionBackend::Local), _) => {
                build_local_scheduler_status(runtime_state.as_ref())
            }
            (_, Some(status)) => status,
            (_, None) => probe_scheduler_status(&job_id, &options.scheduler),
        };
        if let Some(record) = &record {
            match record.backend {
                SubmissionBackend::Slurm => reconcile_scheduler_status(
                    raw_scheduler,
                    record.submitted_at,
                    None,
                    unix_timestamp_now(),
                ),
                SubmissionBackend::Local => raw_scheduler,
            }
        } else {
            raw_scheduler
        }
    };
    let metrics_dir = record
        .as_ref()
        .map(|rec| metrics_dir_for_record_bounded(rec, archive_boundary));
    let attribution = runtime_state
        .as_ref()
        .map(|state| GpuAttributionContext::from_runtime_state(&job_id, state));
    let SamplerLoadOutcome {
        mut sampler,
        mut notes,
    } = if let Some(metrics_dir) = metrics_dir
        .as_ref()
        .filter(|dir| path_within_boundary(dir, archive_boundary))
    {
        load_sampler_snapshot_bounded(metrics_dir, attribution.as_ref(), archive_boundary)
    } else {
        SamplerLoadOutcome::default()
    };
    if let (Some(record), Some(sampler)) = (record.as_ref(), sampler.as_mut()) {
        let coverage_events = load_coverage_events_bounded(record, archive_boundary);
        reconcile_coverage_with_events(&mut sampler.collectors, &coverage_events);
        let expected_nodes = expected_nodes_for_record(spec_path, record);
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
        super::watchdog::build_watchdog_snapshot(
            spec_path,
            record,
            &scheduler,
            None,
            unix_timestamp_now(),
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

    if !archive_mode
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

    // Backfill the allocation-derived GPU count from observed nvidia-smi device
    // samples when TRES data is absent. On clusters where sstat rejects
    // AllocTRES the TRES-parsed gpu_count is always None, yet the sampler still
    // records the real device list; surface that count so `stats` output and CSV
    // are not permanently blank. Only fills steps missing a count, never
    // overwrites a genuine TRES-derived value.
    if let Some(observed) = sampler
        .as_ref()
        .and_then(|snapshot| snapshot.gpu.as_ref())
        .and_then(observed_gpu_device_count)
    {
        for step in &mut steps {
            if step.gpu_count.is_none() {
                step.gpu_count = Some(observed.to_string());
            }
        }
    }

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
    } else if archive_mode {
        "archive"
    } else {
        "sstat"
    };
    let reason = if !available && archive_mode {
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
    let accounting = if options.accounting && !archive_mode {
        Some(build_accounting_snapshot(
            &job_id,
            record.as_ref(),
            &options.scheduler.sacct_bin,
        )?)
    } else {
        None
    };
    let host_facts = if options.summary {
        record
            .as_ref()
            .and_then(|rec| load_host_facts_bounded(rec, archive_boundary))
    } else {
        None
    };
    let summary = if options.summary {
        record.as_ref().and_then(|rec| {
            build_run_telemetry_summary_bounded(
                rec,
                runtime_state.as_ref(),
                host_facts.as_ref(),
                None,
                None,
                archive_boundary,
            )
        })
    } else {
        None
    };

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
        first_failure: runtime_state
            .as_ref()
            .and_then(first_failure_from_runtime_state),
        watchdog: watchdog.and_then(|outcome| outcome.snapshot),
        summary,
        host_facts,
        attempt: runtime_state.as_ref().and_then(|state| state.attempt),
        is_resume: runtime_state.as_ref().and_then(|state| state.is_resume),
        resume_dir: runtime_state
            .as_ref()
            .and_then(|state| state.resume_dir.clone()),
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
    load_sampler_snapshot_bounded(metrics_dir, attribution, None)
}

fn load_sampler_snapshot_bounded(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
    archive_boundary: Option<&Path>,
) -> SamplerLoadOutcome {
    if !metrics_dir.is_dir() || !path_within_boundary(metrics_dir, archive_boundary) {
        return SamplerLoadOutcome::default();
    }

    let meta_path = metrics_dir.join("meta.json");
    if !path_within_boundary(&meta_path, archive_boundary) {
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

    let gpu_files_ok = (!metrics_dir.join("gpu.jsonl").exists()
        || path_within_boundary(&metrics_dir.join("gpu.jsonl"), archive_boundary))
        && (!metrics_dir.join("gpu_processes.jsonl").exists()
            || path_within_boundary(&metrics_dir.join("gpu_processes.jsonl"), archive_boundary))
        && (!metrics_dir.join("steps.jsonl").exists()
            || path_within_boundary(&metrics_dir.join("steps.jsonl"), archive_boundary));
    let gpu = if collector_enabled(&meta.collectors, "gpu") && gpu_files_ok {
        match load_gpu_snapshot(metrics_dir, attribution) {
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

    let slurm_file_ok = !metrics_dir.join("slurm.jsonl").exists()
        || path_within_boundary(&metrics_dir.join("slurm.jsonl"), archive_boundary);
    let slurm = if collector_enabled(&meta.collectors, "slurm") && slurm_file_ok {
        match load_slurm_sampler_snapshot(metrics_dir) {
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

    let cpu_file_ok = !metrics_dir.join("cpu.jsonl").exists()
        || path_within_boundary(&metrics_dir.join("cpu.jsonl"), archive_boundary);
    let cpu = if collector_enabled(&meta.collectors, "cpu") && cpu_file_ok {
        match load_cpu_snapshot(metrics_dir) {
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
    let lines = latest_ordered_jsonl_group(&path)?;
    let Some(first_line) = lines.first() else {
        return Ok(None);
    };
    let sampled_at = first_line.sampled_at.clone();
    let mut nodes: BTreeMap<Option<String>, CpuNodeSample> = BTreeMap::new();
    for line in lines {
        let row: CpuSampleRow = serde_json::from_str(&line.text).context(format!(
            "failed to parse {} line {}",
            path.display(),
            line.number
        ))?;
        nodes.insert(
            row.node.clone(),
            CpuNodeSample {
                node: row.node,
                cpu_util_pct: row.cpu_util_pct,
                core_count: row.core_count,
                loadavg_1m: row.loadavg_1m,
            },
        );
    }
    let nodes: Vec<CpuNodeSample> = nodes.into_values().collect();
    let summary = summarize_cpu_nodes(&nodes);
    Ok(Some(CpuSnapshot {
        sampled_at,
        nodes,
        summary,
    }))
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

fn latest_ordered_jsonl_group(path: &Path) -> Result<Vec<JsonlSampleLine>> {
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
        chunks.push(chunk);

        let lines = decode_ordered_jsonl_suffix(path, position, &chunks)?;
        if lines.is_empty() {
            continue;
        }

        let latest_sampled_at = lines
            .last()
            .map(|line| line.sampled_at.as_str())
            .unwrap_or_default();
        let mut group_start = lines.len() - 1;
        while group_start > 0 && lines[group_start - 1].sampled_at == latest_sampled_at {
            group_start -= 1;
        }
        if group_start > 0 || position == 0 {
            return Ok(lines[group_start..].to_vec());
        }
    }

    Ok(Vec::new())
}

fn ordered_jsonl_group_for_timestamp(
    path: &Path,
    sampled_at: &str,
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
        chunks.push(chunk);

        let lines = decode_ordered_jsonl_suffix(path, position, &chunks)?;
        if lines.is_empty() {
            continue;
        }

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
    }

    Ok(Vec::new())
}

fn decode_ordered_jsonl_suffix(
    path: &Path,
    start_offset: u64,
    chunks_from_tail: &[Vec<u8>],
) -> Result<Vec<JsonlSampleLine>> {
    let total_len = chunks_from_tail.iter().map(Vec::len).sum();
    let mut bytes = Vec::with_capacity(total_len);
    for chunk in chunks_from_tail.iter().rev() {
        bytes.extend_from_slice(chunk);
    }

    let mut first_line_number = count_newlines_before(path, start_offset)? + 1;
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
) -> Result<Option<GpuSnapshot>> {
    let gpu_path = metrics_dir.join("gpu.jsonl");
    let Some((sampled_at, mut devices)) = load_latest_gpu_devices(&gpu_path)? else {
        return Ok(None);
    };
    let step_names = load_step_map(&metrics_dir.join("steps.jsonl"));
    let processes = load_gpu_processes_for_timestamp(
        &metrics_dir.join("gpu_processes.jsonl"),
        &sampled_at,
        attribution,
        &step_names,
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

fn load_latest_gpu_devices(path: &Path) -> Result<Option<(String, Vec<GpuDeviceSample>)>> {
    let lines = latest_ordered_jsonl_group(path)?;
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
    let devices = keep_last_row_per_key(devices, |device| {
        let identity = match (&device.uuid, &device.index) {
            (Some(uuid), _) => ("uuid", uuid.clone()),
            (None, Some(index)) => ("index", index.clone()),
            (None, None) => return None,
        };
        Some((device.node.clone(), device.device_kind.clone(), identity))
    });

    Ok(Some((latest_sampled_at, devices)))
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
                        && parse_u64(d.utilization_gpu.as_deref()).is_some()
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
                .filter_map(|device| parse_u64(device.utilization_gpu.as_deref()))
                .collect::<Vec<_>>();
            let avg_utilization_gpu = (!util_values.is_empty())
                .then(|| util_values.iter().sum::<u64>() as f64 / util_values.len() as f64);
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

/// Counts the distinct GPU compute units observed by the GPU sampler across
/// every node (counting MIG instances instead of their parent physical GPU when
/// MIG rows are emitted for that parent). Each device is keyed by its UUID when
/// present, falling back to its index, so repeated sample rows for the same
/// device are not double-counted. Returns `None` when no devices were observed.
fn observed_gpu_device_count(gpu: &GpuSnapshot) -> Option<usize> {
    let mig_parents: BTreeSet<(Option<String>, String)> = gpu
        .gpus
        .iter()
        .filter(|d| d.device_kind.as_deref() == Some("mig"))
        .filter_map(|d| {
            d.parent_uuid
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .map(|parent| (d.node.clone(), parent.trim().to_string()))
        })
        .collect();
    let mut per_node: BTreeMap<Option<String>, BTreeSet<String>> = BTreeMap::new();
    for device in &gpu.gpus {
        if device.device_kind.as_deref() != Some("mig")
            && device.uuid.as_deref().is_some_and(|uuid| {
                mig_parents.contains(&(device.node.clone(), uuid.trim().to_string()))
            })
        {
            continue;
        }
        let identity = device
            .uuid
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .or(device
                .index
                .as_deref()
                .filter(|value| !value.trim().is_empty()));
        if let Some(identity) = identity {
            per_node
                .entry(device.node.clone())
                .or_default()
                .insert(identity.trim().to_string());
        }
    }
    let total: usize = per_node.values().map(BTreeSet::len).sum();
    (total > 0).then_some(total)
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
) -> Result<Vec<GpuProcessSample>> {
    let lines = ordered_jsonl_group_for_timestamp(path, sampled_at)?;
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

fn load_slurm_sampler_snapshot(metrics_dir: &Path) -> Result<Option<SlurmSamplerSnapshot>> {
    let path = metrics_dir.join("slurm.jsonl");
    let lines = latest_ordered_jsonl_group(&path)?;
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
        steps,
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
    fn observed_gpu_device_count_sums_distinct_devices_per_node() {
        fn device(node: Option<&str>, index: &str, uuid: Option<&str>) -> GpuDeviceSample {
            GpuDeviceSample {
                node: node.map(str::to_string),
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
                index: Some(index.to_string()),
                uuid: uuid.map(str::to_string),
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

        // Two nodes with two devices each; the repeated uuid on node02 must not
        // be double-counted, and the missing-uuid device falls back to index.
        let gpu = GpuSnapshot {
            sampled_at: "2026-04-10T10:00:00Z".into(),
            nodes: Vec::new(),
            gpus: vec![
                device(Some("node01"), "0", Some("gpu-a")),
                device(Some("node01"), "1", Some("gpu-b")),
                device(Some("node02"), "0", Some("gpu-c")),
                device(Some("node02"), "0", Some("gpu-c")),
                device(Some("node02"), "1", None),
            ],
            processes: Vec::new(),
        };
        // node01: {gpu-a, gpu-b} = 2; node02: {gpu-c, index "1"} = 2 (dup gpu-c
        // collapses). Total distinct devices across the fleet = 4.
        assert_eq!(observed_gpu_device_count(&gpu), Some(4));

        let empty = GpuSnapshot {
            sampled_at: "2026-04-10T10:00:00Z".into(),
            nodes: Vec::new(),
            gpus: Vec::new(),
            processes: Vec::new(),
        };
        assert_eq!(observed_gpu_device_count(&empty), None);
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

        let snapshot = load_gpu_snapshot(metrics_dir, None)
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

        let (sampled_at, devices) = load_latest_gpu_devices(&metrics_dir.join("gpu.jsonl"))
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
        let slurm = load_slurm_sampler_snapshot(metrics_dir)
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

        let snap = GpuSnapshot {
            sampled_at: "2026-04-10T10:00:00Z".into(),
            nodes,
            gpus: devices,
            processes: Vec::new(),
        };
        assert_eq!(observed_gpu_device_count(&snap), Some(2));
    }
}
