//! Cgroup v1/v2 and Slurm SLUID GPU process attribution, captured step-map
//! loading, unanimous device inheritance, and per-service GPU rollups.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::process::Command;

use serde::Deserialize;

use crate::job::model::SubmissionRecord;
use crate::job::runtime_state::ServiceRuntimeStateFile;
#[cfg(any(test, feature = "fuzzing"))]
use crate::job::sampler_protocol::GpuProcessSampleRow;
use crate::job::sampler_protocol::{GpuDeviceSampleRow, MetricReading};
use crate::job::scheduler::SchedulerOptions;
use crate::job::scheduler_command::run_scheduler_command;
use crate::job::telemetry::metrics_dir_for_record_bounded;
#[cfg(any(test, feature = "fuzzing"))]
use crate::job::telemetry::parse_telemetry_jsonl_bytes;

use super::jsonl_tail::TailReadBudget;
#[cfg(any(test, feature = "fuzzing"))]
use super::jsonl_tail::keep_last_row_per_key;
#[cfg(any(test, feature = "fuzzing"))]
use super::sampler::{deduplicate_gpu_devices, gpu_device_from_row, summarize_gpu_nodes};
use super::sampler::{gpu_snapshot_from_rows, load_gpu_snapshot};
#[cfg(any(test, feature = "fuzzing"))]
use super::types::GpuNodeSummary;
use super::types::{GpuDeviceSample, GpuProcessSample, ServiceGpuAttribution};

/// One `steps.jsonl` row: the live Slurm step-id -> step-name mapping the
/// sampler captured through `squeue` while the job was running, plus optional
/// Slurm 26.05+ SLUID metadata.
#[derive(Debug, Deserialize)]
struct StepMapRow {
    #[serde(default)]
    step_id: Option<String>,
    #[serde(default)]
    step_name: Option<String>,
    #[serde(default)]
    sluid: Option<String>,
}

/// Captured step names plus any Slurm 26.05+ SLUID -> numeric job ID bindings
/// discovered in `steps.jsonl`.
#[derive(Debug, Default)]
pub(super) struct CapturedStepMap {
    pub(super) step_names: BTreeMap<String, String>,
    pub(super) sluid_to_job_id: BTreeMap<String, String>,
}

/// Job identifier parsed from a Linux `/proc/<pid>/cgroup` path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CgroupJobRef {
    /// Classic Slurm numeric job id (`job_<digits>`).
    NumericJobId(String),
    /// Slurm 26.05+ SLUID cgroup directory (`slurmstepd.scope/<SLUID>/step_<sid>`).
    Sluid(String),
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
    pub(super) job_id: String,
    /// step name (`hpc-compose:<token>`) -> (service name, is_distributed).
    pub(super) services_by_step_name: BTreeMap<String, (String, bool)>,
    /// Optional Slurm 26.05+ SLUID -> numeric job id mappings.
    pub(super) sluid_to_job_id: BTreeMap<String, String>,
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
            sluid_to_job_id: BTreeMap::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn new(job_id: &str, services: &[(&str, &str, bool)]) -> Self {
        Self {
            job_id: job_id.to_string(),
            services_by_step_name: services
                .iter()
                .map(|(step_name, service, distributed)| {
                    (step_name.to_string(), (service.to_string(), *distributed))
                })
                .collect(),
            sluid_to_job_id: BTreeMap::new(),
        }
    }

    /// Resolves one sampled GPU-process row to `(service, is_distributed)`.
    ///
    /// Returns `None` (=> null fields) whenever the chain breaks: no cgroup
    /// capture, an unrecognized cgroup layout, an unmapped Slurm 26.05 SLUID,
    /// a foreign job's process visible on a shared node, a step missing from
    /// the captured step map, or a step whose name is not a registered
    /// hpc-compose service.
    #[cfg(test)]
    pub(super) fn resolve_service(
        &self,
        step_names: &BTreeMap<String, String>,
        cgroup: Option<&str>,
    ) -> Option<(String, bool)> {
        self.resolve_service_with_sluids(step_names, &BTreeMap::new(), cgroup)
    }

    pub(super) fn resolve_service_with_sluids(
        &self,
        step_names: &BTreeMap<String, String>,
        extra_sluids: &BTreeMap<String, String>,
        cgroup: Option<&str>,
    ) -> Option<(String, bool)> {
        let (job_ref, cgroup_step) = parse_cgroup_job_step(cgroup?)?;
        let cgroup_job = match job_ref {
            CgroupJobRef::NumericJobId(job) => job,
            CgroupJobRef::Sluid(sluid) => lookup_sluid(&self.sluid_to_job_id, &sluid)
                .or_else(|| lookup_sluid(extra_sluids, &sluid))?
                .clone(),
        };
        if cgroup_job != self.job_id {
            return None;
        }
        let step_id = format!("{cgroup_job}.{cgroup_step}");
        let step_name = step_names.get(&step_id)?;
        self.services_by_step_name.get(step_name).cloned()
    }
}

fn lookup_sluid<'a>(map: &'a BTreeMap<String, String>, sluid: &str) -> Option<&'a String> {
    map.get(sluid)
        .or_else(|| map.get(&sluid.to_ascii_uppercase()))
        .or_else(|| map.get(&sluid.to_ascii_lowercase()))
}

/// Returns `true` when `token` matches a Slurm 26.05+ SLUID token (10–32 ASCII
/// alphanumerics containing both letters and digits, e.g. `s8FXKTA79XAR00`).
fn is_valid_sluid(token: &str) -> bool {
    let len = token.len();
    if !(10..=32).contains(&len) {
        return false;
    }
    if token.starts_with("job_")
        || token.starts_with("step_")
        || token.starts_with("uid_")
        || token.starts_with("task_")
        || token.starts_with("user")
    {
        return false;
    }
    let mut has_alpha = false;
    let mut has_digit = false;
    for b in token.bytes() {
        if b.is_ascii_alphabetic() {
            has_alpha = true;
        } else if b.is_ascii_digit() {
            has_digit = true;
        } else {
            return false;
        }
    }
    has_alpha && has_digit
}

/// Parses a condensed `/proc/<pid>/cgroup` capture (lines joined with `;`)
/// into the Slurm `(`[`CgroupJobRef`]`, step id)` the process belongs to.
///
/// Recognized layouts:
/// - Legacy cgroup v2: `0::/system.slice/slurmstepd.scope/job_123/step_7/user/task_0`
/// - Legacy cgroup v1: `10:devices:/slurm/uid_1000/job_123/step_7/task_0`
/// - Slurm 26.05+ SLUID cgroup v2:
///   `0::/system.slice/slurmstepd.scope/s8FXKTA79XAR00/step_0/user/task_0`,
///   `.../slurmstepd.scope/sluid_s8FXKTA79XAR00/step_0`,
///   `.../slurmstepd.scope/job_s8FXKTA79XAR00/step_0`
/// - Slurm 26.05+ SLUID cgroup v1:
///   `10:devices:/slurm/uid_1000/s8FXKTA79XAR00/step_2/task_3`
///
/// Any other layout returns `None` (never guesses).
pub(super) fn parse_cgroup_job_step(cgroup: &str) -> Option<(CgroupJobRef, String)> {
    for line in cgroup.split(';') {
        // Each line is "<hierarchy-id>:<controllers>:<path>".
        let Some(path) = line.trim().splitn(3, ':').nth(2) else {
            continue;
        };
        let mut job: Option<CgroupJobRef> = None;
        let mut in_slurm_hierarchy = false;
        let mut after_slurm_scope = false;
        for component in path.split('/') {
            if component.is_empty() {
                continue;
            }
            if let Some(rest) = component.strip_prefix("job_") {
                if !rest.is_empty() && rest.chars().all(|ch| ch.is_ascii_digit()) {
                    job = Some(CgroupJobRef::NumericJobId(rest.to_string()));
                    after_slurm_scope = false;
                    continue;
                }
                if after_slurm_scope && is_valid_sluid(rest) {
                    job = Some(CgroupJobRef::Sluid(rest.to_string()));
                    after_slurm_scope = false;
                    continue;
                }
            }
            if let Some(rest) = component.strip_prefix("sluid_")
                && after_slurm_scope
                && is_valid_sluid(rest)
            {
                job = Some(CgroupJobRef::Sluid(rest.to_string()));
                after_slurm_scope = false;
                continue;
            }
            if after_slurm_scope && job.is_none() && is_valid_sluid(component) {
                job = Some(CgroupJobRef::Sluid(component.to_string()));
                after_slurm_scope = false;
                continue;
            }
            if let (Some(job_ref), Some(step)) = (job.as_ref(), component.strip_prefix("step_"))
                && !step.is_empty()
            {
                return Some((job_ref.clone(), step.to_string()));
            }
            if component == "slurm" {
                in_slurm_hierarchy = true;
                after_slurm_scope = false;
            } else {
                after_slurm_scope = component == "slurmstepd.scope"
                    || component.starts_with("slurmstepd")
                    || (in_slurm_hierarchy && component.starts_with("uid_"));
            }
        }
    }
    None
}

/// Parses a condensed `/proc/<pid>/cgroup` capture into `(job_or_sluid, step_id)`.
#[cfg(test)]
pub(super) fn parse_cgroup_step(cgroup: &str) -> Option<(String, String)> {
    parse_cgroup_job_step(cgroup).map(|(job_ref, step)| {
        let id = match job_ref {
            CgroupJobRef::NumericJobId(id) | CgroupJobRef::Sluid(id) => id,
        };
        (id, step)
    })
}

/// Loads the sampler's captured step-id -> step-name map from `steps.jsonl`.
#[cfg(test)]
pub(super) fn load_step_map(path: &Path) -> BTreeMap<String, String> {
    load_captured_step_map(path).step_names
}

pub(super) fn load_captured_step_map(path: &Path) -> CapturedStepMap {
    let Ok(content) = fs::read_to_string(path) else {
        return CapturedStepMap::default();
    };
    captured_step_map_from_lines(content.lines())
}

pub(super) fn captured_step_map_from_lines<'a>(
    lines: impl Iterator<Item = &'a str>,
) -> CapturedStepMap {
    let mut map = CapturedStepMap::default();
    for line in lines {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Ok(row) = serde_json::from_str::<StepMapRow>(line)
            && let (Some(step_id), Some(step_name)) = (row.step_id, row.step_name)
        {
            if let Some(sluid) = row
                .sluid
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && let Some(job_id) = step_id.split('.').next().filter(|j| !j.is_empty())
            {
                map.sluid_to_job_id
                    .insert(sluid.to_string(), job_id.to_string());
            }
            map.step_names.insert(step_id, step_name);
        }
    }
    map
}

pub(super) fn resolve_scontrol_bin(scheduler: &SchedulerOptions) -> String {
    for configured in [&scheduler.sacct_bin, &scheduler.squeue_bin] {
        let path = Path::new(configured);
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            return parent.join("scontrol").to_string_lossy().into_owned();
        }
    }
    "scontrol".to_string()
}

/// Best-effort live Slurm 26.05+ SLUID lookup via `scontrol`/`sacct` invoked
/// ONLY when an unmapped SLUID cgroup path is actually observed on a live job.
/// Uses bounded scheduler command timeouts and configured binary paths, and
/// never runs on legacy clusters, local backends, or offline archives.
pub(super) fn probe_job_sluid_live(job_id: &str, scheduler: &SchedulerOptions) -> Option<String> {
    let scontrol_bin = resolve_scontrol_bin(scheduler);
    let mut scontrol_cmd = Command::new(&scontrol_bin);
    scontrol_cmd.args(["show", "job", "-o", job_id]);
    if let Ok(output) = run_scheduler_command(&mut scontrol_cmd, "scontrol", &scontrol_bin)
        && output.status.success()
    {
        let stdout = String::from_utf8_lossy(&output.stdout);
        for token in stdout.split_whitespace() {
            if let Some(sluid) = token.strip_prefix("SLUID=")
                && is_valid_sluid(sluid)
            {
                return Some(sluid.to_string());
            }
        }
    }
    let mut sacct_cmd = Command::new(&scheduler.sacct_bin);
    sacct_cmd.args([
        "--noheader",
        "--parsable2",
        "-X",
        "-j",
        job_id,
        "--format=JobID,SLUID",
    ]);
    if let Ok(output) = run_scheduler_command(&mut sacct_cmd, "sacct", &scheduler.sacct_bin)
        && output.status.success()
    {
        let stdout = String::from_utf8_lossy(&output.stdout);
        for line in stdout.lines() {
            let mut parts = line.split('|');
            if let (Some(jid), Some(sluid)) = (parts.next(), parts.next())
                && jid.trim() == job_id
                && is_valid_sluid(sluid.trim())
            {
                return Some(sluid.trim().to_string());
            }
        }
    }
    None
}

/// Fills a device row's `service`/`rank`/`local_rank` from the process rows
/// observed on the same GPU UUID in the same sample, but only when the value
/// is unanimous across every process on that device.
///
/// The single-service-per-UUID rule keeps attribution honest: a GPU shared by
/// two services, by another job's process (visible via nvidia-smi on
/// non-exclusive nodes), by MPS, or by any unattributed process stays null —
/// mixed or empty evidence never picks a winner.
pub(super) fn inherit_device_attribution(
    devices: &mut [GpuDeviceSample],
    processes: &[GpuProcessSample],
) {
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
    let mut skipped = 0usize;
    match load_gpu_snapshot(
        &metrics_dir,
        Some(&context),
        TailReadBudget::Bounded,
        None,
        &mut skipped,
    ) {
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
    let mut skipped = 0usize;
    match gpu_snapshot_from_rows(
        &metrics_dir,
        Some(&context),
        gpu_rows,
        TailReadBudget::Bounded,
        None,
        &mut skipped,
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
                .push(MetricReading::parse_str(device.utilization_gpu.as_deref()).non_negative());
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

/// Decodes `steps.jsonl` and `gpu_processes.jsonl` directly from in-memory
/// bytes and exercises service attribution and node summarization with zero
/// filesystem access.
#[cfg(any(test, feature = "fuzzing"))]
pub(in crate::job) fn summarize_in_memory_gpu_and_steps(
    job_id: &str,
    steps_bytes: &[u8],
    gpu_procs_bytes: &[u8],
    gpu_rows: &[GpuDeviceSampleRow],
    state: Option<&ServiceRuntimeStateFile>,
) -> Vec<GpuNodeSummary> {
    let steps_text = String::from_utf8_lossy(steps_bytes);
    let step_map = captured_step_map_from_lines(steps_text.lines());
    let (proc_rows, _skipped) = parse_telemetry_jsonl_bytes::<GpuProcessSampleRow>(gpu_procs_bytes);
    let attribution = state.map(|st| GpuAttributionContext::from_runtime_state(job_id, st));
    let processes: Vec<GpuProcessSample> = proc_rows
        .into_iter()
        .map(|row| {
            let resolved = attribution.as_ref().and_then(|context| {
                context.resolve_service_with_sluids(
                    &step_map.step_names,
                    &step_map.sluid_to_job_id,
                    row.cgroup.as_deref(),
                )
            });
            let (service, distributed) = match &resolved {
                Some((service, distributed)) => (Some(service.clone()), *distributed),
                None => (row.service, false),
            };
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
            GpuProcessSample {
                node: row.node,
                rank,
                local_rank,
                service,
                collector: row.collector,
                gpu_uuid: row.gpu_uuid,
                pid: row.pid,
                process_name: row.process_name,
                used_memory_mib: row.used_memory_mib,
            }
        })
        .collect();
    let deduped_processes = keep_last_row_per_key(processes, |process| {
        let pid = process.pid.clone()?;
        Some((process.node.clone(), process.gpu_uuid.clone(), pid))
    });
    let mut devices = deduplicate_gpu_devices(
        gpu_rows
            .iter()
            .cloned()
            .map(gpu_device_from_row)
            .collect::<Vec<_>>(),
    );
    inherit_device_attribution(&mut devices, &deduped_processes);
    summarize_gpu_nodes(&devices)
}
