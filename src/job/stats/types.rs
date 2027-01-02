//! Public snapshot models, options, and service GPU attribution types for `hpc-compose stats`.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::job::accounting::AccountingSnapshot;
use crate::job::model::SubmissionRecord;
use crate::job::phases::PhaseTelemetryReport;
use crate::job::runtime_state::FirstFailure;
use crate::job::sampler_protocol::GpuMetricView;
use crate::job::scheduler::{SchedulerOptions, SchedulerStatus};
use crate::job::telemetry::{CollectorStatus, HostFacts, StepStats};
use crate::job::telemetry_summary::RunTelemetrySummary;
use crate::job::watchdog::WatchdogSnapshot;

/// Combined metrics and scheduler view returned by the `stats` command.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct StatsSnapshot {
    /// Tracked or queried Slurm/local job identifier.
    pub job_id: String,
    /// Submission record associated with the job, when tracked locally or in an archive.
    #[schemars(with = "Option<crate::job::model::PublicSubmission<'static>>")]
    #[serde(serialize_with = "SubmissionRecord::serialize_optional_observation")]
    pub record: Option<SubmissionRecord>,
    /// Resolved job-local metrics directory inspected for sampler files.
    pub metrics_dir: Option<PathBuf>,
    /// Scheduler or archive-derived job status snapshot.
    pub scheduler: SchedulerStatus,
    /// Whether any step, GPU, or CPU metrics were available for the job.
    pub available: bool,
    /// Explanation when no runtime metrics were available.
    pub reason: Option<String>,
    /// Metrics data source label (such as `"sampler"`, `"sampler+sstat"`, `"sstat"`, or `"archive"`).
    pub source: String,
    /// Non-fatal diagnostic, warning, and sampler notes collected while building the snapshot.
    pub notes: Vec<String>,
    /// Latest job-local sampler snapshot, when sampler metadata exists.
    pub sampler: Option<SamplerSnapshot>,
    /// Observed Slurm step metrics from the sampler or live `sstat` fallback.
    pub steps: Vec<StepStats>,
    /// Optional `sacct` accounting snapshot when `--accounting` was requested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting: Option<AccountingSnapshot>,
    /// First observed service failure from runtime state, if any.
    pub first_failure: Option<FirstFailure>,
    /// Stall/idle watchdog assessment derived from observed telemetry and state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchdog: Option<WatchdogSnapshot>,
    /// Optional deterministic run-level telemetry rollup when `--summary` was requested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<RunTelemetrySummary>,
    /// Optional per-phase boundary-clipped telemetry report when `--by-phase` was requested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phases: Option<PhaseTelemetryReport>,
    /// Optional allowlisted hardware and runtime facts from `host.json`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_facts: Option<HostFacts>,
    /// Current requeue attempt number recorded in runtime state, when available.
    pub attempt: Option<u32>,
    /// Whether this execution resumed from an earlier checkpoint/requeue attempt.
    pub is_resume: Option<bool>,
    /// Checkpoint or resume directory recorded in runtime state, when configured.
    pub resume_dir: Option<PathBuf>,
}

/// Snapshot of the job-local metrics sampler outputs.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct SamplerSnapshot {
    /// Configured sampler polling interval in seconds from `meta.json`.
    pub interval_seconds: u64,
    /// Availability and node coverage metadata for each configured collector.
    pub collectors: Vec<CollectorStatus>,
    /// Latest GPU device, per-node summary, and process snapshot, if collected.
    pub gpu: Option<GpuSnapshot>,
    /// Latest Slurm step metrics group recorded by the sampler, if collected.
    pub slurm: Option<SlurmSamplerSnapshot>,
    /// Latest host CPU utilization snapshot across nodes, if collected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<CpuSnapshot>,
}

/// Sampled host CPU telemetry collected from `/proc/stat` by the job-local
/// sampler.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CpuSnapshot {
    /// RFC-3339 UTC timestamp of the newest CPU sample group.
    pub sampled_at: String,
    /// Per-node CPU readings captured at `sampled_at`.
    pub nodes: Vec<CpuNodeSample>,
    /// Aggregated cross-node CPU utilization summary.
    pub summary: CpuSummary,
}

/// One node's latest sampled CPU utilization row.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct CpuNodeSample {
    /// Hostname or pseudonym of the sampled node.
    pub node: Option<String>,
    /// Host CPU utilization percentage over the preceding sampling interval.
    pub cpu_util_pct: Option<f64>,
    /// Logical CPU core count reported on the node.
    pub core_count: Option<u64>,
    /// One-minute load average reported on the node.
    pub loadavg_1m: Option<f64>,
}

/// Cross-node rollup of the latest CPU utilization sample.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct CpuSummary {
    /// Number of distinct nodes represented in the latest CPU sample group.
    pub node_count: usize,
    /// Mean CPU utilization percentage across nodes with finite readings.
    pub mean_util_pct: Option<f64>,
    /// Maximum CPU utilization percentage across nodes with finite readings.
    pub max_util_pct: Option<f64>,
    /// Sum of reported CPU core counts across sampled nodes.
    pub total_core_count: Option<u64>,
}

/// GPU telemetry snapshot collected by the job-local sampler.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct GpuSnapshot {
    /// RFC-3339 UTC timestamp of the newest GPU sample group.
    pub sampled_at: String,
    /// MIG-aware per-node GPU rollups derived from `gpus`.
    pub nodes: Vec<GpuNodeSummary>,
    /// Individual GPU device and MIG slice rows sampled at `sampled_at`.
    pub gpus: Vec<GpuDeviceSample>,
    /// Running GPU compute processes sampled at `sampled_at`.
    pub processes: Vec<GpuProcessSample>,
}

/// Per-node GPU summary derived from the latest sampler rows.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct GpuNodeSummary {
    /// Hostname or pseudonym of the node.
    pub node: Option<String>,
    /// Number of compute GPU devices on the node (MIG slices replace covered parents).
    pub gpu_count: usize,
    /// Mean GPU compute utilization percentage across devices on the node.
    pub avg_utilization_gpu: Option<f64>,
    /// Total GPU memory currently allocated across devices on the node, in MiB.
    pub memory_used_mib: Option<u64>,
    /// Total GPU memory capacity across devices on the node, in MiB.
    pub memory_total_mib: Option<u64>,
    /// Summed physical GPU board power draw on the node, in watts.
    pub power_draw_w: Option<f64>,
    /// Summed physical GPU board power limit on the node, in watts.
    pub power_limit_w: Option<f64>,
}

/// One sampled GPU device record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct GpuDeviceSample {
    /// Hostname or pseudonym of the node hosting this GPU.
    pub node: Option<String>,
    /// Attributed Slurm global rank (`SLURM_PROCID`) for distributed services, when unanimous.
    pub rank: Option<String>,
    /// Attributed Slurm local rank (`SLURM_LOCALID`) for distributed services, when unanimous.
    pub local_rank: Option<String>,
    /// Attributed hpc-compose service name when every process on the GPU belongs to one service.
    pub service: Option<String>,
    /// Sampler collector backend name that produced this row.
    pub collector: Option<String>,
    /// GPU hardware vendor label (such as `"nvidia"` or `"amd"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vendor: Option<String>,
    /// Device row kind (`"physical"` or `"mig"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_kind: Option<String>,
    /// Physical parent GPU UUID when `device_kind` is `"mig"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_uuid: Option<String>,
    /// NVIDIA MIG GPU instance identifier, when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mig_gi_id: Option<String>,
    /// NVIDIA MIG compute instance identifier, when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mig_ci_id: Option<String>,
    /// NVIDIA MIG profile name (such as `"3g.40gb"`), when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mig_profile: Option<String>,
    /// Device index reported by the GPU driver or tool.
    pub index: Option<String>,
    /// Device UUID or redacted device pseudonym.
    pub uuid: Option<String>,
    /// GPU product model name.
    pub name: Option<String>,
    /// Raw GPU compute utilization reading string.
    pub utilization_gpu: Option<String>,
    /// Raw GPU memory controller utilization reading string.
    pub utilization_memory: Option<String>,
    /// Raw GPU memory used reading string (MiB).
    pub memory_used_mib: Option<String>,
    /// Raw GPU total memory reading string (MiB).
    pub memory_total_mib: Option<String>,
    /// Raw GPU temperature reading string (degrees Celsius).
    pub temperature_c: Option<String>,
    /// Raw GPU power draw reading string (watts).
    pub power_draw_w: Option<String>,
    /// Raw GPU power limit reading string (watts).
    pub power_limit_w: Option<String>,
}

impl GpuDeviceSample {
    /// Borrows this device sample as a [`GpuMetricView`] for shared MIG-aware aggregation.
    #[must_use]
    pub(crate) fn as_metric_view(&self) -> GpuMetricView<'_> {
        GpuMetricView {
            sampled_at: None,
            node: self.node.as_deref(),
            device_kind: self.device_kind.as_deref(),
            parent_uuid: self.parent_uuid.as_deref(),
            index: self.index.as_deref(),
            uuid: self.uuid.as_deref(),
            utilization_gpu: self.utilization_gpu.as_deref(),
            memory_used_mib: self.memory_used_mib.as_deref(),
            memory_total_mib: self.memory_total_mib.as_deref(),
            power_draw_w: self.power_draw_w.as_deref(),
            power_limit_w: self.power_limit_w.as_deref(),
        }
    }
}

/// One sampled GPU process record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct GpuProcessSample {
    /// Hostname or pseudonym of the node running the process.
    pub node: Option<String>,
    /// Attributed Slurm global rank (`SLURM_PROCID`) for distributed services.
    pub rank: Option<String>,
    /// Attributed Slurm local rank (`SLURM_LOCALID`) for distributed services.
    pub local_rank: Option<String>,
    /// Attributed hpc-compose service name resolved via cgroup and step map.
    pub service: Option<String>,
    /// Sampler collector backend name that observed this process.
    pub collector: Option<String>,
    /// UUID of the GPU device or MIG slice used by the process.
    pub gpu_uuid: Option<String>,
    /// Host process identifier (PID) string.
    pub pid: Option<String>,
    /// Executable or command name reported by the GPU driver.
    pub process_name: Option<String>,
    /// GPU memory used by this process (MiB).
    pub used_memory_mib: Option<String>,
}

/// Slurm metrics sampler output for all observed steps.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct SlurmSamplerSnapshot {
    /// RFC-3339 UTC timestamp of the newest Slurm step sample group.
    pub sampled_at: String,
    /// Deduplicated step metrics recorded at `sampled_at`.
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

/// GPU use the sampler attributes to one service in its newest sample, see
/// [`super::latest_service_gpu_attribution`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ServiceGpuAttribution {
    /// GPU devices attributed to the service.
    pub gpu_count: u32,
    /// Mean utilization of those devices in percent; `None` when none of
    /// them reported a utilization reading.
    pub gpu_util_pct: Option<f64>,
}
