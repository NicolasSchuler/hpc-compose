//! Native metrics feasibility probe for Linux `perf_event_open`, NVML,
//! kernel tracepoints, and optional `nvidia-smi` baseline comparison.

#![deny(unsafe_op_in_unsafe_fn, clippy::undocumented_unsafe_blocks)]

mod nvml;
mod perf;
mod tracepoints;

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::Serialize;

use crate::time_util::unix_timestamp_now;

use self::nvml::{measure_nvidia_smi_once, probe_nvml};
use self::perf::probe_perf;
use self::tracepoints::probe_tracepoints;

/// Options for the native metrics feasibility probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsProbeOptions {
    /// Duration in seconds to run the synthetic CPU workload during the `perf` probe.
    pub duration_seconds: u64,
    /// Whether to time a one-shot `nvidia-smi` invocation for overhead comparison.
    pub compare_nvidia_smi: bool,
}

/// Top-level report produced by `hpc-compose metrics-probe`.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct MetricsProbeReport {
    /// Schema version of the probe report.
    pub schema_version: u32,
    /// Unix timestamp in seconds when the probe completed.
    pub generated_at_unix: u64,
    /// Configured synthetic workload duration in seconds.
    pub duration_seconds: u64,
    /// Detected host capability results across `perf`, NVML, and tracepoints.
    pub capabilities: MetricsProbeCapabilities,
    /// Sample measurements gathered from available probe backends.
    pub measurements: MetricsProbeMeasurements,
    /// Recommended native metrics collection strategy for this host.
    pub recommendation: MetricsProbeRecommendation,
}

/// Host capability probe outcomes across native telemetry interfaces.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct MetricsProbeCapabilities {
    /// Availability and permissions of Linux `perf_event_open` hardware counters.
    pub perf_event_open: PerfEventOpenCapability,
    /// Availability and supported event mask of dynamic NVML (`libnvidia-ml.so.1`).
    pub nvml: NvmlCapability,
    /// Visibility and permissions of kernel tracepoints and unprivileged eBPF.
    pub tracepoints: TracepointCapability,
}

/// Sample probe measurements captured from available native collectors.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct MetricsProbeMeasurements {
    /// Hardware counter sample from `perf_event_open`, when available.
    pub perf: Option<PerfMeasurement>,
    /// Per-device NVML query sample, when NVML initialized successfully.
    pub nvml: Option<NvmlMeasurement>,
    /// Optional one-shot `nvidia-smi` latency comparison measurement.
    pub nvidia_smi: Option<NvidiaSmiComparison>,
}

/// Recommended native telemetry collection mode derived from host capabilities.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MetricsProbeRecommendation {
    /// Only `perf_event_open` hardware counters are viable without extra privileges.
    PerfOnly,
    /// Both `perf_event_open` and dynamic NVML polling are available.
    PerfNvmlPolling,
    /// Tracing infrastructure exists, but elevated privileges are required for eBPF/tracepoints.
    AdminRequiredForEbpf,
    /// Neither native hardware counters nor tracing interfaces are viable on this host.
    NotViable,
}

/// Availability and diagnostic metadata for Linux `perf_event_open`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct PerfEventOpenCapability {
    /// Whether grouped hardware CPU cycle and instruction counters could be opened.
    pub available: bool,
    /// Value read from `/proc/sys/kernel/perf_event_paranoid`, if readable.
    pub perf_event_paranoid: Option<String>,
    /// Raw OS `errno` returned when opening or reading counters failed.
    pub errno: Option<i32>,
    /// Symbolic POSIX `errno` name (such as `"EACCES"` or `"EPERM"`), when recognized.
    pub errno_name: Option<String>,
    /// Human-readable status or remediation note.
    pub note: Option<String>,
}

/// Hardware counter measurement captured over the synthetic probe workload.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct PerfMeasurement {
    /// User-space CPU cycles counted during the workload.
    pub cycles: u64,
    /// User-space retired instructions counted during the workload.
    pub instructions: u64,
    /// Wall-clock elapsed time of the workload in nanoseconds.
    pub elapsed_ns: u128,
    /// Kernel `PERF_FORMAT_TOTAL_TIME_ENABLED` duration in nanoseconds.
    pub time_enabled_ns: u64,
    /// Kernel `PERF_FORMAT_TOTAL_TIME_RUNNING` duration in nanoseconds.
    pub time_running_ns: u64,
    /// Derived instructions per cycle (`instructions / cycles`), when `cycles > 0`.
    pub ipc: Option<f64>,
    /// Number of synthetic loop iterations executed during the measurement window.
    pub workload_iterations: u64,
}

/// Availability and event-registration capabilities of dynamic NVML.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct NvmlCapability {
    /// Whether `libnvidia-ml.so.1` loaded and `nvmlInit_v2` succeeded.
    pub available: bool,
    /// Shared library soname attempted for dynamic loading.
    pub library: String,
    /// Number of GPUs reported by `nvmlDeviceGetCount_v2`, when available.
    pub device_count: Option<u32>,
    /// Bitmask of NVML event types accepted by `nvmlDeviceRegisterEvents`.
    pub supported_event_mask: Option<u64>,
    /// Human-readable names corresponding to bits set in `supported_event_mask`.
    pub supported_event_names: Vec<String>,
    /// Human-readable status or failure explanation.
    pub note: Option<String>,
}

/// Collection of per-device NVML probe readings.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct NvmlMeasurement {
    /// Measurements queried for each NVML device index.
    pub devices: Vec<NvmlDeviceMeasurement>,
}

/// One GPU's query measurements collected directly through NVML.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct NvmlDeviceMeasurement {
    /// Zero-based NVML device index.
    pub index: u32,
    /// Reported GPU compute utilization percentage, when supported.
    pub utilization_gpu_percent: Option<u32>,
    /// Reported GPU memory controller utilization percentage, when supported.
    pub utilization_memory_percent: Option<u32>,
    /// Reported allocated GPU memory in bytes, when supported.
    pub memory_used_bytes: Option<u64>,
    /// Reported total GPU memory capacity in bytes, when supported.
    pub memory_total_bytes: Option<u64>,
    /// Instantaneous GPU power draw in milliwatts, when supported.
    pub power_draw_mw: Option<u32>,
    /// Cumulative GPU energy counter in millijoules, when supported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_energy_consumption_mj: Option<u64>,
    /// Number of running compute processes reported on the device, when supported.
    pub process_count: Option<u32>,
    /// Semicolon-separated non-fatal query warnings for individual NVML calls.
    pub note: Option<String>,
}

/// One-shot latency and exit status comparison for invoking `nvidia-smi`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct NvidiaSmiComparison {
    /// Whether `nvidia-smi` ran and exited with status 0.
    pub available: bool,
    /// Wall-clock duration of the `nvidia-smi` invocation in nanoseconds.
    pub elapsed_ns: Option<u128>,
    /// Process exit code returned by `nvidia-smi`, if it exited normally.
    pub status: Option<i32>,
    /// Failure detail or captured stderr/stdout when `nvidia-smi` did not succeed.
    pub note: Option<String>,
}

/// Kernel tracepoint filesystem and unprivileged BPF visibility report.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct TracepointCapability {
    /// Detected tracefs mount path (`/sys/kernel/tracing` or `/sys/kernel/debug/tracing`).
    pub tracing_root: Option<PathBuf>,
    /// Whether `available_events` under `tracing_root` was readable.
    pub available_events_readable: bool,
    /// Value read from `/proc/sys/kernel/unprivileged_bpf_disabled`, if readable.
    pub unprivileged_bpf_disabled: Option<String>,
    /// Probe results for representative syscall, block, and network tracepoints.
    pub selected_tracepoints: Vec<TracepointProbe>,
    /// Diagnostic explanation when tracefs or `available_events` could not be read.
    pub note: Option<String>,
}

/// Visibility probe result for one kernel tracepoint event.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct TracepointProbe {
    /// Tracepoint path relative to `events/` (such as `"syscalls/sys_enter_read"`).
    pub name: String,
    /// Whether the tracepoint appeared in `available_events` or had a readable event ID.
    pub available: bool,
    /// Numeric tracepoint event ID parsed from `events/<name>/id`, if readable.
    pub id: Option<u64>,
    /// Diagnostic note when the tracepoint was not accessible.
    pub note: Option<String>,
}

/// Builds a native/event-oriented metrics feasibility report.
pub fn build_metrics_probe_report(options: MetricsProbeOptions) -> Result<MetricsProbeReport> {
    let duration = Duration::from_secs(options.duration_seconds);
    let (perf_capability, perf_measurement) = probe_perf(duration);
    let (nvml_capability, nvml_measurement) = probe_nvml();
    let tracepoints = probe_tracepoints();
    let nvidia_smi = options.compare_nvidia_smi.then(measure_nvidia_smi_once);
    let recommendation = choose_recommendation(
        &perf_capability,
        &nvml_capability,
        &tracepoints,
        perf_measurement.as_ref(),
    );

    Ok(MetricsProbeReport {
        schema_version: 1,
        generated_at_unix: unix_timestamp_now(),
        duration_seconds: options.duration_seconds,
        capabilities: MetricsProbeCapabilities {
            perf_event_open: perf_capability,
            nvml: nvml_capability,
            tracepoints,
        },
        measurements: MetricsProbeMeasurements {
            perf: perf_measurement,
            nvml: nvml_measurement,
            nvidia_smi,
        },
        recommendation,
    })
}

fn choose_recommendation(
    perf: &PerfEventOpenCapability,
    nvml: &NvmlCapability,
    tracepoints: &TracepointCapability,
    perf_measurement: Option<&PerfMeasurement>,
) -> MetricsProbeRecommendation {
    if perf.available && nvml.available {
        MetricsProbeRecommendation::PerfNvmlPolling
    } else if perf.available || perf_measurement.is_some() {
        MetricsProbeRecommendation::PerfOnly
    } else if tracepoints.available_events_readable || tracepoints.tracing_root.is_some() {
        MetricsProbeRecommendation::AdminRequiredForEbpf
    } else {
        MetricsProbeRecommendation::NotViable
    }
}

pub(super) fn read_trimmed(path: &Path) -> Option<String> {
    fs::read_to_string(path)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Serializes a metrics probe report as pretty JSON.
pub fn serialize_metrics_probe_report(report: &MetricsProbeReport) -> Result<String> {
    serde_json::to_string_pretty(report).context("failed to serialize metrics probe report")
}

/// Validates metrics probe options before running the probe.
pub fn validate_metrics_probe_options(options: MetricsProbeOptions) -> Result<()> {
    if options.duration_seconds > 3_600 {
        bail!("metrics-probe --duration-seconds must be at most 3600");
    }
    Ok(())
}

#[cfg(test)]
mod tests;
