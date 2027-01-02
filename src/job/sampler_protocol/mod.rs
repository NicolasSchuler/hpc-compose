//! Sampler wire-protocol models, MIG-aware GPU tick aggregation, Slurm step
//! CPU/RSS extraction, and recorded telemetry loaders.

mod gpu;
mod recorded;
mod slurm;
mod wire;

/// Current sampler wire-protocol version written to `meta.json` and the first
/// `events.jsonl` record. Legacy files without `sampler_protocol` load as
/// version `0`.
pub(crate) const CURRENT_SAMPLER_PROTOCOL: u32 = 1;

pub(crate) use self::gpu::{
    FleetTick, GpuMetricView, MigCoveredParents, aggregate_gpu_nodes, count_observed_compute_gpus,
    dedup_tick_gpu_rows, fleet_gpu_util_mean,
};
pub use self::recorded::load_collector_coverage_summaries;
pub(crate) use self::recorded::{RecordedTelemetry, load_collector_coverage_summaries_bounded};
pub(super) use self::slurm::RecordedSlurm;
pub(crate) use self::slurm::{
    SlurmPeakRss, estimated_step_rss_bytes, resolve_requested_cpus,
    scan_slurm_jsonl_peak_rss_bounded, slurm_job_cpu_utilization_series,
    step_from_slurm_sample_row,
};
pub(crate) use self::wire::{CpuSampleRow, DeviceKind, GpuDeviceSampleRow, MetricReading};
pub(super) use self::wire::{
    GpuProcessSampleRow, SamplerMetaFile, SlurmSampleRow, coverage_summary_is_current,
};

#[cfg(test)]
mod tests;
