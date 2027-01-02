use std::fs;
use std::path::PathBuf;

use super::*;
use crate::insight::files::{
    STATUS_ERROR_LINE_CHARS, last_error_line, likely_failure_cause, read_tail_lines,
};
use crate::insight::run_telemetry::{PatternBriefInputs, TelemetryBriefInputs, telemetry_brief};
use crate::job::observations::{
    MetricsTail, STATUS_GPU_HISTORY_LEN, STATUS_METRICS_TAIL_INITIAL_BYTES,
    STATUS_METRICS_TAIL_MAX_BYTES, SchedulerOptions, brief_cache_path,
    entry_is_locally_known_terminal, format_event_link, history_slot_seconds,
    metrics_latest_tick_window_seconds, metrics_line_timestamp, metrics_tail_window_seconds,
    read_metrics_tail, try_load_cached_terminal_brief, try_write_cached_terminal_brief,
    wall_elapsed_seconds,
};
use crate::job::repository::{
    JobInventoryEntry, SubmissionBackend, runtime_job_root_for_record, scan_job_inventory,
};

mod enrichment_and_cache;
mod services_and_wire;
mod telemetry;

#[derive(serde::Deserialize)]
struct RemoteJobsListEnvelope {
    #[serde(default)]
    jobs: Vec<JobInventoryEntry>,
}

fn gpu_row(ts: &str, node: &str, util: serde_json::Value) -> String {
    serde_json::json!({
        "sampled_at": ts,
        "node": node,
        "device_kind": "physical",
        "utilization_gpu": util,
        "memory_used_mib": "1000",
        "memory_total_mib": 40000,
        "power_draw_w": "150.5",
        "power_limit_w": 400.0,
    })
    .to_string()
}

/// RFC 3339 time `offset` seconds after 2026-12-01T10:00:00Z.
fn stamp(offset: u64) -> String {
    format!(
        "2026-12-01T{:02}:{:02}:{:02}Z",
        10 + offset / 3600,
        offset / 60 % 60,
        offset % 60
    )
}

/// Unix time of `stamp(0)`.
fn t0() -> u64 {
    crate::job::observations::parse_scheduler_timestamp(&stamp(0)).expect("t0")
}

/// A physical GPU row as the `nvidia-smi` sampler writes it: every
/// reading a string.
fn sampler_gpu_row_with_memory(
    offset: u64,
    node: &str,
    index: u32,
    util: u64,
    memory_used_mib: u64,
) -> String {
    serde_json::json!({
        "sampled_at": stamp(offset),
        "node": node,
        "collector": "nvidia-smi",
        "vendor": "nvidia",
        "device_kind": "gpu",
        "index": index.to_string(),
        "uuid": format!("GPU-{node}-{index}"),
        "name": "NVIDIA A100-SXM4-80GB",
        "utilization_gpu": util.to_string(),
        "utilization_memory": "40",
        "memory_used_mib": memory_used_mib.to_string(),
        "memory_total_mib": "81920",
        "temperature_c": "60",
        "power_draw_w": "250.0",
        "power_limit_w": "400.0",
    })
    .to_string()
}

fn sampler_gpu_row(offset: u64, node: &str, index: u32, util: u64) -> String {
    sampler_gpu_row_with_memory(offset, node, index, util, 40_000)
}

/// A CPU row as the sampler writes it.
fn sampler_cpu_row(offset: u64, node: &str, util: f64) -> String {
    serde_json::json!({
        "sampled_at": stamp(offset),
        "node": node,
        "cpu_util_pct": util,
        "core_count": 76,
        "loadavg_1m": 12.5,
    })
    .to_string()
}

/// A coverage record as the sampler writes it.
fn sampler_coverage_row(offset: u64, collector: &str, expected: u32, observed: u32) -> String {
    serde_json::json!({
        "sampled_at": stamp(offset),
        "ts": t0() + offset,
        "collector": collector,
        "scope": "allocation",
        "expected_nodes": expected,
        "observed_nodes": observed,
        "degraded": observed < expected,
    })
    .to_string()
}

fn whole_file(lines: &[String]) -> MetricsTail {
    MetricsTail {
        lines: lines.to_vec(),
        reaches_file_start: true,
    }
}

/// The brief of a job that is not running, from tails that hold their
/// whole file.
fn telemetry_brief_from_lines(
    gpu: &[String],
    cpu: &[String],
    coverage: &[String],
    expected_nodes: usize,
    interval_seconds: Option<u64>,
) -> Option<crate::job::repository::InventoryTelemetryBrief> {
    telemetry_brief(
        &whole_file(gpu),
        &whole_file(cpu),
        &whole_file(coverage),
        &TelemetryBriefInputs {
            expected_nodes,
            interval_seconds,
            window: None,
            known_wall_seconds: None,
            patterns: None,
        },
    )
}

/// The brief of a running one-node job with a 5 s sampler and no
/// declared phases.
fn running_brief(
    gpu: &MetricsTail,
    cpu: &[String],
    coverage_already_reported: bool,
) -> crate::job::repository::InventoryTelemetryBrief {
    telemetry_brief(
        gpu,
        &whole_file(cpu),
        &whole_file(&[]),
        &TelemetryBriefInputs {
            expected_nodes: 1,
            interval_seconds: Some(5),
            window: None,
            known_wall_seconds: None,
            patterns: Some(PatternBriefInputs {
                coverage_already_reported,
                declared_idle_gpu: &|_| Vec::new(),
            }),
        },
    )
    .expect("brief")
}

fn finding_ids(brief: &crate::job::repository::InventoryTelemetryBrief) -> Vec<&str> {
    brief
        .pattern_findings
        .iter()
        .map(|finding| finding.id.as_str())
        .collect()
}
