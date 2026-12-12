use std::path::Path;

use anyhow::{Context, Result};
use serde::Deserialize;

use super::analytics::{find_tres_value, parse_tres_map};
use super::metadata_io::read_json;
use super::model::SubmissionRecord;
use super::record::is_regular_file_within_boundary;
use super::telemetry::{
    CollectorCoverageSummary, CollectorStatus, CoverageEvent, StepStats, append_telemetry_row,
    collector_coverage_summaries, load_coverage_events_bounded, metrics_dir_for_record_bounded,
    read_telemetry_jsonl, reconcile_coverage_with_events,
};

#[derive(Debug, Clone, Deserialize)]
pub(super) struct SamplerMetaFile {
    pub(super) interval_seconds: u64,
    pub(super) collectors: Vec<CollectorStatus>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GpuDeviceSampleRow {
    pub(crate) sampled_at: String,
    #[serde(default)]
    pub(crate) node: Option<String>,
    #[serde(default)]
    pub(crate) rank: Option<String>,
    #[serde(default)]
    pub(crate) local_rank: Option<String>,
    #[serde(default)]
    pub(crate) service: Option<String>,
    #[serde(default)]
    pub(crate) collector: Option<String>,
    #[serde(default)]
    pub(crate) vendor: Option<String>,
    #[serde(default)]
    pub(crate) device_kind: Option<String>,
    #[serde(default)]
    pub(crate) parent_uuid: Option<String>,
    #[serde(default)]
    pub(crate) mig_gi_id: Option<String>,
    #[serde(default)]
    pub(crate) mig_ci_id: Option<String>,
    #[serde(default)]
    pub(crate) mig_profile: Option<String>,
    pub(crate) index: Option<String>,
    pub(crate) uuid: Option<String>,
    pub(crate) name: Option<String>,
    pub(crate) utilization_gpu: Option<String>,
    pub(crate) utilization_memory: Option<String>,
    pub(crate) memory_used_mib: Option<String>,
    pub(crate) memory_total_mib: Option<String>,
    pub(crate) temperature_c: Option<String>,
    pub(crate) power_draw_w: Option<String>,
    pub(crate) power_limit_w: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct GpuProcessSampleRow {
    #[allow(dead_code)]
    pub(super) sampled_at: String,
    #[serde(default)]
    pub(super) node: Option<String>,
    #[serde(default)]
    pub(super) rank: Option<String>,
    #[serde(default)]
    pub(super) local_rank: Option<String>,
    #[serde(default)]
    pub(super) service: Option<String>,
    #[serde(default)]
    pub(super) collector: Option<String>,
    pub(super) gpu_uuid: Option<String>,
    pub(super) pid: Option<String>,
    pub(super) process_name: Option<String>,
    pub(super) used_memory_mib: Option<String>,
    /// Raw `/proc/<pid>/cgroup` content captured live by the sampler with
    /// newlines condensed to `;`. Parsed here (not in the job) so the cgroup
    /// v1/v2 layouts stay unit-testable against fixtures.
    #[serde(default)]
    pub(super) cgroup: Option<String>,
    /// `SLURM_PROCID` read live from `/proc/<pid>/environ`, if readable.
    #[serde(default)]
    pub(super) slurm_procid: Option<String>,
    /// `SLURM_LOCALID` read live from `/proc/<pid>/environ`, if readable.
    #[serde(default)]
    pub(super) slurm_localid: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CpuSampleRow {
    #[serde(default)]
    pub(crate) sampled_at: Option<String>,
    #[serde(default)]
    pub(crate) node: Option<String>,
    #[serde(default)]
    pub(crate) cpu_util_pct: Option<f64>,
    #[serde(default)]
    pub(super) core_count: Option<u64>,
    #[serde(default)]
    pub(super) loadavg_1m: Option<f64>,
}

/// One parse of the sampler data for a selected attempt. Keep the original
/// rows so integrations can use samples on both sides of a display window.
#[derive(Debug, Default)]
pub(crate) struct RecordedTelemetry {
    pub(super) meta: Option<SamplerMetaFile>,
    pub(super) meta_error: Option<String>,
    pub(crate) gpu_rows: Vec<GpuDeviceSampleRow>,
    pub(crate) cpu_rows: Vec<CpuSampleRow>,
    pub(crate) coverage_events: Vec<CoverageEvent>,
    /// Full-history readers and the watch worker also consume step metrics.
    /// Fleet status can defer them unless the watchdog needs memory evidence.
    pub(super) slurm: Option<RecordedSlurm>,
    pub(super) skipped_gpu: usize,
    pub(super) skipped_cpu: usize,
    pub(super) skipped_coverage: usize,
}

impl RecordedTelemetry {
    pub(super) fn load(metrics_dir: &Path, boundary: Option<&Path>) -> Self {
        let path = metrics_dir.join("meta.json");
        let mut data = Self::default();
        if is_regular_file_within_boundary(&path, boundary) {
            match read_json(&path) {
                Ok(meta) => data.meta = Some(meta),
                Err(error) => {
                    data.meta_error = Some(format!(
                        "failed to parse metrics sampler metadata at {}: {error}",
                        path.display()
                    ))
                }
            }
        }
        (data.gpu_rows, data.skipped_gpu) =
            read_telemetry_jsonl(&metrics_dir.join("gpu.jsonl"), boundary);
        (data.cpu_rows, data.skipped_cpu) =
            read_telemetry_jsonl(&metrics_dir.join("cpu.jsonl"), boundary);
        (data.coverage_events, data.skipped_coverage) =
            read_telemetry_jsonl(&metrics_dir.join("coverage.jsonl"), boundary);
        let (rows, skipped) = read_telemetry_jsonl(&metrics_dir.join("slurm.jsonl"), boundary);
        data.slurm = Some(RecordedSlurm { rows, skipped });
        data.with_coverage()
    }

    /// Decode the bounded lines of a fleet poll with the same rules as full history.
    pub(super) fn from_lines(
        meta: Option<SamplerMetaFile>,
        gpu: &[String],
        cpu: &[String],
        coverage: &[String],
    ) -> Self {
        let mut data = Self {
            meta,
            ..Self::default()
        };
        for line in gpu {
            append_telemetry_row(line, &mut data.gpu_rows, &mut data.skipped_gpu);
        }
        for line in cpu {
            append_telemetry_row(line, &mut data.cpu_rows, &mut data.skipped_cpu);
        }
        for line in coverage {
            append_telemetry_row(line, &mut data.coverage_events, &mut data.skipped_coverage);
        }
        data.with_coverage()
    }

    fn with_coverage(mut self) -> Self {
        if let Some(meta) = self.meta.as_mut() {
            reconcile_coverage_with_events(&mut meta.collectors, &self.coverage_events);
        }
        self
    }

    pub(super) fn reconciled_collectors(&self) -> Vec<CollectorStatus> {
        self.meta
            .as_ref()
            .map(|meta| meta.collectors.clone())
            .unwrap_or_default()
    }

    /// Only actual collector metadata can determine this fraction. A status
    /// view may add a placeholder for a legacy collector with unknown scope.
    pub(crate) fn legacy_coverage_fraction(&self, has_gpu_util: bool) -> Option<f64> {
        let preferred = if has_gpu_util { "gpu" } else { "cpu" };
        let coverage = self
            .meta
            .as_ref()?
            .collectors
            .iter()
            .find(|collector| collector.name == preferred)?
            .coverage
            .as_ref()?;
        Some((coverage.observed_nodes as f64 / coverage.expected_nodes.max(1) as f64).min(1.0))
    }

    pub(super) fn latest_timestamp(&self) -> Option<u64> {
        use crate::time_util::parse_rfc3339_utc_unix;
        self.coverage_events
            .iter()
            .map(|event| event.ts)
            .chain(
                self.gpu_rows
                    .iter()
                    .filter_map(|row| parse_rfc3339_utc_unix(&row.sampled_at)),
            )
            .chain(
                self.cpu_rows
                    .iter()
                    .filter_map(|row| parse_rfc3339_utc_unix(row.sampled_at.as_deref()?)),
            )
            .chain(
                self.slurm
                    .iter()
                    .flat_map(|data| &data.rows)
                    .filter_map(|row| parse_rfc3339_utc_unix(&row.sampled_at)),
            )
            .chain(
                self.meta
                    .iter()
                    .flat_map(|meta| &meta.collectors)
                    .filter_map(|collector| {
                        parse_rfc3339_utc_unix(collector.last_sampled_at.as_deref()?)
                    }),
            )
            .max()
    }

    pub(super) fn skipped(&self) -> usize {
        self.skipped_gpu + self.skipped_cpu + self.skipped_coverage
    }
}

#[derive(Debug, Default)]
pub(super) struct RecordedSlurm {
    pub(super) rows: Vec<SlurmSampleRow>,
    pub(super) skipped: usize,
}

impl RecordedSlurm {
    pub(super) fn from_lines(lines: &[String]) -> Self {
        let mut data = Self::default();
        for line in lines {
            append_telemetry_row(line, &mut data.rows, &mut data.skipped);
        }
        data
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct SlurmSampleRow {
    pub(super) sampled_at: String,
    pub(super) step_id: Option<String>,
    pub(super) ntasks: Option<String>,
    pub(super) ave_cpu: Option<String>,
    pub(super) ave_rss: Option<String>,
    pub(super) max_rss: Option<String>,
    pub(super) alloc_tres: Option<String>,
    pub(super) tres_usage_in_ave: Option<String>,
}

/// Reads only sampler metadata to summarize coverage for a tracked job.
#[must_use]
pub fn load_collector_coverage_summaries(
    record: &SubmissionRecord,
    expected_nodes: u32,
) -> Vec<CollectorCoverageSummary> {
    load_collector_coverage_summaries_bounded(record, expected_nodes, None)
}

/// Reads sampler metadata bounded by an optional canonical archive boundary and
/// reconciles sticky degradation from `coverage.jsonl`.
#[must_use]
pub(crate) fn load_collector_coverage_summaries_bounded(
    record: &SubmissionRecord,
    expected_nodes: u32,
    archive_boundary: Option<&Path>,
) -> Vec<CollectorCoverageSummary> {
    let meta_path = metrics_dir_for_record_bounded(record, archive_boundary).join("meta.json");
    if !is_regular_file_within_boundary(&meta_path, archive_boundary) {
        return Vec::new();
    }
    let Ok(mut meta) = read_json::<SamplerMetaFile>(&meta_path) else {
        return Vec::new();
    };
    let events = load_coverage_events_bounded(record, archive_boundary);
    reconcile_coverage_with_events(&mut meta.collectors, &events);
    collector_coverage_summaries(&meta.collectors, expected_nodes)
}

pub(crate) fn step_from_slurm_sample_row(row: SlurmSampleRow) -> Result<StepStats> {
    let step_id = required_json_string("step_id", row.step_id)?;
    let alloc_tres = row.alloc_tres.unwrap_or_default();
    let tres_usage_in_ave = row.tres_usage_in_ave.unwrap_or_default();
    let alloc_tres_map = parse_tres_map(&alloc_tres)
        .context(format!("failed to parse AllocTRES for step '{step_id}'"))?;
    let usage_tres_in_ave_map = parse_tres_map(&tres_usage_in_ave).context(format!(
        "failed to parse TRESUsageInAve for step '{step_id}'"
    ))?;

    Ok(StepStats {
        step_id,
        ntasks: row.ntasks.unwrap_or_default(),
        ave_cpu: row.ave_cpu.unwrap_or_default(),
        ave_rss: row.ave_rss.unwrap_or_default(),
        max_rss: row.max_rss.unwrap_or_default(),
        alloc_tres: alloc_tres.clone(),
        tres_usage_in_ave: tres_usage_in_ave.clone(),
        gpu_count: find_tres_value(&alloc_tres_map, "gres/gpu"),
        gpu_util: find_tres_value(&usage_tres_in_ave_map, "gres/gpuutil"),
        gpu_mem: find_tres_value(&usage_tres_in_ave_map, "gres/gpumem"),
        alloc_tres_map,
        usage_tres_in_ave_map,
    })
}

fn required_json_string(field: &str, value: Option<String>) -> Result<String> {
    value.context(format!("missing required field '{field}'"))
}

#[cfg(test)]
mod tests {
    use super::{
        CpuSampleRow, GpuDeviceSampleRow, GpuProcessSampleRow, SamplerMetaFile, SlurmSampleRow,
    };

    #[test]
    fn sampler_wire_rows_preserve_required_and_optional_fields() {
        let meta = serde_json::from_str::<SamplerMetaFile>(
            r#"{
                "interval_seconds": 15,
                "collectors": [{
                    "name": "gpu",
                    "enabled": true,
                    "available": true,
                    "note": null,
                    "last_sampled_at": "2026-08-12T12:00:00Z"
                }]
            }"#,
        )
        .expect("sampler metadata should deserialize");
        assert_eq!(meta.interval_seconds, 15);
        assert_eq!(meta.collectors.len(), 1);
        assert_eq!(meta.collectors[0].name, "gpu");

        let gpu = serde_json::from_str::<GpuDeviceSampleRow>(
            r#"{"sampled_at":"2026-08-12T12:00:00Z","node":"n1","uuid":"GPU-1"}"#,
        )
        .expect("GPU device row should deserialize");
        assert_eq!(gpu.sampled_at, "2026-08-12T12:00:00Z");
        assert_eq!(gpu.node.as_deref(), Some("n1"));
        assert_eq!(gpu.uuid.as_deref(), Some("GPU-1"));

        let process = serde_json::from_str::<GpuProcessSampleRow>(
            r#"{"sampled_at":"2026-08-12T12:00:00Z","pid":"42","cgroup":"0::/job"}"#,
        )
        .expect("GPU process row should deserialize");
        assert_eq!(process.pid.as_deref(), Some("42"));
        assert_eq!(process.cgroup.as_deref(), Some("0::/job"));

        let cpu = serde_json::from_str::<CpuSampleRow>(
            r#"{"node":"n1","cpu_util_pct":37.5,"core_count":8,"loadavg_1m":2.5}"#,
        )
        .expect("CPU row should deserialize");
        assert_eq!(cpu.node.as_deref(), Some("n1"));
        assert_eq!(cpu.cpu_util_pct, Some(37.5));

        let slurm = serde_json::from_str::<SlurmSampleRow>(
            r#"{"sampled_at":"2026-08-12T12:00:00Z","step_id":"42.0","ntasks":"8"}"#,
        )
        .expect("Slurm row should deserialize");
        assert_eq!(slurm.step_id.as_deref(), Some("42.0"));
        assert_eq!(slurm.ntasks.as_deref(), Some("8"));
    }

    #[test]
    fn sampler_wire_rows_keep_current_missing_field_semantics() {
        let gpu =
            serde_json::from_str::<GpuDeviceSampleRow>(r#"{"sampled_at":"2026-08-12T12:00:00Z"}"#)
                .expect("optional GPU fields should default to null");
        assert!(gpu.node.is_none());
        assert!(gpu.uuid.is_none());

        let process =
            serde_json::from_str::<GpuProcessSampleRow>(r#"{"sampled_at":"2026-08-12T12:00:00Z"}"#)
                .expect("optional GPU process fields should default to null");
        assert!(process.pid.is_none());
        assert!(process.cgroup.is_none());

        let cpu = serde_json::from_str::<CpuSampleRow>("{}")
            .expect("all CPU fields should default to null");
        assert!(cpu.node.is_none());
        assert!(cpu.cpu_util_pct.is_none());

        assert!(serde_json::from_str::<GpuDeviceSampleRow>("{}").is_err());
        assert!(serde_json::from_str::<GpuProcessSampleRow>("{}").is_err());
        assert!(serde_json::from_str::<SlurmSampleRow>("{}").is_err());
        assert!(serde_json::from_str::<SamplerMetaFile>(r#"{"collectors":[]}"#).is_err());
    }
}
