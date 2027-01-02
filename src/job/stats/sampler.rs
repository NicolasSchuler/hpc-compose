//! Job-local sampler snapshot loaders for GPU, CPU, and Slurm step JSONL streams.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};

use crate::job::metadata_io::read_json;
use crate::job::polling::read_metrics_tail;
use crate::job::record::{is_regular_file_within_boundary, path_within_boundary};
use crate::job::sampler_protocol::{
    CpuSampleRow, GpuDeviceSampleRow, GpuProcessSampleRow, RecordedTelemetry, SamplerMetaFile,
    SlurmSampleRow, aggregate_gpu_nodes, coverage_summary_is_current, step_from_slurm_sample_row,
};
use crate::job::scheduler::SchedulerOptions;
use crate::job::telemetry::CollectorStatus;
use crate::spec::MetricsCollector;
use crate::tracked_paths::{MetricsFile, STEP_MAP_FILE_NAME};

use super::gpu_attribution::{
    CapturedStepMap, CgroupJobRef, GpuAttributionContext, captured_step_map_from_lines,
    inherit_device_attribution, load_captured_step_map, parse_cgroup_job_step,
    probe_job_sluid_live,
};
use super::jsonl_tail::{
    TailReadBudget, keep_last_row_per_key, latest_ordered_jsonl_group,
    ordered_jsonl_group_for_timestamp,
};
use super::types::{
    CpuNodeSample, CpuSnapshot, CpuSummary, GpuDeviceSample, GpuNodeSummary, GpuProcessSample,
    GpuSnapshot, SamplerSnapshot, SlurmSamplerSnapshot,
};

#[derive(Debug, Default)]
pub(in crate::job) struct SamplerLoadOutcome {
    pub(in crate::job) sampler: Option<SamplerSnapshot>,
    pub(in crate::job) notes: Vec<String>,
    /// True when `meta.json` already carried up-to-date sticky coverage
    /// summaries (`coverage_summary_complete: true` and `coverage.jsonl` mtime
    /// <= `meta.json` mtime), allowing callers to skip reading `coverage.jsonl`.
    pub(in crate::job) coverage_summary_complete: bool,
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
        None,
    )
}

pub(super) fn load_sampler_snapshot_bounded(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
    archive_boundary: Option<&Path>,
    recorded: Option<&RecordedTelemetry>,
    budget: TailReadBudget,
    live_sluid_scheduler: Option<&SchedulerOptions>,
) -> SamplerLoadOutcome {
    if !metrics_dir.is_dir() || !path_within_boundary(metrics_dir, archive_boundary) {
        return SamplerLoadOutcome::default();
    }

    let (meta, coverage_summary_complete) = if let Some(samples) = recorded {
        let Some(meta) = samples.meta.clone() else {
            return SamplerLoadOutcome {
                sampler: None,
                notes: samples.meta_error.iter().cloned().collect(),
                coverage_summary_complete: false,
            };
        };
        (meta, true)
    } else {
        let meta_path = MetricsFile::Meta.path_in(metrics_dir);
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
                    coverage_summary_complete: false,
                };
            }
        };
        let cov_complete = coverage_summary_is_current(
            &meta,
            &meta_path,
            &MetricsFile::Coverage.path_in(metrics_dir),
        );
        (meta, cov_complete)
    };
    let mut notes = meta
        .protocol_version_warning()
        .into_iter()
        .chain(
            meta.collectors
                .iter()
                .filter(|collector| collector.enabled)
                .filter_map(|collector| {
                    collector
                        .note
                        .as_ref()
                        .map(|note| format!("metrics collector '{}': {note}", collector.name))
                }),
        )
        .collect::<Vec<_>>();

    let optional_regular_in_boundary = |file: &Path| {
        fs::symlink_metadata(file).is_err()
            || is_regular_file_within_boundary(file, archive_boundary)
    };
    let gpu_files_ok = MetricsCollector::Gpu
        .all_metrics_files()
        .iter()
        .all(|file| optional_regular_in_boundary(&file.path_in(metrics_dir)))
        && optional_regular_in_boundary(&metrics_dir.join(STEP_MAP_FILE_NAME));
    let gpu = if collector_enabled(&meta.collectors, MetricsCollector::Gpu) && gpu_files_ok {
        let mut skipped_gpu = 0usize;
        let result = if let Some(samples) = recorded {
            gpu_snapshot_from_rows(
                metrics_dir,
                attribution,
                &samples.gpu_rows,
                budget,
                live_sluid_scheduler,
                &mut skipped_gpu,
            )
        } else {
            load_gpu_snapshot(
                metrics_dir,
                attribution,
                budget,
                live_sluid_scheduler,
                &mut skipped_gpu,
            )
        };
        if skipped_gpu > 0 {
            notes.push(format!(
                "skipped {skipped_gpu} malformed GPU sampler row(s)"
            ));
        }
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

    let slurm_file_ok =
        optional_regular_in_boundary(&MetricsCollector::Slurm.metrics_file().path_in(metrics_dir));
    let slurm = if collector_enabled(&meta.collectors, MetricsCollector::Slurm) && slurm_file_ok {
        let result = if let Some(slurm) = recorded.and_then(|data| data.slurm.as_ref()) {
            if slurm.skipped > 0 {
                notes.push(format!(
                    "skipped {} malformed Slurm sampler row(s)",
                    slurm.skipped
                ));
            }
            slurm_snapshot_from_rows(&slurm.rows)
        } else {
            let mut skipped_slurm = 0usize;
            let res = load_slurm_sampler_snapshot(metrics_dir, budget, &mut skipped_slurm);
            if skipped_slurm > 0 {
                notes.push(format!(
                    "skipped {skipped_slurm} malformed Slurm sampler row(s)"
                ));
            }
            res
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

    let cpu_file_ok =
        optional_regular_in_boundary(&MetricsCollector::Cpu.metrics_file().path_in(metrics_dir));
    let cpu = if collector_enabled(&meta.collectors, MetricsCollector::Cpu) && cpu_file_ok {
        let result = if let Some(samples) = recorded {
            Ok(cpu_snapshot_from_rows(&samples.cpu_rows))
        } else {
            let mut skipped_cpu = 0usize;
            let res = load_cpu_snapshot(metrics_dir, &mut skipped_cpu);
            if skipped_cpu > 0 {
                notes.push(format!(
                    "skipped {skipped_cpu} malformed CPU sampler row(s)"
                ));
            }
            res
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
        coverage_summary_complete,
    }
}

/// Loads the latest per-node CPU sample group from `cpu.jsonl` and rolls it up
/// into a cross-node summary. Multiple rows share the newest `sampled_at` (one
/// per node on multi-node jobs); the last row seen for a node wins.
pub(super) fn load_cpu_snapshot(
    metrics_dir: &Path,
    skipped_out: &mut usize,
) -> Result<Option<CpuSnapshot>> {
    let path = MetricsFile::Cpu.path_in(metrics_dir);
    let (lines, skipped) = latest_ordered_jsonl_group(&path, TailReadBudget::WholeFile)?;
    *skipped_out += skipped;
    if lines.is_empty() && skipped > 0 {
        bail!(
            "skipped {skipped} malformed line(s) and found no valid samples in {}",
            path.display()
        );
    }
    let mut rows = Vec::with_capacity(lines.len());
    for line in lines {
        rows.push(serde_json::from_str(&line.text).with_context(|| {
            format!(
                "failed to parse {} line {}",
                path.display(),
                line.error_line_number(&path)
            )
        })?);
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

pub(super) fn collector_enabled(
    collectors: &[CollectorStatus],
    collector: MetricsCollector,
) -> bool {
    collectors
        .iter()
        .find(|status| status.collector_kind() == Some(collector))
        .is_some_and(|status| status.enabled)
}

pub(super) fn load_gpu_snapshot(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
    budget: TailReadBudget,
    live_sluid_scheduler: Option<&SchedulerOptions>,
    skipped_out: &mut usize,
) -> Result<Option<GpuSnapshot>> {
    let gpu_path = MetricsFile::Gpu.path_in(metrics_dir);
    let Some((sampled_at, devices)) = load_latest_gpu_devices(&gpu_path, budget, skipped_out)?
    else {
        return Ok(None);
    };
    gpu_snapshot_for_devices(
        metrics_dir,
        attribution,
        budget,
        sampled_at,
        devices,
        live_sluid_scheduler,
        skipped_out,
    )
}

pub(super) fn gpu_snapshot_from_rows(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
    rows: &[GpuDeviceSampleRow],
    budget: TailReadBudget,
    live_sluid_scheduler: Option<&SchedulerOptions>,
    skipped_out: &mut usize,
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
        live_sluid_scheduler,
        skipped_out,
    )
}

fn gpu_snapshot_for_devices(
    metrics_dir: &Path,
    attribution: Option<&GpuAttributionContext>,
    budget: TailReadBudget,
    sampled_at: String,
    mut devices: Vec<GpuDeviceSample>,
    live_sluid_scheduler: Option<&SchedulerOptions>,
    skipped_out: &mut usize,
) -> Result<Option<GpuSnapshot>> {
    let step_path = metrics_dir.join(STEP_MAP_FILE_NAME);
    let mut step_map = match budget {
        TailReadBudget::WholeFile => load_captured_step_map(&step_path),
        TailReadBudget::Bounded => {
            // The step map records changes only. Look back as far as the
            // fleet budget allows and leave unobserved bindings unknown.
            let rows = read_metrics_tail(&step_path, u64::MAX);
            captured_step_map_from_lines(rows.lines.iter().map(String::as_str))
        }
    };
    let processes = load_gpu_processes_for_timestamp(
        &MetricsFile::GpuProcesses.path_in(metrics_dir),
        &sampled_at,
        attribution,
        &mut step_map,
        budget,
        live_sluid_scheduler,
        skipped_out,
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

pub(super) fn load_latest_gpu_devices(
    path: &Path,
    budget: TailReadBudget,
    skipped_out: &mut usize,
) -> Result<Option<(String, Vec<GpuDeviceSample>)>> {
    let (lines, skipped) = latest_ordered_jsonl_group(path, budget)?;
    *skipped_out += skipped;
    let Some(first_line) = lines.first() else {
        if skipped > 0 {
            bail!(
                "skipped {skipped} malformed line(s) and found no valid samples in {}",
                path.display()
            );
        }
        return Ok(None);
    };
    let latest_sampled_at = first_line.sampled_at.clone();
    let mut devices = Vec::with_capacity(lines.len());

    for line in lines {
        let row: GpuDeviceSampleRow = serde_json::from_str(&line.text).with_context(|| {
            format!(
                "failed to parse {} line {}",
                path.display(),
                line.error_line_number(path)
            )
        })?;
        devices.push(gpu_device_from_row(row));
    }
    Ok(Some((latest_sampled_at, deduplicate_gpu_devices(devices))))
}

pub(super) fn deduplicate_gpu_devices(devices: Vec<GpuDeviceSample>) -> Vec<GpuDeviceSample> {
    keep_last_row_per_key(devices, |device| {
        let identity = match (&device.uuid, &device.index) {
            (Some(uuid), _) => ("uuid", uuid.clone()),
            (None, Some(index)) => ("index", index.clone()),
            (None, None) => return None,
        };
        Some((device.node.clone(), device.device_kind.clone(), identity))
    })
}

pub(super) fn gpu_device_from_row(row: GpuDeviceSampleRow) -> GpuDeviceSample {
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

pub(super) fn summarize_gpu_nodes(devices: &[GpuDeviceSample]) -> Vec<GpuNodeSummary> {
    aggregate_gpu_nodes(devices.iter().map(GpuDeviceSample::as_metric_view))
        .into_iter()
        .map(|agg| GpuNodeSummary {
            node: agg.node,
            gpu_count: agg.gpu_count,
            avg_utilization_gpu: agg.avg_utilization_gpu,
            memory_used_mib: agg.memory_used_mib,
            memory_total_mib: agg.memory_total_mib,
            power_draw_w: agg.power_draw_w,
            power_limit_w: agg.power_limit_w,
        })
        .collect()
}

pub(super) fn load_gpu_processes_for_timestamp(
    path: &Path,
    sampled_at: &str,
    attribution: Option<&GpuAttributionContext>,
    step_map: &mut CapturedStepMap,
    budget: TailReadBudget,
    live_sluid_scheduler: Option<&SchedulerOptions>,
    skipped_out: &mut usize,
) -> Result<Vec<GpuProcessSample>> {
    let (lines, skipped) = ordered_jsonl_group_for_timestamp(path, sampled_at, budget)?;
    *skipped_out += skipped;
    let mut rows = Vec::with_capacity(lines.len());
    let mut needs_sluid_probe = false;
    for line in lines {
        let row: GpuProcessSampleRow = serde_json::from_str(&line.text).with_context(|| {
            format!(
                "failed to parse {} line {}",
                path.display(),
                line.error_line_number(path)
            )
        })?;
        if live_sluid_scheduler.is_some()
            && !needs_sluid_probe
            && let Some(cgroup) = row.cgroup.as_deref()
            && let Some((CgroupJobRef::Sluid(sluid), _)) = parse_cgroup_job_step(cgroup)
            && !step_map.sluid_to_job_id.contains_key(&sluid)
        {
            needs_sluid_probe = true;
        }
        rows.push(row);
    }
    if needs_sluid_probe
        && let Some(scheduler) = live_sluid_scheduler
        && let Some(context) = attribution
        && let Some(sluid) = probe_job_sluid_live(&context.job_id, scheduler)
    {
        step_map
            .sluid_to_job_id
            .insert(sluid, context.job_id.clone());
    }

    let mut processes = Vec::with_capacity(rows.len());
    for row in rows {
        let resolved = attribution.and_then(|context| {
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

pub(super) fn load_slurm_sampler_snapshot(
    metrics_dir: &Path,
    budget: TailReadBudget,
    skipped_out: &mut usize,
) -> Result<Option<SlurmSamplerSnapshot>> {
    let path = MetricsFile::Slurm.path_in(metrics_dir);
    let (lines, skipped) = latest_ordered_jsonl_group(&path, budget)?;
    *skipped_out += skipped;
    let Some(first_line) = lines.first() else {
        if skipped > 0 {
            bail!(
                "skipped {skipped} malformed line(s) and found no valid samples in {}",
                path.display()
            );
        }
        return Ok(None);
    };
    let latest_sampled_at = first_line.sampled_at.clone();
    let mut steps = Vec::with_capacity(lines.len());

    for line in lines {
        let row: SlurmSampleRow = serde_json::from_str(&line.text).with_context(|| {
            format!(
                "failed to parse {} line {}",
                path.display(),
                line.error_line_number(&path)
            )
        })?;
        let step = step_from_slurm_sample_row(row).with_context(|| {
            format!(
                "failed to parse {} line {}",
                path.display(),
                line.error_line_number(&path)
            )
        })?;
        steps.push(step);
    }

    Ok(Some(SlurmSamplerSnapshot {
        sampled_at: latest_sampled_at,
        steps: keep_last_row_per_key(steps, |step| Some(step.step_id.clone())),
    }))
}
