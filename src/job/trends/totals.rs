//! Aggregate period totals and GPU allocation-count derivation for trend reports.

use crate::job::config_snapshot::TypedConfigSnapshot;
use crate::job::measurement::MeasuredRun;
use crate::job::model::SubmissionRecord;
use crate::job::sampler_protocol::{GpuDeviceSampleRow, count_observed_compute_gpus};
use crate::job::telemetry_summary::AllocationEvidence;

use super::types::{JobTrendEntry, JobTrendsTotals};

/// Explicit scope disclosure attached to [`JobTrendsTotals::scope_note`].
pub(super) const TRENDS_TOTALS_SCOPE_NOTE: &str = "Includes hpc-compose tracked runs only.";

/// Per-run totals input collected alongside [`JobTrendEntry`].
pub(super) struct RunTotalsInput {
    pub(super) gpu_count: Option<u32>,
    pub(super) idle_gpu_evidence: AllocationEvidence,
    pub(super) observed_gpu_device_seconds: Option<f64>,
}

fn round4(value: f64) -> f64 {
    (value * 10_000.0).round() / 10_000.0
}

pub(super) fn compute_job_trends_totals(
    entries: &[JobTrendEntry],
    inputs: &[RunTotalsInput],
    since: Option<String>,
) -> JobTrendsTotals {
    let runs = entries.len();
    let mut completed_runs = 0_usize;
    let mut failed_runs = 0_usize;
    let mut wall_seconds_total = 0_u64;
    let mut allocated_gpu_hours_sum = 0.0_f64;
    let mut allocated_gpu_runs = 0_usize;
    let mut used_gpu_hours_sum = 0.0_f64;
    let mut gpu_usage_measured_runs = 0_usize;
    let mut any_usage_lower_bound = false;
    let mut gpu_energy_wh_sum = 0.0_f64;
    let mut energy_measured_runs = 0_usize;
    let mut any_energy_lower_bound = false;

    for (entry, input) in entries.iter().zip(inputs) {
        if entry.failed {
            failed_runs += 1;
        } else if entry.state == "COMPLETED" {
            completed_runs += 1;
        }
        if let Some(wall_s) = entry.wall_seconds {
            wall_seconds_total = wall_seconds_total.saturating_add(wall_s);
            if let Some(gpus) = input.gpu_count.filter(|&g| g > 0) {
                let alloc_gpu_s = f64::from(gpus) * wall_s as f64;
                allocated_gpu_hours_sum += alloc_gpu_s / 3600.0;
                allocated_gpu_runs += 1;
                if input.idle_gpu_evidence != AllocationEvidence::PartialNodeScope
                    && let Some(idle_s) = entry
                        .idle_gpu_seconds
                        .filter(|v| v.is_finite() && *v >= 0.0)
                {
                    let basis_gpu_s = match input.idle_gpu_evidence {
                        AllocationEvidence::Complete => Some(alloc_gpu_s),
                        AllocationEvidence::LowerBound => {
                            any_usage_lower_bound = true;
                            input
                                .observed_gpu_device_seconds
                                .map(|obs_gpu_s| obs_gpu_s.min(alloc_gpu_s))
                        }
                        AllocationEvidence::PartialNodeScope => None,
                    };
                    if let Some(basis_gpu_s) = basis_gpu_s {
                        let active_gpu_s = (basis_gpu_s - idle_s).max(0.0);
                        used_gpu_hours_sum += active_gpu_s / 3600.0;
                        gpu_usage_measured_runs += 1;
                    }
                }
            }
        }
        if entry.gpu_energy_evidence != Some(AllocationEvidence::PartialNodeScope)
            && let Some(wh) = entry.gpu_energy_wh.filter(|v| v.is_finite() && *v >= 0.0)
        {
            gpu_energy_wh_sum += wh;
            energy_measured_runs += 1;
            if entry.gpu_energy_evidence == Some(AllocationEvidence::LowerBound) {
                any_energy_lower_bound = true;
            }
        }
    }

    let gpu_energy_wh = (energy_measured_runs > 0).then(|| round4(gpu_energy_wh_sum));
    let gpu_energy_is_lower_bound =
        energy_measured_runs > 0 && (any_energy_lower_bound || energy_measured_runs < runs);
    let used_gpu_hours_is_lower_bound = gpu_usage_measured_runs > 0
        && (any_usage_lower_bound || gpu_usage_measured_runs < allocated_gpu_runs);

    JobTrendsTotals {
        since,
        runs,
        completed_runs,
        failed_runs,
        allocated_gpu_hours: (allocated_gpu_runs > 0).then(|| round4(allocated_gpu_hours_sum)),
        used_gpu_hours: (gpu_usage_measured_runs > 0).then(|| round4(used_gpu_hours_sum)),
        used_gpu_hours_is_lower_bound,
        gpu_usage_measured_runs,
        gpu_energy_wh,
        gpu_energy_is_lower_bound,
        energy_measured_runs,
        wall_seconds_total,
        scope_note: TRENDS_TOTALS_SCOPE_NOTE.to_string(),
    }
}

pub(super) fn derive_run_gpu_count(
    record: &SubmissionRecord,
    measured: &MeasuredRun,
    gpu_covers_allocation: bool,
) -> Option<u32> {
    if gpu_covers_allocation && let Some(observed) = count_observed_gpus(&measured.samples.gpu_rows)
    {
        return Some(observed);
    }
    if let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref()
        && let Ok(snapshot) = TypedConfigSnapshot::from_yaml_str(snapshot_yaml)
        && let Some(requested) = requested_gpus_from_snapshot(&snapshot, measured.expected_nodes)
    {
        return Some(requested);
    }
    if let Some(facts) = measured.host_facts.as_ref()
        && !facts.gpus.is_empty()
    {
        let nodes = facts.node_count.unwrap_or(measured.expected_nodes).max(1);
        let per_node = u32::try_from(facts.gpus.len()).unwrap_or(u32::MAX);
        return Some(per_node.saturating_mul(nodes));
    }
    None
}

pub(super) fn count_observed_gpus(rows: &[GpuDeviceSampleRow]) -> Option<u32> {
    count_observed_compute_gpus(rows)
}

pub(super) fn requested_gpus_from_snapshot(
    snapshot: &TypedConfigSnapshot,
    expected_nodes: u32,
) -> Option<u32> {
    if let Some(slurm) = snapshot.effective_slurm() {
        let nodes = slurm
            .nodes
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(expected_nodes)
            .max(1);
        if let Some(gpus) = slurm.gpus.filter(|&g| g > 0) {
            return Some(gpus);
        }
        if let Some(per_node) = slurm.gpus_per_node.filter(|&g| g > 0) {
            return Some(per_node.saturating_mul(nodes));
        }
        if let Some(gres) = slurm.gres.as_deref().and_then(parse_gres_gpu_count) {
            return Some(gres.saturating_mul(nodes));
        }
        if let Some(per_task) = slurm.gpus_per_task.filter(|&g| g > 0) {
            let tasks = slurm
                .ntasks
                .or_else(|| {
                    slurm
                        .ntasks_per_node
                        .map(|t| t.saturating_mul(u64::from(nodes)))
                })
                .and_then(|t| u32::try_from(t).ok())
                .unwrap_or(1)
                .max(1);
            return Some(per_task.saturating_mul(tasks));
        }
    }

    let mut service_gpu_sum = 0_u32;
    for svc in snapshot.services.values() {
        let Some(svc_slurm) = svc.effective_slurm() else {
            continue;
        };
        let svc_nodes = svc_slurm
            .nodes
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(1)
            .max(1);
        let svc_gpus = svc_slurm
            .gpus
            .filter(|&g| g > 0)
            .or_else(|| {
                svc_slurm
                    .gpus_per_node
                    .filter(|&g| g > 0)
                    .map(|g| g.saturating_mul(svc_nodes))
            })
            .or_else(|| {
                svc_slurm
                    .gres
                    .as_deref()
                    .and_then(parse_gres_gpu_count)
                    .map(|g| g.saturating_mul(svc_nodes))
            });
        if let Some(g) = svc_gpus {
            service_gpu_sum = service_gpu_sum.saturating_add(g);
        }
    }
    (service_gpu_sum > 0).then_some(service_gpu_sum)
}

pub(super) fn parse_gres_gpu_count(raw: &str) -> Option<u32> {
    let mut total = 0_u32;
    for entry in raw.split(',') {
        let token = entry.trim();
        let token = token.split('(').next().unwrap_or(token).trim();
        let mut parts = token.split(':');
        let Some(kind) = parts.next() else {
            continue;
        };
        if !kind.eq_ignore_ascii_case("gpu") {
            continue;
        }
        let rest: Vec<&str> = parts.collect();
        let count = match rest.last().copied() {
            None => 1,
            Some(last) => match last.trim().parse::<u32>() {
                Ok(n) => n,
                Err(_) if rest.len() == 1 && !last.trim().is_empty() => 1,
                Err(_) => 0,
            },
        };
        total = total.saturating_add(count);
    }
    (total > 0).then_some(total)
}
