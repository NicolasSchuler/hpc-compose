use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Serialize;

use crate::domain::service_step_name;
use crate::memory::{GIB, parse_slurm_memory_request_bytes};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::parse_slurm_time_limit;

use super::accounting::{
    AccountingRow, AccountingSnapshot, build_accounting_snapshot, observed_elapsed_seconds,
};
use super::analytics::{estimated_step_memory_bytes, format_bytes_gib, gpu_device_key, parse_u64};
use super::metadata_io::read_json;
use super::model::{SubmissionBackend, SubmissionKind, SubmissionRecord};
use super::runtime_state::{ServiceRuntimeStateFile, load_runtime_state, runtime_state_by_service};
use super::sampler_protocol::{
    GpuDeviceSampleRow, GpuProcessSampleRow, SamplerMetaFile, SlurmSampleRow,
    step_from_slurm_sample_row,
};
use super::scheduler::{JobState, scheduler_source_label};
use super::stats::{GpuAttributionContext, StatsOptions, load_step_map, probe_step_stats};
use super::status::build_status_snapshot;
use super::telemetry::{
    CollectorCoverage, CollectorCoverageSummary, CollectorStatus, StepStats,
    collector_coverage_summaries, effective_collector_coverage, metrics_dir_for_record,
};

mod gpu_sampling;
use gpu_sampling::{GpuSamplingCoverage, assess_gpu_sampling, parse_utc_timestamp};

const MEMORY_HEADROOM_PERCENT: f64 = 1.25;
const MEMORY_ABSOLUTE_HEADROOM_BYTES: u64 = 2 * GIB;
const CPU_HEADROOM_PERCENT: f64 = 1.25;
const TIME_HEADROOM_PERCENT: f64 = 1.25;
/// Share of a request at or above which a completed run has no margin (AP-B10).
const NO_MARGIN_UTILIZATION: f64 = 0.9;
/// Growth applied to a request the run was killed at, whose true need is unknown.
const FAILURE_INCREASE_FACTOR: f64 = 1.5;
const MEANINGFUL_REDUCTION_RATIO: f64 = 0.80;
const GPU_ACTIVE_UTILIZATION_PERCENT: u64 = 5;
const GPU_ACTIVE_MEMORY_MIB: u64 = 512;
const TIME_ROUNDING_SECONDS: u64 = 5 * 60;

/// Conservative resource right-sizing report for a completed tracked job.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct RightsizeReport {
    pub job_id: String,
    pub scheduler_state: String,
    pub scheduler_source: String,
    pub complete: bool,
    pub sources: Vec<String>,
    pub notes: Vec<String>,
    pub observations: Vec<RightsizeObservation>,
    pub recommendations: Vec<RightsizeRecommendation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub telemetry_coverage: Vec<CollectorCoverageSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub confidence_notes: Vec<String>,
}

/// One resource usage observation used by the right-sizing assistant.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct RightsizeObservation {
    pub resource: String,
    pub scope: String,
    pub target_path: String,
    pub requested: Option<String>,
    pub observed: Option<String>,
    pub utilization: Option<f64>,
    pub source: String,
    pub confidence: RightsizeConfidence,
    pub note: Option<String>,
}

/// One concrete resource setting recommendation.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct RightsizeRecommendation {
    pub resource: String,
    pub scope: String,
    pub target_path: String,
    pub current: String,
    pub suggested: String,
    pub observed: String,
    pub reason: String,
    pub confidence: RightsizeConfidence,
}

/// Confidence label for a right-sizing observation or recommendation.
#[allow(missing_docs)]
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RightsizeConfidence {
    High,
    Medium,
    Low,
}

#[derive(Debug, Default)]
struct SamplerHistory {
    slurm_steps: Vec<StepStats>,
    gpu: Option<GpuActivitySummary>,
    collectors: Vec<CollectorStatus>,
    interval_seconds: Option<u64>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct GpuActivitySummary {
    sample_count: usize,
    max_active_devices: u32,
    max_seen_devices: u32,
    min_seen_devices: u32,
    activity_known: bool,
    sample_times: Option<BTreeSet<u64>>,
}

#[derive(Debug, Default)]
struct GpuSampleAccumulator {
    seen_devices: BTreeSet<String>,
    /// Devices whose utilization or memory shows use, by anyone.
    busy_devices: BTreeSet<String>,
    /// Devices this job's services use (by row or by process).
    active_devices: BTreeSet<String>,
    attributed_devices: BTreeSet<String>,
    unknown_activity: bool,
    unattributed_processes: bool,
    /// A device row names a service that is not in the plan.
    foreign_devices: bool,
}

/// Builds a conservative right-sizing report for one tracked Slurm job.
pub fn build_rightsize_report(
    plan: &RuntimePlan,
    record: &SubmissionRecord,
    options: &StatsOptions,
) -> Result<RightsizeReport> {
    if record.backend != SubmissionBackend::Slurm {
        bail!(
            "inspect --rightsize requires a tracked Slurm submission; local runs are not supported"
        );
    }

    let status = build_status_snapshot(
        &record.compose_file,
        Some(&record.job_id),
        &options.scheduler,
    )
    .context("failed to inspect tracked scheduler state for right-sizing")?;
    let mut notes = Vec::new();
    let mut sources = BTreeSet::new();

    let mut steps = match probe_step_stats(&record.job_id, &options.sstat_bin) {
        Ok(steps) => {
            if steps.is_empty() {
                notes.push("sstat returned no numbered step rows for this job".to_string());
            } else {
                sources.insert("sstat".to_string());
            }
            steps
        }
        Err(err) => {
            notes.push(format!("sstat step statistics unavailable: {err}"));
            Vec::new()
        }
    };

    let runtime_state = load_runtime_state(record);
    let gpu_attribution = runtime_state
        .as_ref()
        .map(|state| GpuAttributionContext::from_runtime_state(&record.job_id, state));
    let metrics_dir = metrics_dir_for_record(record);
    let sampler = load_sampler_history(&metrics_dir, plan, gpu_attribution.as_ref(), &mut notes);
    if !sampler.slurm_steps.is_empty() {
        sources.insert("sampler/slurm".to_string());
        steps.extend(sampler.slurm_steps.clone());
    }
    steps.retain(|step| is_numbered_job_step(&record.job_id, &step.step_id));
    if sampler.gpu.is_some() {
        sources.insert("sampler/gpu".to_string());
    }
    let expected_nodes = plan.slurm.allocation_nodes();
    let gpu_coverage = effective_collector_coverage(&sampler.collectors, "gpu", expected_nodes);
    let mut telemetry_coverage = collector_coverage_summaries(&sampler.collectors, expected_nodes)
        .into_iter()
        .filter(|summary| summary.collector == "gpu")
        .collect::<Vec<_>>();
    if telemetry_coverage
        .iter()
        .all(|summary| summary.collector != "gpu")
        && sampler.gpu.is_some()
    {
        telemetry_coverage.push(CollectorCoverageSummary {
            collector: "gpu".to_string(),
            coverage: gpu_coverage.clone(),
        });
    }
    let confidence_notes = telemetry_coverage
        .iter()
        .filter_map(|summary| summary.coverage.confidence_note(&summary.collector))
        .collect::<Vec<_>>();

    let accounting =
        match build_accounting_snapshot(&record.job_id, Some(record), &options.scheduler.sacct_bin)
        {
            Ok(mut snapshot) => {
                snapshot.rows.retain(|row| {
                    row.job_id_raw == record.job_id
                        || row.job_id_raw.starts_with(&format!("{}.", record.job_id))
                });
                if snapshot.available {
                    sources.insert("sacct".to_string());
                } else if let Some(reason) = &snapshot.reason {
                    notes.push(format!("sacct accounting unavailable: {reason}"));
                }
                Some(snapshot)
            }
            Err(err) => {
                notes.push(format!("sacct accounting unavailable: {err}"));
                None
            }
        };

    let launch_index_by_service = runtime_state
        .as_ref()
        .map(runtime_state_by_service)
        .map(|states| {
            states
                .into_values()
                .filter_map(|state| state.launch_index.map(|index| (index, state.service_name)))
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();

    let mut observations = Vec::new();
    let mut recommendations = Vec::new();
    add_memory_rightsize(
        plan,
        accounting.as_ref(),
        &steps,
        &mut observations,
        &mut recommendations,
        &mut notes,
    );
    add_cpu_rightsize(
        plan,
        accounting.as_ref(),
        &mut observations,
        &mut recommendations,
        &mut notes,
    );
    add_gpu_rightsize(
        plan,
        sampler.gpu.as_ref(),
        &gpu_coverage,
        &assess_gpu_sampling(
            sampler.gpu.as_ref(),
            sampler.interval_seconds,
            accounting.as_ref(),
            &record.job_id,
        ),
        &mut observations,
        &mut recommendations,
        &mut notes,
    );
    add_time_rightsize(
        plan,
        accounting.as_ref(),
        &mut observations,
        &mut recommendations,
        &mut notes,
    );
    add_step_attribution_note(plan, &steps, &launch_index_by_service, &mut notes);
    let completed = apply_completion_safeguards(
        plan,
        record,
        &status.scheduler.state,
        accounting.as_ref(),
        runtime_state.as_ref(),
        &mut recommendations,
        &mut notes,
    );
    add_increase_recommendations(
        plan,
        &status.scheduler.state,
        accounting.as_ref(),
        if record.kind == SubmissionKind::Canary {
            RunEvidence::Canary
        } else if completed {
            RunEvidence::Completed
        } else {
            RunEvidence::Ended
        },
        &observations,
        &mut recommendations,
        &mut notes,
    );

    Ok(RightsizeReport {
        job_id: record.job_id.clone(),
        scheduler_state: status.scheduler.state,
        scheduler_source: scheduler_source_label(status.scheduler.source).to_string(),
        complete: status.scheduler.terminal
            && accounting
                .as_ref()
                .is_some_and(|snapshot| snapshot.available),
        sources: sources.into_iter().collect(),
        notes,
        observations,
        recommendations,
        telemetry_coverage,
        confidence_notes,
    })
}

/// Withholds reductions unless the run completed successfully; returns
/// whether it did.
fn apply_completion_safeguards(
    plan: &RuntimePlan,
    record: &SubmissionRecord,
    scheduler_state: &str,
    accounting: Option<&AccountingSnapshot>,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    recommendations: &mut Vec<RightsizeRecommendation>,
    notes: &mut Vec<String>,
) -> bool {
    if let Some(reason) = completion_limitation(
        plan,
        &record.job_id,
        scheduler_state,
        accounting,
        runtime_state,
    ) {
        recommendations.clear();
        notes.push(format!(
            "resource reduction recommendations withheld: {reason}; retain the requests and collect a successfully completed representative run"
        ));
        return false;
    }

    notes.push("resource candidates describe one completed run, not a validated minimum; check useful output and representative inputs before changing requests".to_string());
    if record.kind == SubmissionKind::Canary {
        recommendations.retain(|recommendation| recommendation.resource != "time");
        for recommendation in recommendations {
            recommendation.confidence = RightsizeConfidence::Low;
            recommendation.reason.push_str("; limited evidence from a successfully completed short canary, requiring validation on the full workload");
        }
        notes.push("canary resource candidates are limited to the completed probe; walltime is not reduced from a short canary".to_string());
    }
    true
}

/// What a run says about the spec's own requests.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RunEvidence {
    /// A canary ran under reduced limits, not the spec's requests, so it
    /// supports no increase.
    Canary,
    /// A run that did not complete successfully: increases after
    /// `OUT_OF_MEMORY` or `TIMEOUT` only.
    Ended,
    /// A successfully completed run, which can also show a missing margin.
    Completed,
}

fn ended_in(
    state: JobState,
    scheduler_state: &str,
    accounting: Option<&AccountingSnapshot>,
) -> bool {
    JobState::parse(scheduler_state) == state
        || accounting.is_some_and(|snapshot| {
            snapshot
                .rows
                .iter()
                .any(|row| JobState::parse(&row.state) == state)
        })
}

/// AP-B09 and AP-C02 (a run killed at its memory or time limit) and AP-B10
/// (a completed run that used nearly all of a request). These are increases,
/// so the reduction safeguards do not withhold them.
fn add_increase_recommendations(
    plan: &RuntimePlan,
    scheduler_state: &str,
    accounting: Option<&AccountingSnapshot>,
    run: RunEvidence,
    observations: &[RightsizeObservation],
    recommendations: &mut Vec<RightsizeRecommendation>,
    notes: &mut Vec<String>,
) {
    if run == RunEvidence::Canary {
        if ended_in(JobState::OutOfMemory, scheduler_state, accounting)
            || ended_in(JobState::Timeout, scheduler_state, accounting)
        {
            notes.push("the canary ended OUT_OF_MEMORY or TIMEOUT under its reduced limits, which say nothing about the spec's own requests; no increase is suggested".to_string());
        }
        return;
    }
    let utilization = |resource: &str| {
        observations
            .iter()
            .find(|observation| {
                observation.resource == resource && observation.scope == "allocation"
            })
            .and_then(|observation| observation.utilization)
    };
    if ended_in(JobState::OutOfMemory, scheduler_state, accounting) {
        match plan
            .slurm
            .mem
            .as_deref()
            .and_then(|raw| Some((raw, parse_slurm_memory_request_bytes(raw)?)))
        {
            Some((raw, requested)) if requested > 0 => {
                let observed = utilization("memory").map(|ratio| (ratio * requested as f64) as u64);
                let grown = (requested as f64 * FAILURE_INCREASE_FACTOR).ceil() as u64;
                let from_peak = observed.map_or(0, |bytes| {
                    ((bytes as f64) * MEMORY_HEADROOM_PERCENT).ceil() as u64
                        + MEMORY_ABSOLUTE_HEADROOM_BYTES
                });
                recommendations.push(RightsizeRecommendation {
                    resource: "memory".to_string(),
                    scope: "allocation".to_string(),
                    target_path: "x-slurm.mem".to_string(),
                    current: raw.to_string(),
                    suggested: format_slurm_memory(ceil_nice_memory_bytes(grown.max(from_peak))),
                    observed: observed.map_or_else(|| "killed at the limit".to_string(), format_bytes_gib),
                    reason: "the run ended OUT_OF_MEMORY, so its real peak is unknown; raise the request, rerun and right-size from the completed run".to_string(),
                    confidence: RightsizeConfidence::Low,
                });
            }
            _ => notes.push("the run ended OUT_OF_MEMORY under the site's default memory; set x-slurm.mem explicitly above that default".to_string()),
        }
    }
    let requested_time = plan
        .slurm
        .time
        .as_deref()
        .and_then(|raw| Some((raw, parse_slurm_time_limit(raw).ok()?)))
        .filter(|(_, seconds)| *seconds > 0);
    if ended_in(JobState::Timeout, scheduler_state, accounting) {
        match requested_time {
            Some((raw, requested)) => recommendations.push(RightsizeRecommendation {
                resource: "time".to_string(),
                scope: "allocation".to_string(),
                target_path: "x-slurm.time".to_string(),
                current: raw.to_string(),
                suggested: format_slurm_duration(ceil_to_multiple(
                    (requested as f64 * FAILURE_INCREASE_FACTOR).ceil() as u64,
                    TIME_ROUNDING_SECONDS,
                )),
                observed: "stopped at the limit".to_string(),
                reason: "the run ended in TIMEOUT before finishing; raise x-slurm.time within the partition limit, or checkpoint with x-slurm.signal and x-slurm.resume so later jobs continue".to_string(),
                confidence: RightsizeConfidence::Low,
            }),
            None => notes.push("the run ended in TIMEOUT under the partition's default time limit; set x-slurm.time explicitly".to_string()),
        }
    }
    if run != RunEvidence::Completed {
        return;
    }
    // `mem: 0` asks for all of a node's memory: no finite budget to compare.
    if let (Some(ratio), Some((raw, requested))) = (
        utilization("memory").filter(|ratio| ratio.is_finite() && *ratio >= NO_MARGIN_UTILIZATION),
        plan.slurm
            .mem
            .as_deref()
            .and_then(|raw| Some((raw, parse_slurm_memory_request_bytes(raw)?)))
            .filter(|(_, requested)| *requested > 0),
    ) {
        let observed = (ratio * requested as f64) as u64;
        let suggested = ceil_nice_memory_bytes(
            ((observed as f64) * MEMORY_HEADROOM_PERCENT).ceil() as u64
                + MEMORY_ABSOLUTE_HEADROOM_BYTES,
        );
        if suggested > requested {
            recommendations.push(RightsizeRecommendation {
                resource: "memory".to_string(),
                scope: "allocation".to_string(),
                target_path: "x-slurm.mem".to_string(),
                current: raw.to_string(),
                suggested: format_slurm_memory(suggested),
                observed: format_bytes_gib(observed),
                reason: format!(
                    "the run peaked at {:.0}% of x-slurm.mem, leaving no margin for larger inputs",
                    ratio * 100.0
                ),
                confidence: RightsizeConfidence::Medium,
            });
        }
    }
    if let (Some(ratio), Some((raw, requested))) = (
        utilization("time").filter(|ratio| *ratio >= NO_MARGIN_UTILIZATION),
        requested_time,
    ) {
        let elapsed = (ratio * requested as f64) as u64;
        let suggested = ceil_to_multiple(
            ((elapsed as f64) * TIME_HEADROOM_PERCENT).ceil() as u64,
            TIME_ROUNDING_SECONDS,
        );
        if suggested > requested {
            recommendations.push(RightsizeRecommendation {
                resource: "time".to_string(),
                scope: "allocation".to_string(),
                target_path: "x-slurm.time".to_string(),
                current: raw.to_string(),
                suggested: format_slurm_duration(suggested),
                observed: format_slurm_duration(elapsed),
                reason: format!(
                    "the run used {:.0}% of x-slurm.time, so a slower node or larger input would time out",
                    ratio * 100.0
                ),
                confidence: RightsizeConfidence::Medium,
            });
        }
    }
}

fn completion_limitation(
    plan: &RuntimePlan,
    job_id: &str,
    scheduler_state: &str,
    accounting: Option<&AccountingSnapshot>,
    runtime_state: Option<&ServiceRuntimeStateFile>,
) -> Option<String> {
    if !JobState::parse(scheduler_state).is_success() {
        return Some(format!(
            "scheduler state is {scheduler_state}, not successful completion; observations remain provisional"
        ));
    }
    let Some(accounting) = accounting.filter(|snapshot| snapshot.available) else {
        return Some("successful completion needs final sacct accounting".to_string());
    };
    let Some(allocation) = accounting.rows.iter().find(|row| row.job_id_raw == job_id) else {
        return Some("no final sacct allocation row matches this job".to_string());
    };
    if !accounting_row_completed(allocation) {
        return Some(
            "the allocation lacks COMPLETED, exit 0:0, and positive elapsed accounting".to_string(),
        );
    }
    if runtime_state.is_some_and(|state| {
        state.job_exit_code.is_some_and(|code| code != 0)
            || state
                .job_status
                .as_deref()
                .is_some_and(|status| !JobState::parse(status).is_success())
    }) {
        return Some("runtime state does not confirm successful job completion".to_string());
    }
    if plan.ordered_services.is_empty() {
        return Some("no application services were available to verify completed work".to_string());
    }
    for service in &plan.ordered_services {
        let rows = accounting_rows_for_service(job_id, service, accounting);
        if rows.is_empty() || rows.iter().any(|row| !accounting_row_completed(row)) {
            return Some(format!(
                "service {} lacks successfully completed, named sacct step evidence with positive elapsed time",
                service.name
            ));
        }
        let state = runtime_state.and_then(|runtime| {
            runtime
                .services
                .iter()
                .find(|state| state.service_name == service.name)
        });
        if state.is_some_and(|state| {
            state.completed_successfully == Some(false)
                || state.last_exit_code.is_some_and(|code| code != 0)
        }) {
            return Some(format!(
                "service {} did not complete successfully in runtime state",
                service.name
            ));
        }
        let assertions = state.and_then(|state| state.assertions.as_ref());
        if (service
            .assertions
            .as_ref()
            .is_some_and(|assertions| !assertions.is_empty())
            || assertions.is_some_and(|assertions| assertions.configured))
            && !assertions.is_some_and(|assertions| {
                assertions.status.as_deref() == Some("passed") && assertions.failures.is_empty()
            })
        {
            return Some(format!(
                "service {} has no passed result for its configured assertions",
                service.name
            ));
        }
    }
    None
}

fn accounting_row_completed(row: &AccountingRow) -> bool {
    JobState::parse(&row.state).is_success()
        && row.exit_code.trim() == "0:0"
        && row.elapsed_raw_seconds.is_some_and(|elapsed| elapsed > 0)
}

fn add_memory_rightsize(
    plan: &RuntimePlan,
    accounting: Option<&AccountingSnapshot>,
    steps: &[StepStats],
    observations: &mut Vec<RightsizeObservation>,
    recommendations: &mut Vec<RightsizeRecommendation>,
    notes: &mut Vec<String>,
) {
    let Some(raw_requested) = plan.slurm.mem.as_deref() else {
        notes.push("x-slurm.mem is not set; memory right-sizing needs an explicit request to compare against".to_string());
        return;
    };
    let Some(requested_bytes) = parse_slurm_memory_request_bytes(raw_requested) else {
        notes.push(format!(
            "could not parse x-slurm.mem='{raw_requested}' for right-sizing"
        ));
        return;
    };

    let mut observed_candidates = Vec::new();
    observed_candidates.extend(steps.iter().filter_map(|step| {
        estimated_step_memory_bytes(&step.max_rss, &step.ave_rss, &step.ntasks)
    }));
    if let Some(accounting) = accounting {
        observed_candidates.extend(accounting.rows.iter().filter_map(|row| row.max_rss_bytes));
    }
    let Some(observed_bytes) = observed_candidates.into_iter().max() else {
        observations.push(RightsizeObservation {
            resource: "memory".to_string(),
            scope: "allocation".to_string(),
            target_path: "x-slurm.mem".to_string(),
            requested: Some(format_bytes_gib(requested_bytes)),
            observed: None,
            utilization: None,
            source: "unavailable".to_string(),
            confidence: RightsizeConfidence::Low,
            note: Some("no MaxRSS/AveRSS evidence was available".to_string()),
        });
        return;
    };

    let single_task = plan.slurm.allocation_nodes() == 1
        && plan.ordered_services.len() == 1
        && service_task_count(&plan.ordered_services[0]) == 1;
    observations.push(RightsizeObservation {
        resource: "memory".to_string(),
        scope: "allocation".to_string(),
        target_path: "x-slurm.mem".to_string(),
        requested: Some(format_bytes_gib(requested_bytes)),
        observed: Some(format_bytes_gib(observed_bytes)),
        utilization: Some(observed_bytes as f64 / requested_bytes as f64),
        source: "sacct/sstat/sampler".to_string(),
        confidence: if single_task {
            RightsizeConfidence::High
        } else {
            RightsizeConfidence::Low
        },
        note: (!single_task).then(|| "step MaxRSS and sampled averages do not establish a simultaneous allocation memory peak across services, tasks, or nodes".to_string()),
    });

    let final_service_memory = single_task
        && accounting.is_some_and(|snapshot| {
            let rows = accounting_rows_for_service(
                &record_job_id(snapshot),
                &plan.ordered_services[0],
                snapshot,
            );
            !rows.is_empty()
                && rows
                    .iter()
                    .all(|row| row.max_rss_bytes.is_some_and(|bytes| bytes > 0))
        });
    if !final_service_memory {
        match accounting.and_then(|snapshot| per_node_memory_bound(plan, snapshot)) {
            Some(bound) => {
                let suggested = ceil_nice_memory_bytes(
                    (((bound as f64) * MEMORY_HEADROOM_PERCENT).ceil() as u64)
                        .max(bound.saturating_add(MEMORY_ABSOLUTE_HEADROOM_BYTES)),
                );
                if should_recommend_u64(suggested, requested_bytes) {
                    recommendations.push(RightsizeRecommendation {
                        resource: "memory".to_string(),
                        scope: "allocation".to_string(),
                        target_path: "x-slurm.mem".to_string(),
                        current: raw_requested.to_string(),
                        suggested: format_slurm_memory(suggested),
                        observed: format!("at most {} per node", format_bytes_gib(bound)),
                        reason: format!(
                            "every service's per-task peak (sacct MaxRSS) times its tasks per node, summed over all services and the batch step, is at most {} per node, of {} requested; keep 25% plus at least 2 GiB headroom",
                            format_bytes_gib(bound),
                            format_bytes_gib(requested_bytes)
                        ),
                        confidence: RightsizeConfidence::Low,
                    });
                }
            }
            None => notes.push("memory reduction recommendation withheld: every service needs final sacct MaxRSS to bound the per-node peak; sampled values do not establish it".to_string()),
        }
        return;
    }

    let target = ((observed_bytes as f64) * MEMORY_HEADROOM_PERCENT).ceil() as u64;
    let target = target.max(observed_bytes.saturating_add(MEMORY_ABSOLUTE_HEADROOM_BYTES));
    let suggested_bytes = ceil_nice_memory_bytes(target);
    if should_recommend_u64(suggested_bytes, requested_bytes) {
        recommendations.push(RightsizeRecommendation {
            resource: "memory".to_string(),
            scope: "allocation".to_string(),
            target_path: "x-slurm.mem".to_string(),
            current: raw_requested.to_string(),
            suggested: format_slurm_memory(suggested_bytes),
            observed: format_bytes_gib(observed_bytes),
            reason: format!(
                "allocation used {} of {}; keep 25% plus at least 2 GiB headroom",
                format_bytes_gib(observed_bytes),
                format_bytes_gib(requested_bytes)
            ),
            confidence: RightsizeConfidence::Medium,
        });
    }
}

/// An upper bound on the memory one node used (AP-B11, AP-B20 for multi-task
/// and multi-service jobs): the sum, over the batch step and every service, of
/// the step's largest task peak (sacct MaxRSS) times its tasks per node. The
/// true simultaneous peak cannot be higher. `None` unless every service has
/// final step accounting with a positive MaxRSS.
fn per_node_memory_bound(plan: &RuntimePlan, accounting: &AccountingSnapshot) -> Option<u64> {
    if !accounting.available {
        return None;
    }
    let job_id = record_job_id(accounting);
    let mut bound = accounting
        .rows
        .iter()
        .find(|row| row.job_id_raw == format!("{job_id}.batch"))
        .and_then(|row| row.max_rss_bytes)
        .unwrap_or(0);
    for service in &plan.ordered_services {
        let rows = accounting_rows_for_service(&job_id, service, accounting);
        let peak = rows
            .iter()
            .map(|row| row.max_rss_bytes.filter(|bytes| *bytes > 0))
            .collect::<Option<Vec<_>>>()?
            .into_iter()
            .max()?;
        let nodes = service.placement.nodes.max(1);
        let tasks_per_node = service
            .placement
            .ntasks_per_node
            .unwrap_or_else(|| service_task_count(service).div_ceil(nodes))
            .max(1);
        bound = bound.saturating_add(peak.saturating_mul(u64::from(tasks_per_node)));
    }
    Some(bound)
}

fn add_cpu_rightsize(
    plan: &RuntimePlan,
    accounting: Option<&AccountingSnapshot>,
    observations: &mut Vec<RightsizeObservation>,
    recommendations: &mut Vec<RightsizeRecommendation>,
    notes: &mut Vec<String>,
) {
    let Some(accounting) = accounting.filter(|snapshot| snapshot.available) else {
        notes.push(
            "CPU right-sizing needs sacct accounting rows with elapsed and CPU time".to_string(),
        );
        return;
    };

    for service in &plan.ordered_services {
        let Some(requested_cpus) = service.slurm.cpus_per_task.or(plan.slurm.cpus_per_task) else {
            continue;
        };
        let rows = accounting_rows_for_service(&record_job_id(accounting), service, accounting);
        if rows.is_empty() {
            observations.push(RightsizeObservation {
                resource: "cpus_per_task".to_string(),
                scope: service.name.clone(),
                target_path: cpu_target_path(plan, service),
                requested: Some(requested_cpus.to_string()),
                observed: None,
                utilization: None,
                source: "sacct".to_string(),
                confidence: RightsizeConfidence::Low,
                note: Some("no service-attributed sacct rows were available".to_string()),
            });
            continue;
        }
        let task_count = service_task_count(service).max(1) as f64;
        let observed_per_task = rows.iter().try_fold(0.0_f64, |maximum, row| {
            Some(maximum.max(observed_cpu_cores_per_task(row, task_count)?))
        });
        let Some(observed_per_task) = observed_per_task else {
            observations.push(RightsizeObservation {
                resource: "cpus_per_task".to_string(),
                scope: service.name.clone(),
                target_path: cpu_target_path(plan, service),
                requested: Some(requested_cpus.to_string()),
                observed: None,
                utilization: None,
                source: "sacct".to_string(),
                confidence: RightsizeConfidence::Low,
                note: Some("positive TotalCPU and elapsed time are required; CPUTimeRAW describes allocated CPU time, not measured CPU use".to_string()),
            });
            continue;
        };
        let target_path = cpu_target_path(plan, service);
        observations.push(RightsizeObservation {
            resource: "cpus_per_task".to_string(),
            scope: service.name.clone(),
            target_path: target_path.clone(),
            requested: Some(requested_cpus.to_string()),
            observed: Some(format!("{observed_per_task:.1}")),
            utilization: Some(observed_per_task / requested_cpus as f64),
            source: "sacct".to_string(),
            confidence: RightsizeConfidence::Medium,
            note: Some(
                "CPU usage is derived from average accounting CPU time, not peak runnable threads"
                    .to_string(),
            ),
        });

        let suggested = ((observed_per_task * CPU_HEADROOM_PERCENT).ceil() as u32).max(1);
        if should_recommend_u32(suggested, requested_cpus) {
            recommendations.push(RightsizeRecommendation {
                resource: "cpus_per_task".to_string(),
                scope: service.name.clone(),
                target_path,
                current: requested_cpus.to_string(),
                suggested: suggested.to_string(),
                observed: format!("{observed_per_task:.1}"),
                reason: format!(
                    "service {} used {:.1} of {} CPUs per task on average; measure throughput after a trial reduction because average use does not establish peak CPU demand",
                    service.name, observed_per_task, requested_cpus
                ),
                confidence: RightsizeConfidence::Medium,
            });
        }
    }
}

fn add_gpu_rightsize(
    plan: &RuntimePlan,
    gpu: Option<&GpuActivitySummary>,
    coverage: &CollectorCoverage,
    sampling: &GpuSamplingCoverage,
    observations: &mut Vec<RightsizeObservation>,
    recommendations: &mut Vec<RightsizeRecommendation>,
    notes: &mut Vec<String>,
) {
    let Some(summary) = gpu else {
        notes.push("GPU right-sizing needs nvidia-smi sampler history".to_string());
        return;
    };
    let Some((scope, target_path, requested_gpus)) = gpu_request_target(plan) else {
        notes.push("GPU sampler data is available, but no explicit x-slurm.gpus request was found to compare against".to_string());
        return;
    };
    let expected_nodes = plan.slurm.allocation_nodes();
    let allocation_complete = coverage.supports_allocation_conclusions(expected_nodes)
        && coverage.observed_nodes >= expected_nodes;
    let activity_known =
        summary.activity_known && allocation_complete && summary.min_seen_devices >= requested_gpus;
    observations.push(RightsizeObservation {
        resource: "gpus".to_string(),
        scope: scope.clone(),
        target_path: target_path.clone(),
        requested: Some(requested_gpus.to_string()),
        observed: activity_known.then(|| summary.max_active_devices.to_string()),
        utilization: activity_known
            .then(|| summary.max_active_devices as f64 / requested_gpus as f64),
        source: "sampler/gpu".to_string(),
        confidence: if activity_known && sampling.sufficient {
            gpu_confidence(summary)
        } else {
            RightsizeConfidence::Low
        },
        note: Some(format!("{}; {}", match coverage.confidence_note("gpu") {
            Some(note) => format!(
                "observed {} partial sampler snapshot(s), with up to {} visible device(s) and at least {} job-attributed active device(s); {note}; missing activity or ownership is unknown, not zero",
                summary.sample_count, summary.max_seen_devices, summary.max_active_devices
            ),
            None => format!(
                "observed {} sampler snapshot(s), with up to {} visible device(s) and at least {} job-attributed active device(s); missing activity or ownership is unknown, not zero",
                summary.sample_count, summary.max_seen_devices, summary.max_active_devices
            ),
        }, sampling.detail)),
    });

    if !allocation_complete {
        notes.push(
            "GPU reduction recommendation suppressed because sampler evidence is not allocation-complete"
                .to_string(),
        );
        return;
    }
    if !activity_known || summary.sample_count < 3 || summary.min_seen_devices < requested_gpus {
        notes.push("GPU reduction recommendation withheld: at least three snapshots covering the requested device count, with known activity and job attribution for every device and process, are required".to_string());
        return;
    }
    if !sampling.sufficient {
        notes.push(format!(
            "GPU reduction recommendation withheld: {}; collect samples throughout a representative completed run, using a shorter metrics interval if necessary",
            sampling.detail
        ));
        return;
    }

    let suggested = summary.max_active_devices.saturating_add(1).max(1);
    if should_recommend_u32(suggested, requested_gpus) {
        recommendations.push(RightsizeRecommendation {
            resource: "gpus".to_string(),
            scope,
            target_path,
            current: requested_gpus.to_string(),
            suggested: suggested.to_string(),
            observed: summary.max_active_devices.to_string(),
            reason: format!(
                "GPU sampler saw a sampled peak of {} active of {} requested GPUs; {}; sampling may miss brief activity, so validate a trial reduction",
                summary.max_active_devices, requested_gpus, sampling.detail
            ),
            confidence: gpu_confidence(summary),
        });
    }
}

fn add_time_rightsize(
    plan: &RuntimePlan,
    accounting: Option<&AccountingSnapshot>,
    observations: &mut Vec<RightsizeObservation>,
    recommendations: &mut Vec<RightsizeRecommendation>,
    notes: &mut Vec<String>,
) {
    let Some(raw_requested) = plan.slurm.time.as_deref() else {
        notes.push(
            "x-slurm.time is not set; walltime right-sizing needs an explicit request".to_string(),
        );
        return;
    };
    let Ok(requested_seconds) = parse_slurm_time_limit(raw_requested) else {
        notes.push(format!(
            "could not parse x-slurm.time='{raw_requested}' for right-sizing"
        ));
        return;
    };
    let Some(accounting) = accounting.filter(|snapshot| snapshot.available) else {
        notes.push("walltime right-sizing needs sacct elapsed accounting".to_string());
        return;
    };
    let Some(elapsed_seconds) = observed_elapsed_seconds(accounting) else {
        notes.push("sacct did not report elapsed seconds for walltime right-sizing".to_string());
        return;
    };
    observations.push(RightsizeObservation {
        resource: "time".to_string(),
        scope: "allocation".to_string(),
        target_path: "x-slurm.time".to_string(),
        requested: Some(format_slurm_duration(requested_seconds)),
        observed: Some(format_slurm_duration(elapsed_seconds)),
        utilization: Some(elapsed_seconds as f64 / requested_seconds as f64),
        source: "sacct".to_string(),
        confidence: RightsizeConfidence::High,
        note: None,
    });

    let suggested_seconds = ceil_to_multiple(
        ((elapsed_seconds as f64) * TIME_HEADROOM_PERCENT).ceil() as u64,
        TIME_ROUNDING_SECONDS,
    );
    if should_recommend_u64(suggested_seconds, requested_seconds) {
        recommendations.push(RightsizeRecommendation {
            resource: "time".to_string(),
            scope: "allocation".to_string(),
            target_path: "x-slurm.time".to_string(),
            current: raw_requested.to_string(),
            suggested: format_slurm_duration(suggested_seconds),
            observed: format_slurm_duration(elapsed_seconds),
            reason: format!(
                "job elapsed {} of requested {}",
                format_slurm_duration(elapsed_seconds),
                format_slurm_duration(requested_seconds)
            ),
            confidence: RightsizeConfidence::Medium,
        });
    }
}

fn add_step_attribution_note(
    plan: &RuntimePlan,
    steps: &[StepStats],
    launch_index_by_service: &BTreeMap<u32, String>,
    notes: &mut Vec<String>,
) {
    if plan.ordered_services.len() <= 1 || steps.is_empty() || !launch_index_by_service.is_empty() {
        return;
    }
    notes.push(
        "multi-service sstat rows could not be attributed to services because runtime state did not include launch indices".to_string(),
    );
}

fn load_sampler_history(
    metrics_dir: &Path,
    plan: &RuntimePlan,
    attribution: Option<&GpuAttributionContext>,
    notes: &mut Vec<String>,
) -> SamplerHistory {
    if !metrics_dir.is_dir() {
        return SamplerHistory::default();
    }
    let (collectors, interval_seconds) =
        match read_json::<SamplerMetaFile>(&metrics_dir.join("meta.json")) {
            Ok(meta) => (meta.collectors, Some(meta.interval_seconds)),
            Err(err) => {
                notes.push(format!("failed to parse metrics sampler metadata: {err}"));
                (Vec::new(), None)
            }
        };
    SamplerHistory {
        slurm_steps: match load_slurm_step_history(&metrics_dir.join("slurm.jsonl")) {
            Ok(steps) => steps,
            Err(err) => {
                notes.push(format!("failed to parse Slurm sampler history: {err}"));
                Vec::new()
            }
        },
        gpu: match load_gpu_activity_history(metrics_dir, plan, attribution) {
            Ok(summary) => summary,
            Err(err) => {
                notes.push(format!("failed to parse GPU sampler history: {err}"));
                None
            }
        },
        collectors,
        interval_seconds,
    }
}

fn load_slurm_step_history(path: &Path) -> Result<Vec<StepStats>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let raw = fs::read_to_string(path).context(format!("failed to read {}", path.display()))?;
    let mut steps = Vec::new();
    for (index, raw_line) in raw.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let row = serde_json::from_str::<SlurmSampleRow>(line).context(format!(
            "failed to parse {} line {}",
            path.display(),
            index + 1
        ))?;
        steps.push(step_from_slurm_sample_row(row).context(format!(
            "failed to parse {} line {}",
            path.display(),
            index + 1
        ))?);
    }
    Ok(steps)
}

fn load_gpu_activity_history(
    metrics_dir: &Path,
    plan: &RuntimePlan,
    attribution: Option<&GpuAttributionContext>,
) -> Result<Option<GpuActivitySummary>> {
    let gpu_path = metrics_dir.join("gpu.jsonl");
    if !gpu_path.exists() {
        return Ok(None);
    }
    let mut samples: BTreeMap<String, GpuSampleAccumulator> = BTreeMap::new();
    let known_service = |name: Option<&str>| {
        name.is_some_and(|name| {
            plan.ordered_services
                .iter()
                .any(|service| service.name == name)
        })
    };
    let raw =
        fs::read_to_string(&gpu_path).context(format!("failed to read {}", gpu_path.display()))?;
    for (index, raw_line) in raw.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let row = serde_json::from_str::<GpuDeviceSampleRow>(line).context(format!(
            "failed to parse {} line {}",
            gpu_path.display(),
            index + 1
        ))?;
        let key = gpu_device_key(
            row.uuid.as_deref(),
            row.node.as_deref(),
            row.index.as_deref(),
        );
        let sample = samples.entry(row.sampled_at.clone()).or_default();
        sample.seen_devices.insert(key.clone());
        let activity = gpu_device_activity(&row);
        sample.unknown_activity |= activity.is_none();
        if activity == Some(true) {
            sample.busy_devices.insert(key.clone());
        }
        // The sampler writes device rows without a service; ownership then
        // comes from the processes on the device.
        match row.service.as_deref() {
            Some(name) if known_service(Some(name)) => {
                sample.attributed_devices.insert(key.clone());
                if activity == Some(true) {
                    sample.active_devices.insert(key);
                }
            }
            Some(_) => sample.foreign_devices = true,
            None => {}
        }
    }

    let step_names = load_step_map(&metrics_dir.join("steps.jsonl"));
    let processes_path = metrics_dir.join("gpu_processes.jsonl");
    if processes_path.exists() {
        let raw = fs::read_to_string(&processes_path)
            .context(format!("failed to read {}", processes_path.display()))?;
        for (index, raw_line) in raw.lines().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            let row = serde_json::from_str::<GpuProcessSampleRow>(line).context(format!(
                "failed to parse {} line {}",
                processes_path.display(),
                index + 1
            ))?;
            let sample = samples.entry(row.sampled_at.clone()).or_default();
            let Some(key) = process_gpu_key(&row) else {
                sample.unattributed_processes = true;
                continue;
            };
            let resolved = attribution
                .and_then(|context| context.resolve_service(&step_names, row.cgroup.as_deref()));
            let attributed = resolved.is_some_and(|(service, _)| known_service(Some(&service)))
                || (row.cgroup.is_none() && known_service(row.service.as_deref()));
            if attributed {
                sample.attributed_devices.insert(key.clone());
                sample.active_devices.insert(key);
            } else {
                sample.unattributed_processes = true;
            }
        }
    }

    if samples.is_empty() {
        return Ok(None);
    }
    Ok(Some(GpuActivitySummary {
        sample_count: samples.len(),
        sample_times: samples
            .keys()
            .map(|timestamp| parse_utc_timestamp(timestamp))
            .collect(),
        max_active_devices: samples
            .values()
            .map(|sample| sample.active_devices.len() as u32)
            .max()
            .unwrap_or(0),
        max_seen_devices: samples
            .values()
            .map(|sample| sample.seen_devices.len() as u32)
            .max()
            .unwrap_or(0),
        min_seen_devices: samples
            .values()
            .map(|sample| sample.seen_devices.len() as u32)
            .min()
            .unwrap_or(0),
        // Known when every busy device is one of this job's and no process
        // is someone else's: idle devices are then known to be idle.
        activity_known: samples.values().all(|sample| {
            !sample.seen_devices.is_empty()
                && !sample.unknown_activity
                && !sample.unattributed_processes
                && !sample.foreign_devices
                && sample.busy_devices.is_subset(&sample.attributed_devices)
                && sample.active_devices.is_subset(&sample.seen_devices)
        }),
    }))
}

fn process_gpu_key(row: &GpuProcessSampleRow) -> Option<String> {
    row.gpu_uuid
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn gpu_device_activity(row: &GpuDeviceSampleRow) -> Option<bool> {
    let utilization = parse_u64(row.utilization_gpu.as_deref());
    let memory = parse_u64(row.memory_used_mib.as_deref());
    if utilization.is_some_and(|value| value > GPU_ACTIVE_UTILIZATION_PERCENT)
        || memory.is_some_and(|value| value > GPU_ACTIVE_MEMORY_MIB)
    {
        Some(true)
    } else {
        Some(utilization? > GPU_ACTIVE_UTILIZATION_PERCENT || memory? > GPU_ACTIVE_MEMORY_MIB)
    }
}

fn accounting_rows_for_service<'a>(
    job_id: &str,
    service: &RuntimeService,
    accounting: &'a AccountingSnapshot,
) -> Vec<&'a AccountingRow> {
    let step_name = service_step_name(&service.name);
    accounting
        .rows
        .iter()
        .filter(|row| row.job_name == step_name && is_numbered_job_step(job_id, &row.job_id_raw))
        .collect()
}

fn record_job_id(accounting: &AccountingSnapshot) -> String {
    accounting
        .rows
        .iter()
        .map(|row| row.job_id_raw.as_str())
        .find(|value| !value.contains('.') && !value.contains('_'))
        .or_else(|| {
            accounting.rows.iter().find_map(|row| {
                row.job_id_raw
                    .split_once('.')
                    .map(|(prefix, _)| prefix)
                    .filter(|prefix| !prefix.is_empty())
            })
        })
        .unwrap_or("")
        .to_string()
}

fn is_numbered_job_step(job_id: &str, row_job_id: &str) -> bool {
    row_job_id
        .strip_prefix(job_id)
        .and_then(|rest| rest.strip_prefix('.'))
        .is_some_and(|suffix| !suffix.is_empty() && suffix.chars().all(|ch| ch.is_ascii_digit()))
}

fn observed_cpu_cores_per_task(row: &AccountingRow, task_count: f64) -> Option<f64> {
    let elapsed = row.elapsed_raw_seconds?;
    if elapsed == 0 {
        return None;
    }
    let total_cpu_seconds = row.total_cpu_seconds.filter(|seconds| *seconds > 0)?;
    Some((total_cpu_seconds as f64 / elapsed as f64) / task_count.max(1.0))
}

fn service_task_count(service: &RuntimeService) -> u32 {
    service
        .placement
        .ntasks
        .or_else(|| {
            service
                .placement
                .ntasks_per_node
                .map(|per_node| per_node.saturating_mul(service.placement.nodes))
        })
        .unwrap_or(1)
}

fn cpu_target_path(plan: &RuntimePlan, service: &RuntimeService) -> String {
    if service.slurm.cpus_per_task.is_some() || plan.ordered_services.len() > 1 {
        format!("services.{}.x-slurm.cpus_per_task", service.name)
    } else {
        "x-slurm.cpus_per_task".to_string()
    }
}

fn gpu_request_target(plan: &RuntimePlan) -> Option<(String, String, u32)> {
    if plan.ordered_services.len() == 1 {
        let service = &plan.ordered_services[0];
        if let Some(gpus) = service.slurm.gpus {
            return Some((
                service.name.clone(),
                format!("services.{}.x-slurm.gpus", service.name),
                gpus,
            ));
        }
    }
    plan.slurm
        .gpus
        .map(|gpus| ("allocation".to_string(), "x-slurm.gpus".to_string(), gpus))
}

fn gpu_confidence(summary: &GpuActivitySummary) -> RightsizeConfidence {
    if summary.sample_count >= 3 {
        RightsizeConfidence::Medium
    } else {
        RightsizeConfidence::Low
    }
}

fn ceil_nice_memory_bytes(bytes: u64) -> u64 {
    let gib = bytes.div_ceil(GIB).max(1);
    let nice = [
        1, 2, 4, 8, 16, 24, 32, 48, 64, 96, 128, 192, 256, 384, 512, 768, 1024,
    ];
    if let Some(value) = nice.into_iter().find(|value| *value >= gib) {
        value * GIB
    } else {
        gib.div_ceil(256) * 256 * GIB
    }
}

fn format_slurm_memory(bytes: u64) -> String {
    format!("{}G", bytes.div_ceil(GIB).max(1))
}

fn format_slurm_duration(seconds: u64) -> String {
    let days = seconds / 86_400;
    let rest = seconds % 86_400;
    let hours = rest / 3_600;
    let minutes = (rest % 3_600) / 60;
    let seconds = rest % 60;
    if days > 0 {
        format!("{days}-{hours:02}:{minutes:02}:{seconds:02}")
    } else {
        format!("{hours:02}:{minutes:02}:{seconds:02}")
    }
}

fn ceil_to_multiple(value: u64, multiple: u64) -> u64 {
    if multiple == 0 {
        value
    } else {
        value.div_ceil(multiple) * multiple
    }
}

fn should_recommend_u64(suggested: u64, requested: u64) -> bool {
    suggested < requested && (suggested as f64) <= (requested as f64 * MEANINGFUL_REDUCTION_RATIO)
}

fn should_recommend_u32(suggested: u32, requested: u32) -> bool {
    suggested < requested && (suggested as f64) <= (requested as f64 * MEANINGFUL_REDUCTION_RATIO)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_plan() -> RuntimePlan {
        RuntimePlan {
            name: "rightsize-test".into(),
            cache_dir: std::env::temp_dir(),
            runtime: Default::default(),
            slurm: crate::spec::SlurmConfig {
                mem: Some("64G".into()),
                time: Some("02:00:00".into()),
                gpus: Some(8),
                ..Default::default()
            },
            ordered_services: vec![RuntimeService {
                name: "app".into(),
                runtime_image: "/shared/cache/app.sqsh".into(),
                execution: crate::planner::ExecutionSpec::ImageDefault,
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: Default::default(),
                placement: Default::default(),
                slurm: crate::spec::ServiceSlurmConfig {
                    cpus_per_task: Some(8),
                    ..Default::default()
                },
                prepare: None,
                source: crate::planner::ImageSource::Remote("docker://example/app:latest".into()),
            }],
        }
    }

    pub(super) fn test_accounting() -> AccountingSnapshot {
        AccountingSnapshot {
            available: true,
            reason: None,
            source: "sacct".into(),
            summary: None,
            rows: super::super::accounting::parse_sacct_accounting_output(concat!(
                "12345|app|COMPLETED|0:0|3600|8|28800|03:12:00|cpu=8,mem=64G|cpu=8,mem=64G|12300M||1|||||\n",
                "12345.0|hpc-compose:app|COMPLETED|0:0|3600|8|28800|03:12:00|cpu=8,mem=64G|cpu=8,mem=64G|12300M||1|||||\n",
            ))
            .expect("accounting rows"),
        }
    }

    fn test_record(plan: &RuntimePlan) -> SubmissionRecord {
        super::super::record::build_submission_record(
            Path::new("/tmp/rightsize/compose.yaml"),
            Path::new("/tmp/rightsize"),
            Path::new("/tmp/rightsize/job.sbatch"),
            plan,
            "12345",
        )
        .expect("record")
    }

    fn candidates(
        plan: &RuntimePlan,
        accounting: &AccountingSnapshot,
    ) -> (
        Vec<RightsizeObservation>,
        Vec<RightsizeRecommendation>,
        Vec<String>,
    ) {
        let mut observations = Vec::new();
        let mut recommendations = Vec::new();
        let mut notes = Vec::new();
        add_memory_rightsize(
            plan,
            Some(accounting),
            &[],
            &mut observations,
            &mut recommendations,
            &mut notes,
        );
        add_cpu_rightsize(
            plan,
            Some(accounting),
            &mut observations,
            &mut recommendations,
            &mut notes,
        );
        add_time_rightsize(
            plan,
            Some(accounting),
            &mut observations,
            &mut recommendations,
            &mut notes,
        );
        (observations, recommendations, notes)
    }

    #[test]
    fn completed_named_work_keeps_candidates_with_single_run_limit() {
        let plan = test_plan();
        let accounting = test_accounting();
        let (_, mut recommendations, mut notes) = candidates(&plan, &accounting);
        apply_completion_safeguards(
            &plan,
            &test_record(&plan),
            "COMPLETED",
            Some(&accounting),
            None,
            &mut recommendations,
            &mut notes,
        );
        assert_eq!(recommendations.len(), 3);
        assert!(notes.iter().any(|note| note.contains("one completed run")));
        assert!(
            recommendations
                .iter()
                .all(|candidate| candidate.confidence != RightsizeConfidence::High)
        );
    }

    #[test]
    fn unsuccessful_or_live_runs_keep_observations_without_reductions() {
        let plan = test_plan();
        for state in [
            "FAILED",
            "CANCELLED by 42",
            "TIMEOUT",
            "OUT_OF_MEMORY",
            "RUNNING",
            "PENDING",
            "unknown",
        ] {
            let mut accounting = test_accounting();
            accounting.rows[0].state = state.into();
            let (observations, mut recommendations, mut notes) = candidates(&plan, &accounting);
            assert!(
                !recommendations.is_empty(),
                "fixture needs resource candidates"
            );
            apply_completion_safeguards(
                &plan,
                &test_record(&plan),
                state,
                Some(&accounting),
                None,
                &mut recommendations,
                &mut notes,
            );
            assert!(recommendations.is_empty(), "{state}");
            assert_eq!(observations.len(), 3, "{state}");
            assert!(notes.iter().any(|note| note.contains("withheld")
                && note.contains("successfully completed representative run")));
        }
    }

    #[test]
    fn completed_state_requires_final_allocation_and_service_evidence() {
        let plan = test_plan();
        assert!(completion_limitation(&plan, "12345", "COMPLETED", None, None).is_some());
        for case in [
            "no allocation",
            "no service",
            "foreign service",
            "unnamed service",
            "failed service",
            "nonzero exit",
            "signal",
            "unknown exit",
            "zero elapsed",
        ] {
            let mut accounting = test_accounting();
            match case {
                "no allocation" => {
                    accounting.rows.remove(0);
                }
                "no service" => {
                    accounting.rows.pop();
                }
                "foreign service" => accounting.rows[1].job_id_raw = "99999.0".into(),
                "unnamed service" => accounting.rows[1].job_name = "srun".into(),
                "failed service" => accounting.rows[1].state = "FAILED".into(),
                "nonzero exit" => accounting.rows[0].exit_code = "1:0".into(),
                "signal" => accounting.rows[0].exit_code = "0:9".into(),
                "unknown exit" => accounting.rows[0].exit_code.clear(),
                "zero elapsed" => accounting.rows[1].elapsed_raw_seconds = Some(0),
                _ => unreachable!(),
            }
            assert!(
                completion_limitation(&plan, "12345", "COMPLETED", Some(&accounting), None)
                    .is_some(),
                "{case}"
            );
        }
    }

    #[test]
    fn configured_assertions_and_runtime_failure_block_reductions() {
        let mut plan = test_plan();
        let accounting = test_accounting();
        plan.ordered_services[0].assertions = Some(crate::spec::ServiceAssertSpec {
            exit_code: Some(0),
            artifacts_contain: None,
            max_duration_seconds: None,
        });
        assert!(
            completion_limitation(&plan, "12345", "COMPLETED", Some(&accounting), None).is_some()
        );
        for status in ["pending", "failed", "skipped", "passed"] {
            let runtime = serde_json::from_value::<ServiceRuntimeStateFile>(serde_json::json!({
                "job_status": "COMPLETED", "job_exit_code": 0,
                "services": [{"service_name": "app", "completed_successfully": true,
                    "assertions": {"configured": true, "status": status, "failures": []}}]
            }))
            .expect("runtime");
            assert_eq!(
                completion_limitation(
                    &plan,
                    "12345",
                    "COMPLETED",
                    Some(&accounting),
                    Some(&runtime)
                )
                .is_none(),
                status == "passed"
            );
        }
        let runtime =
            serde_json::from_str::<ServiceRuntimeStateFile>(r#"{"job_exit_code":1,"services":[]}"#)
                .expect("runtime");
        assert!(
            completion_limitation(
                &plan,
                "12345",
                "COMPLETED",
                Some(&accounting),
                Some(&runtime)
            )
            .is_some()
        );
    }

    #[test]
    fn canary_candidates_require_success_and_never_reduce_walltime() {
        let plan = test_plan();
        let accounting = test_accounting();
        let mut record = test_record(&plan);
        record.kind = SubmissionKind::Canary;
        let (_, mut recommendations, mut notes) = candidates(&plan, &accounting);
        apply_completion_safeguards(
            &plan,
            &record,
            "COMPLETED",
            Some(&accounting),
            None,
            &mut recommendations,
            &mut notes,
        );
        assert_eq!(recommendations.len(), 2);
        assert!(
            recommendations
                .iter()
                .all(|candidate| candidate.resource != "time"
                    && candidate.confidence == RightsizeConfidence::Low
                    && candidate.reason.contains("short canary"))
        );
        let (_, mut recommendations, mut notes) = candidates(&plan, &accounting);
        apply_completion_safeguards(
            &plan,
            &record,
            "TIMEOUT",
            Some(&accounting),
            None,
            &mut recommendations,
            &mut notes,
        );
        assert!(recommendations.is_empty());
    }

    #[test]
    fn memory_needs_final_single_task_peak_and_cpu_needs_total_cpu() {
        let mut plan = test_plan();
        let mut accounting = test_accounting();
        accounting.rows[1].max_rss_bytes = None;
        accounting.rows[1].total_cpu_seconds = None;
        let (observations, recommendations, _) = candidates(&plan, &accounting);
        assert!(
            recommendations
                .iter()
                .all(|candidate| candidate.resource == "time")
        );
        let cpu = observations
            .iter()
            .find(|observation| observation.resource == "cpus_per_task")
            .expect("CPU observation");
        assert!(cpu.observed.is_none());
        assert!(
            cpu.note
                .as_deref()
                .is_some_and(|note| note.contains("CPUTimeRAW"))
        );
        let mut complete_step = test_accounting().rows.remove(1);
        complete_step.job_id_raw = "12345.1".into();
        accounting.rows.push(complete_step);
        let (_, recommendations, _) = candidates(&plan, &accounting);
        assert!(
            recommendations
                .iter()
                .all(|candidate| candidate.resource != "cpus_per_task")
        );
        for (nodes, tasks, services) in [(2, 1, 1), (1, 2, 1), (1, 1, 2)] {
            plan.slurm.nodes = Some(nodes);
            plan.ordered_services[0].placement.ntasks = Some(tasks);
            plan.ordered_services
                .resize(services, plan.ordered_services[0].clone());
            let (observations, recommendations, _) = candidates(&plan, &test_accounting());
            // Only the per-node upper bound may reduce memory here.
            assert!(
                recommendations
                    .iter()
                    .filter(|candidate| candidate.resource == "memory")
                    .all(|candidate| candidate.observed.starts_with("at most")
                        && candidate.confidence == RightsizeConfidence::Low)
            );
            assert!(
                observations[0]
                    .note
                    .as_deref()
                    .is_some_and(|note| note.contains("allocation memory peak"))
            );
        }
    }

    #[test]
    fn memory_parsing_and_rounding_are_conservative() {
        use crate::memory::parse_memory_bytes;

        assert_eq!(parse_memory_bytes("64G"), Some(64 * GIB));
        assert_eq!(parse_memory_bytes("512M"), Some(512 * 1_024 * 1_024));
        assert_eq!(format_slurm_memory(ceil_nice_memory_bytes(15 * GIB)), "16G");
        assert_eq!(format_slurm_memory(ceil_nice_memory_bytes(17 * GIB)), "24G");
    }

    #[test]
    fn ceil_nice_memory_snaps_to_nice_tiers() {
        assert_eq!(ceil_nice_memory_bytes(GIB), GIB);
        assert_eq!(ceil_nice_memory_bytes(3 * GIB), 4 * GIB);
        assert_eq!(ceil_nice_memory_bytes(15 * GIB), 16 * GIB);
        assert_eq!(ceil_nice_memory_bytes(17 * GIB), 24 * GIB);
        assert_eq!(ceil_nice_memory_bytes(700 * GIB), 768 * GIB);
        assert_eq!(ceil_nice_memory_bytes(1), GIB);
        assert_eq!(ceil_nice_memory_bytes(0), GIB);
    }

    #[test]
    fn ceil_nice_memory_handles_above_1024_gib_branch() {
        assert_eq!(ceil_nice_memory_bytes(1025 * GIB), 1_280 * GIB);
        assert_eq!(ceil_nice_memory_bytes(2_000 * GIB), 2_048 * GIB);
        assert_eq!(ceil_nice_memory_bytes(1_024 * GIB), 1_024 * GIB);
    }

    #[test]
    fn ceil_nice_memory_is_monotonic_and_idempotent() {
        let inputs = [
            GIB,
            3 * GIB,
            15 * GIB,
            17 * GIB,
            64 * GIB,
            700 * GIB,
            1_024 * GIB,
            1_025 * GIB,
            2_000 * GIB,
        ];
        let mut prev = 0u64;
        for bytes in inputs {
            let rounded = ceil_nice_memory_bytes(bytes);
            assert!(rounded >= bytes, "rounded {rounded} < input {bytes}");
            assert!(rounded >= prev, "non-monotonic: {rounded} < {prev}");
            prev = rounded;
            assert_eq!(ceil_nice_memory_bytes(rounded), rounded);
        }
    }

    #[test]
    fn format_slurm_memory_rounds_up_to_whole_gib() {
        assert_eq!(format_slurm_memory(64 * GIB), "64G");
        assert_eq!(format_slurm_memory(0), "1G");
        assert_eq!(format_slurm_memory(1), "1G");
        assert_eq!(format_slurm_memory(GIB + 1), "2G");
        assert_eq!(format_slurm_memory(2_048 * GIB), "2048G");
    }

    #[test]
    fn accounting_join_encodes_punctuation_in_service_step_names() {
        let service = RuntimeService {
            name: "api.worker-1".into(),
            runtime_image: "/shared/cache/api.sqsh".into(),
            execution: crate::planner::ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: Default::default(),
            placement: Default::default(),
            slurm: Default::default(),
            prepare: None,
            source: crate::planner::ImageSource::Remote("docker://example/api:latest".into()),
        };
        let row = |job_id_raw: &str, job_name: &str| AccountingRow {
            job_id_raw: job_id_raw.into(),
            job_name: job_name.into(),
            state: "COMPLETED".into(),
            exit_code: "0:0".into(),
            elapsed_raw_seconds: Some(10),
            alloc_cpus: Some(1),
            cpu_time_raw_seconds: Some(10),
            total_cpu_seconds: Some(10),
            alloc_tres: "cpu=1".into(),
            req_tres: "cpu=1".into(),
            alloc_tres_map: BTreeMap::new(),
            req_tres_map: BTreeMap::new(),
            max_rss_bytes: None,
            tres_usage_in_tot: String::new(),
            tres_usage_in_tot_map: BTreeMap::new(),
            nnodes: Some(1),
            account: None,
            qos: None,
            partition: None,
            start: None,
            end: None,
        };
        let accounting = AccountingSnapshot {
            available: true,
            reason: None,
            source: "sacct".into(),
            summary: None,
            rows: vec![
                row("12345.0", "hpc-compose:api_x2e_worker_x2d_1"),
                row("12345.1", "hpc-compose:api.worker-1"),
                row("12345.2", "hpc-compose:other"),
            ],
        };

        assert_eq!(
            service_step_name(&service.name),
            "hpc-compose:api_x2e_worker_x2d_1"
        );
        let matching = accounting_rows_for_service("12345", &service, &accounting);
        assert_eq!(matching.len(), 1);
        assert_eq!(matching[0].job_id_raw, "12345.0");
        assert_eq!(matching[0].job_name, "hpc-compose:api_x2e_worker_x2d_1");
    }

    #[test]
    fn gpu_confidence_tracks_sample_count() {
        let low = GpuActivitySummary {
            sample_count: 2,
            max_active_devices: 1,
            max_seen_devices: 2,
            min_seen_devices: 2,
            activity_known: true,
            sample_times: None,
        };
        let medium = GpuActivitySummary {
            sample_count: 3,
            ..low.clone()
        };
        assert_eq!(gpu_confidence(&low), RightsizeConfidence::Low);
        assert_eq!(gpu_confidence(&medium), RightsizeConfidence::Medium);
        let single = GpuActivitySummary {
            sample_count: 1,
            ..low.clone()
        };
        assert_eq!(gpu_confidence(&single), RightsizeConfidence::Low);
    }

    #[test]
    fn degraded_multi_node_gpu_coverage_suppresses_reduction_recommendation() {
        let plan = RuntimePlan {
            name: "coverage-test".into(),
            cache_dir: std::env::temp_dir(),
            runtime: Default::default(),
            slurm: crate::spec::SlurmConfig {
                nodes: Some(4),
                gpus: Some(4),
                ..Default::default()
            },
            ordered_services: Vec::new(),
        };
        let summary = GpuActivitySummary {
            sample_count: 4,
            max_active_devices: 1,
            max_seen_devices: 1,
            min_seen_devices: 1,
            activity_known: true,
            sample_times: None,
        };
        let coverage = CollectorCoverage {
            scope: super::super::telemetry::CollectorCoverageScope::BatchNode,
            expected_nodes: 4,
            observed_nodes: 1,
            degraded: true,
            reason: Some("fanout failed".into()),
        };
        let mut observations = Vec::new();
        let mut recommendations = Vec::new();
        let mut notes = Vec::new();

        add_gpu_rightsize(
            &plan,
            Some(&summary),
            &coverage,
            &GpuSamplingCoverage {
                sufficient: true,
                detail: "test sampling coverage".into(),
            },
            &mut observations,
            &mut recommendations,
            &mut notes,
        );

        assert_eq!(observations.len(), 1);
        assert_eq!(observations[0].confidence, RightsizeConfidence::Low);
        assert!(recommendations.is_empty());
        assert!(notes.iter().any(|note| note.contains("suppressed")));
    }

    #[test]
    fn step_memory_uses_max_rss_or_average_total() {
        let mut step = StepStats {
            step_id: "123.0".into(),
            ntasks: "4".into(),
            ave_cpu: String::new(),
            ave_rss: "2G".into(),
            max_rss: "3G".into(),
            alloc_tres: String::new(),
            tres_usage_in_ave: String::new(),
            alloc_tres_map: BTreeMap::new(),
            usage_tres_in_ave_map: BTreeMap::new(),
            gpu_count: None,
            gpu_util: None,
            gpu_mem: None,
        };
        assert_eq!(
            estimated_step_memory_bytes(&step.max_rss, &step.ave_rss, &step.ntasks),
            Some(8 * GIB)
        );

        step.max_rss.clear();
        step.ave_rss = "99999999999P".into();
        step.ntasks = "2".into();
        assert_eq!(
            estimated_step_memory_bytes(&step.max_rss, &step.ave_rss, &step.ntasks),
            Some(u64::MAX)
        );

        step.ave_rss = "2G".into();
        step.ntasks = "0".into();
        assert_eq!(
            estimated_step_memory_bytes(&step.max_rss, &step.ave_rss, &step.ntasks),
            Some(2 * GIB)
        );
        step.ntasks = "not-a-number".into();
        assert_eq!(
            estimated_step_memory_bytes(&step.max_rss, &step.ave_rss, &step.ntasks),
            Some(2 * GIB)
        );
    }

    #[test]
    fn unattributed_gpu_activity_is_unknown() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let metrics_dir = tmpdir.path();
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"t1\",\"index\":\"0\",\"uuid\":\"a\",\"utilization_gpu\":\"90\",\"memory_used_mib\":\"10\"}\n",
                "{\"sampled_at\":\"t1\",\"index\":\"1\",\"uuid\":\"b\",\"utilization_gpu\":\"0\",\"memory_used_mib\":\"10\"}\n",
                "{\"sampled_at\":\"t2\",\"index\":\"0\",\"uuid\":\"a\",\"utilization_gpu\":\"0\",\"memory_used_mib\":\"20\"}\n",
                "{\"sampled_at\":\"t2\",\"index\":\"1\",\"uuid\":\"b\",\"utilization_gpu\":\"0\",\"memory_used_mib\":\"900\"}\n"
            ),
        )
        .expect("gpu jsonl");
        fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            "{\"sampled_at\":\"t2\",\"gpu_uuid\":\"a\",\"pid\":\"42\"}\n",
        )
        .expect("process jsonl");
        let plan = test_plan();
        let summary = load_gpu_activity_history(metrics_dir, &plan, None)
            .expect("history")
            .expect("summary");
        assert_eq!(summary.sample_count, 2);
        assert_eq!(summary.max_seen_devices, 2);
        assert_eq!(summary.max_active_devices, 0);
        assert!(!summary.activity_known);
    }

    #[test]
    fn gpu_reductions_require_known_attributed_activity_and_complete_snapshots() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let plan = test_plan();
        let coverage = CollectorCoverage {
            scope: super::super::telemetry::CollectorCoverageScope::Allocation,
            expected_nodes: 1,
            observed_nodes: 1,
            degraded: false,
            reason: None,
        };
        let mut accounting = test_accounting();
        accounting.rows[0].start = Some("2026-04-10T10:00:00Z".into());
        accounting.rows[0].end = Some("2026-04-10T10:01:00Z".into());
        accounting.rows[0].elapsed_raw_seconds = Some(60);
        for case in [
            "known",
            "production rows",
            "busy without process",
            "missing readings",
            "unknown service",
            "sparse samples",
            "missing devices",
            "foreign process",
        ] {
            let mut rows = Vec::new();
            let mut processes = Vec::new();
            let production = matches!(case, "production rows" | "busy without process");
            let samples = if case == "sparse samples" { 2 } else { 13 };
            let devices = if case == "missing devices" { 7 } else { 8 };
            for sample in 0..samples {
                let sampled_at = format!(
                    "2026-04-10T10:{:02}:{:02}Z",
                    sample * 5 / 60,
                    sample * 5 % 60
                );
                // The sampler's own rows: no service on devices, and the job's
                // process on the busy device.
                if case == "production rows" {
                    processes.push(serde_json::json!({
                        "sampled_at": sampled_at, "gpu_uuid": "gpu-0", "pid": "42", "service": "app"
                    }).to_string());
                }
                for device in 0..devices {
                    rows.push(serde_json::json!({
                        "sampled_at": sampled_at, "node": "node01",
                        "uuid": format!("gpu-{device}"), "index": device.to_string(),
                        "service": if production { None } else if case == "unknown service" { Some("other") } else { Some("app") },
                        "utilization_gpu": if case == "missing readings" { "N/A" } else if device == 0 { "80" } else { "0" },
                        "memory_used_mib": if case == "missing readings" { "N/A" } else { "0" }
                    }).to_string());
                }
            }
            fs::write(tmpdir.path().join("gpu.jsonl"), rows.join("\n")).expect("GPU history");
            fs::write(tmpdir.path().join("gpu_processes.jsonl"), if case == "foreign process" {
                r#"{"sampled_at":"2026-04-10T10:00:00Z","gpu_uuid":"gpu-0","service":"app","cgroup":"0::/slurm/job_99999/step_0/task_0"}"#.to_string()
            } else { processes.join("\n") }).expect("process history");
            let summary = load_gpu_activity_history(tmpdir.path(), &plan, None)
                .expect("history")
                .expect("GPU summary");
            let mut observations = Vec::new();
            let mut recommendations = Vec::new();
            let mut notes = Vec::new();
            add_gpu_rightsize(
                &plan,
                Some(&summary),
                &coverage,
                &assess_gpu_sampling(Some(&summary), Some(5), Some(&accounting), "12345"),
                &mut observations,
                &mut recommendations,
                &mut notes,
            );
            let known = matches!(case, "known" | "production rows");
            assert_eq!(!recommendations.is_empty(), known, "{case}");
            if known {
                assert_eq!(recommendations[0].suggested, "2");
            } else {
                assert!(notes.iter().any(|note| note.contains("withheld")), "{case}");
            }
            if matches!(
                case,
                "missing readings"
                    | "unknown service"
                    | "foreign process"
                    | "missing devices"
                    | "busy without process"
            ) {
                assert!(observations[0].observed.is_none(), "{case}");
                assert!(observations[0].utilization.is_none(), "{case}");
            }
        }
    }

    #[test]
    fn gpu_process_cgroups_are_attributed_only_to_registered_steps_of_this_job() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let plan = test_plan();
        let state: ServiceRuntimeStateFile = serde_json::from_str(
            r#"{"services":[{"service_name":"app","step_name":"hpc-compose:app"}]}"#,
        )
        .expect("runtime");
        let attribution = GpuAttributionContext::from_runtime_state("12345", &state);
        fs::write(
            tmpdir.path().join("gpu.jsonl"),
            r#"{"sampled_at":"t0","uuid":"gpu-0","utilization_gpu":"0","memory_used_mib":"0"}"#,
        )
        .expect("GPU row");
        fs::write(
            tmpdir.path().join("steps.jsonl"),
            r#"{"sampled_at":"t0","step_id":"12345.7","step_name":"hpc-compose:app"}"#,
        )
        .expect("step map");
        for (job, step, expected_known) in [
            ("12345", "7", true),
            ("99999", "7", false),
            ("12345", "8", false),
        ] {
            fs::write(
                tmpdir.path().join("gpu_processes.jsonl"),
                serde_json::json!({
                    "sampled_at": "t0", "gpu_uuid": "gpu-0", "pid": "42",
                    "cgroup": format!("0::/slurm/job_{job}/step_{step}/task_0")
                })
                .to_string(),
            )
            .expect("process row");
            let summary = load_gpu_activity_history(tmpdir.path(), &plan, Some(&attribution))
                .expect("history")
                .expect("summary");
            assert_eq!(summary.activity_known, expected_known);
            assert_eq!(summary.max_active_devices, u32::from(expected_known));
        }
    }

    #[test]
    fn recommendation_threshold_requires_meaningful_reduction() {
        assert!(should_recommend_u32(4, 8));
        assert!(!should_recommend_u32(7, 8));
        assert!(should_recommend_u64(16, 64));
        assert!(!should_recommend_u64(52, 64));
    }

    #[test]
    fn walltime_rounds_to_five_minutes() {
        assert_eq!(ceil_to_multiple(4_501, TIME_ROUNDING_SECONDS), 4_800);
        assert_eq!(format_slurm_duration(4_500), "01:15:00");
        assert_eq!(format_slurm_duration(90_000), "1-01:00:00");
    }

    #[test]
    fn failed_runs_get_increase_advice() {
        // AP-B09, AP-C02: reductions are withheld, but a run killed at its
        // limit gets a larger request.
        let plan = test_plan();
        for (state, resource, suggested) in [
            ("OUT_OF_MEMORY", "memory", "96G"),
            ("TIMEOUT", "time", "03:00:00"),
        ] {
            let mut accounting = test_accounting();
            accounting.rows[0].state = state.into();
            let (observations, mut recommendations, mut notes) = candidates(&plan, &accounting);
            let completed = apply_completion_safeguards(
                &plan,
                &test_record(&plan),
                state,
                Some(&accounting),
                None,
                &mut recommendations,
                &mut notes,
            );
            assert!(!completed);
            add_increase_recommendations(
                &plan,
                state,
                Some(&accounting),
                if completed {
                    RunEvidence::Completed
                } else {
                    RunEvidence::Ended
                },
                &observations,
                &mut recommendations,
                &mut notes,
            );
            assert_eq!(recommendations.len(), 1, "{state}: {recommendations:?}");
            assert_eq!(recommendations[0].resource, resource);
            assert_eq!(recommendations[0].suggested, suggested);
            assert_eq!(recommendations[0].confidence, RightsizeConfidence::Low);
        }
    }

    #[test]
    fn completed_runs_without_margin_get_increase_advice() {
        // AP-B10: 60G of 64G and 1h54m of 2h leave no room for variation.
        let plan = test_plan();
        let mut accounting = test_accounting();
        for row in &mut accounting.rows {
            row.max_rss_bytes = Some(60 * GIB);
            row.elapsed_raw_seconds = Some(6840);
        }
        let (observations, mut recommendations, mut notes) = candidates(&plan, &accounting);
        add_increase_recommendations(
            &plan,
            "COMPLETED",
            Some(&accounting),
            RunEvidence::Completed,
            &observations,
            &mut recommendations,
            &mut notes,
        );
        let increases = recommendations
            .iter()
            .filter(|recommendation| recommendation.reason.contains("%"))
            .map(|recommendation| recommendation.resource.as_str())
            .collect::<Vec<_>>();
        assert_eq!(increases, vec!["memory", "time"], "{recommendations:?}");
    }

    #[test]
    fn failed_canaries_and_unlimited_memory_get_no_increase() {
        // A canary's OOM happened under its reduced limits, not under x-slurm.mem.
        let plan = test_plan();
        let mut accounting = test_accounting();
        accounting.rows[0].state = "OUT_OF_MEMORY".into();
        let mut recommendations = Vec::new();
        let mut notes = Vec::new();
        add_increase_recommendations(
            &plan,
            "OUT_OF_MEMORY",
            Some(&accounting),
            RunEvidence::Canary,
            &[],
            &mut recommendations,
            &mut notes,
        );
        assert!(recommendations.is_empty(), "{recommendations:?}");
        assert!(notes.iter().any(|note| note.contains("reduced limits")));

        // mem: 0 is the whole node, so there is no margin to compare.
        let mut plan = test_plan();
        plan.slurm.mem = Some("0".into());
        let mut accounting = test_accounting();
        for row in &mut accounting.rows {
            row.max_rss_bytes = Some(60 * GIB);
        }
        let (observations, mut recommendations, mut notes) = candidates(&plan, &accounting);
        add_increase_recommendations(
            &plan,
            "COMPLETED",
            Some(&accounting),
            RunEvidence::Completed,
            &observations,
            &mut recommendations,
            &mut notes,
        );
        assert!(
            recommendations
                .iter()
                .all(|recommendation| recommendation.resource != "memory"),
            "{recommendations:?}"
        );
    }

    #[test]
    fn multi_task_memory_is_bounded_by_task_peaks() {
        // AP-B11, AP-B20: four tasks per node peaking at 2 GiB each fit in
        // 8 GiB, whatever their timing, so 64G is far above the need.
        let mut plan = test_plan();
        plan.ordered_services[0].placement.ntasks = Some(4);
        let mut accounting = test_accounting();
        accounting.rows[1].max_rss_bytes = Some(2 * GIB);
        let (_, recommendations, _) = candidates(&plan, &accounting);
        let memory = recommendations
            .iter()
            .find(|recommendation| recommendation.resource == "memory")
            .expect("bounded memory reduction");
        assert_eq!(memory.observed, "at most 8.0 GiB per node");
        assert_eq!(memory.confidence, RightsizeConfidence::Low);

        accounting.rows[1].max_rss_bytes = None;
        let (_, recommendations, notes) = candidates(&plan, &accounting);
        assert!(recommendations.iter().all(|r| r.resource != "memory"));
        assert!(
            notes
                .iter()
                .any(|note| note.contains("bound the per-node peak"))
        );
    }
}
