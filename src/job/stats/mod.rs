//! Runtime statistics snapshot assembly for `hpc-compose stats`, `watch`, and
//! offline archive replay.

mod gpu_attribution;
mod jsonl_tail;
mod sampler;
mod sstat;
mod types;

use std::path::Path;

use anyhow::Result;

use crate::spec::MetricsCollector;
use crate::time_util::unix_timestamp_now;

use super::accounting::build_accounting_snapshot;
use super::measurement::MeasuredRun;
use super::model::{SubmissionBackend, SubmissionRecord};
use super::observation::JobObservation;
use super::polling::{FleetMetrics, metrics_latest_tick_window_seconds, read_metrics_tail};
use super::record::{
    load_submission_record, load_submission_record_optional, path_within_boundary,
};
use super::runtime_state::first_failure_from_runtime_state;
use super::sampler_protocol::{RecordedSlurm, RecordedTelemetry};
use super::scheduler::{
    SchedulerStatus, build_archive_scheduler_status, build_local_scheduler_status,
    probe_scheduler_status_live_components, reconcile_scheduler_status, stats_unavailable_reason,
};
use super::scheduler_command::{
    SchedulerCommandUnavailable, command_unavailable_detail, command_unavailable_error,
};
use super::telemetry::{
    collector_coverage_summaries, expected_nodes_for_record_with_mode,
    load_coverage_events_bounded, load_host_facts_bounded, metrics_dir_for_record_bounded,
    reconcile_coverage_with_events,
};
use super::watchdog::{
    HistorySource, build_observed_watchdog, build_watchdog_snapshot_bounded,
    polling_window_seconds, resolve_watchdog_started_at,
};

use self::gpu_attribution::GpuAttributionContext;
pub use self::gpu_attribution::latest_service_gpu_attribution;
pub(crate) use self::gpu_attribution::latest_service_gpu_attribution_from_rows;
#[cfg(any(test, feature = "fuzzing"))]
pub(super) use self::gpu_attribution::summarize_in_memory_gpu_and_steps;
use self::jsonl_tail::TailReadBudget;
#[cfg(test)]
pub(crate) use self::sampler::load_sampler_snapshot;
pub(crate) use self::sampler::summarize_gpu_rows;
use self::sampler::{SamplerLoadOutcome, collector_enabled, load_sampler_snapshot_bounded};
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) use self::sstat::parse_sstat_output;
pub(crate) use self::sstat::probe_step_stats;
pub use self::types::{
    CpuNodeSample, CpuSnapshot, CpuSummary, GpuDeviceSample, GpuNodeSummary, GpuProcessSample,
    GpuSnapshot, SamplerSnapshot, ServiceGpuAttribution, SlurmSamplerSnapshot, StatsOptions,
    StatsSnapshot,
};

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
    let boundary = archive_mode.then(|| record.submit_dir.clone());
    build_stats_snapshot_from_record_bounded(record, options, archive_mode, boundary.as_deref())
}

/// Builds the tracked metrics snapshot from an already-loaded submission
/// record, enforcing an optional canonical `archive_boundary` root and
/// offline/archive replay semantics.
pub fn build_stats_snapshot_from_record_bounded(
    record: SubmissionRecord,
    options: &StatsOptions,
    archive_mode: bool,
    archive_boundary: Option<&Path>,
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
        archive_boundary,
    )
}

/// Query an explicitly named scheduler job whose metadata lookup already
/// returned no record. Never switch to a concurrently published submission.
pub(crate) fn build_untracked_stats_snapshot(
    spec_path: &Path,
    job_id: &str,
    options: &StatsOptions,
) -> Result<StatsSnapshot> {
    build_stats_snapshot_for_record(
        spec_path,
        job_id.to_owned(),
        None,
        options,
        None,
        false,
        None,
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
    build_stats_snapshot_for_record(spec_path, job_id, record, options, prefetched, false, None)
}

fn build_stats_snapshot_for_record(
    spec_path: &Path,
    job_id: String,
    record: Option<SubmissionRecord>,
    options: &StatsOptions,
    prefetched: Option<SchedulerStatus>,
    archive_mode: bool,
    explicit_archive_boundary: Option<&Path>,
) -> Result<StatsSnapshot> {
    let measurement = record
        .as_ref()
        .filter(|_| options.summary || options.by_phase || options.window.is_some())
        .map(|record| {
            MeasuredRun::load_with_archive_mode(
                record,
                archive_mode,
                archive_mode,
                explicit_archive_boundary,
                options.by_phase,
                options.window,
            )
        });
    let live_observation = record
        .as_ref()
        .filter(|_| measurement.is_none())
        .map(|record| {
            JobObservation::for_stats(
                record,
                archive_mode,
                archive_mode,
                explicit_archive_boundary,
            )
        });
    let input = match &measurement {
        Some(run) => StatsInput::Measured(run),
        None => StatsInput::Latest(live_observation.as_ref()),
    };
    stats_from_observation(spec_path, job_id, record, options, prefetched, input)
}

/// Latest samples for the live watch worker. The PS snapshot and this
/// projection use the same state, event cursor and clock.
pub(crate) fn live_stats_from_observation(
    record: &SubmissionRecord,
    options: &StatsOptions,
    prefetched: SchedulerStatus,
    observation: &JobObservation,
) -> Result<StatsSnapshot> {
    anyhow::ensure!(
        !options.summary
            && !options.by_phase
            && options.window.is_none()
            && !observation.offline
            && !observation.archive_mode
            && observation.boundary.is_none(),
        "live watch statistics require a live observation and latest-sample options"
    );
    let window = if prefetched.terminal {
        0
    } else {
        polling_window_seconds(record, observation)
    };
    let mut metrics = FleetMetrics::load(record, prefetched.terminal, window);
    if window > 0
        || metrics
            .data
            .meta
            .as_ref()
            .is_some_and(|meta| collector_enabled(&meta.collectors, MetricsCollector::Slurm))
    {
        let path = MetricsCollector::Slurm
            .metrics_file()
            .path_in(&metrics_dir_for_record_bounded(record, None));
        let window =
            window.saturating_add(metrics_latest_tick_window_seconds(metrics.interval_seconds));
        let rows = read_metrics_tail(&path, window);
        metrics.data.slurm = Some(RecordedSlurm::from_lines(&rows.lines));
    }
    metrics
        .data
        .live_stats_from_observation(record, options, prefetched, observation)
}

impl RecordedTelemetry {
    /// Projects a live watch [`StatsSnapshot`] directly from an incrementally
    /// maintained [`RecordedTelemetry`] buffer without re-reading sampler
    /// JSONL files from disk.
    pub(crate) fn live_stats_from_observation(
        &self,
        record: &SubmissionRecord,
        options: &StatsOptions,
        prefetched: SchedulerStatus,
        observation: &JobObservation,
    ) -> Result<StatsSnapshot> {
        anyhow::ensure!(
            !options.summary
                && !options.by_phase
                && options.window.is_none()
                && !observation.offline
                && !observation.archive_mode
                && observation.boundary.is_none(),
            "live watch statistics require a live observation and latest-sample options"
        );
        stats_from_observation(
            &record.compose_file,
            record.job_id.clone(),
            Some(record.clone()),
            options,
            Some(prefetched),
            StatsInput::Polled(observation, self),
        )
    }
}

/// Project an offline report or finished watch from the same observation as
/// its chart series and matrix evidence.
pub(crate) fn stats_from_measurement(
    record: &SubmissionRecord,
    measurement: &MeasuredRun,
) -> Result<StatsSnapshot> {
    let options = StatsOptions {
        summary: true,
        by_phase: true,
        window: measurement.window,
        ..StatsOptions::default()
    };
    stats_from_observation(
        &record.compose_file,
        record.job_id.clone(),
        Some(record.clone()),
        &options,
        None,
        StatsInput::Measured(measurement),
    )
}

enum StatsInput<'a> {
    Latest(Option<&'a JobObservation>),
    Measured(&'a MeasuredRun),
    Polled(&'a JobObservation, &'a RecordedTelemetry),
}

fn stats_from_observation(
    spec_path: &Path,
    job_id: String,
    record: Option<SubmissionRecord>,
    options: &StatsOptions,
    prefetched: Option<SchedulerStatus>,
    input: StatsInput<'_>,
) -> Result<StatsSnapshot> {
    let (observation, measurement, samples, budget) = match input {
        StatsInput::Latest(observation) => (observation, None, None, TailReadBudget::WholeFile),
        StatsInput::Measured(run) => (
            Some(&run.observation),
            Some(run),
            Some(&run.samples),
            TailReadBudget::WholeFile,
        ),
        StatsInput::Polled(observation, telemetry) => (
            Some(observation),
            None,
            Some(telemetry),
            TailReadBudget::Bounded,
        ),
    };
    let offline = observation.is_some_and(|o| o.offline);
    let archive_mode = observation.is_some_and(|o| o.archive_mode);
    let archive_boundary = observation.and_then(|o| o.boundary.as_deref());
    let runtime_state = observation.and_then(JobObservation::runtime_state);
    let now = observation.map_or_else(unix_timestamp_now, |o| o.observed_at);
    let backend = record
        .as_ref()
        .map_or(SubmissionBackend::Slurm, |record| record.backend);
    let (scheduler, queue_diagnostics) = if offline {
        (build_archive_scheduler_status(runtime_state), None)
    } else {
        let (raw_scheduler, queue_diagnostics) = if backend.is_local() {
            (build_local_scheduler_status(runtime_state), None)
        } else if let Some(status) = prefetched {
            (status, None)
        } else {
            probe_scheduler_status_live_components(&job_id, &options.scheduler)
        };
        let scheduler = if let Some(record) = &record
            && record.backend.observes_scheduler()
        {
            reconcile_scheduler_status(raw_scheduler, record.submitted_at, None, now)
        } else {
            raw_scheduler
        };
        (scheduler, queue_diagnostics)
    };
    let metrics_dir = record.as_ref().map(|rec| {
        measurement.map_or_else(
            || metrics_dir_for_record_bounded(rec, archive_boundary),
            |run| run.metrics_dir.clone(),
        )
    });
    let attribution =
        runtime_state.map(|state| GpuAttributionContext::from_runtime_state(&job_id, state));
    let live_sluid_scheduler =
        (!offline && !archive_mode && archive_boundary.is_none() && backend.observes_scheduler())
            .then_some(&options.scheduler);
    let SamplerLoadOutcome {
        mut sampler,
        mut notes,
        coverage_summary_complete,
    } = if let Some(metrics_dir) = metrics_dir
        .as_ref()
        .filter(|dir| path_within_boundary(dir, archive_boundary))
    {
        load_sampler_snapshot_bounded(
            metrics_dir,
            attribution.as_ref(),
            archive_boundary,
            samples,
            budget,
            live_sluid_scheduler,
        )
    } else {
        SamplerLoadOutcome::default()
    };
    if let (Some(record), Some(sampler)) = (record.as_ref(), sampler.as_mut()) {
        let expected_nodes = if let Some(run) = measurement {
            run.expected_nodes
        } else {
            if samples.is_none() && !coverage_summary_complete {
                let coverage = load_coverage_events_bounded(record, archive_boundary);
                reconcile_coverage_with_events(&mut sampler.collectors, &coverage);
            }
            expected_nodes_for_record_with_mode(spec_path, record, archive_mode)
        };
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
        // CPU-only jobs (no GPUs requested and host facts list none) must not
        // report GPU telemetry as degraded when no GPU samples exist.
        let snapshot_requests_gpu = record
            .config_snapshot_yaml
            .as_deref()
            .and_then(crate::spec::EffectiveComposeConfig::snapshot_requests_gpu);
        if snapshot_requests_gpu == Some(false) && sampler.gpu.is_none() {
            let gpu_collector_missing = sampler.collectors.iter().any(|collector| {
                collector.collector_kind() == Some(MetricsCollector::Gpu)
                    && collector.enabled
                    && !collector.available
                    && collector
                        .coverage
                        .as_ref()
                        .is_none_or(|cov| cov.observed_nodes == 0)
            });
            if gpu_collector_missing {
                let host_has_gpus = measurement
                    .and_then(|run| run.host_facts.as_ref())
                    .cloned()
                    .or_else(|| load_host_facts_bounded(record, archive_boundary))
                    .is_some_and(|facts| !facts.gpus.is_empty());
                if !host_has_gpus {
                    for collector in &mut sampler.collectors {
                        if collector.collector_kind() == Some(MetricsCollector::Gpu) {
                            collector.enabled = false;
                            collector.available = false;
                            collector.note = Some("no GPU on this job".to_string());
                            collector.coverage = None;
                        }
                    }
                    let gpu_note_prefix =
                        format!("metrics collector '{}':", MetricsCollector::Gpu.as_str());
                    notes.retain(|note| !note.starts_with(&gpu_note_prefix));
                    notes.push(format!("{gpu_note_prefix} no GPU on this job"));
                }
            }
        }
    }
    let watchdog = record.as_ref().map(|record| {
        let watchdog_started_at =
            resolve_watchdog_started_at(record, queue_diagnostics.as_ref(), runtime_state);
        if let (Some(observation), Some(samples)) = (observation, samples) {
            let history = match budget {
                TailReadBudget::WholeFile => HistorySource::Recorded(samples),
                TailReadBudget::Bounded => HistorySource::Fleet(samples),
            };
            return build_observed_watchdog(
                spec_path,
                record,
                &scheduler,
                watchdog_started_at,
                observation,
                history,
            );
        }
        build_watchdog_snapshot_bounded(
            spec_path,
            record,
            &scheduler,
            watchdog_started_at,
            now,
            archive_boundary,
            archive_mode,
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

    if !offline && steps.is_empty() && backend.uses_slurm_accounting() {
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

    // Sampler devices describe the allocation. A step may be CPU-only or use
    // just a subset, so its GPU count must come from step-specific evidence.
    let available = !steps.is_empty()
        || sampler
            .as_ref()
            .is_some_and(|snapshot| snapshot.gpu.is_some() || snapshot.cpu.is_some());
    if !backend.uses_slurm_accounting() {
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
    let source = if !backend.uses_slurm_accounting() {
        backend.default_state_source_label()
    } else if sampler_contributed && (used_live_sstat || (!used_sampler_steps && !steps.is_empty()))
    {
        "sampler+sstat"
    } else if sampler_contributed {
        "sampler"
    } else if offline {
        "archive"
    } else {
        backend.default_state_source_label()
    };
    let reason = if !available && offline {
        Some("no archived runtime metrics were recorded for this job".to_string())
    } else if !available && backend.is_local() {
        Some("runtime metrics are not available because no local sampler data has been collected yet".to_string())
    } else if !available && sstat_unavailable_reason.is_some() {
        sstat_unavailable_reason
    } else {
        (!available).then(|| stats_unavailable_reason(&scheduler))
    };
    let accounting = if options.accounting && !offline {
        Some(build_accounting_snapshot(
            &job_id,
            record.as_ref(),
            &options.scheduler.sacct_bin,
        )?)
    } else {
        None
    };
    if let Some((w_start, w_end)) = options.window {
        notes.push(format!(
            "window clipped to {w_start}..{w_end} ({}s)",
            w_end.saturating_sub(w_start)
        ));
    }
    let phases = measurement.and_then(|run| run.phases.clone());
    let summary = measurement
        .filter(|_| options.summary)
        .and_then(|run| run.summary.clone());
    let host_facts = measurement
        .filter(|_| options.summary)
        .and_then(|run| run.host_facts.clone());
    if let Some(summary) = summary.as_ref() {
        if let Some(scope) = summary.attempt_scope.as_deref() {
            notes.push(format!(
                "telemetry summary covers {scope}; prior requeue attempts are not summed"
            ));
        }
        if summary.skipped_jsonl_lines > 0 {
            notes.push(format!(
                "skipped {} malformed telemetry JSONL line(s)",
                summary.skipped_jsonl_lines
            ));
        }
    }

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
        first_failure: runtime_state.and_then(first_failure_from_runtime_state),
        watchdog: watchdog.and_then(|outcome| outcome.snapshot),
        summary,
        phases,
        host_facts,
        attempt: runtime_state.and_then(|state| state.attempt),
        is_resume: runtime_state.and_then(|state| state.is_resume),
        resume_dir: runtime_state.and_then(|state| state.resume_dir.clone()),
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
mod tests;
