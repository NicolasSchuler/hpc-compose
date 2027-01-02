//! Inventory status enrichment (`jobs list --with-status`) combining cached
//! terminal `brief.json` snapshots with live scheduler batches, service graphs,
//! telemetry briefs, and failure summaries.

use std::collections::BTreeMap;
use std::path::PathBuf;

use crate::job::diagnosis::AttentionLevel;
use crate::job::measurements::{
    LivePhaseStripItemState as PhaseState, ServiceGpuAttribution, expected_nodes_for_record,
    latest_service_gpu_attribution_from_rows,
};
use crate::job::observations::{
    FleetMetrics, JobObservation, JobState, PsServiceRow, SchedulerOptions, StatusSnapshot,
    apply_cached_brief, build_inventory_snapshot, entry_is_locally_known_terminal,
    entry_is_terminal_after_enrichment, format_event_link, probe_scheduler_status_many,
    try_load_cached_terminal_brief, try_write_cached_terminal_brief, wall_elapsed_seconds,
};
use crate::job::repository::{
    InventoryFailureBrief, InventoryServiceBrief, JobInventoryEntry, JobInventoryScan,
    SubmissionBackend, SubmissionRecord, TypedConfigSnapshot, load_submission_record,
};

use super::files::{last_error_line, likely_failure_cause};
use super::run_telemetry::{
    PatternBriefInputs, TelemetryBriefInputs, declared_idle_gpu_intervals_from_events,
    telemetry_brief,
};
use super::service_graph::{
    ServiceGraph, build_service_graph, service_was_launched, unmet_dependencies,
};

/// Supervisor events kept in a failure's event chain.
const STATUS_EVENT_CHAIN_LEN: usize = 8;

/// Applies `--active`, `--limit`, and `--with-status` enrichment to a scanned
/// job inventory and returns the pre-limit total job count.
pub(crate) fn apply_inventory_filters_and_status(
    report: &mut JobInventoryScan,
    with_status: bool,
    active: bool,
    effective_limit: Option<usize>,
    archive_mode: bool,
    scheduler_options: &SchedulerOptions,
) -> usize {
    if active {
        if with_status && !archive_mode {
            enrich_inventory_with_status(report, scheduler_options);
            report
                .jobs
                .retain(|entry| !entry_is_terminal_after_enrichment(entry));
        } else {
            report
                .jobs
                .retain(|entry| !entry_is_locally_known_terminal(entry));
        }
        let total = report.jobs.len();
        if let Some(max_jobs) = effective_limit
            && report.jobs.len() > max_jobs
        {
            report.jobs.truncate(max_jobs);
        }
        return total;
    }
    let total = report.jobs.len();
    if let Some(max_jobs) = effective_limit
        && report.jobs.len() > max_jobs
    {
        report.jobs.truncate(max_jobs);
    }
    if with_status && !archive_mode {
        enrich_inventory_with_status(report, scheduler_options);
    }
    total
}

/// Enriches each entry in `report` with scheduler state, service briefs,
/// telemetry briefs, and failure summaries, using cached `brief.json` files
/// for confirmed non-requeueable terminal runs.
pub(crate) fn enrich_inventory_with_status(
    report: &mut JobInventoryScan,
    scheduler_options: &SchedulerOptions,
) {
    if report.jobs.is_empty() {
        return;
    }
    let mut loaded: Vec<(usize, SubmissionRecord)> = Vec::with_capacity(report.jobs.len());
    let mut slurm_ids: Vec<String> = Vec::new();
    for (idx, entry) in report.jobs.iter_mut().enumerate() {
        if let Some(cached) = try_load_cached_terminal_brief(entry) {
            apply_cached_brief(entry, cached);
            continue;
        }
        if let Ok(record) = load_submission_record(&entry.compose_file, Some(&entry.job_id)) {
            if record.backend == SubmissionBackend::Slurm {
                slurm_ids.push(record.job_id.clone());
            }
            loaded.push((idx, record));
        }
    }
    if loaded.is_empty() {
        return;
    }
    slurm_ids.sort();
    slurm_ids.dedup();
    let slurm_id_refs: Vec<&str> = slurm_ids.iter().map(String::as_str).collect();
    let batched = if slurm_id_refs.is_empty() {
        BTreeMap::new()
    } else {
        probe_scheduler_status_many(&slurm_id_refs, scheduler_options)
    };
    let now = crate::time_util::unix_timestamp_now();
    for (idx, record) in loaded {
        let backend = record.backend;
        let prefetched = (backend == SubmissionBackend::Slurm)
            .then(|| batched.get(&record.job_id).cloned())
            .flatten();
        let observation = JobObservation::for_polling(&record, now);
        if let Ok((snapshot, metrics)) =
            build_inventory_snapshot(record, scheduler_options, prefetched, &observation)
        {
            let source = snapshot.scheduler.source;
            let entry = &mut report.jobs[idx];
            apply_status_briefs(entry, &snapshot, &observation, &metrics, now);
            entry.scheduler_state = Some(snapshot.scheduler.state);
            entry.scheduler_terminal = Some(snapshot.scheduler.terminal);
            entry.attention = Some(snapshot.attention);
            entry.freshness = Some(snapshot.freshness);
            try_write_cached_terminal_brief(entry, &snapshot.record, source);
        }
    }
}

/// Fills the `--with-status` briefs (services, telemetry, failure, wall time,
/// phase) from an already-built status snapshot plus bounded tails of local
/// files. Never contacts the scheduler.
pub(crate) fn apply_status_briefs(
    entry: &mut JobInventoryEntry,
    snapshot: &StatusSnapshot,
    observation: &JobObservation,
    metrics: &FleetMetrics,
    now: u64,
) {
    let record = &snapshot.record;
    let names: Vec<String> = snapshot
        .services
        .iter()
        .map(|row| row.service_name.clone())
        .collect();
    let graph = build_service_graph(record, &names);
    let runtime = observation.runtime_state();
    let main_phases = snapshot
        .phase_strip
        .as_ref()
        .map(|strip| strip.main_phases.as_slice())
        .unwrap_or_default();

    entry.display_name = graph.job_name.clone();
    entry.active_phase = main_phases
        .iter()
        .find(|phase| matches!(phase.state, PhaseState::Active | PhaseState::Overrun))
        .map(|phase| phase.name.clone());
    entry.wall_limit_seconds = record.requested_walltime.as_ref().map(|w| w.seconds);
    entry.wall_elapsed_seconds = wall_elapsed_seconds(snapshot, runtime, now);
    let gpu_attribution = runtime
        .map(|state| {
            latest_service_gpu_attribution_from_rows(record, state, &metrics.data.gpu_rows)
        })
        .unwrap_or_default();
    let job_running = matches!(
        JobState::parse(&snapshot.scheduler.state),
        JobState::Running
    );
    entry.services = service_briefs(&snapshot.services, &graph, &gpu_attribution, job_running);

    let parsed_snapshot = record
        .config_snapshot_yaml
        .as_deref()
        .and_then(|yaml| TypedConfigSnapshot::from_yaml_str(yaml).ok());
    let expected_nodes = parsed_snapshot
        .as_ref()
        .and_then(|snap| snap.effective_slurm().and_then(|s| s.nodes))
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| expected_nodes_for_record(&record.compose_file, record) as usize);
    let interval_seconds = metrics.interval_seconds;
    let declared_idle_gpu = |t_end_unix: u64| {
        declared_idle_gpu_intervals_from_events(record, t_end_unix, observation.event_rows())
    };
    let patterns = job_running.then_some(PatternBriefInputs {
        coverage_already_reported: snapshot.attention.reasons.iter().any(|reason| {
            matches!(
                reason.kind.as_str(),
                "coverage_degraded" | "coverage_interrupted_earlier"
            )
        }),
        declared_idle_gpu: &declared_idle_gpu,
    });
    entry.telemetry = telemetry_brief(
        &metrics.gpu,
        &metrics.cpu,
        &metrics.coverage,
        &TelemetryBriefInputs {
            expected_nodes,
            interval_seconds,
            window: None,
            known_wall_seconds: None,
            patterns,
        },
    );

    let failed = snapshot.scheduler.terminal
        && (snapshot.scheduler.failed || snapshot.attention.level == AttentionLevel::Failed);
    if !failed {
        return;
    }
    let events = observation.event_rows();
    let events = &events[events.len().saturating_sub(STATUS_EVENT_CHAIN_LEN)..];
    let first = snapshot.attention.first_failure.as_ref();
    let service = first.map(|f| f.service.clone());
    let exit_code = first
        .and_then(|f| f.exit_code)
        .or_else(|| runtime.and_then(|state| state.job_exit_code));
    let signal = events.iter().rev().find_map(|event| event.signal.clone());
    let error_log_line = service
        .as_deref()
        .and_then(|name| record.service_logs.get(name))
        .map(PathBuf::as_path)
        .or(Some(record.batch_log.as_path()))
        .and_then(last_error_line);
    let job_started_at = runtime.and_then(|state| state.job_started_at);
    entry.failure = Some(InventoryFailureBrief {
        scheduler_state: snapshot.scheduler.state.clone(),
        exit_code,
        likely_cause: likely_failure_cause(
            &snapshot.scheduler.state,
            exit_code,
            signal.as_deref(),
            error_log_line.as_deref(),
            service.as_deref(),
        ),
        signal,
        first_failure_node: first.and_then(|f| f.node.clone()),
        first_failure_service: service,
        phase_at_failure: main_phases
            .iter()
            .rev()
            .find(|phase| phase.state != PhaseState::Pending)
            .map(|phase| phase.name.clone()),
        error_log_line,
        next_command: Some(
            snapshot
                .attention
                .reasons
                .iter()
                .filter(|reason| {
                    reason.authorization_tier.as_deref() == Some("automatic-read-only")
                })
                .find_map(|reason| reason.next_command.clone())
                .unwrap_or_else(|| format!("hpc-compose debug --job-id {}", record.job_id)),
        ),
        event_chain: events
            .iter()
            .map(|event| format_event_link(event, job_started_at))
            .collect(),
    });
}

/// Service rows in dependency (topological) order with graph metadata.
#[must_use]
pub(crate) fn service_briefs(
    rows: &[PsServiceRow],
    graph: &ServiceGraph,
    gpu_attribution: &BTreeMap<String, ServiceGpuAttribution>,
    job_running: bool,
) -> Vec<InventoryServiceBrief> {
    let position = |name: &str| {
        graph
            .nodes
            .iter()
            .position(|node| node.name == name)
            .unwrap_or(usize::MAX)
    };
    let mut ordered: Vec<&PsServiceRow> = rows.iter().collect();
    ordered.sort_by_key(|row| position(&row.service_name));
    ordered
        .into_iter()
        .map(|row| {
            let node = graph.node(&row.service_name);
            let gpu = gpu_attribution.get(&row.service_name);
            let waiting_on = if job_running && !service_was_launched(row) {
                unmet_dependencies(graph, &row.service_name, rows)
                    .into_iter()
                    .map(|edge| edge.from.clone())
                    .collect()
            } else {
                Vec::new()
            };
            InventoryServiceBrief {
                name: row.service_name.clone(),
                status: row.status.clone().unwrap_or_else(|| "unknown".to_string()),
                healthy: row.healthy,
                node: row.nodelist.clone(),
                readiness_label: node.and_then(|n| n.readiness_label.clone()),
                depends_on: graph
                    .upstream_of(&row.service_name)
                    .map(|edge| edge.from.clone())
                    .collect(),
                restarts: row.restart_count.unwrap_or(0),
                exit_code: row.last_exit_code,
                completes_job: node.is_some_and(|n| n.completes_job),
                gpu_util_pct: gpu
                    .and_then(|gpu| gpu.gpu_util_pct)
                    .map(|pct| pct.clamp(0.0, 100.0)),
                gpu_count: gpu.map(|gpu| gpu.gpu_count).filter(|count| *count > 0),
                waiting_on,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
