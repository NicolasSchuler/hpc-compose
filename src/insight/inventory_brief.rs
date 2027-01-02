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
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use super::*;
    use crate::insight::files::{
        STATUS_ERROR_LINE_CHARS, last_error_line, likely_failure_cause, read_tail_lines,
    };
    use crate::insight::run_telemetry::{
        PatternBriefInputs, TelemetryBriefInputs, telemetry_brief,
    };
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

    #[test]
    fn telemetry_brief_reads_float_utilization_gaps_nodes_and_coverage() {
        let gpu = vec![
            gpu_row("2026-12-01T10:00:00Z", "node01", serde_json::json!("50")),
            gpu_row("2026-12-01T10:00:05Z", "node01", serde_json::json!(60)),
            // 10:00:10 and 10:00:15 were never written: two missed ticks.
            gpu_row("2026-12-01T10:00:20Z", "node01", serde_json::json!("88.0")),
            gpu_row(
                "2026-12-01T10:00:20Z",
                "node02",
                serde_json::json!("88.5 %"),
            ),
            "not json".to_string(),
        ];
        let cpu = vec![
            serde_json::json!({"sampled_at": "2026-12-01T10:00:20Z", "node": "node01", "cpu_util_pct": 30.0}).to_string(),
            serde_json::json!({"sampled_at": "2026-12-01T10:00:20Z", "node": "node02", "cpu_util_pct": "50"}).to_string(),
        ];
        let coverage = vec![
            serde_json::json!({"ts": 1, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": false}).to_string(),
            serde_json::json!({"ts": 2, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 1, "degraded": false}).to_string(),
            serde_json::json!({"ts": 3, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": true}).to_string(),
            serde_json::json!({"ts": 4, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": false}).to_string(),
            serde_json::json!({"ts": 4, "collector": "cpu", "expected_nodes": 2, "observed_nodes": 0, "degraded": true}).to_string(),
        ];
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &coverage, 2, Some(5)).expect("brief");
        assert_eq!(brief.gpu_util_pct, Some(88.25));
        // All four ticks lie within one 30 s slot: (50 + 60 + 88.25) / 3.
        assert_eq!(brief.gpu_util_history, vec![Some(66)]);
        assert_eq!(brief.cpu_util_history, vec![Some(40)]);
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(
            brief.history_end_unix,
            crate::job::observations::parse_scheduler_timestamp("2026-12-01T10:00:20Z")
        );
        // Without meta.json the spacing's lower median (5 s) gives the same slots.
        let inferred = telemetry_brief_from_lines(&gpu, &cpu, &coverage, 2, None).expect("brief");
        assert_eq!(inferred.gpu_util_history, brief.gpu_util_history);
        assert_eq!(inferred.history_interval_seconds, Some(30));
        assert_eq!(brief.vram_used_mib, Some(2000));
        assert_eq!(brief.vram_total_mib, Some(80000));
        assert_eq!(brief.power_w, Some(301.0));
        assert_eq!(brief.power_limit_w, Some(800.0));
        assert_eq!(brief.cpu_util_pct, Some(40.0));
        assert_eq!((brief.observed_nodes, brief.expected_nodes), (2, 2));
        assert_eq!(brief.telemetry_uptime_pct, Some(50.0));
        // Two rows without a UUID or index on two nodes: one GPU per node.
        assert_eq!(brief.gpu_count, Some(2));

        // Without coverage records the uptime is the share of expected
        // ticks that were sampled: 10:00:10 and 10:00:15 never were.
        let sampled = telemetry_brief_from_lines(&gpu, &cpu, &[], 2, Some(5)).expect("brief");
        assert_eq!(sampled.telemetry_uptime_pct, Some(60.0));

        assert!(telemetry_brief_from_lines(&[], &[], &coverage, 1, Some(5)).is_none());
    }

    #[test]
    fn telemetry_brief_dates_gpu_and_cpu_samples_separately() {
        // The GPU collector stopped two hours before the newest CPU sample.
        let gpu: Vec<String> = [0, 5, 10]
            .into_iter()
            .map(|offset| sampler_gpu_row(offset, "node01", 0, 95))
            .collect();
        let mut cpu: Vec<String> = (0..=7_210)
            .step_by(5)
            .map(|offset| sampler_cpu_row(offset, "node01", 12.5))
            .collect();
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
        assert_eq!(brief.gpu_sampled_at_unix, Some(t0() + 10));
        assert_eq!(brief.cpu_sampled_at_unix, Some(t0() + 7_210));
        // The last GPU readings stay, dated by their own sample time rather
        // than by the newest tick of either file.
        assert_eq!(brief.gpu_util_pct, Some(95.0));
        assert_eq!(brief.history_end_unix, Some(t0() + 7_210));

        // A newest CPU tick without a utilization reading dates nothing, just
        // as it yields no `cpu_util_pct`.
        cpu.push(
            serde_json::json!({"sampled_at": stamp(7_215), "node": "node01", "cpu_util_pct": null})
                .to_string(),
        );
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
        assert_eq!(brief.cpu_util_pct, None);
        assert_eq!(brief.cpu_sampled_at_unix, None);
        assert_eq!(brief.gpu_sampled_at_unix, Some(t0() + 10));

        // Without any GPU sample there is no GPU sample time.
        let cpu_only = telemetry_brief_from_lines(&[], &cpu[..3], &[], 1, Some(5)).expect("brief");
        assert_eq!(cpu_only.gpu_sampled_at_unix, None);
        assert_eq!(cpu_only.cpu_sampled_at_unix, Some(t0() + 10));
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

    #[test]
    fn history_slot_width_is_the_smallest_interval_multiple_of_at_least_thirty_seconds() {
        for (interval, slot) in [
            (1, 30),
            (5, 30),
            (10, 30),
            (15, 30),
            (7, 35),
            (20, 40),
            (30, 30),
            (45, 45),
            (60, 60),
            (0, 30),
        ] {
            assert_eq!(history_slot_seconds(interval), slot, "interval {interval}");
        }
        // 30 slots plus two sampler ticks of slack.
        assert_eq!(metrics_tail_window_seconds(Some(5)), 910);
        assert_eq!(metrics_tail_window_seconds(Some(60)), 1920);
        assert_eq!(metrics_tail_window_seconds(None), 910);
    }

    #[test]
    fn a_five_second_sampler_yields_thirty_slots_of_thirty_seconds_holding_slot_means() {
        // 200 ticks, 5 s apart. The newest 180 (ticks 21..=200) fill the 15
        // minute window; slot `s` (0 is the oldest) holds six of them.
        let (mut gpu, mut cpu) = (Vec::new(), Vec::new());
        for tick in 1..=200_u64 {
            let (gpu_util, cpu_util) = match tick.checked_sub(21) {
                Some(in_window) => {
                    let slot = in_window / 6;
                    (slot + 2 * (in_window % 2), 2.0 * (slot + 1) as f64)
                }
                None => (100, 100.0),
            };
            gpu.push(sampler_gpu_row(tick * 5, "node01", 0, gpu_util));
            cpu.push(sampler_cpu_row(tick * 5, "node01", cpu_util));
        }
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
        // Slot `s` holds the utilizations s, s+2, s, s+2, s, s+2: mean s+1.
        assert_eq!(
            brief.gpu_util_history,
            (1..=30).map(Some).collect::<Vec<Option<u8>>>()
        );
        assert_eq!(
            brief.cpu_util_history,
            (1..=30)
                .map(|slot| Some(2 * slot))
                .collect::<Vec<Option<u8>>>()
        );
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(brief.history_end_unix, Some(t0() + 1_000));
        // The latest-sample fields still describe the newest tick alone.
        assert_eq!(brief.gpu_util_pct, Some(31.0));
        assert_eq!(brief.cpu_util_pct, Some(60.0));
        assert_eq!(brief.gpu_count, Some(1));
        // Without coverage records: every expected tick of the window was sampled.
        assert_eq!(brief.telemetry_uptime_pct, Some(100.0));
    }

    #[test]
    fn a_sixty_second_sampler_gets_sixty_second_slots() {
        let gpu: Vec<String> = (1..=40_u64)
            .map(|tick| sampler_gpu_row(tick * 60, "node01", 0, tick))
            .collect();
        let brief = telemetry_brief_from_lines(&gpu, &[], &[], 1, Some(60)).expect("brief");
        assert_eq!(brief.history_interval_seconds, Some(60));
        assert_eq!(brief.history_end_unix, Some(t0() + 2_400));
        assert_eq!(
            brief.gpu_util_history,
            (11..=40).map(Some).collect::<Vec<Option<u8>>>()
        );
        // Without meta.json the observed spacing gives the same slots.
        let inferred = telemetry_brief_from_lines(&gpu, &[], &[], 1, None).expect("brief");
        assert_eq!(inferred.history_interval_seconds, Some(60));
        assert_eq!(inferred.gpu_util_history, brief.gpu_util_history);
    }

    #[test]
    fn a_young_job_sends_fewer_slots_and_a_gap_longer_than_a_slot_sends_null_slots() {
        // Three minutes of 5 s ticks: 36 ticks, the newest at 180 s.
        let ticks = |keep: &dyn Fn(u64) -> bool| -> Vec<String> {
            (1..=36_u64)
                .map(|tick| tick * 5)
                .filter(|offset| keep(*offset))
                .map(|offset| sampler_gpu_row(offset, "node01", 0, 80))
                .collect()
        };
        let young =
            telemetry_brief_from_lines(&ticks(&|_| true), &[], &[], 1, Some(5)).expect("brief");
        assert_eq!(young.gpu_util_history, vec![Some(80); 6]);
        assert_eq!(young.history_interval_seconds, Some(30));

        // Nothing was sampled from 65 s to 150 s: the slots (60, 90],
        // (90, 120] and (120, 150] hold no tick. They are gaps, never 0 %.
        let gapped = telemetry_brief_from_lines(
            &ticks(&|offset| !(65..=150).contains(&offset)),
            &[],
            &[],
            1,
            Some(5),
        )
        .expect("brief");
        assert_eq!(
            gapped.gpu_util_history,
            vec![Some(80), Some(80), None, None, None, Some(80)]
        );
        // 18 of the 36 expected ticks were sampled.
        assert_eq!(gapped.telemetry_uptime_pct, Some(50.0));
    }

    #[test]
    fn gpu_and_cpu_histories_share_slots_and_each_marks_only_its_own_gaps() {
        // CPU samples for four minutes, except from 125 s to 150 s. GPU rows
        // only start after the first minute.
        let cpu: Vec<String> = (1..=48_u64)
            .map(|tick| tick * 5)
            .filter(|offset| !(125..=150).contains(offset))
            .map(|offset| sampler_cpu_row(offset, "node01", 40.0))
            .collect();
        let gpu: Vec<String> = (13..=48_u64)
            .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, 90))
            .collect();
        let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
        // Eight slots back from 240 s; both histories have all of them.
        assert_eq!(
            brief.gpu_util_history,
            vec![
                None,
                None,
                Some(90),
                Some(90),
                Some(90),
                Some(90),
                Some(90),
                Some(90)
            ]
        );
        assert_eq!(
            brief.cpu_util_history,
            vec![
                Some(40),
                Some(40),
                Some(40),
                Some(40),
                None,
                Some(40),
                Some(40),
                Some(40)
            ]
        );
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(brief.history_end_unix, Some(t0() + 240));
    }

    #[test]
    fn metrics_tail_covers_the_history_window_for_eight_gpu_and_one_gpu_jobs() {
        use std::collections::BTreeMap;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let window = metrics_tail_window_seconds(Some(5));
        // One hour at 5 s: two nodes with four GPUs each, and one GPU.
        for (nodes, gpus_per_node) in [(vec!["node01", "node02"], 4_u32), (vec!["node01"], 1)] {
            let rows_per_tick = nodes.len() * gpus_per_node as usize;
            let mut content = String::new();
            for tick in 1..=720_u64 {
                for node in &nodes {
                    for index in 0..gpus_per_node {
                        content.push_str(&sampler_gpu_row(tick * 5, node, index, 90));
                        content.push('\n');
                    }
                }
            }
            let path = tmp.path().join(format!("gpu-{rows_per_tick}.jsonl"));
            fs::write(&path, &content).expect("write gpu");

            let tail = read_metrics_tail(&path, window);
            assert!(!tail.reaches_file_start);
            let mut rows_by_tick: BTreeMap<u64, usize> = BTreeMap::new();
            for line in &tail.lines {
                *rows_by_tick
                    .entry(metrics_line_timestamp(line).expect("a complete row"))
                    .or_default() += 1;
            }
            let (oldest, newest) = (
                *rows_by_tick.keys().next().expect("oldest tick"),
                *rows_by_tick.keys().next_back().expect("newest tick"),
            );
            assert_eq!(newest, t0() + 3_600);
            assert!(
                newest - oldest >= 900,
                "{rows_per_tick} rows per tick: the tail spans {} s",
                newest - oldest
            );
            assert!(
                rows_by_tick.values().all(|rows| *rows == rows_per_tick),
                "every tick of the tail is complete"
            );
            // A bounded read: well under the file and under the cap.
            let bytes: usize = tail.lines.iter().map(|line| line.len() + 1).sum();
            assert!(bytes as u64 <= STATUS_METRICS_TAIL_MAX_BYTES);
            assert!(bytes < content.len() / 2, "{bytes} of {}", content.len());

            // The brief built from it has the full 30 slots of 30 s.
            let brief = telemetry_brief(
                &tail,
                &whole_file(&[]),
                &whole_file(&[]),
                &TelemetryBriefInputs {
                    expected_nodes: nodes.len(),
                    interval_seconds: Some(5),
                    window: None,
                    known_wall_seconds: None,
                    patterns: None,
                },
            )
            .expect("brief");
            assert_eq!(brief.gpu_util_history, vec![Some(90); 30]);
            assert_eq!(brief.gpu_count, Some(rows_per_tick as u32));
        }
    }

    #[test]
    fn metrics_tail_stops_at_the_byte_cap_with_complete_ticks_only() {
        use std::collections::BTreeMap;

        // Thirty-two nodes with eight GPUs each: 256 rows per tick.
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("gpu.jsonl");
        let mut content = String::new();
        for tick in 1..=120_u64 {
            for node in 0..32 {
                for index in 0..8 {
                    let row = sampler_gpu_row(tick * 5, &format!("node{node:02}"), index, 90);
                    content.push_str(&row);
                    content.push('\n');
                }
            }
        }
        assert!(content.len() as u64 > 2 * STATUS_METRICS_TAIL_MAX_BYTES);
        fs::write(&path, &content).expect("write gpu");

        let tail = read_metrics_tail(&path, metrics_tail_window_seconds(Some(5)));
        assert!(!tail.reaches_file_start);
        let bytes: usize = tail.lines.iter().map(|line| line.len() + 1).sum();
        assert!(bytes as u64 <= STATUS_METRICS_TAIL_MAX_BYTES);
        let mut rows_by_tick: BTreeMap<u64, usize> = BTreeMap::new();
        for line in &tail.lines {
            *rows_by_tick
                .entry(metrics_line_timestamp(line).expect("a complete row"))
                .or_default() += 1;
        }
        assert!(rows_by_tick.values().all(|rows| *rows == 256));
        // The cap holds about 40 of these ticks, far less than 15 minutes.
        let ticks = rows_by_tick.len();
        assert!((30..60).contains(&ticks), "{ticks} ticks");

        // What a finished job gets: the newest tick complete, although one
        // tick of this fleet is larger than the first read, and little more.
        let latest = read_metrics_tail(&path, metrics_latest_tick_window_seconds(Some(5)));
        let mut latest_rows_by_tick: BTreeMap<u64, usize> = BTreeMap::new();
        for line in &latest.lines {
            *latest_rows_by_tick
                .entry(metrics_line_timestamp(line).expect("a complete row"))
                .or_default() += 1;
        }
        assert!((1..=4).contains(&latest_rows_by_tick.len()));
        assert!(latest_rows_by_tick.values().all(|rows| *rows == 256));
        assert_eq!(
            latest_rows_by_tick.keys().next_back(),
            rows_by_tick.keys().next_back()
        );

        let brief = telemetry_brief(
            &tail,
            &whole_file(&[]),
            &whole_file(&[]),
            &TelemetryBriefInputs {
                expected_nodes: 32,
                interval_seconds: Some(5),
                window: None,
                known_wall_seconds: None,
                patterns: None,
            },
        )
        .expect("brief");
        // The job ran before the oldest tick that was read: the slots the
        // read did not reach are gaps, neither invented nor left out.
        let read_slots = (ticks * 5).div_ceil(30);
        assert_eq!(brief.gpu_util_history.len(), STATUS_GPU_HISTORY_LEN);
        let (unread, read) = brief
            .gpu_util_history
            .split_at(STATUS_GPU_HISTORY_LEN - read_slots);
        assert!(unread.iter().all(Option::is_none));
        assert!(read.iter().all(|slot| *slot == Some(90)));
        assert_eq!(brief.gpu_count, Some(256));
        // Uptime is judged on what was read.
        assert_eq!(brief.telemetry_uptime_pct, Some(100.0));
    }

    #[test]
    fn metrics_tail_reads_short_empty_and_missing_files_and_never_a_cut_line() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let window = metrics_tail_window_seconds(Some(5));

        // Shorter than the window: the whole file.
        let short = tmp.path().join("short.jsonl");
        let rows: Vec<String> = (1..=10_u64)
            .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, 90))
            .collect();
        fs::write(&short, rows.join("\n") + "\n").expect("write short");
        let tail = read_metrics_tail(&short, window);
        assert!(tail.reaches_file_start);
        assert_eq!(tail.lines, rows);

        // Empty and missing files have no lines.
        let empty = tmp.path().join("empty.jsonl");
        fs::write(&empty, "").expect("write empty");
        assert!(read_metrics_tail(&empty, window).lines.is_empty());
        assert!(
            read_metrics_tail(&tmp.path().join("missing.jsonl"), window)
                .lines
                .is_empty()
        );

        // A read that starts in the middle of a row: with a 10 s window the
        // first read is enough, and it begins inside a row.
        let long = tmp.path().join("long.jsonl");
        let rows: Vec<String> = (1..=400_u64)
            .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, 90))
            .collect();
        let row_bytes = rows[0].len() as u64 + 1;
        assert!(rows.iter().all(|row| row.len() as u64 + 1 == row_bytes));
        assert_ne!(STATUS_METRICS_TAIL_INITIAL_BYTES % row_bytes, 0);
        fs::write(&long, rows.join("\n") + "\n").expect("write long");
        let tail = read_metrics_tail(&long, 10);
        assert!(!tail.reaches_file_start);
        // The cut row is dropped, and with it the oldest complete tick,
        // which a read may have cut too.
        let complete_rows = (STATUS_METRICS_TAIL_INITIAL_BYTES / row_bytes) as usize;
        assert_eq!(tail.lines.len(), complete_rows - 1);
        assert_eq!(tail.lines[..], rows[rows.len() - (complete_rows - 1)..]);

        // A last row the sampler is still writing is no sample.
        let mut torn = rows[..3].to_vec();
        torn.push(r#"{"sampled_at":"2026-12-01T10:00:20Z","node":"node01","utiliz"#.to_string());
        let brief = telemetry_brief_from_lines(&torn, &[], &[], 1, Some(5)).expect("brief");
        assert_eq!(brief.history_end_unix, Some(t0() + 15));
    }

    /// Two nodes, 5 s sampler, 200 ticks. node02 has a MIG-enabled board with
    /// two slices next to a plain GPU; node01 has two plain GPUs. Every GPU
    /// follows the same 30 s sawtooth (four busy ticks, two starved ones).
    fn rich_running_job_tails() -> (Vec<String>, Vec<String>, Vec<String>) {
        let (mut gpu, mut cpu, mut coverage) = (Vec::new(), Vec::new(), Vec::new());
        for tick in 1..=200_u64 {
            let offset = tick * 5;
            let util = if tick % 6 < 4 { 95 } else { 30 };
            gpu.push(sampler_gpu_row(offset, "node01", 0, util));
            gpu.push(sampler_gpu_row(offset, "node01", 1, util));
            gpu.push(sampler_gpu_row(offset, "node02", 0, util));
            gpu.push(sampler_gpu_row(offset, "node02", 1, util));
            for slice in 0..2 {
                gpu.push(
                    serde_json::json!({
                        "sampled_at": stamp(offset),
                        "node": "node02",
                        "collector": "nvidia-smi",
                        "vendor": "nvidia",
                        "device_kind": "mig",
                        "parent_uuid": "GPU-node02-1",
                        "mig_profile": "3g.40gb",
                        "index": format!("1:{slice}"),
                        "uuid": format!("MIG-node02-1-{slice}"),
                        "name": "NVIDIA A100-SXM4-80GB (MIG 3g.40gb)",
                        "utilization_gpu": null,
                        "memory_used_mib": null,
                        "memory_total_mib": null,
                        "power_draw_w": null,
                        "power_limit_w": null,
                    })
                    .to_string(),
                );
            }
            for node in ["node01", "node02"] {
                cpu.push(sampler_cpu_row(offset, node, 40.0));
            }
            coverage.push(sampler_coverage_row(offset, "gpu", 2, 2));
            coverage.push(sampler_coverage_row(offset, "cpu", 2, 2));
        }
        (gpu, cpu, coverage)
    }

    #[test]
    fn telemetry_brief_of_a_rich_running_job_carries_every_new_field() {
        let (gpu, cpu, coverage) = rich_running_job_tails();
        let inputs = TelemetryBriefInputs {
            expected_nodes: 2,
            interval_seconds: Some(5),
            window: None,
            known_wall_seconds: None,
            patterns: Some(PatternBriefInputs {
                coverage_already_reported: false,
                declared_idle_gpu: &|_| Vec::new(),
            }),
        };
        let brief = telemetry_brief(
            &whole_file(&gpu),
            &whole_file(&cpu),
            &whole_file(&coverage),
            &inputs,
        )
        .expect("brief");

        // Four physical GPUs: the MIG board counts once, not once per slice.
        assert_eq!(brief.gpu_count, Some(4));
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(brief.history_end_unix, Some(t0() + 1_000));
        // Each 30 s slot holds one period: (4 × 95 + 2 × 30) / 6.
        assert_eq!(brief.gpu_util_history, vec![Some(73); 30]);
        assert_eq!(brief.cpu_util_history, vec![Some(40); 30]);
        assert_eq!(brief.telemetry_uptime_pct, Some(100.0));
        assert_eq!(brief.pattern_window_seconds, Some(900));
        assert_eq!(finding_ids(&brief), ["periodic_dips"]);
        let dips = &brief.pattern_findings[0];
        assert_eq!(dips.severity, "warn");
        assert_eq!(dips.title, "Periodic GPU utilization dips");
        assert_eq!(dips.short_summary, "dips to 30% about every 30s");
        assert!(
            dips.summary
                .starts_with("GPU utilization swings between 30% and 95%")
        );

        let json = serde_json::to_value(&brief).expect("json");
        let object = json.as_object().expect("object");
        for key in [
            "gpu_count",
            "history_interval_seconds",
            "history_end_unix",
            "cpu_util_history",
            "pattern_findings",
            "pattern_window_seconds",
        ] {
            assert!(object.contains_key(key), "missing {key}");
        }
        let mut finding_keys: Vec<&str> = json["pattern_findings"][0]
            .as_object()
            .expect("finding")
            .keys()
            .map(String::as_str)
            .collect();
        finding_keys.sort_unstable();
        assert_eq!(
            finding_keys,
            ["id", "severity", "short_summary", "summary", "title"]
        );
        for finding in &brief.pattern_findings {
            assert!(finding.short_summary.chars().count() <= 40);
            assert!(
                !finding.id.is_empty()
                    && finding
                        .id
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            );
        }
        assert!(
            brief.pattern_findings.len()
                <= crate::insight::run_telemetry::STATUS_PATTERN_FINDINGS_MAX
        );

        // The same job once it is no longer running: no findings, no window.
        let finished =
            telemetry_brief_from_lines(&gpu, &cpu, &coverage, 2, Some(5)).expect("brief");
        assert!(finished.pattern_findings.is_empty());
        assert_eq!(finished.pattern_window_seconds, None);
        assert_eq!(finished.gpu_util_history, brief.gpu_util_history);
        let json = serde_json::to_value(&finished).expect("json");
        assert!(json.get("pattern_findings").is_none());
        assert!(json.get("pattern_window_seconds").is_none());
    }

    #[test]
    fn telemetry_brief_of_a_cpu_only_job_has_a_cpu_history_and_no_gpu_fields() {
        let cpu: Vec<String> = (1..=36_u64)
            .map(|tick| sampler_cpu_row(tick * 5, "node01", 55.0))
            .collect();
        let brief = running_brief(&whole_file(&[]), &cpu, false);
        assert_eq!(brief.cpu_util_history, vec![Some(55); 6]);
        assert_eq!(brief.history_interval_seconds, Some(30));
        assert_eq!(brief.history_end_unix, Some(t0() + 180));
        assert_eq!(brief.pattern_window_seconds, Some(180));
        assert!(brief.pattern_findings.is_empty());
        assert_eq!(brief.cpu_sampled_at_unix, Some(t0() + 180));
        assert_eq!(brief.gpu_sampled_at_unix, None);

        // What is unknown is absent: not null, not zero, not an empty list.
        let json = serde_json::to_value(&brief).expect("json");
        let mut keys: Vec<&str> = json
            .as_object()
            .expect("object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "cpu_sampled_at_unix",
                "cpu_util_history",
                "cpu_util_pct",
                "expected_nodes",
                "history_end_unix",
                "history_interval_seconds",
                "observed_nodes",
                "pattern_window_seconds",
            ]
        );
    }

    #[test]
    fn start_dependent_findings_need_a_tail_that_reaches_the_first_sample() {
        // A young job: one idle minute, then four busy ones, with GPU memory
        // growing by 50 MiB per tick throughout.
        let young: Vec<String> = (1..=60_u64)
            .map(|tick| {
                let util = if tick <= 12 { 1 } else { 90 };
                sampler_gpu_row_with_memory(tick * 5, "node01", 0, util, 20_000 + 50 * tick)
            })
            .collect();
        let brief = running_brief(&whole_file(&young), &[], false);
        assert_eq!(finding_ids(&brief), ["startup_idle", "vram_growth"]);
        assert_eq!(
            brief.pattern_findings[0].short_summary,
            "GPUs idle for the first 1m"
        );
        assert_eq!(
            brief.pattern_findings[1].short_summary,
            "GPU memory +600 MiB/min"
        );
        assert_eq!(brief.pattern_window_seconds, Some(300));

        // The same rows as the tail of a longer file: what looks like the
        // start of the run is only the start of the read.
        let mid_file = MetricsTail {
            lines: young.clone(),
            reaches_file_start: false,
        };
        assert!(
            running_brief(&mid_file, &[], false)
                .pattern_findings
                .is_empty()
        );

        // A file read from its first line whose oldest rows lie before the
        // 15 minute window: the window does not start with the run either.
        let old: Vec<String> = (1..=200_u64)
            .map(|tick| {
                let util = if (21..=80).contains(&tick) { 1 } else { 90 };
                sampler_gpu_row_with_memory(tick * 5, "node01", 0, util, 20_000 + 50 * tick)
            })
            .collect();
        assert!(
            running_brief(&whole_file(&old), &[], false)
                .pattern_findings
                .is_empty()
        );
        // Exactly the rows of that window, as a whole file, do show both.
        assert_eq!(
            finding_ids(&running_brief(&whole_file(&old[20..]), &[], false)),
            ["startup_idle", "vram_growth"]
        );
    }

    #[test]
    fn telemetry_gaps_finding_is_left_to_the_attention_summary_when_it_reports_coverage() {
        // One minute without samples in an otherwise steady run.
        let gpu: Vec<String> = (1..=180_u64)
            .map(|tick| tick * 5)
            .filter(|offset| !(300..=355).contains(offset))
            .map(|offset| sampler_gpu_row(offset, "node01", 0, 90))
            .collect();
        let brief = running_brief(&whole_file(&gpu), &[], false);
        assert_eq!(finding_ids(&brief), ["telemetry_gaps"]);
        assert_eq!(
            brief.pattern_findings[0].short_summary,
            "1 gap, 1m unobserved"
        );
        assert_eq!(brief.pattern_findings[0].severity, "info");

        // The attention summary already states the coverage problem with the
        // uptime: the card must not say it twice in different numbers.
        let reported = running_brief(&whole_file(&gpu), &[], true);
        assert!(reported.pattern_findings.is_empty());
        assert_eq!(
            reported.pattern_window_seconds,
            brief.pattern_window_seconds
        );
    }

    #[test]
    fn declared_idle_gpu_phases_do_not_count_as_startup_idle() {
        let gpu: Vec<String> = (1..=60_u64)
            .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, if tick <= 12 { 1 } else { 90 }))
            .collect();
        let brief_with = |declared_idle_gpu: &dyn Fn(
            u64,
        ) -> Vec<
            crate::insight::run_telemetry::PhaseInterval,
        >| {
            telemetry_brief(
                &whole_file(&gpu),
                &whole_file(&[]),
                &whole_file(&[]),
                &TelemetryBriefInputs {
                    expected_nodes: 1,
                    interval_seconds: Some(5),
                    window: None,
                    known_wall_seconds: None,
                    patterns: Some(PatternBriefInputs {
                        coverage_already_reported: false,
                        declared_idle_gpu,
                    }),
                },
            )
            .expect("brief")
        };
        assert_eq!(finding_ids(&brief_with(&|_| Vec::new())), ["startup_idle"]);

        // A `stage_weights` phase that expects an idle GPU covers the first
        // minute; it started before the first sample.
        let staged = brief_with(&|newest_tick_unix| {
            assert_eq!(newest_tick_unix, t0() + 300);
            vec![crate::insight::run_telemetry::PhaseInterval {
                name: "stage_weights".to_string(),
                track: "main".to_string(),
                start_unix: t0() - 20,
                end_unix: t0() + 60,
                expect_idle_gpu: true,
                expect_idle_cpu: false,
            }]
        });
        assert!(staged.pattern_findings.is_empty());

        // A phase that ended before the first sample excuses nothing.
        let earlier = brief_with(&|_| {
            vec![crate::insight::run_telemetry::PhaseInterval {
                name: "stage_weights".to_string(),
                track: "main".to_string(),
                start_unix: t0() - 120,
                end_unix: t0() - 60,
                expect_idle_gpu: true,
                expect_idle_cpu: false,
            }]
        });
        assert_eq!(finding_ids(&earlier), ["startup_idle"]);
    }

    #[test]
    fn likely_failure_cause_prefers_specific_evidence() {
        assert_eq!(
            likely_failure_cause(
                "FAILED",
                Some(1),
                None,
                Some("torch.OutOfMemoryError: CUDA out of memory"),
                Some("train")
            )
            .as_deref(),
            Some("GPU out of memory")
        );
        assert_eq!(
            likely_failure_cause("OUT_OF_MEMORY", Some(137), None, None, None).as_deref(),
            Some("host out of memory (Slurm OUT_OF_MEMORY)")
        );
        assert_eq!(
            likely_failure_cause("TIMEOUT", None, None, None, None).as_deref(),
            Some("walltime limit reached")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(137), None, None, None).as_deref(),
            Some("killed by SIGKILL (often out of memory)")
        );
        assert_eq!(
            likely_failure_cause("FAILED", None, Some("SIGSEGV"), None, None).as_deref(),
            Some("segmentation fault (SIGSEGV)")
        );
        assert_eq!(
            likely_failure_cause(
                "FAILED",
                Some(1),
                None,
                Some("Traceback (most recent call last):"),
                Some("api")
            )
            .as_deref(),
            Some("Python exception in api")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(2), None, None, Some("api")).as_deref(),
            Some("api exited with code 2")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(0), None, None, None),
            None
        );
    }

    /// A `ps` row with the given status; `launched` adds the supervisor's
    /// start time, which only a launched service has.
    fn service_row(
        name: &str,
        status: &str,
        launched: bool,
    ) -> crate::job::observations::PsServiceRow {
        serde_json::from_value(serde_json::json!({
            "service_name": name,
            "path": format!("/tmp/{name}.log"),
            "present": true,
            "updated_at": null,
            "updated_age_seconds": null,
            "status": status,
            "healthy": status == "ready",
            "restart_count": 2,
            "last_exit_code": null,
            "nodelist": "node01",
            "started_at": launched.then_some(1_000),
        }))
        .expect("service row")
    }

    /// `client` completes the job and waits for `api` to be healthy.
    fn client_after_healthy_api_graph() -> crate::insight::service_graph::ServiceGraph {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let mut record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "5",
            "submitted_at": 1,
            "compose_file": tmp.path().join("compose.yaml"),
            "submit_dir": tmp.path(),
            "script_path": tmp.path().join("job.sbatch"),
            "cache_dir": tmp.path().join("cache"),
            "batch_log": tmp.path().join("batch.out"),
            "service_logs": {}
        }))
        .expect("record");
        record.config_snapshot_yaml = Some(
            "x-slurm: { complete_on: [client] }\nservices:\n  client:\n    depends_on: { api: { condition: service_healthy } }\n  api:\n    readiness: { type: http, url: \"http://localhost:8000/health\" }\n".to_string(),
        );
        crate::insight::service_graph::build_service_graph(
            &record,
            &["client".to_string(), "api".to_string()],
        )
    }

    #[test]
    fn service_briefs_follow_dependency_order_with_graph_metadata() {
        let graph = client_after_healthy_api_graph();
        let briefs = service_briefs(
            &[
                service_row("client", "running", true),
                service_row("api", "ready", true),
            ],
            &graph,
            &Default::default(),
            true,
        );
        assert_eq!(briefs[0].name, "api");
        assert_eq!(briefs[0].readiness_label.as_deref(), Some("http:8000"));
        assert_eq!(briefs[0].healthy, Some(true));
        assert_eq!(briefs[1].name, "client");
        assert_eq!(briefs[1].depends_on, vec!["api".to_string()]);
        assert!(briefs[1].completes_job);
        assert_eq!(briefs[1].restarts, 2);
        assert_eq!(briefs[1].node.as_deref(), Some("node01"));
        // Nothing is waiting and nothing was measured: the keys are absent.
        for brief in &briefs {
            let json = serde_json::to_value(brief).expect("json");
            for key in ["waiting_on", "gpu_util_pct", "gpu_count"] {
                assert!(json.get(key).is_none(), "{}: {key}", brief.name);
            }
        }
    }

    #[test]
    fn service_brief_names_the_dependency_an_unlaunched_service_waits_for() {
        let graph = client_after_healthy_api_graph();
        let waiting_on = |rows: &[crate::job::observations::PsServiceRow], job_running: bool| {
            let briefs = service_briefs(rows, &graph, &Default::default(), job_running);
            assert_eq!(briefs[1].name, "client");
            assert!(briefs[0].waiting_on.is_empty(), "api waits for nothing");
            briefs[1].waiting_on.clone()
        };

        // `api` was launched but its readiness probe has not passed yet.
        let blocked = [
            service_row("client", "unknown", false),
            service_row("api", "starting", true),
        ];
        assert_eq!(waiting_on(&blocked, true), ["api"]);
        let briefs = service_briefs(&blocked, &graph, &Default::default(), true);
        assert_eq!(
            serde_json::to_value(&briefs[1]).expect("json")["waiting_on"],
            serde_json::json!(["api"])
        );
        // The static dependency list is unchanged by it.
        assert_eq!(briefs[1].depends_on, ["api"]);

        // The dependency is healthy: the launch is imminent, nothing is unmet.
        let healthy = [
            service_row("client", "unknown", false),
            service_row("api", "ready", true),
        ];
        assert!(waiting_on(&healthy, true).is_empty());

        // A launched service is not waiting, whatever its dependency does now.
        let launched = [
            service_row("client", "running", true),
            service_row("api", "starting", true),
        ];
        assert!(waiting_on(&launched, true).is_empty());

        // A job that is queued or finished has no service waiting for another.
        assert!(waiting_on(&blocked, false).is_empty());
    }

    #[test]
    fn service_brief_carries_gpu_fields_only_for_measured_attribution() {
        use crate::job::measurements::ServiceGpuAttribution;

        let graph = client_after_healthy_api_graph();
        let rows = [
            service_row("client", "running", true),
            service_row("api", "ready", true),
        ];
        let attribution = std::collections::BTreeMap::from([(
            "api".to_string(),
            ServiceGpuAttribution {
                gpu_count: 2,
                gpu_util_pct: Some(87.5),
            },
        )]);
        let briefs = service_briefs(&rows, &graph, &attribution, true);
        assert_eq!(briefs[0].name, "api");
        assert_eq!(briefs[0].gpu_count, Some(2));
        assert_eq!(briefs[0].gpu_util_pct, Some(87.5));
        // `client` has no measured attribution: absent, not zero.
        assert_eq!(briefs[1].gpu_count, None);
        assert_eq!(briefs[1].gpu_util_pct, None);
        let client = serde_json::to_value(&briefs[1]).expect("json");
        assert!(client.get("gpu_count").is_none());
        assert!(client.get("gpu_util_pct").is_none());

        // Devices attributed without a utilization reading (MIG slices), a
        // reading out of range, and a count of zero.
        let odd = std::collections::BTreeMap::from([
            (
                "api".to_string(),
                ServiceGpuAttribution {
                    gpu_count: 1,
                    gpu_util_pct: None,
                },
            ),
            (
                "client".to_string(),
                ServiceGpuAttribution {
                    gpu_count: 0,
                    gpu_util_pct: Some(104.0),
                },
            ),
        ]);
        let briefs = service_briefs(&rows, &graph, &odd, true);
        assert_eq!(
            (briefs[0].gpu_count, briefs[0].gpu_util_pct),
            (Some(1), None)
        );
        assert_eq!(
            (briefs[1].gpu_count, briefs[1].gpu_util_pct),
            (None, Some(100.0))
        );
    }

    /// The service brief as it was before `gpu_util_pct`, `gpu_count` and
    /// `waiting_on` existed, as an earlier CLI release reads it.
    #[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq)]
    struct ServiceBriefBeforeInsightFields {
        name: String,
        status: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        healthy: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        readiness_label: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        depends_on: Vec<String>,
        #[serde(default)]
        restarts: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default)]
        completes_job: bool,
    }

    /// The telemetry brief as it was before the history metadata, the CPU
    /// history, the GPU count and the pattern findings existed.
    #[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq)]
    struct TelemetryBriefBeforeInsightFields {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gpu_util_pct: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        vram_used_mib: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        vram_total_mib: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        power_w: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        power_limit_w: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_util_pct: Option<f64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        gpu_util_history: Vec<Option<u8>>,
        #[serde(default)]
        observed_nodes: usize,
        #[serde(default)]
        expected_nodes: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        telemetry_uptime_pct: Option<f64>,
    }

    /// `jobs list --with-status --format json` of one running two-node GPU
    /// job, recorded from the release before the insight fields existed.
    const PAYLOAD_WITHOUT_INSIGHT_FIELDS: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jobs_list_with_status/without_insight_fields.json"
    ));
    /// Recordings with the insight fields: the same job as
    /// [`PAYLOAD_WITHOUT_INSIGHT_FIELDS`] a few minutes later, and the jobs of
    /// the `cli_runtime` end-to-end test (measured per-service GPU use, a
    /// waiting service, a CPU-only job, a sampling gap).
    const PAYLOADS_WITH_INSIGHT_FIELDS: [&str; 2] = [
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/jobs_list_with_status/with_insight_fields.json"
        )),
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/jobs_list_with_status/with_service_insight_fields.json"
        )),
    ];
    const SERVICE_INSIGHT_KEYS: [&str; 3] = ["gpu_util_pct", "gpu_count", "waiting_on"];
    const TELEMETRY_INSIGHT_KEYS: [&str; 6] = [
        "gpu_count",
        "history_interval_seconds",
        "history_end_unix",
        "cpu_util_history",
        "pattern_findings",
        "pattern_window_seconds",
    ];
    /// Per-collector measurement times, added after the insight fields; the
    /// recordings above predate them.
    const TELEMETRY_SAMPLE_TIME_KEYS: [&str; 2] = ["gpu_sampled_at_unix", "cpu_sampled_at_unix"];

    fn recorded_jobs(payload: &str) -> Vec<serde_json::Value> {
        serde_json::from_str::<serde_json::Value>(payload).expect("payload")["jobs"]
            .as_array()
            .expect("jobs")
            .clone()
    }

    #[test]
    fn a_payload_recorded_before_the_insight_fields_reads_and_writes_as_before() {
        let recorded = recorded_jobs(PAYLOAD_WITHOUT_INSIGHT_FIELDS);
        let envelope: RemoteJobsListEnvelope =
            serde_json::from_str(PAYLOAD_WITHOUT_INSIGHT_FIELDS).expect("envelope");
        assert_eq!(envelope.jobs.len(), recorded.len());
        assert!(!recorded.is_empty());
        let mut briefs = 0;
        for (entry, recorded) in envelope.jobs.iter().zip(&recorded) {
            // Nothing the earlier release wrote is lost or reinterpreted, and
            // no key it did not write appears.
            assert_eq!(&serde_json::to_value(entry).expect("json"), recorded);
            if let Some(telemetry) = &entry.telemetry {
                briefs += 1;
                assert_eq!(telemetry.gpu_count, None);
                assert_eq!(telemetry.history_interval_seconds, None);
                assert_eq!(telemetry.history_end_unix, None);
                assert!(telemetry.cpu_util_history.is_empty());
                assert!(telemetry.pattern_findings.is_empty());
                assert_eq!(telemetry.pattern_window_seconds, None);
                assert!(!telemetry.gpu_util_history.is_empty());
            }
            for service in &entry.services {
                briefs += 1;
                assert_eq!(service.gpu_util_pct, None);
                assert_eq!(service.gpu_count, None);
                assert!(service.waiting_on.is_empty());
            }
        }
        assert!(
            briefs >= 4,
            "the recording holds a telemetry and service briefs"
        );
    }

    #[test]
    fn a_payload_with_the_insight_fields_reads_unchanged_through_the_earlier_field_set() {
        let (mut telemetry_keys, mut service_keys) = (
            std::collections::BTreeSet::new(),
            std::collections::BTreeSet::new(),
        );
        let mut recorded = Vec::new();
        let mut entries = Vec::new();
        for payload in PAYLOADS_WITH_INSIGHT_FIELDS {
            recorded.extend(recorded_jobs(payload));
            let envelope: RemoteJobsListEnvelope = serde_json::from_str(payload).expect("envelope");
            entries.extend(envelope.jobs);
        }
        assert_eq!(entries.len(), recorded.len());
        for (entry, recorded) in entries.iter().zip(&recorded) {
            // The current reader round-trips it.
            assert_eq!(&serde_json::to_value(entry).expect("json"), recorded);

            // A reader that knows only the earlier fields gets every one of
            // them with the value it had, and loses nothing but the new keys.
            if let Some(telemetry) = recorded.get("telemetry") {
                let earlier: TelemetryBriefBeforeInsightFields =
                    serde_json::from_value(telemetry.clone()).expect("earlier telemetry brief");
                let mut expected = telemetry.clone();
                let object = expected.as_object_mut().expect("telemetry object");
                for key in TELEMETRY_INSIGHT_KEYS {
                    if object.remove(key).is_some() {
                        telemetry_keys.insert(key);
                    }
                }
                assert_eq!(serde_json::to_value(&earlier).expect("json"), expected);
            }
            for service in recorded
                .get("services")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
            {
                let earlier: ServiceBriefBeforeInsightFields =
                    serde_json::from_value(service.clone()).expect("earlier service brief");
                let mut expected = service.clone();
                let object = expected.as_object_mut().expect("service object");
                for key in SERVICE_INSIGHT_KEYS {
                    if object.remove(key).is_some() {
                        service_keys.insert(key);
                    }
                }
                assert_eq!(serde_json::to_value(&earlier).expect("json"), expected);
            }
        }
        // The recording exercises every new key.
        assert_eq!(telemetry_keys.into_iter().collect::<Vec<_>>(), {
            let mut keys = TELEMETRY_INSIGHT_KEYS.to_vec();
            keys.sort_unstable();
            keys
        });
        assert_eq!(service_keys.into_iter().collect::<Vec<_>>(), {
            let mut keys = SERVICE_INSIGHT_KEYS.to_vec();
            keys.sort_unstable();
            keys
        });
    }

    #[test]
    fn the_earlier_field_sets_match_the_briefs_minus_the_insight_fields() {
        // Guards the two frozen structs above: serialising a fully filled
        // current brief and dropping the new keys leaves exactly their fields.
        let service = crate::job::repository::InventoryServiceBrief {
            name: "api".into(),
            status: "ready".into(),
            healthy: Some(true),
            node: Some("node01".into()),
            readiness_label: Some("http:8000".into()),
            depends_on: vec!["db".into()],
            restarts: 1,
            exit_code: Some(0),
            completes_job: true,
            gpu_util_pct: Some(50.0),
            gpu_count: Some(1),
            waiting_on: vec!["db".into()],
        };
        let mut json = serde_json::to_value(&service).expect("json");
        for key in SERVICE_INSIGHT_KEYS {
            assert!(json.as_object_mut().expect("object").remove(key).is_some());
        }
        let earlier: ServiceBriefBeforeInsightFields =
            serde_json::from_value(json.clone()).expect("earlier");
        assert_eq!(serde_json::to_value(&earlier).expect("json"), json);

        let telemetry = crate::job::repository::InventoryTelemetryBrief {
            gpu_util_pct: Some(90.0),
            vram_used_mib: Some(1),
            vram_total_mib: Some(2),
            power_w: Some(3.0),
            power_limit_w: Some(4.0),
            cpu_util_pct: Some(5.0),
            gpu_util_history: vec![Some(90), None],
            observed_nodes: 1,
            expected_nodes: 2,
            telemetry_uptime_pct: Some(99.0),
            gpu_count: Some(8),
            history_interval_seconds: Some(30),
            history_end_unix: Some(1_800_000_000),
            cpu_util_history: vec![None, Some(5)],
            pattern_findings: vec![crate::job::repository::InventoryPatternFindingBrief {
                id: "periodic_dips".into(),
                severity: "warn".into(),
                title: "Periodic GPU utilization dips".into(),
                short_summary: "dips to 45% about every 1m".into(),
                summary: "GPU utilization swings.".into(),
            }],
            pattern_window_seconds: Some(900),
            gpu_sampled_at_unix: Some(1_799_992_800),
            cpu_sampled_at_unix: Some(1_800_000_000),
        };
        let mut json = serde_json::to_value(&telemetry).expect("json");
        for key in TELEMETRY_INSIGHT_KEYS
            .into_iter()
            .chain(TELEMETRY_SAMPLE_TIME_KEYS)
        {
            assert!(json.as_object_mut().expect("object").remove(key).is_some());
        }
        let earlier: TelemetryBriefBeforeInsightFields =
            serde_json::from_value(json.clone()).expect("earlier");
        assert_eq!(serde_json::to_value(&earlier).expect("json"), json);
    }

    #[test]
    fn tail_reader_drops_the_cut_first_line_and_event_links_are_compact() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("log");
        fs::write(&path, "first line\nsecond\nthird\n").expect("write");
        assert_eq!(
            read_tail_lines(&path, 1024),
            vec!["first line", "second", "third"]
        );
        assert_eq!(read_tail_lines(&path, 10), vec!["third"]);
        assert!(read_tail_lines(&tmp.path().join("missing"), 1024).is_empty());

        fs::write(
            &path,
            "ok\n\u{1b}[31mERROR\u{1b}[0m disk full\nwarning: retry\n",
        )
        .expect("write");
        assert_eq!(last_error_line(&path).as_deref(), Some("ERROR disk full"));

        let event: crate::job::observations::JobEvent = serde_json::from_value(serde_json::json!({
            "seq": 4,
            "ts_unix": 1_372,
            "kind": "service.exited",
            "service": "api",
            "exit_code": 137,
            "node": "node02",
        }))
        .expect("event");
        assert_eq!(
            format_event_link(&event, Some(1_000)),
            "+6m 12s service.exited api exit=137 on node02"
        );
        assert_eq!(
            format_event_link(&event, Some(1_372)),
            "+0s service.exited api exit=137 on node02"
        );
        let later = crate::job::observations::JobEvent {
            ts_unix: 1_000 + 5_916,
            ..event.clone()
        };
        assert_eq!(
            format_event_link(&later, Some(1_000)),
            "+1h 38m service.exited api exit=137 on node02"
        );
        assert_eq!(
            format_event_link(&event, None),
            "service.exited api exit=137 on node02"
        );
    }

    /// A status snapshot with one service, for [`wall_elapsed_seconds`].
    fn wall_time_snapshot(
        state: &str,
        terminal: bool,
        job_started_at_unix: Option<u64>,
        service_started_at: Option<u64>,
        service_finished_at: Option<u64>,
    ) -> crate::job::observations::StatusSnapshot {
        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "5",
            "submitted_at": 400,
            "compose_file": "/tmp/compose.yaml",
            "submit_dir": "/tmp",
            "script_path": "/tmp/job.sbatch",
            "cache_dir": "/tmp/cache",
            "batch_log": "/tmp/batch.out",
            "service_logs": {}
        }))
        .expect("record");
        let service: crate::job::observations::PsServiceRow =
            serde_json::from_value(serde_json::json!({
                "service_name": "api",
                "path": "/tmp/api.log",
                "present": true,
                "updated_at": null,
                "updated_age_seconds": null,
                "started_at": service_started_at,
                "finished_at": service_finished_at,
            }))
            .expect("service row");
        crate::job::observations::StatusSnapshot {
            scheduler: crate::job::observations::SchedulerStatus {
                state: state.into(),
                source: crate::job::repository::SchedulerSource::Squeue,
                terminal,
                failed: false,
                detail: None,
            },
            queue_diagnostics: None,
            array: None,
            verification: None,
            log_dir: PathBuf::from("/tmp/logs"),
            batch_log: crate::job::observations::BatchLogStatus {
                path: record.batch_log.clone(),
                present: false,
                updated_at: None,
                updated_age_seconds: None,
            },
            record,
            services: vec![service],
            telemetry_coverage: Vec::new(),
            watchdog: None,
            attempt: None,
            is_resume: None,
            resume_dir: None,
            attention: Default::default(),
            freshness: Default::default(),
            phase_strip: None,
            job_started_at_unix,
        }
    }

    #[test]
    fn wall_elapsed_counts_from_the_resolved_job_start_and_never_while_queued() {
        use crate::job::observations::ServiceRuntimeStateFile;

        // Running: the snapshot's resolved start wins over the supervisor's
        // own start and over service starts; submission time is never used.
        let running = wall_time_snapshot("RUNNING", false, Some(1_000), Some(1_040), None);
        let supervisor = ServiceRuntimeStateFile {
            job_started_at: Some(1_030),
            ..Default::default()
        };
        assert_eq!(wall_elapsed_seconds(&running, None, 1_600), Some(600));
        assert_eq!(
            wall_elapsed_seconds(&running, Some(&supervisor), 1_600),
            Some(600)
        );

        // No resolved start: the earliest service start.
        let from_service = wall_time_snapshot("RUNNING", false, None, Some(1_040), None);
        assert_eq!(wall_elapsed_seconds(&from_service, None, 1_600), Some(560));

        // Queued again after a requeue: starts left over from the earlier
        // attempt are not counted.
        for state in ["PENDING", "CONFIGURING"] {
            let queued = wall_time_snapshot(state, false, None, Some(1_040), None);
            assert_eq!(
                wall_elapsed_seconds(&queued, Some(&supervisor), 1_600),
                None
            );
        }

        // Finished: ends at the supervisor's finish, else the latest service
        // finish, never at `now`.
        let finished = wall_time_snapshot("COMPLETED", true, Some(1_000), Some(1_040), Some(1_300));
        let finished_supervisor = ServiceRuntimeStateFile {
            job_finished_at: Some(1_320),
            ..Default::default()
        };
        assert_eq!(
            wall_elapsed_seconds(&finished, Some(&finished_supervisor), 9_999),
            Some(320)
        );
        assert_eq!(wall_elapsed_seconds(&finished, None, 9_999), Some(300));

        // Nothing recorded at all.
        let unknown = wall_time_snapshot("RUNNING", false, None, None, None);
        assert_eq!(wall_elapsed_seconds(&unknown, None, 1_600), None);
    }

    #[test]
    fn last_error_line_scrubs_credentials_tokens_dsns_and_sensitive_env_values() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("trainer.log");
        fs::write(
            &path,
            "INFO started\n\
             ERROR auth failed with Authorization: Bearer super_secret_token_98765 \
             dsn=postgres://admin:s3cr3tpass@db.example.org:5432/app \
             API_KEY=my_live_api_key_value_12345\n",
        )
        .expect("write log");
        let line = last_error_line(&path).expect("error line");
        assert!(line.starts_with("ERROR auth failed"), "{line}");
        assert!(!line.contains("super_secret_token_98765"), "{line}");
        assert!(!line.contains("s3cr3tpass"), "{line}");
        assert!(!line.contains("my_live_api_key_value_12345"), "{line}");
        assert!(line.contains("<redacted>"), "{line}");
    }

    #[test]
    fn read_tail_lines_skips_directories_and_fifos_without_blocking() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        assert!(read_tail_lines(tmp.path(), 1024).is_empty());

        #[cfg(unix)]
        {
            use std::ffi::CString;
            let fifo = tmp.path().join("hang.fifo");
            let c_path = CString::new(fifo.to_str().expect("utf8 fifo path")).expect("cstr");
            let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
            assert_eq!(rc, 0, "mkfifo should succeed");
            // Opening a FIFO with no writer would block indefinitely unless
            // `read_tail_lines` verifies `meta.is_file()` first.
            assert!(read_tail_lines(&fifo, 1024).is_empty());
            assert!(last_error_line(&fifo).is_none());
        }
    }

    #[test]
    fn coverage_uptime_penalizes_sampler_stalls_using_credited_seconds() {
        let gpu = vec![
            sampler_gpu_row(5, "node01", 0, 80),
            sampler_gpu_row(10, "node01", 0, 80),
            sampler_gpu_row(610, "node01", 0, 80),
            sampler_gpu_row(615, "node01", 0, 80),
        ];
        // Four "complete" coverage ticks spanning a 10-minute (600 s) stall
        // with a 5 s sampler interval: only 5 s may be credited to the tick
        // before the stall, never the entire 600 s unobserved stretch.
        let coverage = vec![
            serde_json::json!({"ts": 1005, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
            serde_json::json!({"ts": 1010, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
            serde_json::json!({"ts": 1610, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
            serde_json::json!({"ts": 1615, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
        ];
        let brief = telemetry_brief_from_lines(&gpu, &[], &coverage, 1, Some(5)).expect("brief");
        let uptime = brief.telemetry_uptime_pct.expect("uptime");
        // Credited observed = 5 + 5 + 5 + 5 = 20 s out of 5 + 600 + 5 + 5 = 615 s (~3.25%).
        assert!(
            uptime < 5.0 && uptime > 2.0,
            "10-minute stall must not be counted as 100% uptime; got {uptime}%"
        );
    }

    #[test]
    fn enrich_inventory_caches_terminal_brief_and_skips_scheduler_on_repeat_poll() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: brief-demo\nslurm:\n  nodes: 2\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                tmp.path().join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let snapshot_yaml = Some(
            "name: brief-demo\nslurm:\n  nodes: 2\nservices:\n  app:\n    image: alpine:3.20\n"
                .to_string(),
        );
        let mut finished = crate::job::repository::build_submission_record_with_options(
            &compose,
            tmp.path(),
            &tmp.path().join("hpc-compose.sbatch"),
            &plan,
            "77001",
            &crate::job::repository::SubmissionRecordBuildOptions {
                config_snapshot_yaml: snapshot_yaml.clone(),
                ..Default::default()
            },
        )
        .expect("build finished");
        finished.submitted_at = 1_700_000_000;
        let mut active = crate::job::repository::build_submission_record_with_options(
            &compose,
            tmp.path(),
            &tmp.path().join("hpc-compose.sbatch"),
            &plan,
            "77002",
            &crate::job::repository::SubmissionRecordBuildOptions {
                config_snapshot_yaml: snapshot_yaml,
                ..Default::default()
            },
        )
        .expect("build active");
        active.submitted_at = 1_700_000_100;

        fs::create_dir_all(runtime_job_root_for_record(&finished)).expect("finished runtime dir");
        fs::create_dir_all(runtime_job_root_for_record(&active)).expect("active runtime dir");
        crate::job::repository::write_submission_record(&finished).expect("write finished");
        crate::job::repository::write_submission_record(&active).expect("write active");

        let squeue_log = tmp.path().join("squeue.log");
        let sacct_log = tmp.path().join("sacct.log");
        let squeue_bin = tmp.path().join("fake-squeue");
        let sacct_bin = tmp.path().join("fake-sacct");
        fs::write(
            &squeue_bin,
            format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\necho '77002|RUNNING|None|N/A'\n",
                squeue_log.display()
            ),
        )
        .expect("write squeue");
        fs::write(
            &sacct_bin,
            format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\necho '77001|COMPLETED|0:0'\n",
                sacct_log.display()
            ),
        )
        .expect("write sacct");
        for bin in [&squeue_bin, &sacct_bin] {
            let mut perms = fs::metadata(bin).expect("meta").permissions();
            perms.set_mode(0o755);
            fs::set_permissions(bin, perms).expect("chmod");
        }
        let scheduler_opts = SchedulerOptions {
            squeue_bin: squeue_bin.display().to_string(),
            sacct_bin: sacct_bin.display().to_string(),
        };

        // First poll queries both IDs and caches `.hpc-compose/77001/brief.json`.
        let mut scan1 =
            crate::job::repository::scan_job_inventory(tmp.path(), false).expect("scan 1");
        enrich_inventory_with_status(&mut scan1, &scheduler_opts);
        let brief_path = tmp.path().join(".hpc-compose/77001/brief.json");
        assert!(
            brief_path.is_file(),
            "expected terminal brief cache at {}",
            brief_path.display()
        );
        assert!(
            !tmp.path().join(".hpc-compose/77002/brief.json").exists(),
            "running job must not be frozen"
        );

        // Second poll reuses cached brief for 77001 and only asks Slurm about 77002.
        fs::write(&squeue_log, "").expect("clear squeue log");
        fs::write(&sacct_log, "").expect("clear sacct log");
        let mut scan2 =
            crate::job::repository::scan_job_inventory(tmp.path(), false).expect("scan 2");
        let active_total = apply_inventory_filters_and_status(
            &mut scan2,
            true,
            true,
            Some(20),
            false,
            &scheduler_opts,
        );
        let squeue_args = fs::read_to_string(&squeue_log).expect("read squeue log");
        assert!(
            !squeue_args.contains("77001"),
            "terminal cached job must be omitted from squeue: {squeue_args}"
        );
        assert!(
            squeue_args.contains("77002"),
            "active job must still be queried: {squeue_args}"
        );
        assert_eq!(active_total, 1);
        assert_eq!(scan2.jobs.len(), 1);
        assert_eq!(scan2.jobs[0].job_id, "77002");

        // Without `--with-status`, `--active` still filters out jobs with cached terminal briefs.
        let mut scan3 =
            crate::job::repository::scan_job_inventory(tmp.path(), false).expect("scan 3");
        let local_active = apply_inventory_filters_and_status(
            &mut scan3,
            false,
            true,
            Some(20),
            false,
            &scheduler_opts,
        );
        assert_eq!(local_active, 1);
        assert_eq!(scan3.jobs[0].job_id, "77002");
    }

    #[test]
    fn last_error_line_handles_missing_non_error_and_truncation() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        assert!(last_error_line(&tmp.path().join("missing.log")).is_none());

        let info_log = tmp.path().join("info.log");
        fs::write(&info_log, "INFO startup ok\nINFO steady state\n").expect("write info");
        assert!(last_error_line(&info_log).is_none());

        let err_log = tmp.path().join("err.log");
        let long_tail = "x".repeat(STATUS_ERROR_LINE_CHARS + 40);
        fs::write(
            &err_log,
            format!(
                "ERROR first failure\nINFO middle\n\x1b[31mERROR {long_tail}\x1b[0m\nINFO trailing\n"
            ),
        )
        .expect("write err");
        let picked = last_error_line(&err_log).expect("picked error line");
        assert!(picked.starts_with("ERROR xxx"), "{picked}");
        assert_eq!(picked.chars().count(), STATUS_ERROR_LINE_CHARS);
        assert!(!picked.contains('\x1b'));
    }

    #[test]
    fn likely_failure_cause_covers_scheduler_signals_tracebacks_and_exit_codes() {
        assert_eq!(
            likely_failure_cause("NODE_FAIL", None, None, None, None).as_deref(),
            Some("node failure")
        );
        assert_eq!(
            likely_failure_cause("PREEMPTED", None, None, None, None).as_deref(),
            Some("preempted by the scheduler")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(137), None, None, Some("trainer")).as_deref(),
            Some("killed by SIGKILL (often out of memory)")
        );
        assert_eq!(
            likely_failure_cause("FAILED", None, Some("SIGSEGV"), None, None).as_deref(),
            Some("segmentation fault (SIGSEGV)")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(143), None, None, None).as_deref(),
            Some("terminated by SIGTERM")
        );
        assert_eq!(
            likely_failure_cause("CANCELLED", None, None, None, None).as_deref(),
            Some("cancelled")
        );
        assert_eq!(
            likely_failure_cause(
                "FAILED",
                Some(1),
                None,
                Some("Traceback (most recent call last):"),
                Some("trainer")
            )
            .as_deref(),
            Some("Python exception in trainer")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(2), None, None, None).as_deref(),
            Some("a service exited with code 2")
        );
        assert_eq!(
            likely_failure_cause("FAILED", Some(0), None, None, Some("trainer")),
            None
        );
    }

    #[test]
    fn format_event_link_renders_relative_offset_and_optional_fields() {
        let full: crate::job::observations::JobEvent = serde_json::from_value(serde_json::json!({
            "seq": 1,
            "ts_unix": 1_700_000_372u64,
            "kind": "service.exited",
            "service": "api",
            "phase": "shutdown",
            "exit_code": 137,
            "signal": "SIGKILL",
            "stop_reason": "oom",
            "node": "node02"
        }))
        .expect("full event");
        assert_eq!(
            format_event_link(&full, Some(1_700_000_000)),
            "+6m 12s service.exited api shutdown exit=137 SIGKILL reason=oom on node02"
        );

        let minimal: crate::job::observations::JobEvent =
            serde_json::from_value(serde_json::json!({
                "seq": 2,
                "ts_unix": 1_700_000_000u64,
                "kind": "job.started"
            }))
            .expect("minimal event");
        assert_eq!(format_event_link(&minimal, None), "job.started");
    }

    #[test]
    fn inventory_brief_cache_and_tail_helpers_handle_missing_and_terminal_paths() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "version: \"2\"\nname: brief-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
                root.join("cache").display(),
                img.display()
            ),
        )
        .expect("compose");
        let spec = crate::spec::ComposeSpec::load(&compose).expect("load spec");
        let plan = crate::planner::build_plan(&compose, spec).expect("plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
        let local_rec = crate::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("local.sh"),
            &runtime_plan,
            "local-77701",
            SubmissionBackend::Local,
        )
        .expect("local rec");
        let slurm_rec = crate::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("job.sbatch"),
            &runtime_plan,
            "77702",
            SubmissionBackend::Slurm,
        )
        .expect("slurm rec");

        assert!(read_tail_lines(&root.join("missing.log"), 1024).is_empty());
        assert!(read_tail_lines(root, 1024).is_empty());

        crate::job::repository::write_submission_record(&slurm_rec).expect("write slurm_rec");
        let scan = scan_job_inventory(root, false).expect("scan");
        let mut entry = scan
            .jobs
            .into_iter()
            .find(|j| j.job_id == "77702")
            .expect("entry 77702");
        let job_root = entry.runtime_job_root.clone();
        if job_root.exists() {
            fs::remove_dir_all(&job_root).expect("rm job_root");
        }
        entry.runtime_job_root_present = false;
        assert!(!entry_is_locally_known_terminal(&entry));
        try_write_cached_terminal_brief(&entry, &slurm_rec, crate::job::SchedulerSource::LocalOnly);
        try_write_cached_terminal_brief(&entry, &local_rec, crate::job::SchedulerSource::LocalOnly);
        entry.scheduler_state = Some("COMPLETED".into());
        entry.attention = Some(crate::job::diagnosis::AttentionSummary {
            level: crate::job::diagnosis::AttentionLevel::Ok,
            headline: "COMPLETED".into(),
            reasons: Vec::new(),
            first_failure: None,
        });
        entry.freshness = Some(crate::job::diagnosis::FreshnessSummary {
            state: crate::job::diagnosis::FreshnessLevel::Live,
            observed_at_unix: 1_700_000_000,
            state_age_seconds: Some(0),
            cursor: None,
        });
        try_write_cached_terminal_brief(&entry, &local_rec, crate::job::SchedulerSource::LocalOnly);
        fs::create_dir_all(brief_cache_path(&entry)).expect("dir at cache path");
        assert!(try_load_cached_terminal_brief(&entry).is_none());
        fs::remove_dir_all(brief_cache_path(&entry)).expect("rm dir");

        entry.runtime_job_root_present = true;
        fs::create_dir_all(&job_root).expect("job_root");
        fs::write(
            job_root.join("state.json"),
            r#"{"job_status":"COMPLETED","lifecycle":"terminal"}"#,
        )
        .expect("state");
        assert!(entry_is_locally_known_terminal(&entry));
    }
}
