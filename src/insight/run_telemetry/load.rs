//! Bounded disk loaders for tracked run telemetry, declared phase interval
//! pairing, time-bound resolution, and loaded-run headline/health accessors.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result};

use crate::job::{
    AllocationEvidence, CoverageEvent, CpuSampleRow, GpuDeviceSampleRow, JobEvent, JobEventsQuery,
    MeasuredRun, PhaseSourceKind, PhaseTelemetryReport, PhaseTelemetryRow, RecordedTelemetry,
    ServiceRuntimeStateFile, StatsSnapshot, SubmissionRecord, allocation_totals_evidence,
    collector_coverage_summaries, load_declared_phases_for_record, load_job_events_bounded,
    stats_from_measurement,
};
use crate::spec::{MetricsCollector, PhaseIdleResource};
use crate::time_util::parse_rfc3339_utc_unix;

use super::requested::snapshot_metrics_enabled_flag;
use super::{
    CpuUtilizationBreakdown, DEFAULT_SAMPLER_INTERVAL_SECONDS, PhaseInterval,
    RequestedVsUsedOptions, RequestedVsUsedSummary, RunHealth, RunHealthInput, RunTelemetry,
    RunTelemetryInput, SamplingAdequacy, assess_sampling_adequacy, derive_cpu_breakdown,
    derive_requested_vs_used, derive_run_health, derive_run_telemetry, is_cpu_only_job,
};

/// The tracked telemetry of one job as loaded from disk, with everything
/// derived from it.
#[derive(Debug)]
pub(crate) struct LoadedRunTelemetry {
    /// Offline stats snapshot with the run summary and the per-phase report.
    pub(crate) snapshot: StatsSnapshot,
    /// Rows used to display the selected window (the full run by default).
    pub(crate) display: RecordedTelemetry,
    /// Original observations for integrations straddling a window boundary.
    pub(crate) full_samples: Option<RecordedTelemetry>,
    pub(crate) execution_span: Option<(u64, u64)>,
    /// Lifecycle events of `events.jsonl`, in file order.
    pub(crate) events: Vec<JobEvent>,
    /// Supervisor runtime state, when the job recorded one.
    pub(crate) runtime_state: Option<ServiceRuntimeStateFile>,
    /// Unix time of the first recorded fact of the run.
    pub(crate) t0_unix: u64,
    /// Unix time of the last recorded fact of the run.
    pub(crate) t_end_unix: u64,
    /// First and last recorded fact of the whole run, before an analysis
    /// window clipped `t0_unix` and `t_end_unix` to itself: the origin and
    /// the end of the run's own time axis.
    pub(crate) run_span_unix: (u64, u64),
    /// Configured sampler interval in seconds (at least 1).
    pub(crate) interval_seconds: u64,
    /// Sampler interval the sampler metadata records, `None` without
    /// metadata (see [`RunTelemetryInput::sampler_interval_seconds`]).
    pub(crate) sampler_interval_seconds: Option<u64>,
    /// Nodes the job's allocation was expected to span (at least 1).
    pub(crate) expected_nodes: u32,
    /// Declared phase intervals, sorted by start, `main` track first.
    pub(crate) phase_intervals: Vec<PhaseInterval>,
    /// True when no GPUs were requested and host facts list none.
    pub(crate) cpu_only_job: bool,
    /// Node-wide `/proc/stat` vs job-level Slurm step CPU breakdown.
    pub(crate) cpu_breakdown: CpuUtilizationBreakdown,
    /// Everything derived from the rows above.
    pub(crate) telemetry: RunTelemetry,
}

/// The run-level telemetry numbers every surface must state identically.
// The `watch` TUI reads them from here; the report reads the same values
// through `RunTelemetry::sampling`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RunTelemetryHeadline {
    /// Observed share of expected node-time, in percent.
    pub(crate) telemetry_uptime_pct: Option<f64>,
    /// Longest stretch without samples, in seconds.
    pub(crate) largest_gap_s: f64,
    /// Total seconds the run summary counts as not observed.
    pub(crate) unobserved_seconds: Option<f64>,
    /// Configured sampler interval in seconds.
    pub(crate) interval_seconds: u64,
    /// Distinct sample timestamps of the primary collector (GPU, else CPU).
    pub(crate) sample_count: usize,
    /// Distinct nodes that reported samples.
    pub(crate) observed_nodes: usize,
    /// Nodes the job's allocation was expected to span.
    pub(crate) expected_nodes: usize,
    /// How far allocation-wide totals are supported by the recorded coverage.
    pub(crate) allocation_evidence: Option<AllocationEvidence>,
}

impl LoadedRunTelemetry {
    /// Per-node CPU means over exactly the observations behind each displayed
    /// tick. A nearby midpoint on the other side of a gap is never a match.
    pub(crate) fn cpu_nodes_by_tick(&self) -> Vec<Vec<(String, f64)>> {
        let ticks = &self.telemetry.ticks;
        let mut per_tick = vec![BTreeMap::new(); ticks.len()];
        for row in &self.display.cpu_rows {
            let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
                continue;
            };
            let Some(util) = row.cpu_util_pct.filter(|value| value.is_finite()) else {
                continue;
            };
            let index = ticks.partition_point(|tick| tick.end_unix() < ts);
            if ticks.get(index).is_some_and(|tick| tick.start_unix() <= ts) {
                let node = row.node.as_deref().unwrap_or_default();
                let (sum, count) = per_tick[index].entry(node).or_insert((0.0, 0usize));
                *sum += util;
                *count += 1;
            }
        }
        per_tick
            .into_iter()
            .map(|nodes| {
                nodes
                    .into_iter()
                    .map(|(node, (sum, count))| (node.to_string(), sum / count as f64))
                    .collect()
            })
            .collect()
    }

    /// Evidence class of the run's two allocation-wide totals, GPU energy
    /// and idle GPU time, in this order: [`allocation_totals_evidence`] with
    /// whether the GPU collector covered the allocation, read from the
    /// sampler's collector status the way the HTML report reads it (a run
    /// without sampler metadata counts as covered). CPU-only jobs
    /// ignore a missing GPU collector.
    #[must_use]
    pub(crate) fn totals_evidence(&self) -> (AllocationEvidence, AllocationEvidence) {
        let gpu_covers_allocation = if self.cpu_only_job {
            true
        } else {
            self.snapshot.sampler.as_ref().is_none_or(|sampler| {
                collector_coverage_summaries(&sampler.collectors, self.expected_nodes)
                    .iter()
                    .filter(|summary| summary.collector_kind() == Some(MetricsCollector::Gpu))
                    .all(|summary| {
                        summary
                            .coverage
                            .supports_allocation_conclusions(self.expected_nodes)
                    })
            })
        };
        allocation_totals_evidence(self.snapshot.summary.as_ref(), gpu_covers_allocation)
    }

    /// Unified health verdict for this loaded run.
    /// Pass `major_gpu_waste_reason` to override or supply a waste finding;
    /// otherwise any `gpu_never_used` or `gpu_mostly_idle` pattern finding is
    /// picked up automatically from the derived findings.
    #[must_use]
    pub(crate) fn run_health(&self, major_gpu_waste_reason: Option<String>) -> RunHealth {
        let headline = self.headline();
        let waste_from_patterns = self
            .telemetry
            .findings
            .iter()
            .find(|f| matches!(f.id.as_str(), "gpu_never_used" | "gpu_mostly_idle"))
            .map(|f| f.title.clone());
        let failure_detail = self
            .snapshot
            .first_failure
            .as_ref()
            .map(|ff| format!("{} exit {}", ff.service, ff.exit_code));
        let metrics_enabled = self.snapshot.sampler.is_some()
            || snapshot_metrics_enabled_flag(&self.snapshot) == Some(true);
        derive_run_health(&RunHealthInput {
            scheduler_state: &self.snapshot.scheduler.state,
            terminal: self.snapshot.scheduler.terminal,
            failed: self.snapshot.scheduler.failed,
            failure_detail,
            metrics_enabled,
            cpu_only_job: self.cpu_only_job,
            telemetry_uptime_pct: headline.telemetry_uptime_pct,
            allocation_evidence: Some(self.totals_evidence().0),
            unobserved_seconds: headline.unobserved_seconds,
            major_gpu_waste_reason: major_gpu_waste_reason.or(waste_from_patterns),
            has_major_waste_finding: false,
        })
    }

    /// Evaluates whether the sampler cadence resolved this run's workload.
    #[must_use]
    pub(crate) fn sampling_adequacy(&self) -> SamplingAdequacy {
        self.sampling_adequacy_with_wall_seconds(None)
    }

    /// Evaluates sampling adequacy using an authoritative wall-time override
    /// when supplied (falling back to this loaded snapshot's wall time).
    #[must_use]
    pub(crate) fn sampling_adequacy_with_wall_seconds(
        &self,
        wall_seconds_override: Option<u64>,
    ) -> SamplingAdequacy {
        let wall_seconds = wall_seconds_override
            .or_else(|| self.snapshot.summary.as_ref().and_then(|s| s.wall_seconds));
        assess_sampling_adequacy(
            &self.telemetry.ticks,
            &self.telemetry.sampling,
            wall_seconds,
            Some(self.totals_evidence().0),
        )
    }

    /// The numbers every surface must agree on for this run.
    #[must_use]
    pub(crate) fn headline(&self) -> RunTelemetryHeadline {
        let summary = self.snapshot.summary.as_ref();
        let sampling = &self.telemetry.sampling;
        RunTelemetryHeadline {
            telemetry_uptime_pct: sampling.telemetry_uptime_pct,
            largest_gap_s: sampling.largest_gap_s,
            unobserved_seconds: summary.map(|summary| summary.uncovered_seconds),
            interval_seconds: self.interval_seconds,
            sample_count: sampling.sample_count,
            observed_nodes: sampling.observed_nodes,
            expected_nodes: self.expected_nodes as usize,
            allocation_evidence: summary.and_then(|summary| summary.allocation_evidence),
        }
    }

    /// Derives the single-source requested-versus-used resource comparison
    /// reusing this run's already-loaded `slurm.jsonl` rows when `full_detail`
    /// is enabled (avoiding any extra filesystem read).
    #[must_use]
    pub(crate) fn requested_vs_used(
        &self,
        full_detail: bool,
        window: Option<(u64, u64)>,
    ) -> RequestedVsUsedSummary {
        let gpu_covers_allocation = self.cpu_only_job
            || self.snapshot.sampler.as_ref().is_none_or(|sampler| {
                collector_coverage_summaries(&sampler.collectors, self.expected_nodes)
                    .iter()
                    .filter(|summary| summary.collector_kind() == Some(MetricsCollector::Gpu))
                    .all(|summary| {
                        summary
                            .coverage
                            .supports_allocation_conclusions(self.expected_nodes)
                    })
            });
        let preloaded_slurm_peak = full_detail.then(|| {
            self.full_samples
                .as_ref()
                .unwrap_or(&self.display)
                .slurm_peak_rss(window)
        });
        derive_requested_vs_used(
            &self.snapshot,
            &RequestedVsUsedOptions {
                gpu_covers_allocation,
                cpu_only_job: self.cpu_only_job,
                expected_nodes: Some(self.expected_nodes),
                archive_boundary: None,
                window,
                scan_slurm_jsonl: false,
                preloaded_slurm_peak: preloaded_slurm_peak.flatten(),
            },
        )
    }
}

/// Loads the tracked telemetry of `record` and derives its [`RunTelemetry`].
///
/// The stats snapshot is built offline (run summary and per-phase report, no
/// scheduler commands). With `archive_root`, every file is read strictly
/// inside that root; without it, the record's own tracked paths are read.
pub(crate) fn load_run_telemetry(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
) -> Result<LoadedRunTelemetry> {
    load_run_telemetry_in_window(record, archive_root, None)
}

/// Loads the tracked telemetry of `record`, optionally clipped to an explicit
/// `[start_unix, end_unix]` analysis window, and derives its [`RunTelemetry`].
///
/// The stats snapshot is built offline through
/// [`MeasuredRun`]: with `archive_root`, every
/// file is confined to the canonical archive root; without it (`None`), live
/// tracked paths including an external `slurm.runtime_root` or symlinked
/// `submit_dir` are followed directly.
pub(crate) fn load_run_telemetry_in_window(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
    window: Option<(u64, u64)>,
) -> Result<LoadedRunTelemetry> {
    let measurement = MeasuredRun::load(record, true, archive_root, true, window);
    run_telemetry_from_measurement(record, measurement)
}

/// Consume the observation that already supplied comparison or statistics
/// evidence. Do not resolve the attempt, runtime state or events again.
pub(crate) fn run_telemetry_from_measurement(
    record: &SubmissionRecord,
    measurement: MeasuredRun,
) -> Result<LoadedRunTelemetry> {
    let snapshot = stats_from_measurement(record, &measurement)
        .with_context(|| format!("failed to build stats snapshot for job {}", record.job_id))?;
    let interval_seconds = snapshot
        .phases
        .as_ref()
        .map(|p| p.sampler_interval_seconds)
        .or_else(|| snapshot.sampler.as_ref().map(|s| s.interval_seconds))
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    let sampler_interval_seconds = snapshot
        .sampler
        .as_ref()
        .map(|sampler| sampler.interval_seconds);
    let expected_nodes = measurement.expected_nodes;
    let window = measurement.window;
    let execution_span = measurement.execution_span;
    let mut events = measurement.observation.event_rows().to_vec();
    let runtime_state = measurement.observation.runtime_state().cloned();
    let (full_t0, recorded_end) = determine_time_bounds(
        record,
        &measurement.samples.gpu_rows,
        &measurement.samples.cpu_rows,
        &measurement.samples.coverage_events,
        &events,
        runtime_state.as_ref(),
    );
    let full_t_end = recorded_end.max(measurement.observed_at());
    let (display, full_samples) = measurement.samples.into_display_and_full(window);
    let mut phase_intervals =
        declared_phase_intervals(snapshot.phases.as_ref(), &events, full_t_end);
    let (t0_unix, t_end_unix) = if let Some((w_start, w_end)) = window {
        events.retain(|ev| ev.ts_unix >= w_start && ev.ts_unix <= w_end);
        phase_intervals = phase_intervals
            .into_iter()
            .filter_map(|mut iv| {
                let start = iv.start_unix.max(w_start);
                let end = iv.end_unix.min(w_end);
                if end < start || (end == start && iv.end_unix != iv.start_unix) {
                    return None;
                }
                iv.start_unix = start;
                iv.end_unix = end;
                Some(iv)
            })
            .collect();
        if w_start <= w_end {
            let clipped_t0 = full_t0.clamp(w_start, w_end);
            let clipped_t_end = full_t_end.clamp(w_start, w_end).max(clipped_t0);
            (clipped_t0, clipped_t_end)
        } else {
            (w_start, w_start)
        }
    } else {
        (full_t0, full_t_end)
    };

    let declared_idle_gpu_windows: Vec<(f64, f64)> = phase_intervals
        .iter()
        .filter(|interval| interval.expect_idle_gpu)
        .map(|interval| interval.rel_window(t0_unix))
        .collect();
    let telemetry = derive_run_telemetry(&RunTelemetryInput {
        gpu_rows: &display.gpu_rows,
        cpu_rows: &display.cpu_rows,
        coverage_events: &display.coverage_events,
        t0_unix,
        t_end_unix,
        interval_seconds,
        sampler_interval_seconds,
        coverage_ratio: snapshot.summary.as_ref().and_then(|s| s.coverage_ratio),
        declared_idle_gpu_windows: &declared_idle_gpu_windows,
    });
    let cpu_only_job = is_cpu_only_job(record, snapshot.host_facts.as_ref(), &display.gpu_rows);
    let source_for_cpu = full_samples.as_ref().unwrap_or(&display);
    let cpu_breakdown = derive_cpu_breakdown(
        snapshot
            .summary
            .as_ref()
            .and_then(|s| s.cpu_util_pct.as_ref())
            .and_then(|u| u.mean),
        source_for_cpu.node_core_count(),
        source_for_cpu.total_step_cpu_seconds(window),
        snapshot.summary.as_ref().and_then(|s| s.wall_seconds),
        source_for_cpu.resolve_requested_cpus(record.config_snapshot_yaml.as_deref()),
    );

    Ok(LoadedRunTelemetry {
        snapshot,
        display,
        full_samples,
        execution_span,
        events,
        runtime_state,
        t0_unix,
        t_end_unix,
        run_span_unix: (full_t0, full_t_end),
        interval_seconds,
        sampler_interval_seconds,
        expected_nodes,
        phase_intervals,
        cpu_only_job,
        cpu_breakdown,
        telemetry,
    })
}

/// First and last unix time any recorded fact of the run names: samples,
/// coverage events, job events, and service lifecycle timestamps. Falls back
/// to the submission time for a run that recorded nothing.
fn determine_time_bounds(
    record: &SubmissionRecord,
    gpu_rows: &[GpuDeviceSampleRow],
    cpu_rows: &[CpuSampleRow],
    coverage_events: &[CoverageEvent],
    events: &[JobEvent],
    runtime_state: Option<&ServiceRuntimeStateFile>,
) -> (u64, u64) {
    let mut min_ts: Option<u64> = None;
    let mut max_ts: Option<u64> = None;
    let mut push = |ts: u64| {
        if ts == 0 {
            return;
        }
        min_ts = Some(min_ts.map_or(ts, |m| m.min(ts)));
        max_ts = Some(max_ts.map_or(ts, |m| m.max(ts)));
    };
    for r in gpu_rows {
        if let Some(ts) = parse_rfc3339_utc_unix(&r.sampled_at) {
            push(ts);
        }
    }
    for r in cpu_rows {
        if let Some(ts) = r.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) {
            push(ts);
        }
    }
    for c in coverage_events {
        push(c.ts);
    }
    for e in events {
        push(e.ts_unix);
    }
    if let Some(st) = runtime_state {
        if let Some(ts) = st.job_started_at {
            push(ts);
        }
        if let Some(ts) = st.job_finished_at {
            push(ts);
        }
        for svc in &st.services {
            if let Some(ts) = svc.started_at {
                push(ts);
            }
            if let Some(ts) = svc.ready_at {
                push(ts);
            }
            if let Some(ts) = svc.finished_at {
                push(ts);
            }
        }
    }
    let t0 = min_ts.unwrap_or(record.submitted_at);
    let t_end = max_ts.unwrap_or(t0).max(t0);
    (t0, t_end)
}

/// Pairs the `phase.entered` / `phase.exited` events of declared phases into
/// intervals, sorted by start time, `main` track first, then name. A phase
/// still open after the last event runs to `t_end_unix`. Yields nothing
/// unless the phase report comes from declared phases.
pub(super) fn declared_phase_intervals(
    phases: Option<&PhaseTelemetryReport>,
    events: &[JobEvent],
    t_end_unix: u64,
) -> Vec<PhaseInterval> {
    let Some(phases) = phases.filter(|phases| phases.source == PhaseSourceKind::Declared) else {
        return Vec::new();
    };
    let rows: BTreeMap<(&str, &str), &PhaseTelemetryRow> = phases
        .phases
        .iter()
        .map(|row| ((row.track.as_str(), row.name.as_str()), row))
        .collect();
    pair_phase_events(events, t_end_unix, |track, name| {
        rows.get(&(track, name))
            .map_or(&[][..], |row| row.expect_idle.as_slice())
    })
}

/// The intervals in which a declared phase of `record` expects an idle GPU,
/// sorted by start time. An open phase runs to `t_end_unix`.
///
/// These are the intervals [`load_run_telemetry`] derives its declared-idle
/// GPU windows from, paired by the same rule, but read from the declared
/// phases and the recorded phase events alone: no stats snapshot and no
/// telemetry file is loaded, so a surface that polls every tracked job can
/// afford it. A job that declares no GPU-idle phase costs no event read.
#[must_use]
pub(crate) fn declared_idle_gpu_intervals(
    record: &SubmissionRecord,
    t_end_unix: u64,
) -> Vec<PhaseInterval> {
    let declared = load_declared_phases_for_record(None, record, false);
    if !declared
        .iter()
        .any(|phase| phase.expect_idle.contains(&PhaseIdleResource::Gpu))
    {
        return Vec::new();
    }
    let events = load_job_events_bounded(record, &JobEventsQuery::default(), None)
        .map(|report| report.events)
        .unwrap_or_default();
    idle_gpu_intervals(&declared, t_end_unix, &events)
}

/// Reuse the events read for this poll instead of opening the history again.
pub(crate) fn declared_idle_gpu_intervals_from_events(
    record: &SubmissionRecord,
    t_end_unix: u64,
    events: &[JobEvent],
) -> Vec<PhaseInterval> {
    let declared = load_declared_phases_for_record(None, record, false);
    idle_gpu_intervals(&declared, t_end_unix, events)
}

fn idle_gpu_intervals(
    declared: &[crate::spec::PhaseSpec],
    t_end_unix: u64,
    events: &[JobEvent],
) -> Vec<PhaseInterval> {
    // Keyed like the rows of the per-phase report: declared track and name.
    let expect_idle: BTreeMap<(&str, &str), &[PhaseIdleResource]> = declared
        .iter()
        .map(|phase| {
            (
                (phase.effective_track(), phase.name.as_str()),
                phase.expect_idle.as_slice(),
            )
        })
        .collect();
    if !expect_idle
        .values()
        .any(|resources| resources.contains(&PhaseIdleResource::Gpu))
    {
        return Vec::new();
    }
    let mut intervals = pair_phase_events(events, t_end_unix, |track, name| {
        expect_idle.get(&(track, name)).copied().unwrap_or_default()
    });
    intervals.retain(|interval| interval.expect_idle_gpu);
    intervals
}

/// Pairs `phase.entered` / `phase.exited` events into intervals, sorted by
/// start time, `main` track first, then name. A phase still open after the
/// last event runs to `t_end_unix`. `expect_idle(track, name)` yields the
/// resources that phase declared idle.
pub(super) fn pair_phase_events<'a>(
    events: &[JobEvent],
    t_end_unix: u64,
    expect_idle: impl Fn(&str, &str) -> &'a [PhaseIdleResource],
) -> Vec<PhaseInterval> {
    let interval = |track: String, name: String, start_unix: u64, end_unix: u64| {
        let expect_idle = expect_idle(&track, &name);
        PhaseInterval {
            expect_idle_gpu: expect_idle.contains(&PhaseIdleResource::Gpu),
            expect_idle_cpu: expect_idle.contains(&PhaseIdleResource::Cpu),
            name,
            track,
            start_unix,
            end_unix,
        }
    };
    let mut active_starts: BTreeMap<(String, String), u64> = BTreeMap::new();
    let mut intervals = Vec::new();
    for ev in events {
        let Some(phase_name) = ev.phase.as_deref() else {
            continue;
        };
        let track = ev.track.as_deref().unwrap_or("main").to_string();
        let key = (track.clone(), phase_name.to_string());
        match ev.kind.as_str() {
            "phase.entered" => {
                // Close any currently active phase on the same track (including
                // a duplicate `phase.entered` for the same phase) so same-track
                // intervals remain disjoint and match `job::phases`.
                let to_close: Vec<(String, String)> = active_starts
                    .keys()
                    .filter(|(active_track, _)| active_track == &track)
                    .cloned()
                    .collect();
                for prev_key in to_close {
                    if let Some(prev_start) = active_starts.remove(&prev_key) {
                        let (prev_track, prev_name) = prev_key;
                        intervals.push(interval(
                            prev_track,
                            prev_name,
                            prev_start,
                            ev.ts_unix.max(prev_start),
                        ));
                    }
                }
                active_starts.insert(key, ev.ts_unix);
            }
            "phase.exited" => {
                if let Some(start) = active_starts.remove(&key) {
                    let (track, name) = key;
                    intervals.push(interval(track, name, start, ev.ts_unix.max(start)));
                }
            }
            _ => {}
        }
    }
    for ((track, name), start) in active_starts {
        intervals.push(interval(track, name, start, t_end_unix.max(start)));
    }
    intervals.sort_by_key(|interval| {
        (
            interval.start_unix,
            interval.track != "main",
            interval.name.clone(),
        )
    });
    intervals
}
