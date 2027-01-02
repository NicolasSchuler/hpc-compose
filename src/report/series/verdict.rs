//! Run health, sampling adequacy, chain-of-custody assembly, run-time labels,
//! and human-readable verdict sentences for single-run reports.

use std::collections::BTreeSet;

use crate::domain::format_energy_wh;
use crate::insight::patterns::{PatternFinding, format_run_offset};
use crate::insight::run_telemetry::{
    RunHealth, RunHealthInput, SamplingAdequacy, SamplingAdequacyTier, SamplingSummary,
    TotalsEvidence, assess_sampling_adequacy, derive_run_health,
};
use crate::insight::service_graph::ServiceGraph;
use crate::job::{
    AllocationEvidence, RunTelemetrySummary, ServiceRuntimeStateFile, StatsSnapshot,
    SubmissionRecord, allocation_totals_evidence, format_uptime_pct_floor,
};
use crate::time_util::utc_date_and_clock;

use super::model::{
    ReportChainOfCustody, ReportServiceCustody, ReportServiceLane, RunTimeBasis, RunTimeWindow,
    ServiceLaneStatus, SingleRunReportModel, format_duration_short,
};

/// Compose file stems too generic to name a run.
const GENERIC_COMPOSE_STEMS: [&str; 5] = [
    "compose",
    "docker-compose",
    "hpc-compose",
    "compose.override",
    "docker-compose.override",
];

/// Finding IDs that represent major GPU waste and must downgrade the unified
/// run health verdict from green `✓` to warning `▲`.
const MAJOR_GPU_WASTE_FINDING_IDS: [&str; 3] =
    ["gpu_never_used", "gpu_mostly_idle", "gpu_unused_devices"];

/// Returns the first major GPU waste finding title if any finding signals that
/// allocated GPUs went unused or were mostly idle.
#[must_use]
pub(crate) fn major_gpu_waste_reason(findings: &[PatternFinding]) -> Option<String> {
    findings
        .iter()
        .find(|f| MAJOR_GPU_WASTE_FINDING_IDS.contains(&f.id.as_str()))
        .map(|f| f.title.clone())
}

/// Returns whether metrics sampling was enabled for `snapshot` (either a
/// sampler wrote metadata or the recorded config snapshot enabled metrics).
#[must_use]
pub(crate) fn snapshot_metrics_enabled(snapshot: &StatsSnapshot) -> bool {
    if snapshot.sampler.is_some() {
        return true;
    }
    snapshot
        .record
        .as_ref()
        .and_then(|rec| rec.config_snapshot_yaml.as_deref())
        .and_then(|yaml| crate::spec::parse_upgraded_snapshot_yaml(yaml).ok())
        .and_then(|doc| {
            doc.get("slurm").and_then(|s| s.get("metrics")).map(|m| {
                m.as_bool().unwrap_or_else(|| {
                    m.get("enabled")
                        .and_then(serde_norway::Value::as_bool)
                        .unwrap_or(true)
                })
            })
        })
        .unwrap_or(false)
}

/// Derives the live unified [`RunHealth`] verdict from `model`, ensuring all
/// report surfaces (HTML, receipt, badge, SVG) follow the exact same rule even
/// when fields are customized after loading.
#[must_use]
pub(crate) fn run_health_for_model(model: &SingleRunReportModel) -> RunHealth {
    let snapshot = &model.stats_output.inner;
    let summary = snapshot.summary.as_ref();
    let failure_detail = snapshot
        .first_failure
        .as_ref()
        .map(|ff| format!("{} exit {}", ff.service, ff.exit_code))
        .or_else(|| {
            model
                .service_lanes
                .iter()
                .find(|lane| lane.status == ServiceLaneStatus::Failed)
                .map(|lane| match lane.exit_code {
                    Some(code) => format!("{} exit {code}", lane.service),
                    None => format!("{} failed", lane.service),
                })
        });
    let allocation_evidence = Some(model.totals_evidence.overall());
    let unobserved_seconds = summary.map(|s| s.uncovered_seconds);
    let metrics_enabled = model.metrics_enabled || snapshot.sampler.is_some();
    let telemetry_uptime_pct = if model.sampling.sample_count == 0 {
        model
            .sampling
            .telemetry_uptime_pct
            .filter(|pct| pct.is_finite() && *pct <= 0.0)
    } else {
        model
            .sampling
            .telemetry_uptime_pct
            .filter(|pct| pct.is_finite())
            .map(|pct| format_uptime_pct_floor(pct, unobserved_seconds.unwrap_or(0.0)))
    };
    derive_run_health(&RunHealthInput {
        scheduler_state: &snapshot.scheduler.state,
        terminal: snapshot.scheduler.terminal,
        failed: snapshot.scheduler.failed,
        failure_detail,
        metrics_enabled,
        cpu_only_job: model.cpu_only_job,
        telemetry_uptime_pct,
        allocation_evidence,
        unobserved_seconds,
        major_gpu_waste_reason: major_gpu_waste_reason(&model.diagnostics),
        has_major_waste_finding: false,
    })
}

/// Evaluates [`SamplingAdequacy`] from the live fields of `model`.
#[must_use]
pub(crate) fn sampling_adequacy_for_model(model: &SingleRunReportModel) -> SamplingAdequacy {
    let wall_seconds = model
        .stats_output
        .inner
        .summary
        .as_ref()
        .and_then(|s| s.wall_seconds)
        .or_else(|| model.wall_seconds.map(|w| w.round() as u64));
    let evidence = model.totals_evidence.overall();
    assess_sampling_adequacy(&model.ticks, &model.sampling, wall_seconds, Some(evidence))
}

pub(super) fn build_chain_of_custody(record: &SubmissionRecord) -> Option<ReportChainOfCustody> {
    let prov = record.provenance.as_ref();
    let git_sha = prov.and_then(|p| p.git.as_ref().map(|g| g.sha.clone()));
    let git_dirty = prov.and_then(|p| p.git.as_ref()).is_some_and(|g| g.dirty);
    let git_branch = prov.and_then(|p| p.git.as_ref().and_then(|g| g.branch.clone()));
    let source_content_hash = prov.and_then(|p| p.source_content_hash.clone());
    let script_sha256 = record.script_sha256.clone();
    let effective_config_sha256 = record
        .config_snapshot_yaml
        .as_deref()
        .map(|yaml| crate::trust::sha256_hex(yaml.as_bytes()));

    let mut service_names: BTreeSet<String> = BTreeSet::new();
    if let Some(p) = prov {
        service_names.extend(p.image_refs.keys().cloned());
        service_names.extend(p.image_digests.keys().cloned());
        service_names.extend(p.service_wraps.keys().cloned());
    }
    let services: Vec<ReportServiceCustody> = service_names
        .into_iter()
        .map(|service| {
            let image_ref = prov.and_then(|p| p.image_refs.get(&service).cloned());
            let digest = prov.and_then(|p| p.image_digests.get(&service));
            let wrap = prov.and_then(|p| p.service_wraps.get(&service));
            ReportServiceCustody {
                service,
                image_ref,
                registry_digest: digest.and_then(|d| d.registry_digest.clone()),
                base_artifact_sha256: digest.and_then(|d| d.base_artifact_sha256.clone()),
                prepare_recipe_sha256: digest.and_then(|d| d.prepare_recipe_sha256.clone()),
                artifact_sha256: digest.and_then(|d| d.artifact_sha256.clone()),
                base_verification: digest.and_then(|d| d.base_verification.clone()),
                runtime_verification: digest.and_then(|d| d.runtime_verification.clone()),
                wrap_label: wrap.map(|w| w.label.clone()),
                wrap_argv_sha256: wrap.map(|w| w.argv_sha256.clone()),
            }
        })
        .collect();

    if git_sha.is_none()
        && source_content_hash.is_none()
        && script_sha256.is_none()
        && effective_config_sha256.is_none()
        && services.is_empty()
    {
        return None;
    }

    Some(ReportChainOfCustody {
        git_sha,
        git_dirty,
        git_branch,
        source_content_hash,
        script_sha256,
        effective_config_sha256,
        services,
    })
}

/// Evidence class of the allocation-wide totals, from the rule every surface
/// shares ([`allocation_totals_evidence`]).
pub(crate) fn totals_evidence(
    summary: Option<&RunTelemetrySummary>,
    supports_allocation_conclusions: bool,
) -> TotalsEvidence {
    let (gpu_energy, idle_gpu) =
        allocation_totals_evidence(summary, supports_allocation_conclusions);
    TotalsEvidence {
        gpu_energy,
        idle_gpu,
    }
}

/// The stretch a report states for a run: the job's own start and end when
/// the supervisor recorded them, else its first to its last recorded fact
/// (`t0_unix` to `t_end_unix`).
///
/// The job's stretch is the one `wall_seconds` measures (the run summary
/// counts wall time from the first service start to the end of the job), so
/// the duration next to the clock times is the wall time the report shows
/// elsewhere, to the second. A job that has not ended, a run without service
/// timestamps and a wall time that was itself taken from the sample span all
/// fall back to the recorded facts.
pub(crate) fn run_time_window(
    runtime_state: Option<&ServiceRuntimeStateFile>,
    wall_seconds: Option<f64>,
    t0_unix: u64,
    t_end_unix: u64,
) -> RunTimeWindow {
    let recorded = runtime_state.and_then(|state| {
        let start = state
            .services
            .iter()
            .filter_map(|service| service.started_at)
            .min()?;
        let every_service_finished = !state.services.is_empty()
            && state
                .services
                .iter()
                .all(|service| service.finished_at.is_some());
        let job_ended = state.job_finished_at.is_some() || every_service_finished;
        let wall = wall_seconds.filter(|wall| job_ended && wall.is_finite() && *wall > 0.0)?;
        // A selected window can begin after the first service launch.
        // Its duration is already clipped by the run summary.
        let start = start.max(t0_unix);
        Some((start, start.saturating_add(wall.round() as u64)))
    });
    match recorded {
        Some((start_unix, end_unix)) => RunTimeWindow {
            start_unix,
            end_unix,
            basis: RunTimeBasis::Job,
        },
        None => RunTimeWindow {
            start_unix: t0_unix,
            end_unix: t_end_unix,
            basis: RunTimeBasis::Samples,
        },
    }
}

/// States when a run happened, in UTC, with how long it took: `2026-12-10 ·
/// 01:50:18–02:45:27 UTC · 55m 09s`. A run that crosses midnight names both
/// dates. The page subtitle and the figure caption both print this label for
/// the stretch [`run_time_window`] picks.
pub(crate) fn run_time_label(t0_unix: u64, t_end_unix: u64) -> String {
    let (start_date, start_clock) = utc_date_and_clock(t0_unix);
    if t_end_unix <= t0_unix {
        return format!("{start_date} · {start_clock} UTC");
    }
    let (end_date, end_clock) = utc_date_and_clock(t_end_unix);
    let duration = format_duration_short((t_end_unix - t0_unix) as f64);
    if start_date == end_date {
        format!("{start_date} · {start_clock}–{end_clock} UTC · {duration}")
    } else {
        format!("{start_date} {start_clock} – {end_date} {end_clock} UTC · {duration}")
    }
}

/// Names the run: the declared job name, else a specific compose file stem,
/// else `Job <id>`.
pub(super) fn report_display_name(graph: &ServiceGraph, record: &SubmissionRecord) -> String {
    if let Some(name) = graph
        .job_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        return name.to_string();
    }
    let stem = record
        .compose_file
        .file_stem()
        .and_then(|stem| stem.to_str())
        .map(str::trim)
        .unwrap_or_default();
    if !stem.is_empty() && !GENERIC_COMPOSE_STEMS.contains(&stem.to_ascii_lowercase().as_str()) {
        return stem.to_string();
    }
    format!("Job {}", record.job_id)
}

pub(super) fn report_wall_seconds(
    snapshot: &StatsSnapshot,
    t0_unix: u64,
    t_end_unix: u64,
) -> Option<f64> {
    snapshot
        .phases
        .as_ref()
        .and_then(|phases| phases.conservation.wall_seconds_total)
        .or_else(|| snapshot.summary.as_ref().and_then(|s| s.wall_seconds))
        .filter(|seconds| *seconds > 0)
        .map(|seconds| seconds as f64)
        .or_else(|| (t_end_unix > t0_unix).then(|| (t_end_unix - t0_unix) as f64))
}

/// Where an analysis window sits in the whole run.
pub(super) struct WindowView {
    /// First recorded fact of the whole run: `+00:00` of its time axis.
    pub(super) run_start_unix: u64,
    pub(super) start_unix: u64,
    pub(super) end_unix: u64,
    /// Length of the whole run, which decides the clock format.
    pub(super) run_span_s: f64,
}

impl WindowView {
    /// `+00:50–+02:40 (1m 50s)`: the window in the run's own time, with its
    /// length.
    pub(super) fn label(&self) -> String {
        let from = self.start_unix.saturating_sub(self.run_start_unix) as f64;
        let to = self.end_unix.saturating_sub(self.run_start_unix) as f64;
        format!(
            "{}–{} ({})",
            format_run_offset(from, self.run_span_s),
            format_run_offset(to, self.run_span_s),
            format_duration_short((to - from).max(0.0))
        )
    }
}

/// What the verdict sentence states besides the telemetry: the wall time of
/// the whole job, the analysis window the numbers come from, and the
/// services that failed or never started.
pub(super) struct VerdictScope<'a> {
    /// Wall time of the whole job, never of a window.
    pub(super) wall_seconds: Option<f64>,
    pub(super) window: Option<&'a WindowView>,
    pub(super) lanes: &'a [ReportServiceLane],
    /// Whether telemetry metrics were enabled for this run.
    pub(super) metrics_enabled: bool,
    /// Optional sampling-adequacy assessment (to flag coarse sampling).
    pub(super) sampling_adequacy: Option<&'a SamplingAdequacy>,
}

/// `inference failed (exit 137)`, `benchmark never started`: the services
/// that did not run to their end, failures first, at most three named. An
/// exit code is stated as recorded; it does not establish a cause.
pub(super) fn service_outcome_clause(
    lanes: &[ReportServiceLane],
    job_ended: bool,
) -> Option<String> {
    const NAMED: usize = 3;
    let mut parts: Vec<String> = lanes
        .iter()
        .filter(|lane| lane.status == ServiceLaneStatus::Failed)
        .map(|lane| match lane.exit_code {
            Some(code) => format!("{} failed (exit {code})", lane.service),
            None => format!("{} failed", lane.service),
        })
        .collect();
    let not_started = if job_ended {
        "never started"
    } else {
        "not started yet"
    };
    parts.extend(
        lanes
            .iter()
            .filter(|lane| lane.status == ServiceLaneStatus::NotStarted)
            .map(|lane| format!("{} {not_started}", lane.service)),
    );
    if parts.is_empty() {
        return None;
    }
    let more = parts.len().saturating_sub(NAMED);
    parts.truncate(NAMED);
    let mut clause = parts.join(", ");
    if more > 0 {
        clause.push_str(&format!(" and {more} more"));
    }
    Some(clause)
}

pub(super) fn build_verdict_sentence(
    snapshot: &StatsSnapshot,
    scope: VerdictScope<'_>,
    sampling: &SamplingSummary,
    diagnostics: &[PatternFinding],
    energy_evidence: AllocationEvidence,
) -> String {
    let wall_seconds = scope.wall_seconds;
    let scheduler = &snapshot.scheduler;
    let state = scheduler.state.trim().to_ascii_uppercase();
    let (verb, preposition) = if state.starts_with("TIMEOUT") {
        ("Timed out", "after")
    } else if state.starts_with("CANCELLED") {
        ("Cancelled", "after")
    } else if scheduler.failed {
        ("Failed", "after")
    } else if state.starts_with("COMPLETED") || state.starts_with("COMPLETING") {
        ("Completed", "in")
    } else if !scheduler.terminal
        && ["RUNNING", "PENDING", "CONFIGURING"]
            .iter()
            .any(|s| state.starts_with(s))
    {
        ("Running", "for")
    } else {
        // No scheduler or supervisor state says how the job ended.
        ("Job state unknown; observed", "for")
    };
    let mut sentence = match wall_seconds {
        Some(seconds) => format!("{verb} {preposition} {}", format_duration_short(seconds)),
        None => verb.to_string(),
    };
    // A service that failed or never started comes before any telemetry
    // statement: a clean telemetry check says nothing about it.
    if let Some(clause) = service_outcome_clause(scope.lanes, scheduler.terminal) {
        sentence.push_str("; ");
        sentence.push_str(&clause);
    }
    let in_window = scope
        .window
        .map(|view| format!("in the window {}, ", view.label()))
        .unwrap_or_default();

    let summary = snapshot.summary.as_ref();
    let gpu = summary.and_then(|s| s.gpu_util_pct.as_ref());
    let energy = summary.and_then(|s| s.gpu_energy_wh);
    // The energy is stated as the tile states it: a total, a lower bound, or
    // (when the allocation was never observed as a whole) the amount the
    // observed GPUs used, which is no total.
    let observed_only = energy_evidence == AllocationEvidence::PartialNodeScope;
    let gpus = if observed_only {
        "observed GPUs"
    } else {
        "GPUs"
    };
    let energy_text = energy.map(|wh| {
        let bound = if energy_evidence == AllocationEvidence::LowerBound {
            "≥"
        } else {
            ""
        };
        format!("{bound}{}", format_energy_wh(wh))
    });
    // Nothing sampled means nothing to assess: no "no anomalies" claim.
    let sampled = sampling.sample_count > 0;
    match (gpu.and_then(|g| g.mean), energy_text) {
        (Some(mean), energy_text) => {
            // The run summary's mean and p95 are time-weighted; the charts'
            // percentiles are of the samples, so the label says which.
            sentence.push_str(&format!("; {in_window}{gpus} averaged {mean:.0}%"));
            if let Some(p95) = gpu.and_then(|g| g.p95) {
                sentence.push_str(&format!(" (time-weighted p95 {p95:.0}%)"));
            }
            if let Some(energy_text) = energy_text {
                sentence.push_str(&format!(" and used {energy_text}"));
            }
        }
        (None, Some(energy_text)) => {
            sentence.push_str(&format!("; {in_window}{gpus} used {energy_text}"));
        }
        (None, None) if !sampled => {
            if scope.metrics_enabled {
                sentence.push_str(&format!("; {in_window}no telemetry was recorded to assess"));
            } else {
                sentence.push_str(&format!("; {in_window}metrics were off for this run"));
            }
        }
        (None, None) => {
            sentence.push_str(&format!("; {in_window}no GPU telemetry was recorded"));
            if let Some(cpu) = summary
                .and_then(|s| s.cpu_util_pct.as_ref())
                .and_then(|c| c.mean)
            {
                sentence.push_str(&format!(" (CPU averaged {cpu:.0}%)"));
            }
        }
    }

    if !sampled && diagnostics.is_empty() {
        sentence.push('.');
        return sentence;
    }
    let coarse_note = scope
        .sampling_adequacy
        .filter(|sa| sa.tier == SamplingAdequacyTier::Coarse)
        .map(|sa| {
            format!(
                "; coarse sampling (every {}s, {} samples) — short bursts may be missed",
                sa.interval_seconds, sa.sample_count
            )
        });
    if let Some(finding) = diagnostics.first() {
        let evidence: Vec<String> = finding
            .evidence
            .iter()
            .take(2)
            .map(|(label, value)| format!("{label} {value}"))
            .collect();
        sentence.push_str(&format!("; top issue: {}", finding.title));
        if !evidence.is_empty() {
            sentence.push_str(&format!(" ({})", evidence.join(", ")));
        }
    } else if let Some(uptime) = sampling.telemetry_uptime_pct {
        let unobserved_s = summary.map_or(0.0, |s| s.uncovered_seconds);
        let display_uptime = format_uptime_pct_floor(uptime, unobserved_s);
        if energy_evidence == AllocationEvidence::PartialNodeScope {
            if unobserved_s >= 0.5 {
                sentence.push_str(&format!(
                    "; telemetry uptime was {display_uptime:.1}% of node-time (partial node coverage, {} unobserved)",
                    format_duration_short(unobserved_s)
                ));
            } else {
                sentence.push_str(&format!(
                    "; telemetry uptime was {display_uptime:.1}% of node-time (partial node coverage)"
                ));
            }
        } else if energy_evidence == AllocationEvidence::Complete {
            if display_uptime < 100.0 || unobserved_s >= 0.5 {
                let tail_note = if unobserved_s >= 0.5 {
                    format!(
                        " (last {} after sampler stopped)",
                        format_duration_short(unobserved_s)
                    )
                } else {
                    String::new()
                };
                sentence.push_str(&format!(
                    "; measured {display_uptime:.1}% of the run{tail_note}"
                ));
                if let Some(coarse) = coarse_note {
                    sentence.push_str(&coarse);
                }
            } else if let Some(coarse) = coarse_note {
                sentence.push_str(&coarse);
            } else {
                sentence.push_str("; no telemetry anomalies detected");
            }
        } else if display_uptime < 100.0 || unobserved_s > 0.0 {
            let gap_note = if sampling.largest_gap_s > 0.0 {
                format!(
                    "largest gap {}",
                    format_duration_short(sampling.largest_gap_s)
                )
            } else if unobserved_s >= 0.5 {
                format!("{} not measured", format_duration_short(unobserved_s))
            } else {
                "telemetry had gaps".to_string()
            };
            sentence.push_str(&format!(
                "; measured {display_uptime:.1}% of the run ({gap_note}; totals are lower bounds)"
            ));
        } else if let Some(coarse) = coarse_note {
            sentence.push_str(&coarse);
        } else {
            sentence.push_str("; no telemetry anomalies detected");
        }
    } else if let Some(coarse) = coarse_note {
        sentence.push_str(&coarse);
    } else {
        // Samples without coverage records: nothing says how much of the
        // run they cover.
        sentence.push_str("; no telemetry anomalies in the recorded samples");
    }
    sentence.push('.');
    sentence
}
