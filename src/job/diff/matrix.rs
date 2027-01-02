//! N-way comparison matrix builder covering evidence, telemetry metrics, and phase rollups.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::job::measurement::MeasuredRun;
use crate::job::model::SubmissionRecord;
use crate::job::phases::{PhaseTelemetryReport, PhaseTelemetryRow};
use crate::job::scheduler::SchedulerOptions;
use crate::job::status::build_status_snapshot_from_observation;
use crate::job::telemetry::CollectorCoverageSummary;
use crate::job::telemetry_summary::{
    AllocationEvidence, RunTelemetrySummary, allocation_totals_evidence, format_coverage_ratio,
};

use super::sections::{
    RunView, append_redaction_and_script_notes, collect_wrap_confounders, config_rows, host_rows,
    into_matrix_rows, outcome_rows, provenance_rows, resource_rows,
};
use super::{
    DIFF_UPTIME_SPREAD_TOLERANCE, JobDiffSide, JobMatrixCollectorEvidence, JobMatrixReport,
    JobMatrixRow, JobMatrixRun, JobMatrixRunEvidence, JobMatrixRunPhases, MatrixCoverage,
    batch_scheduler_probes, diff_side, measured_coverage, non_comparable_workloads_warning,
    parse_config_snapshot, sampling_comparison_note_for_gpu_runs,
};

/// Start of the comparison note that lists the runs whose telemetry is
/// incomplete; the job ids and the advice follow it.
pub(super) const INCOMPLETE_TELEMETRY_NOTE_START: &str = "incomplete telemetry on job(s) ";
/// Comparison note for runs whose samplers observed different shares of the
/// run. Every surface (plain text, `diff --format json`, the comparison
/// report) names that share "telemetry uptime", as `stats` does.
pub(super) const UNEQUAL_TELEMETRY_NOTE: &str = "unequal telemetry uptime across compared runs";

/// Builds an N-way comparison matrix across several tracked job submissions.
///
/// This is a pure projection over already-persisted records (the same surface
/// the pairwise [`super::build_job_diff_report`] reads) and reuses its
/// field-derivation primitives. Rows are emitted only for fields that differ in
/// at least one run; fields identical across every run are collapsed. Cells are
/// positionally aligned to the returned `runs`.
pub fn build_job_matrix_report(
    records: &[SubmissionRecord],
    options: &SchedulerOptions,
) -> JobMatrixReport {
    build_job_matrix_report_with_archive_mode(records, options, false)
}

/// Builds an N-way comparison matrix across tracked jobs, optionally using
/// read-only `--archive-root` fallback semantics.
pub fn build_job_matrix_report_with_archive_mode(
    records: &[SubmissionRecord],
    options: &SchedulerOptions,
    archive_mode: bool,
) -> JobMatrixReport {
    build_job_matrix_report_with_options(records, options, archive_mode, false)
}

/// Builds an N-way comparison matrix across tracked jobs with optional
/// `--archive-root` replay semantics and `--by-phase` phase-aligned rows.
pub fn build_job_matrix_report_with_options(
    records: &[SubmissionRecord],
    options: &SchedulerOptions,
    archive_mode: bool,
    by_phase: bool,
) -> JobMatrixReport {
    build_job_matrix_and_project(records, options, archive_mode, by_phase, |_, _| ()).0
}

/// Hand off the same observation to a caller that needs additional views
/// such as chart series. Consume each history before loading the next run.
pub(crate) fn build_job_matrix_and_project<T>(
    records: &[SubmissionRecord],
    options: &SchedulerOptions,
    archive_mode: bool,
    by_phase: bool,
    mut project: impl FnMut(&SubmissionRecord, MeasuredRun) -> T,
) -> (JobMatrixReport, Vec<T>) {
    let mut notes = Vec::new();

    // One squeue + (when needed) one sacct across every run instead of a probe
    // pair per record; archive replay never contacts the live scheduler.
    let probes = if archive_mode {
        BTreeMap::new()
    } else {
        batch_scheduler_probes(&records.iter().collect::<Vec<_>>(), options)
    };
    let mut sides = Vec::with_capacity(records.len());
    let mut configs = Vec::with_capacity(records.len());
    let mut summaries = Vec::with_capacity(records.len());
    let mut phase_reports = Vec::with_capacity(records.len());
    let mut coverage = Vec::with_capacity(records.len());
    let mut host_facts = Vec::with_capacity(records.len());
    let mut projections = Vec::with_capacity(records.len());
    for record in records {
        let boundary = archive_mode.then_some(record.submit_dir.as_path());
        let run = MeasuredRun::load(record, archive_mode, boundary, by_phase, None);
        let status_result = build_status_snapshot_from_observation(
            record.clone(),
            options,
            probes.get(&record.job_id).cloned(),
            &run.observation,
            &run.samples,
        );
        let status = match status_result {
            Ok(snapshot) => Some(snapshot),
            Err(err) => {
                notes.push(format!(
                    "status unavailable for job {}: {err}",
                    record.job_id
                ));
                None
            }
        };
        sides.push(diff_side(record, status.as_ref()));
        configs.push(parse_config_snapshot(record, &mut notes));
        summaries.push(run.summary.clone());
        phase_reports.push(run.phases.clone());
        host_facts.push(run.host_facts.clone());
        coverage.push(measured_coverage(&run));
        projections.push(project(record, run));
    }

    let views: Vec<RunView<'_>> = records
        .iter()
        .enumerate()
        .map(|(i, record)| RunView {
            record,
            side: &sides[i],
            config: configs[i].as_ref(),
            host_facts: host_facts[i].as_ref(),
        })
        .collect();
    let record_refs: Vec<&SubmissionRecord> = records.iter().collect();
    let cfg_refs: Vec<Option<&Value>> = configs.iter().map(Option::as_ref).collect();

    let mut rows = Vec::new();
    into_matrix_rows(outcome_rows(&views), &mut rows);
    into_matrix_rows(provenance_rows(&record_refs), &mut rows);
    into_matrix_rows(host_rows(&views, &mut notes), &mut rows);
    let res_section_rows = resource_rows(&cfg_refs);
    let resource_paths: BTreeSet<String> = res_section_rows
        .iter()
        .map(|row| row.path.clone())
        .collect();
    into_matrix_rows(res_section_rows, &mut rows);
    into_matrix_rows(config_rows(&cfg_refs, Some(&resource_paths)), &mut rows);

    let gpu_covers_per_run: Vec<bool> = coverage
        .iter()
        .map(|cov| {
            cov.collectors
                .iter()
                .find(|c| c.collector == "gpu")
                .is_none_or(|c| {
                    c.coverage
                        .supports_allocation_conclusions(cov.expected_nodes)
                })
        })
        .collect();
    let run_totals_evidence: Vec<(AllocationEvidence, AllocationEvidence)> = summaries
        .iter()
        .zip(&gpu_covers_per_run)
        .map(|(summary, &gpu_covers)| allocation_totals_evidence(summary.as_ref(), gpu_covers))
        .collect();
    let evidence = matrix_evidence_rows(
        records,
        &summaries,
        &run_totals_evidence,
        coverage,
        &mut rows,
        &mut notes,
    );
    matrix_metrics_rows(&summaries, &mut rows);
    let mut phase_summaries = Vec::new();
    if by_phase {
        matrix_phase_rows(&phase_reports, &run_totals_evidence, &mut rows);
        for (rec, report) in records.iter().zip(phase_reports) {
            if let Some(phases) = report {
                phase_summaries.push(JobMatrixRunPhases {
                    job_id: rec.job_id.clone(),
                    phases,
                });
            }
        }
    }

    if rows
        .iter()
        .any(|row| row.path == "provenance.git.sha" && row.section == "provenance")
    {
        notes.push("jobs were built from different commits".to_string());
    }
    let wrap_confounders = collect_wrap_confounders(
        rows.iter()
            .filter(|r| r.section == "provenance")
            .map(|r| r.path.as_str()),
        rows.iter()
            .filter(|r| r.section == "config")
            .map(|r| r.path.as_str()),
    );
    if !wrap_confounders.is_empty() {
        notes.push(format!(
            "profiler confounder detected across compared runs ({})",
            wrap_confounders.join(", ")
        ));
    }

    if let Some(warning) = non_comparable_workloads_warning(&cfg_refs) {
        notes.push(warning);
    }

    let has_config_diff = rows.iter().any(|row| row.section == "config");
    let has_resource_diff = rows.iter().any(|row| row.section == "resources");
    let has_fingerprint_diff = rows
        .iter()
        .any(|row| row.section == "config" && row.path.starts_with("redacted_fingerprints."));
    append_redaction_and_script_notes(
        &views,
        has_config_diff,
        has_resource_diff,
        has_fingerprint_diff,
        true,
        &mut notes,
    );

    (
        JobMatrixReport {
            runs: sides.iter().map(matrix_run_from_side).collect(),
            rows,
            phase_summaries,
            notes,
            evidence,
        },
        projections,
    )
}

fn clean_zero(v: f64) -> f64 {
    if v.abs() < 1e-9 { 0.0 } else { v }
}

fn format_evidenced_f64(
    value: Option<f64>,
    evidence: AllocationEvidence,
    decimals: usize,
) -> Option<String> {
    if evidence == AllocationEvidence::PartialNodeScope {
        return None;
    }
    let v = clean_zero(value?);
    let formatted = if decimals >= 4 {
        format!("{v:.4}")
    } else {
        format!("{v:.2}")
    };
    if evidence == AllocationEvidence::LowerBound {
        Some(format!("≥{formatted}"))
    } else {
        Some(formatted)
    }
}

fn phase_cell_evidence(
    run_evidence: AllocationEvidence,
    phase: &PhaseTelemetryRow,
) -> AllocationEvidence {
    if run_evidence == AllocationEvidence::PartialNodeScope {
        return AllocationEvidence::PartialNodeScope;
    }
    if run_evidence == AllocationEvidence::LowerBound
        || phase.degraded_coverage
        || phase.uncovered_seconds > 0.0
        || phase.coverage_ratio.is_some_and(|r| r < 1.0 - 1e-6)
    {
        AllocationEvidence::LowerBound
    } else {
        AllocationEvidence::Complete
    }
}

pub(super) fn matrix_phase_rows(
    phase_reports: &[Option<PhaseTelemetryReport>],
    run_totals_evidence: &[(AllocationEvidence, AllocationEvidence)],
    rows: &mut Vec<JobMatrixRow>,
) {
    fn find_phase<'a>(
        report: &'a Option<PhaseTelemetryReport>,
        name: &str,
    ) -> Option<&'a PhaseTelemetryRow> {
        report
            .as_ref()
            .and_then(|r| r.phases.iter().find(|p| p.name == name))
    }

    let mut phase_names: Vec<String> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for report in phase_reports.iter().flatten() {
        for phase in &report.phases {
            if seen.insert(phase.name.clone()) {
                phase_names.push(phase.name.clone());
            }
        }
    }

    for name in &phase_names {
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.duration_seconds"),
            phase_reports
                .iter()
                .map(|r| {
                    find_phase(r, name).map(|p| format!("{:.2}", clean_zero(p.duration_seconds)))
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.coverage_ratio"),
            phase_reports
                .iter()
                .map(|r| {
                    find_phase(r, name)
                        .and_then(|p| p.coverage_ratio)
                        .map(format_coverage_ratio)
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.gpu_util_mean_pct"),
            phase_reports
                .iter()
                .map(|r| {
                    find_phase(r, name)
                        .and_then(|p| p.gpu_util_pct.as_ref())
                        .and_then(|u| u.mean)
                        .map(|v| format!("{:.2}", clean_zero(v)))
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.declared_idle_gpu_seconds"),
            phase_reports
                .iter()
                .enumerate()
                .map(|(idx, r)| {
                    let idle_ev = run_totals_evidence
                        .get(idx)
                        .map_or(AllocationEvidence::Complete, |&(_, idle)| idle);
                    find_phase(r, name).and_then(|p| {
                        format_evidenced_f64(
                            p.declared_idle_gpu_seconds,
                            phase_cell_evidence(idle_ev, p),
                            2,
                        )
                    })
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.undeclared_idle_gpu_seconds"),
            phase_reports
                .iter()
                .enumerate()
                .map(|(idx, r)| {
                    let idle_ev = run_totals_evidence
                        .get(idx)
                        .map_or(AllocationEvidence::Complete, |&(_, idle)| idle);
                    find_phase(r, name).and_then(|p| {
                        format_evidenced_f64(
                            p.undeclared_idle_gpu_seconds,
                            phase_cell_evidence(idle_ev, p),
                            2,
                        )
                    })
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "phases",
            &format!("phases.{name}.gpu_energy_wh"),
            phase_reports
                .iter()
                .enumerate()
                .map(|(idx, r)| {
                    let energy_ev = run_totals_evidence
                        .get(idx)
                        .map_or(AllocationEvidence::Complete, |&(energy, _)| energy);
                    find_phase(r, name).and_then(|p| {
                        format_evidenced_f64(p.gpu_energy_wh, phase_cell_evidence(energy_ev, p), 4)
                    })
                })
                .collect(),
        );
    }
}

fn matrix_run_from_side(side: &JobDiffSide) -> JobMatrixRun {
    JobMatrixRun {
        job_id: side.job_id.clone(),
        submitted_at: side.submitted_at,
        compose_file: side.compose_file.clone(),
        backend: side.backend,
        kind: side.kind,
        scheduler_state: side.scheduler_state.clone(),
        scheduler_failed: side.scheduler_failed,
    }
}

fn push_matrix_row_if_any_present(
    rows: &mut Vec<JobMatrixRow>,
    section: &str,
    path: &str,
    values: Vec<Option<String>>,
) {
    if values.iter().all(Option::is_none) {
        return;
    }
    rows.push(JobMatrixRow {
        section: section.to_string(),
        path: path.to_string(),
        values,
    });
}

/// Appends the `evidence` rows and their notes, and returns the numbers the
/// rows are formatted from, one entry per record.
fn matrix_evidence_rows(
    records: &[SubmissionRecord],
    summaries: &[Option<RunTelemetrySummary>],
    run_totals_evidence: &[(AllocationEvidence, AllocationEvidence)],
    loaded: Vec<MatrixCoverage>,
    rows: &mut Vec<JobMatrixRow>,
    notes: &mut Vec<String>,
) -> Vec<JobMatrixRunEvidence> {
    let evidence: Vec<JobMatrixRunEvidence> = loaded
        .iter()
        .zip(summaries)
        .enumerate()
        .map(|(idx, (cov, summary))| {
            let summary = summary.as_ref();
            let (gpu_energy_evidence, idle_gpu_evidence) =
                match (summary, run_totals_evidence.get(idx)) {
                    (Some(_), Some(&(energy_ev, idle_ev))) => (Some(energy_ev), Some(idle_ev)),
                    _ => (None, None),
                };
            JobMatrixRunEvidence {
                telemetry_uptime_ratio: summary.and_then(|m| m.coverage_ratio),
                wall_seconds: summary.and_then(|m| m.wall_seconds),
                sampler_interval_seconds: cov.interval_seconds,
                sample_count: cov.sample_count,
                // An absent tail means "no tail" only when the summary knew the
                // job end and the last sample; otherwise it stays unknown, which
                // the comparison's tolerance rules never accept.
                unobserved_tail_seconds: summary.and_then(|m| {
                    m.unobserved_tail_seconds
                        .or(m.unobserved_tail_known.then_some(0))
                }),
                parsed_jsonl_lines: summary.map(|m| m.parsed_jsonl_lines as u64),
                skipped_jsonl_lines: summary.map(|m| m.skipped_jsonl_lines as u64),
                collectors: cov
                    .collectors
                    .iter()
                    .map(|c| JobMatrixCollectorEvidence {
                        collector: c.collector.clone(),
                        scope: c.coverage.scope.as_str().to_string(),
                        expected_nodes: c.coverage.expected_nodes.max(cov.expected_nodes).max(1),
                        observed_nodes: c.coverage.observed_nodes,
                        degraded: c.coverage.degraded,
                        degraded_ticks: c.coverage.degraded_ticks,
                    })
                    .collect(),
                gpu_energy_evidence,
                idle_gpu_evidence,
            }
        })
        .collect();
    let coverages: Vec<(Vec<CollectorCoverageSummary>, u32)> = loaded
        .into_iter()
        .map(|cov| (cov.collectors, cov.expected_nodes))
        .collect();
    let has_any_summary = summaries.iter().any(Option::is_some);
    let has_any_coverage = coverages.iter().any(|(list, _)| !list.is_empty());
    if !has_any_summary && !has_any_coverage {
        return evidence;
    }

    let coverage_ratios: Vec<Option<String>> = summaries
        .iter()
        .map(|s| {
            s.as_ref()
                .and_then(|m| m.coverage_ratio)
                .map(format_coverage_ratio)
        })
        .collect();
    push_matrix_row_if_any_present(rows, "evidence", "coverage_ratio", coverage_ratios);

    push_matrix_row_if_any_present(
        rows,
        "evidence",
        "attempt_scope",
        summaries
            .iter()
            .map(|s| s.as_ref().and_then(|m| m.attempt_scope.clone()))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "evidence",
        "unobserved_tail_s",
        summaries
            .iter()
            .map(|s| {
                s.as_ref()
                    .and_then(|m| m.unobserved_tail_seconds.filter(|&v| v > 0))
                    .map(|v| v.to_string())
            })
            .collect(),
    );
    if summaries
        .iter()
        .any(|s| s.as_ref().is_some_and(|m| m.skipped_jsonl_lines > 0))
    {
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            "skipped_jsonl_lines",
            summaries
                .iter()
                .map(|s| s.as_ref().map(|m| m.skipped_jsonl_lines.to_string()))
                .collect(),
        );
    }

    let collector_names: BTreeSet<String> = coverages
        .iter()
        .flat_map(|(list, _)| list.iter().map(|c| c.collector.clone()))
        .collect();
    for collector in collector_names {
        let per_run: Vec<_> = coverages
            .iter()
            .map(|(list, expected)| {
                list.iter()
                    .find(|c| c.collector == collector)
                    .map(|c| (&c.coverage, *expected))
            })
            .collect();
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.scope"),
            per_run
                .iter()
                .map(|entry| entry.map(|(c, _)| c.scope.as_str().to_string()))
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.nodes"),
            per_run
                .iter()
                .map(|entry| {
                    entry.map(|(c, _)| format!("{}/{}", c.observed_nodes, c.expected_nodes.max(1)))
                })
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.degraded"),
            per_run
                .iter()
                .map(|entry| entry.map(|(c, _)| c.degraded.to_string()))
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.degraded_ticks"),
            per_run
                .iter()
                .map(|entry| entry.map(|(c, _)| c.degraded_ticks.unwrap_or(0).to_string()))
                .collect(),
        );
        push_matrix_row_if_any_present(
            rows,
            "evidence",
            &format!("{collector}.supports_allocation_conclusions"),
            per_run
                .iter()
                .map(|entry| {
                    entry.map(|(c, expected)| {
                        c.supports_allocation_conclusions(expected).to_string()
                    })
                })
                .collect(),
        );
    }

    // Align incomplete-telemetry and unequal-uptime alarm notes with
    // `allocation_totals_evidence` and the documented 5-pp uptime tolerance.
    let mut incomplete_jobs = Vec::new();
    for (idx, record) in records.iter().enumerate() {
        let gpu_covers_allocation = coverages
            .get(idx)
            .and_then(|(list, expected)| {
                list.iter()
                    .find(|c| c.collector == "gpu")
                    .map(|c| c.coverage.supports_allocation_conclusions(*expected))
            })
            .unwrap_or(true);
        let summary = summaries.get(idx).and_then(Option::as_ref);
        let (energy_ev, idle_ev) = allocation_totals_evidence(summary, gpu_covers_allocation);
        let evidence_incomplete = summary.is_some()
            && (energy_ev != AllocationEvidence::Complete
                || idle_ev != AllocationEvidence::Complete);
        let collector_degraded = coverages
            .get(idx)
            .is_some_and(|(list, _)| list.iter().any(|c| c.coverage.degraded));
        if evidence_incomplete || collector_degraded {
            incomplete_jobs.push(record.job_id.as_str());
        }
    }
    if !incomplete_jobs.is_empty() {
        notes.push(format!(
            "{INCOMPLETE_TELEMETRY_NOTE_START}{}; treat integrated metrics on degraded runs as lower bounds",
            incomplete_jobs.join(", ")
        ));
    }
    let numeric_ratios: Vec<Option<f64>> = summaries
        .iter()
        .map(|s| s.as_ref().and_then(|m| m.coverage_ratio))
        .collect();
    let present_ratios: Vec<f64> = numeric_ratios.iter().flatten().copied().collect();
    if !present_ratios.is_empty() {
        let missing_on_some = present_ratios.len() < numeric_ratios.len();
        let (min_r, max_r) = present_ratios
            .iter()
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), &v| {
                (lo.min(v), hi.max(v))
            });
        let exceeds_tolerance = (max_r - min_r) > DIFF_UPTIME_SPREAD_TOLERANCE + f64::EPSILON;
        if missing_on_some || exceeds_tolerance {
            notes.push(UNEQUAL_TELEMETRY_NOTE.to_string());
        }
    }
    if let Some(msg) = sampling_comparison_note_for_gpu_runs(
        summaries.iter().zip(evidence.iter()).map(|(summary, ev)| {
            (
                summary.as_ref(),
                ev.sample_count,
                ev.sampler_interval_seconds,
                ev.wall_seconds,
            )
        }),
    ) {
        notes.push(msg);
    }
    evidence
}

pub(super) fn matrix_metrics_rows(
    summaries: &[Option<RunTelemetrySummary>],
    rows: &mut Vec<JobMatrixRow>,
) {
    if summaries.iter().all(Option::is_none) {
        return;
    }
    let fmt_u64 = |opt: Option<u64>| opt.map(|v| v.to_string());
    let fmt_f64 = |opt: Option<f64>| opt.map(|v| format!("{:.2}", clean_zero(v)));
    let fmt_f64_4 = |opt: Option<f64>| opt.map(|v| format!("{:.4}", clean_zero(v)));

    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "queue_wait_s",
        summaries
            .iter()
            .map(|s| fmt_u64(s.as_ref().and_then(|m| m.queue_wait_seconds)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "time_to_ready_s",
        summaries
            .iter()
            .map(|s| fmt_u64(s.as_ref().and_then(|m| m.time_to_ready_seconds)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "wall_s",
        summaries
            .iter()
            .map(|s| fmt_u64(s.as_ref().and_then(|m| m.wall_seconds)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "gpu_util_mean_pct",
        summaries
            .iter()
            .map(|s| {
                fmt_f64(
                    s.as_ref()
                        .and_then(|m| m.gpu_util_pct.as_ref())
                        .and_then(|g| g.mean),
                )
            })
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "gpu_mem_peak_mib",
        summaries
            .iter()
            .map(|s| fmt_u64(s.as_ref().and_then(|m| m.peak_gpu_memory_mib)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "idle_gpu_s",
        summaries
            .iter()
            .map(|s| fmt_f64(s.as_ref().and_then(|m| m.idle_gpu_seconds)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "observed_s",
        summaries
            .iter()
            .map(|s| {
                s.as_ref().and_then(|m| {
                    (m.observed_seconds > 0.0 || m.uncovered_seconds > 0.0)
                        .then(|| format!("{:.2}", clean_zero(m.observed_seconds)))
                })
            })
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "uncovered_s",
        summaries
            .iter()
            .map(|s| {
                s.as_ref().and_then(|m| {
                    (m.observed_seconds > 0.0 || m.uncovered_seconds > 0.0)
                        .then(|| format!("{:.2}", clean_zero(m.uncovered_seconds)))
                })
            })
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "gpu_energy_j",
        summaries
            .iter()
            .map(|s| fmt_f64(s.as_ref().and_then(|m| m.gpu_energy_joules)))
            .collect(),
    );
    push_matrix_row_if_any_present(
        rows,
        "metrics",
        "gpu_energy_wh",
        summaries
            .iter()
            .map(|s| fmt_f64_4(s.as_ref().and_then(|m| m.gpu_energy_wh)))
            .collect(),
    );
}
