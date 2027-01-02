//! Report layout for the offline HTML report and the shared Rust SVG writer:
//! phase bands, service lanes, log excerpts, percentiles, the device heatmap,
//! the files inventory, the verdict sentence, digests, and annotations, all
//! laid out over the run telemetry derived by `insight::run_telemetry`.

mod dataset;
mod heatmap;
mod integrator;
mod logs;
mod model;
mod redact;
mod verdict;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use anyhow::Result;

pub(crate) use crate::domain::format_energy_wh;
pub(crate) use crate::insight::run_telemetry::TotalsEvidence;
use crate::insight::run_telemetry::{
    LoadedRunTelemetry, RequestedVsUsedOptions, derive_requested_vs_used,
    run_telemetry_from_measurement,
};
use crate::insight::service_graph::{ServiceGraph, build_service_graph_bounded};
use crate::job::{
    DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, MeasuredRun, SubmissionRecord, load_annotations_jsonl,
    load_app_metrics_for_record, load_submission_record_from_archive_root,
    metrics_dir_for_record_bounded, runtime_job_root_for_record,
    verify_annotation_numbers_by_reference,
};
use crate::output::contract::{SamplingAdequacyOutput, StatsOutput};
use crate::tracked_paths;

pub(super) use self::dataset::ReportDataset;
#[cfg(test)]
pub(super) use self::dataset::{DATASET_TRAVERSALS, RUN_MODELS};
use self::dataset::{build_report_files_inventory, relabel_archive_root_paths};
use self::heatmap::{build_device_heatmap, mark_mig_boards};
use self::integrator::{
    build_cpu_telemetry_gaps, build_integrator_input, build_partial_telemetry_spans,
    build_phase_bands, build_service_lanes, populate_integrator_context, prebucket_report_ticks,
};
pub(crate) use self::integrator::{merge_coverage_windows, merge_outage_windows};
use self::logs::{build_log_excerpts, build_log_findings, confined_dir, confined_file};
pub(super) use self::model::SingleRunDetail;
pub(crate) use self::model::{
    ARCHIVE_ROOT_PLACEHOLDER, IntegratorInput, ReportChainOfCustody, ReportPhaseBand,
    ReportServiceLane, ReportSource, ServiceLaneStatus, SingleRunReportModel,
    VerifiedAnnotationView, WINDOW_LABEL_SEPARATOR, format_duration_short, replay_archive_label,
};
use self::model::{
    MAX_EMBEDDED_INTEGRATOR_COVERAGE_EVENTS, MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES,
    REPORT_MAX_PRESENTATION_TICKS,
};
#[cfg(test)]
pub(crate) use self::model::{PartialTelemetrySpan, ReportServiceCustody};
use self::redact::{collect_raw_hosts_and_uuids_from_samples, redact_live_single_run_model};
use self::verdict::{
    VerdictScope, WindowView, build_chain_of_custody, build_verdict_sentence, report_display_name,
    report_wall_seconds,
};
pub(crate) use self::verdict::{
    major_gpu_waste_reason, run_health_for_model, run_time_label, run_time_window,
    sampling_adequacy_for_model, snapshot_metrics_enabled, totals_evidence,
};

/// Loads a [`SingleRunReportModel`] strictly read-only from `archive_root`,
/// optionally loading and Numbers-by-Reference-verifying non-authoritative
/// `annotations.jsonl` entries when `include_annotations` is `true`.
pub(crate) fn load_single_run_model_from_archive_with_options(
    archive_root: &Path,
    job_id: Option<&str>,
    archive_label: &str,
    include_annotations: bool,
) -> Result<SingleRunReportModel> {
    load_single_run_model_from_archive_with_options_in_window(
        archive_root,
        job_id,
        archive_label,
        include_annotations,
        None,
    )
}

/// Loads a [`SingleRunReportModel`] strictly read-only from `archive_root`,
/// optionally clipped to an explicit `[start_unix, end_unix]` analysis window.
pub(crate) fn load_single_run_model_from_archive_with_options_in_window(
    archive_root: &Path,
    job_id: Option<&str>,
    archive_label: &str,
    include_annotations: bool,
    window: Option<(u64, u64)>,
) -> Result<SingleRunReportModel> {
    let record = load_submission_record_from_archive_root(archive_root, job_id)?;
    load_single_run_model_for_record_with_options(
        archive_root,
        &record,
        ReportSource::from_archive_label(archive_label),
        include_annotations,
        window,
    )
}

/// Loads a publish-safe [`SingleRunReportModel`] directly from a live tracked
/// job without staging a temporary bundle export. All sensitive
/// hostnames, GPU UUIDs, paths, site identifiers, and secret values are
/// pseudonymized/scrubbed deterministically in memory.
pub(super) fn load_single_run_model_live_in_window(
    record: &SubmissionRecord,
    known_secrets: &BTreeSet<String>,
    include_annotations: bool,
    window: Option<(u64, u64)>,
) -> Result<SingleRunReportModel> {
    let dataset = ReportDataset::load_live_job(record)?;
    let measurement = MeasuredRun::load(record, true, None, true, window);
    let (extra_hosts, extra_gpu_uuids) =
        collect_raw_hosts_and_uuids_from_samples(&measurement.samples);
    let mut model = single_run_from_measurement(
        &dataset,
        record,
        measurement,
        SingleRunDetail::Full {
            include_annotations,
        },
    )?;
    redact_live_single_run_model(
        &mut model,
        record,
        known_secrets,
        &extra_hosts,
        &extra_gpu_uuids,
    );
    Ok(model)
}

pub(super) fn load_single_run_model_for_record_with_options(
    archive_root: &Path,
    record: &SubmissionRecord,
    source: ReportSource<'_>,
    include_annotations: bool,
    window: Option<(u64, u64)>,
) -> Result<SingleRunReportModel> {
    let dataset = ReportDataset::load(archive_root, source)?;
    let measurement = MeasuredRun::load(record, true, Some(&dataset.canonical_root), true, window);
    single_run_from_measurement(
        &dataset,
        record,
        measurement,
        SingleRunDetail::Full {
            include_annotations,
        },
    )
}

pub(super) fn single_run_from_measurement(
    dataset: &ReportDataset<'_>,
    record: &SubmissionRecord,
    measurement: MeasuredRun,
    detail: SingleRunDetail,
) -> Result<SingleRunReportModel> {
    let full_detail = matches!(detail, SingleRunDetail::Full { .. });
    let include_annotations = matches!(
        detail,
        SingleRunDetail::Full {
            include_annotations: true
        }
    );
    #[cfg(test)]
    RUN_MODELS.set(RUN_MODELS.get() + 1);
    let canonical_root = dataset.canonical_root.as_path();
    let source = dataset.source;
    let live = source.is_live();
    let window = measurement.window;
    let loaded: LoadedRunTelemetry = run_telemetry_from_measurement(record, measurement)?;
    let slurm_path = tracked_paths::MetricsFile::Slurm.path_in(&metrics_dir_for_record_bounded(
        record,
        (!live).then_some(canonical_root),
    ));
    let slurm_is_symlink =
        fs::symlink_metadata(&slurm_path).is_ok_and(|meta| meta.file_type().is_symlink());
    let preloaded_requested_vs_used =
        (!slurm_is_symlink).then(|| loaded.requested_vs_used(full_detail, window));
    let waste_reason = major_gpu_waste_reason(&loaded.telemetry.findings);
    let run_health = loaded.run_health(waste_reason);
    let sampling_adequacy = loaded.sampling_adequacy();
    let metrics_enabled = snapshot_metrics_enabled(&loaded.snapshot);
    let cpu_only_job = loaded.cpu_only_job;
    let requested_cpus = loaded.cpu_breakdown.requested_cpus;
    let mut snapshot = loaded.snapshot;
    let coverage_events = &loaded.display.coverage_events;
    let events = loaded.events;
    let runtime_state = loaded.runtime_state;
    let t0_unix = loaded.t0_unix;
    let t_end_unix = loaded.t_end_unix;
    let run_span_unix = loaded.run_span_unix;
    let execution_span = loaded.execution_span;
    let interval_seconds = loaded.interval_seconds;
    let sampler_interval_seconds = loaded.sampler_interval_seconds;
    let expected_nodes_u32 = loaded.expected_nodes;
    let phase_intervals = loaded.phase_intervals;
    let telemetry = loaded.telemetry;
    let expected_nodes = expected_nodes_u32 as usize;
    let supports_allocation_conclusions = snapshot
        .sampler
        .as_ref()
        .map(|s| {
            crate::job::collector_coverage_summaries(&s.collectors, expected_nodes_u32)
                .iter()
                .filter(|c| c.collector == "gpu")
                .all(|c| {
                    c.coverage
                        .supports_allocation_conclusions(expected_nodes_u32)
                })
        })
        .unwrap_or(true);

    let totals_evidence =
        totals_evidence(snapshot.summary.as_ref(), supports_allocation_conclusions);
    // Keep samples on both sides of clipped intervals for the browser's
    // boundary integration and self-check, including legacy CPU histories.
    // Huge multi-day runs omit raw integrator samples to keep HTML compact.
    let integrator = if full_detail {
        let full = loaded.full_samples.as_ref().unwrap_or(&loaded.display);
        if full.gpu_rows.len() <= MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES
            && full.coverage_events.len() <= MAX_EMBEDDED_INTEGRATOR_COVERAGE_EVENTS
        {
            let mut integrator = build_integrator_input(
                &full.gpu_rows,
                &full.coverage_events,
                t0_unix,
                sampler_interval_seconds,
            );
            populate_integrator_context(&mut integrator, full, loaded.execution_span, t0_unix);
            integrator
        } else {
            IntegratorInput::default()
        }
    } else {
        IntegratorInput::default()
    };
    let partial_telemetry =
        build_partial_telemetry_spans(&telemetry.coverage_windows, coverage_events);
    let cpu_telemetry_gaps = build_cpu_telemetry_gaps(
        &telemetry.cpu_coverage_windows,
        coverage_events,
        &telemetry.ticks,
        telemetry.pattern_interval_seconds,
    );
    let (ticks, prebucketed) = if telemetry.ticks.len() > REPORT_MAX_PRESENTATION_TICKS {
        (
            prebucket_report_ticks(
                telemetry.ticks,
                &telemetry.coverage_windows,
                REPORT_MAX_PRESENTATION_TICKS,
            ),
            true,
        )
    } else {
        (telemetry.ticks, telemetry.prebucketed)
    };
    let phase_bands = build_phase_bands(&snapshot, &phase_intervals, t0_unix, t_end_unix);
    let service_lanes = build_service_lanes(runtime_state.as_ref(), t0_unix, t_end_unix);
    let log_excerpts = if full_detail {
        build_log_excerpts(
            record,
            runtime_state.as_ref(),
            canonical_root,
            live,
            &events,
        )
    } else {
        Vec::new()
    };
    let log_findings = if full_detail {
        build_log_findings(record, canonical_root, live)
    } else {
        Vec::new()
    };

    let mut known_services: BTreeSet<String> = service_lanes
        .iter()
        .map(|lane| lane.service.clone())
        .collect();
    known_services.extend(record.service_logs.keys().cloned());
    let known_services: Vec<String> = known_services.into_iter().collect();
    let built_graph =
        build_service_graph_bounded(record, &known_services, (!live).then_some(canonical_root));
    let display_name = report_display_name(&built_graph, record);
    let service_graph = if full_detail {
        built_graph
    } else {
        ServiceGraph::default()
    };
    let wall_seconds = report_wall_seconds(&snapshot, t0_unix, t_end_unix);
    let run_time = run_time_window(runtime_state.as_ref(), wall_seconds, t0_unix, t_end_unix);
    // A window narrows the numbers, never what the job was: its own start,
    // end and wall time stay as they were recorded.
    let job_ended = runtime_state.as_ref().is_some_and(|state| {
        state.job_finished_at.is_some()
            || (!state.services.is_empty()
                && state
                    .services
                    .iter()
                    .all(|service| service.finished_at.is_some()))
    });
    let window_view = window.map(|_| WindowView {
        run_start_unix: run_span_unix.0,
        start_unix: t0_unix,
        end_unix: t_end_unix,
        run_span_s: run_span_unix.1.saturating_sub(run_span_unix.0) as f64,
    });
    let job_span = execution_span.filter(|(start, end)| job_ended && end > start);
    let job_wall_seconds = window
        .and(job_span)
        .map(|(start, end)| end.saturating_sub(start) as f64);
    let device_heatmap = if full_detail {
        let mut device_heatmap = build_device_heatmap(
            &telemetry.device_series,
            &telemetry.device_active_means,
            &telemetry.coverage_windows,
            t0_unix,
            t_end_unix,
            interval_seconds,
            &telemetry.findings,
        );
        mark_mig_boards(
            &mut device_heatmap,
            &telemetry.device_series,
            &telemetry.mig_boards,
        );
        device_heatmap
    } else {
        Vec::new()
    };
    // `shell` joins a running service, so it is only offered while the job runs.
    let shell_service = (!snapshot.scheduler.terminal)
        .then(|| known_services.first().map(String::as_str))
        .flatten();
    let files_inventory = build_report_files_inventory(record, dataset, shell_service, window);
    let verdict_sentence = build_verdict_sentence(
        &snapshot,
        VerdictScope {
            wall_seconds: if window.is_some() {
                job_wall_seconds
            } else {
                wall_seconds
            },
            window: window_view.as_ref(),
            lanes: &service_lanes,
            metrics_enabled,
            sampling_adequacy: Some(&sampling_adequacy),
        },
        &telemetry.sampling,
        &telemetry.findings,
        totals_evidence.gpu_energy,
    );
    let diagnostics = if full_detail {
        telemetry.findings
    } else {
        Vec::new()
    };

    let requested_vs_used = if let Some(summary) = preloaded_requested_vs_used {
        summary
    } else {
        // Reject symlinked `slurm.jsonl` in both live and archive report modes:
        // strip symlink-sourced step rows before delegating to the canonical
        // bounded symlink-safe Layer-3 derivation.
        snapshot.steps.clear();
        if let Some(sampler) = snapshot.sampler.as_mut() {
            sampler.slurm = None;
        }
        derive_requested_vs_used(
            &snapshot,
            &RequestedVsUsedOptions {
                gpu_covers_allocation: supports_allocation_conclusions,
                cpu_only_job,
                expected_nodes: Some(expected_nodes_u32),
                archive_boundary: (!live).then_some(canonical_root),
                window,
                scan_slurm_jsonl: full_detail,
                preloaded_slurm_peak: None,
            },
        )
    };
    let requested_walltime_s = requested_vs_used.requested_walltime_seconds;
    let requested_memory_mib = requested_vs_used.requested_memory_mib;
    let peak_rss_mib = requested_vs_used.peak_rss_mib;

    let dataset_sha256 = dataset.dataset_sha256.clone();
    let bundle_sha256sums_digest = dataset.bundle_sha256sums_digest.clone();
    relabel_archive_root_paths(&mut snapshot, &dataset.read_roots());

    let job_id = record.job_id.clone();
    let stats_sampling_adequacy = snapshot
        .summary
        .is_some()
        .then(|| SamplingAdequacyOutput::from(&sampling_adequacy));
    let stats_output = StatsOutput::new(snapshot).with_sampling_adequacy(stats_sampling_adequacy);
    let annotations = if include_annotations {
        let facts_json = serde_json::to_value(&stats_output).ok();
        let ann_resolved = if live {
            let live_job_dir = runtime_job_root_for_record(record);
            let ann_path = live_job_dir.join(tracked_paths::ANNOTATIONS_FILE_NAME);
            fs::canonicalize(&live_job_dir)
                .ok()
                .filter(|dir| dir.is_dir())
                .and_then(|dir| confined_file(&ann_path, &dir))
        } else {
            let ann_path = canonical_root
                .join(tracked_paths::METADATA_DIR_NAME)
                .join(&job_id)
                .join(tracked_paths::ANNOTATIONS_FILE_NAME);
            ann_path
                .parent()
                .and_then(|job_dir| confined_dir(job_dir, canonical_root))
                .and_then(|job_dir| confined_file(&ann_path, &job_dir))
        };
        let (records, _) = ann_resolved
            .and_then(|path| load_annotations_jsonl(&path).ok())
            .unwrap_or_default();
        records
            .into_iter()
            .map(|rec| {
                let verification =
                    verify_annotation_numbers_by_reference(&rec, facts_json.as_ref());
                VerifiedAnnotationView {
                    record: rec,
                    verification,
                }
            })
            .collect()
    } else {
        Vec::new()
    };

    let app_metrics = load_app_metrics_for_record(
        record,
        t0_unix,
        (t_end_unix.saturating_sub(t0_unix)) as f64,
        window,
        (!live).then_some(canonical_root),
    );

    let time_label = match &window_view {
        Some(view) => {
            let (job_start, job_end) = job_span.unwrap_or(run_span_unix);
            format!(
                "{}{WINDOW_LABEL_SEPARATOR}{}",
                run_time_label(job_start, job_end),
                view.label()
            )
        }
        None => run_time_label(run_time.start_unix, run_time.end_unix),
    };

    let chain_of_custody = build_chain_of_custody(record);
    let coverage_windows = merge_coverage_windows(telemetry.coverage_windows);

    let mut model = SingleRunReportModel {
        job_id,
        display_name,
        verdict_sentence,
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        archive_label: source.archive_label().to_string(),
        live,
        compose_file_name: record
            .compose_file
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty())
            .map(str::to_string),
        dataset_sha256,
        bundle_sha256sums_digest,
        t0_unix,
        t_end_unix,
        analysis_window_unix: window,
        run_span_unix: window.map(|_| run_span_unix),
        job_wall_seconds,
        run_time_label: time_label,
        run_time_basis: run_time.basis,
        interval_seconds,
        expected_nodes,
        supports_allocation_conclusions,
        totals_evidence,
        idle_threshold_pct: DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        prebucketed,
        raw_tick_count: telemetry.raw_tick_count,
        wall_seconds,
        sampling: telemetry.sampling,
        percentiles: telemetry.percentiles,
        service_graph,
        device_heatmap,
        diagnostics,
        files_inventory,
        stats_output,
        ticks,
        integrator,
        coverage_windows,
        partial_telemetry,
        cpu_telemetry_gaps,
        phase_bands,
        service_lanes,
        events,
        log_excerpts,
        log_findings,
        annotations,
        app_metrics,
        chain_of_custody,
        run_health,
        sampling_adequacy,
        metrics_enabled,
        cpu_only_job,
        requested_cpus,
        requested_walltime_s,
        requested_memory_mib,
        peak_rss_mib,
        embedded_in_bundle: false,
    };
    if full_detail {
        model.run_health = run_health_for_model(&model);
    }
    Ok(model)
}

#[cfg(test)]
mod tests;
