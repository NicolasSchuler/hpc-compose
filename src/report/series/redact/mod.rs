//! Exhaustive in-memory redaction for live-rendered single-run reports.
//!
//! Every report struct and nested job/insight struct is unpacked via
//! exhaustive struct destructuring (zero `..` wildcards) so adding any future
//! field fails compilation until it is explicitly scrubbed, pseudonymized, or
//! acknowledged as non-sensitive.

mod context;
mod identities;
mod records;
mod report_items;
mod telemetry;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use crate::job::{StatsSnapshot, SubmissionRecord};
use crate::output::contract::{SamplingAdequacyOutput, StatsOutput};
use crate::redaction::{PublishRedactor, REDACTED_PATH_PLACEHOLDER, extract_command_secret_values};
use crate::tracked_paths;

pub(super) use self::context::collect_raw_hosts_and_uuids_from_samples;
#[cfg(test)]
pub(super) use self::context::scrub_json_value_strings;
use self::context::{RedactCtx, register_record_path_roots};
use self::identities::collect_and_reserve_identities;
use self::records::{
    redact_first_failure, redact_scheduler_status, redact_submission_record,
    redact_watchdog_snapshot,
};
use self::report_items::{
    redact_app_metric_series, redact_chain_of_custody, redact_coverage_window,
    redact_device_heatmap_row, redact_files_inventory, redact_integrator_input, redact_job_event,
    redact_log_excerpt, redact_log_findings, redact_pattern_finding, redact_report_phase_band,
    redact_report_service_lane, redact_run_health, redact_sampling_adequacy, redact_service_graph,
    redact_verified_annotation,
};
use self::telemetry::{
    redact_accounting_snapshot, redact_host_facts, redact_phase_telemetry_report,
    redact_run_telemetry_summary, redact_sampler_snapshot, redact_step_stats,
};
use super::model::{ARCHIVE_ROOT_PLACEHOLDER, SingleRunReportModel};

/// Redacts all sensitive hostnames, GPU/MIG UUIDs, paths, site identifiers,
/// and secret values directly on an in-memory live [`SingleRunReportModel`],
/// avoiding ephemeral bundle export and full-log rewriting.
pub(in super::super) fn redact_live_single_run_model(
    model: &mut SingleRunReportModel,
    record: &SubmissionRecord,
    known_secrets: &BTreeSet<String>,
    extra_hosts: &BTreeSet<String>,
    extra_gpu_uuids: &BTreeSet<String>,
) {
    let mut secrets = known_secrets.clone();
    if let Some(argv) = record.command_override.as_deref() {
        secrets.extend(extract_command_secret_values(argv));
    }

    let mut redactor = PublishRedactor::new();
    register_record_path_roots(&mut redactor, record);

    // Pass 1: Collect and reserve every raw hostname, GPU UUID, and site
    // identifier so no handed-out alias ever collides with a raw name.
    let (raw_hosts, raw_gpu_uuids) = collect_and_reserve_identities(
        model,
        record,
        extra_hosts,
        extra_gpu_uuids,
        &mut redactor,
        &mut secrets,
    );

    // Pass 2: Exhaustively walk and redact every field of the report model.
    let mut ctx = RedactCtx {
        redactor: &mut redactor,
        secrets: &secrets,
    };
    redact_model_fields(model, record, &raw_hosts, &raw_gpu_uuids, &mut ctx);
}

fn redact_model_fields(
    model: &mut SingleRunReportModel,
    record: &SubmissionRecord,
    raw_hosts: &BTreeSet<String>,
    raw_gpu_uuids: &BTreeSet<String>,
    ctx: &mut RedactCtx<'_>,
) {
    let SingleRunReportModel {
        job_id: _,
        display_name,
        verdict_sentence,
        tool_version: _,
        archive_label: _,
        live: _,
        compose_file_name,
        dataset_sha256: _,
        bundle_sha256sums_digest: _,
        t0_unix: _,
        t_end_unix: _,
        analysis_window_unix: _,
        run_span_unix: _,
        job_wall_seconds: _,
        run_time_label: _,
        run_time_basis: _,
        interval_seconds: _,
        expected_nodes: _,
        supports_allocation_conclusions: _,
        totals_evidence: _,
        idle_threshold_pct: _,
        prebucketed: _,
        raw_tick_count: _,
        wall_seconds: _,
        sampling: _,
        percentiles: _,
        service_graph,
        device_heatmap,
        diagnostics,
        files_inventory,
        stats_output,
        ticks: _,
        integrator,
        coverage_windows,
        partial_telemetry: _,
        cpu_telemetry_gaps: _,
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
        metrics_enabled: _,
        cpu_only_job: _,
        requested_cpus: _,
        requested_walltime_s: _,
        requested_memory_mib: _,
        peak_rss_mib: _,
        embedded_in_bundle: _,
    } = model;

    redact_stats_output(stats_output, record, ctx);
    ctx.scrub(display_name);
    ctx.scrub(verdict_sentence);
    ctx.scrub_opt(compose_file_name);
    if let Some(custody) = chain_of_custody.as_mut() {
        redact_chain_of_custody(custody, ctx);
    }
    for row in device_heatmap.iter_mut() {
        redact_device_heatmap_row(row, ctx);
    }
    for finding in diagnostics.iter_mut() {
        redact_pattern_finding(finding, ctx);
    }
    redact_integrator_input(integrator, raw_hosts, raw_gpu_uuids, ctx);
    for cw in coverage_windows.iter_mut() {
        redact_coverage_window(cw, ctx);
    }
    for band in phase_bands.iter_mut() {
        redact_report_phase_band(band, ctx);
    }
    for lane in service_lanes.iter_mut() {
        redact_report_service_lane(lane, ctx);
    }
    for ev in events.iter_mut() {
        redact_job_event(ev, ctx);
    }
    for excerpt in log_excerpts.iter_mut() {
        redact_log_excerpt(excerpt, ctx);
    }
    for finding in log_findings.iter_mut() {
        redact_log_findings(finding, ctx);
    }
    for ann in annotations.iter_mut() {
        redact_verified_annotation(ann, ctx);
    }
    redact_run_health(run_health, ctx);
    redact_sampling_adequacy(sampling_adequacy, ctx);
    for series in app_metrics.iter_mut() {
        redact_app_metric_series(series, ctx);
    }
    redact_service_graph(service_graph, ctx);
    redact_files_inventory(files_inventory, ctx);
}

fn redact_stats_output(
    output: &mut StatsOutput,
    record: &SubmissionRecord,
    ctx: &mut RedactCtx<'_>,
) {
    let StatsOutput {
        schema_version: _,
        inner,
        sampling_adequacy,
    } = output;
    redact_stats_snapshot(inner, record, ctx);
    if let Some(sa) = sampling_adequacy.as_mut() {
        redact_sampling_adequacy_output(sa, ctx);
    }
}

fn redact_sampling_adequacy_output(sa: &mut SamplingAdequacyOutput, ctx: &mut RedactCtx<'_>) {
    let SamplingAdequacyOutput {
        tier: _,
        sample_count: _,
        interval_seconds: _,
        too_few_samples: _,
        rapid_burst_aliasing: _,
        warning,
    } = sa;
    ctx.scrub_opt(warning);
}

fn redact_stats_snapshot(
    snapshot: &mut StatsSnapshot,
    record: &SubmissionRecord,
    ctx: &mut RedactCtx<'_>,
) {
    let StatsSnapshot {
        job_id: _,
        record: snap_record,
        metrics_dir,
        scheduler,
        available: _,
        reason,
        source: _,
        notes,
        sampler,
        steps,
        accounting,
        first_failure,
        watchdog,
        summary,
        phases,
        host_facts,
        attempt: _,
        is_resume: _,
        resume_dir,
    } = snapshot;

    let placeholder_root = Path::new(ARCHIVE_ROOT_PLACEHOLDER);
    if let Some(rec) = snap_record.as_mut() {
        redact_submission_record(rec, record, placeholder_root, ctx);
    }
    if metrics_dir.is_some() {
        *metrics_dir = Some(
            placeholder_root
                .join(tracked_paths::METADATA_DIR_NAME)
                .join(&record.job_id)
                .join(tracked_paths::METRICS_DIR_NAME),
        );
    }
    if resume_dir.is_some() {
        *resume_dir = Some(PathBuf::from(REDACTED_PATH_PLACEHOLDER));
    }
    ctx.scrub_opt(reason);
    for note in notes.iter_mut() {
        ctx.scrub(note);
    }
    redact_scheduler_status(scheduler, ctx);
    if let Some(ff) = first_failure.as_mut() {
        redact_first_failure(ff, ctx);
    }
    if let Some(wd) = watchdog.as_mut() {
        redact_watchdog_snapshot(wd, ctx);
    }
    if let Some(sum) = summary.as_mut() {
        redact_run_telemetry_summary(sum);
    }
    if let Some(ph) = phases.as_mut() {
        redact_phase_telemetry_report(ph, ctx);
    }
    if let Some(facts) = host_facts.as_mut() {
        redact_host_facts(facts, ctx);
    }
    if let Some(samp) = sampler.as_mut() {
        redact_sampler_snapshot(samp, ctx);
    }
    for step in steps.iter_mut() {
        redact_step_stats(step, ctx);
    }
    if let Some(acc) = accounting.as_mut() {
        redact_accounting_snapshot(acc, ctx);
    }
}

#[cfg(test)]
mod tests;
