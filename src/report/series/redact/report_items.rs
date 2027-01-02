//! Exhaustive live redaction for report-layer views: chain of custody,
//! heatmaps, diagnostics, integrator inputs, logs, annotations, and files.

use std::collections::BTreeSet;
use std::path::Path;

use crate::insight::files::{JobFileEntry, JobFilesInventory};
use crate::insight::patterns::PatternFinding;
use crate::insight::run_telemetry::{CoverageWindow, RunHealth, SamplingAdequacy};
use crate::insight::service_graph::{ServiceGraph, ServiceGraphEdge, ServiceGraphNode};
use crate::job::{
    AnnotationCitation, AnnotationDraftArtifact, AnnotationToolCallReceipt, AnnotationVerification,
    AppMetricSeries, DraftCacheKey, JobAnnotationRecord, JobEvent, wrap_tool_label,
};
use crate::redaction::REDACTED_PATH_PLACEHOLDER;

use super::super::model::{
    DeviceHeatmapRow, IntegratorInput, ReportChainOfCustody, ReportLogExcerpt,
    ReportLogFindingLine, ReportLogFindings, ReportPhaseBand, ReportServiceCustody,
    ReportServiceLane, VerifiedAnnotationView,
};
use super::context::{RedactCtx, scrub_json_value_strings};
use super::records::redact_verification_receipt;

pub(super) fn redact_chain_of_custody(custody: &mut ReportChainOfCustody, ctx: &mut RedactCtx<'_>) {
    let ReportChainOfCustody {
        git_sha: _,
        git_dirty: _,
        git_branch,
        source_content_hash: _,
        script_sha256: _,
        effective_config_sha256: _,
        services,
    } = custody;
    *git_branch = None;
    for svc in services.iter_mut() {
        redact_service_custody(svc, ctx);
    }
}

fn redact_service_custody(svc: &mut ReportServiceCustody, ctx: &mut RedactCtx<'_>) {
    let ReportServiceCustody {
        service,
        image_ref,
        registry_digest: _,
        base_artifact_sha256: _,
        prepare_recipe_sha256: _,
        artifact_sha256: _,
        base_verification,
        runtime_verification,
        wrap_label,
        wrap_argv_sha256: _,
    } = svc;
    ctx.scrub(service);
    if let Some(img) = image_ref.as_mut() {
        ctx.scrub_image_ref(service, img);
    }
    if let Some(receipt) = base_verification.as_mut() {
        redact_verification_receipt(receipt, ctx);
    }
    if let Some(receipt) = runtime_verification.as_mut() {
        redact_verification_receipt(receipt, ctx);
    }
    if let Some(label) = wrap_label.as_mut() {
        *label = wrap_tool_label(label);
        ctx.scrub(label);
    }
}

pub(super) fn redact_device_heatmap_row(row: &mut DeviceHeatmapRow, ctx: &mut RedactCtx<'_>) {
    let DeviceHeatmapRow {
        label,
        buckets: _,
        mean_pct: _,
        p95_pct: _,
        lagging: _,
        mig_board: _,
        mig_slices,
    } = row;
    ctx.scrub(label);
    ctx.scrub_opt(mig_slices);
}

pub(super) fn redact_pattern_finding(finding: &mut PatternFinding, ctx: &mut RedactCtx<'_>) {
    let PatternFinding {
        id: _,
        severity: _,
        title,
        short_summary,
        summary,
        window_rel_s: _,
        evidence,
    } = finding;
    ctx.scrub(title);
    ctx.scrub(short_summary);
    ctx.scrub(summary);
    for (_, val) in evidence.iter_mut() {
        ctx.scrub(val);
    }
}

pub(super) fn redact_integrator_input(
    integrator: &mut IntegratorInput,
    raw_hosts: &BTreeSet<String>,
    raw_gpu_uuids: &BTreeSet<String>,
    ctx: &mut RedactCtx<'_>,
) {
    let IntegratorInput {
        sampler_interval_seconds: _,
        names,
        gpu_samples: _,
        coverage_events: _,
        execution_span_rel_s: _,
        cpu_sample_rel_s: _,
        legacy_coverage_fraction: _,
    } = integrator;
    for name in names.iter_mut() {
        if raw_hosts.contains(name.as_str()) {
            *name = ctx.redactor.pseudonymize_hostname(name);
        } else if raw_gpu_uuids.contains(name.as_str()) {
            *name = ctx.redactor.pseudonymize_gpu_uuid(name);
        } else {
            ctx.scrub(name);
        }
    }
}

pub(super) fn redact_coverage_window(cw: &mut CoverageWindow, ctx: &mut RedactCtx<'_>) {
    let CoverageWindow {
        start_unix: _,
        end_unix: _,
        start_rel_s: _,
        end_rel_s: _,
        observed_fraction: _,
        collector: _,
        scope: _,
        degraded: _,
        reason,
    } = cw;
    ctx.scrub_opt(reason);
}

pub(super) fn redact_report_phase_band(band: &mut ReportPhaseBand, ctx: &mut RedactCtx<'_>) {
    let ReportPhaseBand {
        name,
        track,
        start_unix: _,
        end_unix: _,
        start_rel_s: _,
        end_rel_s: _,
        expect_idle_gpu: _,
        expect_idle_cpu: _,
        gpu_energy_wh: _,
        duration_seconds: _,
        overrun: _,
    } = band;
    ctx.scrub(name);
    ctx.scrub(track);
}

pub(super) fn redact_report_service_lane(lane: &mut ReportServiceLane, ctx: &mut RedactCtx<'_>) {
    let ReportServiceLane {
        service,
        status: _,
        start_rel_s: _,
        ready_rel_s: _,
        end_rel_s: _,
        exit_code: _,
        restart_count: _,
        readiness_probe: _,
    } = lane;
    ctx.scrub(service);
}

pub(super) fn redact_job_event(ev: &mut JobEvent, ctx: &mut RedactCtx<'_>) {
    let JobEvent {
        seq: _,
        ts_unix: _,
        attempt: _,
        kind: _,
        service,
        log_offset: _,
        exit_code: _,
        signal,
        stop_reason,
        job_status,
        node,
        phase,
        track,
        phase_iteration: _,
        not_before_unix: _,
        trigger_type: _,
        elapsed_seconds: _,
        warn_after_seconds: _,
        min_seconds: _,
        request_id,
        restart_count: _,
        failure_restart_count: _,
        backoff_seconds: _,
        backoff_until_unix: _,
        is_resume: _,
    } = ev;
    if let Some(raw_node) = node.as_deref() {
        *node = Some(ctx.redactor.pseudonymize_hostname(raw_node));
    }
    ctx.scrub_opt(service);
    ctx.scrub_opt(phase);
    ctx.scrub_opt(track);
    ctx.scrub_opt(request_id);
    ctx.scrub_opt(stop_reason);
    ctx.scrub_opt(signal);
    ctx.scrub_opt(job_status);
}

pub(super) fn redact_log_excerpt(excerpt: &mut ReportLogExcerpt, ctx: &mut RedactCtx<'_>) {
    let ReportLogExcerpt {
        service,
        log_offset: _,
        lines,
    } = excerpt;
    ctx.scrub(service);
    for line in lines.iter_mut() {
        ctx.scrub(line);
    }
}

pub(super) fn redact_log_findings(finding: &mut ReportLogFindings, ctx: &mut RedactCtx<'_>) {
    let ReportLogFindings {
        label,
        lines,
        error_lines: _,
        warning_lines: _,
    } = finding;
    ctx.scrub(label);
    for ReportLogFindingLine {
        line_number: _,
        severity: _,
        text,
    } in lines.iter_mut()
    {
        ctx.scrub(text);
    }
}

pub(super) fn redact_verified_annotation(
    ann: &mut VerifiedAnnotationView,
    ctx: &mut RedactCtx<'_>,
) {
    let VerifiedAnnotationView {
        record,
        verification,
    } = ann;
    let JobAnnotationRecord {
        schema_version: _,
        id,
        created_at_unix: _,
        author,
        kind: _,
        trigger,
        summary,
        provenance: _,
        model_id,
        citations,
        tool_calls,
        draft,
        snooze_until_unix: _,
    } = record;
    ctx.scrub(id);
    ctx.scrub(summary);
    ctx.scrub(author);
    ctx.scrub_opt(trigger);
    ctx.scrub_opt(model_id);
    for AnnotationCitation {
        token,
        call_id,
        json_pointer,
        provenance: _,
        resolved_value,
        formatted,
    } in citations.iter_mut()
    {
        ctx.scrub(token);
        ctx.scrub(call_id);
        ctx.scrub(json_pointer);
        ctx.scrub(formatted);
        scrub_json_value_strings(resolved_value, ctx.redactor, ctx.secrets);
    }
    for AnnotationToolCallReceipt {
        call_id,
        tool,
        args_summary,
        payload_bytes: _,
        included_log_text: _,
        result_sha256: _,
    } in tool_calls.iter_mut()
    {
        ctx.scrub(call_id);
        ctx.scrub(tool);
        ctx.scrub(args_summary);
    }
    if let Some(AnnotationDraftArtifact {
        kind: _,
        yaml,
        verified_locally: _,
        verification_summary,
        cache_key,
    }) = draft.as_mut()
    {
        ctx.scrub(yaml);
        ctx.scrub_opt(verification_summary);
        if let Some(DraftCacheKey {
            image_digest,
            command_sha256: _,
        }) = cache_key.as_mut()
        {
            ctx.scrub(image_digest);
        }
    }
    let AnnotationVerification {
        valid: _,
        unbound_numbers,
        dangling_refs,
    } = verification;
    for unbound in unbound_numbers.iter_mut() {
        ctx.scrub(unbound);
    }
    for dangling in dangling_refs.iter_mut() {
        ctx.scrub(dangling);
    }
}

pub(super) fn redact_run_health(health: &mut RunHealth, ctx: &mut RedactCtx<'_>) {
    let RunHealth {
        tone: _,
        glyph: _,
        ascii_glyph: _,
        short_reason,
        show_warning_banner: _,
        evidence_label,
    } = health;
    ctx.scrub(short_reason);
    ctx.scrub(evidence_label);
}

pub(super) fn redact_sampling_adequacy(adequacy: &mut SamplingAdequacy, ctx: &mut RedactCtx<'_>) {
    let SamplingAdequacy {
        tier: _,
        sample_count: _,
        interval_seconds: _,
        wall_seconds: _,
        interval_to_wall_ratio: _,
        too_few_samples: _,
        rapid_burst_aliasing: _,
        rapid_swing_reversals: _,
        reversal_rate: _,
        warning,
        totals_quality_label: _,
    } = adequacy;
    ctx.scrub_opt(warning);
}

pub(super) fn redact_app_metric_series(series: &mut AppMetricSeries, ctx: &mut RedactCtx<'_>) {
    let AppMetricSeries {
        name,
        service,
        unit,
        direction: _,
        source: _,
        time_basis: _,
        count: _,
        first: _,
        last: _,
        min: _,
        max: _,
        mean: _,
        downsampled: _,
        points: _,
    } = series;
    ctx.scrub(name);
    ctx.scrub_opt(service);
    ctx.scrub_opt(unit);
}

pub(super) fn redact_service_graph(graph: &mut ServiceGraph, ctx: &mut RedactCtx<'_>) {
    let ServiceGraph {
        nodes,
        edges,
        cycle_broken: _,
        job_name,
    } = graph;
    ctx.scrub_opt(job_name);
    for ServiceGraphNode {
        name,
        layer: _,
        image,
        node_placement,
        gpus: _,
        readiness_label,
        ports,
        completes_job: _,
    } in nodes.iter_mut()
    {
        ctx.scrub(name);
        if let Some(img) = image.as_mut() {
            ctx.scrub_image_ref(name, img);
        }
        ctx.scrub_opt(node_placement);
        ctx.scrub_opt(readiness_label);
        for port in ports.iter_mut() {
            ctx.scrub(port);
        }
    }
    for ServiceGraphEdge {
        from,
        to,
        condition: _,
    } in edges.iter_mut()
    {
        ctx.scrub(from);
        ctx.scrub(to);
    }
}

pub(super) fn redact_files_inventory(inventory: &mut JobFilesInventory, ctx: &mut RedactCtx<'_>) {
    let JobFilesInventory {
        entries,
        omitted_artifact_files: _,
        truncated: _,
        quick_commands,
    } = inventory;
    for JobFileEntry {
        kind: _,
        label,
        relative_path,
        size_bytes: _,
        sha256: _,
        error_lines: _,
        warning_lines: _,
        bundle,
        cli_command,
    } in entries.iter_mut()
    {
        if Path::new(relative_path.as_str()).is_absolute() {
            let base = Path::new(relative_path.as_str())
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("file");
            *relative_path = format!("{REDACTED_PATH_PLACEHOLDER}/{base}");
        }
        ctx.scrub(relative_path);
        ctx.scrub(label);
        ctx.scrub_opt(bundle);
        ctx.scrub_opt(cli_command);
    }
    for (label, command) in quick_commands.iter_mut() {
        ctx.scrub(label);
        ctx.scrub(command);
    }
}
