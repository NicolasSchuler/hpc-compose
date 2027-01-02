//! Exhaustive live redaction for submission records, provenance, scheduler
//! status, watchdogs, and collector coverage summaries.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::job::{
    CollectorCoverage, CollectorCoverageSummary, FirstFailure, GitProvenance, JobLineage,
    JobProvenance, RequestedWalltime, ResolvedImageDigest, SchedulerStatus, ServiceWrapProvenance,
    SubmissionRecord, WatchdogObservation, WatchdogSnapshot, wrap_tool_label,
};
use crate::redaction::{REDACTED_CACHE_DIR_PLACEHOLDER, RedactKind};
use crate::tracked_paths;
use crate::trust::ContainerVerificationReceipt;

use super::context::RedactCtx;

pub(super) fn redact_submission_record(
    rec: &mut SubmissionRecord,
    original: &SubmissionRecord,
    placeholder_root: &Path,
    ctx: &mut RedactCtx<'_>,
) {
    let SubmissionRecord {
        schema_version: _,
        backend: _,
        kind: _,
        job_id: _,
        submitted_at: _,
        compose_file,
        overlay_files,
        submit_dir,
        script_path,
        cache_dir,
        runtime_root,
        batch_log,
        batch_log_managed: _,
        service_logs,
        artifact_export_dir,
        resume_dir,
        service_name,
        command_override,
        requested_walltime,
        slurm_array,
        config_snapshot_yaml,
        cached_artifacts,
        provenance,
        script_sha256: _,
        archived_script_path,
        lineage,
        cluster_profile,
    } = rec;

    let compose_base = original
        .compose_file
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("compose.yaml");
    *compose_file = placeholder_root.join(compose_base);
    *overlay_files = original
        .overlay_files
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let base = p
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_string)
                .unwrap_or_else(|| format!("overlay-{i}.yaml"));
            placeholder_root.join(base)
        })
        .collect();
    *submit_dir = placeholder_root.to_path_buf();
    let archived_script_rel = PathBuf::from(tracked_paths::METADATA_DIR_NAME)
        .join(tracked_paths::JOBS_DIR_NAME)
        .join(format!("{}.sbatch", original.job_id));
    *script_path = placeholder_root.join(&archived_script_rel);
    *archived_script_path = archived_script_path
        .as_ref()
        .map(|_| placeholder_root.join(&archived_script_rel));
    *cache_dir = PathBuf::from(REDACTED_CACHE_DIR_PLACEHOLDER);
    *runtime_root = None;
    *resume_dir = None;
    *artifact_export_dir = None;
    *command_override = None;
    *config_snapshot_yaml = None;
    cached_artifacts.clear();
    ctx.scrub_opt(service_name);
    if let Some(RequestedWalltime {
        original: _,
        seconds: _,
    }) = requested_walltime.as_mut()
    {
        // Numeric walltime expression; non-sensitive.
    }
    ctx.scrub_opt(slurm_array);
    let batch_base = original
        .batch_log
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("batch.out");
    *batch_log = placeholder_root
        .join(tracked_paths::METADATA_DIR_NAME)
        .join(&original.job_id)
        .join(tracked_paths::LOGS_DIR_NAME)
        .join(batch_base);
    *service_logs = original
        .service_logs
        .keys()
        .map(|svc| {
            (
                svc.clone(),
                placeholder_root
                    .join(tracked_paths::METADATA_DIR_NAME)
                    .join(&original.job_id)
                    .join(tracked_paths::LOGS_DIR_NAME)
                    .join(format!("{svc}.log")),
            )
        })
        .collect();
    *cluster_profile = original.cluster_profile.as_deref().map(|p| {
        ctx.redactor
            .pseudonymize_identifier(RedactKind::ClusterProfile, p)
    });
    if let Some(lin) = lineage.as_mut() {
        redact_job_lineage(lin, ctx);
    }
    if let Some(prov) = provenance.as_mut() {
        redact_job_provenance(prov, ctx);
    }
}

fn redact_job_lineage(lineage: &mut JobLineage, ctx: &mut RedactCtx<'_>) {
    let JobLineage {
        parent_job_id: _,
        root_job_id: _,
        relation: _,
        parent_compose_file,
    } = lineage;
    if let Some(parent_compose) = parent_compose_file.as_ref() {
        let base = parent_compose
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("compose.yaml");
        *parent_compose_file = Some(PathBuf::from(
            ctx.redactor
                .scrub_path_value(&parent_compose.to_string_lossy(), base),
        ));
    }
}

fn redact_job_provenance(prov: &mut JobProvenance, ctx: &mut RedactCtx<'_>) {
    let JobProvenance {
        tool_version: _,
        git,
        image_refs,
        image_digests,
        staged_inputs,
        source_content_hash: _,
        service_wraps,
    } = prov;

    if let Some(GitProvenance {
        sha: _,
        dirty: _,
        branch,
    }) = git.as_mut()
    {
        *branch = None;
    }
    for (svc, image_ref) in image_refs.iter_mut() {
        ctx.scrub_image_ref(svc, image_ref);
    }
    for digest in image_digests.values_mut() {
        let ResolvedImageDigest {
            artifact_sha256: _,
            registry_digest: _,
            base_artifact_sha256: _,
            prepare_recipe_sha256: _,
            base_verification,
            runtime_verification,
        } = digest;
        if let Some(receipt) = base_verification.as_mut() {
            redact_verification_receipt(receipt, ctx);
        }
        if let Some(receipt) = runtime_verification.as_mut() {
            redact_verification_receipt(receipt, ctx);
        }
    }
    let scrubbed_staged: BTreeMap<String, String> = staged_inputs
        .iter()
        .map(|(uri, digest)| {
            let clean_uri = ctx
                .redactor
                .pseudonymize_identifier(RedactKind::StagedInput, uri);
            let clean_digest = ctx.redactor.scrub_text(digest, ctx.secrets).0;
            (clean_uri, clean_digest)
        })
        .collect();
    *staged_inputs = scrubbed_staged;
    for ServiceWrapProvenance {
        label,
        argv_sha256: _,
    } in service_wraps.values_mut()
    {
        *label = wrap_tool_label(label);
        ctx.scrub(label);
    }
}

pub(super) fn redact_verification_receipt(
    receipt: &mut ContainerVerificationReceipt,
    ctx: &mut RedactCtx<'_>,
) {
    let ContainerVerificationReceipt {
        backend: _,
        verified_artifact_sha256: _,
        verified_artifact_size_bytes: _,
        verified_at_unix: _,
        principal,
        key_fingerprint: _,
        namespace: _,
        trust_root_sha256: _,
        offline: _,
    } = receipt;
    ctx.scrub(principal);
}

pub(super) fn redact_scheduler_status(scheduler: &mut SchedulerStatus, ctx: &mut RedactCtx<'_>) {
    let SchedulerStatus {
        state,
        source: _,
        terminal: _,
        failed: _,
        detail,
    } = scheduler;
    ctx.scrub(state);
    ctx.scrub_opt(detail);
}

pub(super) fn redact_first_failure(ff: &mut FirstFailure, ctx: &mut RedactCtx<'_>) {
    let FirstFailure {
        service,
        exit_code: _,
        at_unix: _,
        node,
        rank,
    } = ff;
    ctx.scrub(service);
    if let Some(raw_node) = node.as_deref() {
        *node = Some(ctx.redactor.pseudonymize_hostname(raw_node));
    }
    ctx.scrub_opt(rank);
}

pub(super) fn redact_watchdog_snapshot(watchdog: &mut WatchdogSnapshot, ctx: &mut RedactCtx<'_>) {
    let WatchdogSnapshot {
        enabled: _,
        action: _,
        status: _,
        message,
        grace_period_seconds: _,
        observations,
        telemetry_coverage,
        confidence_notes,
    } = watchdog;
    ctx.scrub(message);
    for note in confidence_notes.iter_mut() {
        ctx.scrub(note);
    }
    for obs in observations.iter_mut() {
        redact_watchdog_observation(obs, ctx);
    }
    for cov in telemetry_coverage.iter_mut() {
        redact_collector_coverage_summary(cov, ctx);
    }
}

fn redact_watchdog_observation(obs: &mut WatchdogObservation, ctx: &mut RedactCtx<'_>) {
    let WatchdogObservation {
        resource: _,
        status: _,
        classification: _,
        window_seconds: _,
        observed_seconds: _,
        sample_count: _,
        mean_compute_pct: _,
        max_compute_pct: _,
        memory_resident_pct: _,
        memory_signal,
        message,
    } = obs;
    ctx.scrub(message);
    ctx.scrub_opt(memory_signal);
}

pub(super) fn redact_collector_coverage_summary(
    summary: &mut CollectorCoverageSummary,
    ctx: &mut RedactCtx<'_>,
) {
    let CollectorCoverageSummary {
        collector: _,
        coverage,
    } = summary;
    redact_collector_coverage(coverage, ctx);
}

pub(super) fn redact_collector_coverage(coverage: &mut CollectorCoverage, ctx: &mut RedactCtx<'_>) {
    let CollectorCoverage {
        scope: _,
        expected_nodes: _,
        observed_nodes: _,
        degraded: _,
        currently_degraded: _,
        degraded_ticks: _,
        reason,
    } = coverage;
    ctx.scrub_opt(reason);
}
