//! Exhaustive in-memory redaction for live-rendered single-run reports.
//!
//! Every report struct and nested job/insight struct is unpacked via
//! exhaustive struct destructuring (zero `..` wildcards) so adding any future
//! field fails compilation until it is explicitly scrubbed, pseudonymized, or
//! acknowledged as non-sensitive.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use crate::insight::files::{JobFileEntry, JobFilesInventory};
use crate::insight::patterns::PatternFinding;
use crate::insight::run_telemetry::{CoverageWindow, RunHealth, SamplingAdequacy};
use crate::insight::service_graph::{ServiceGraph, ServiceGraphEdge, ServiceGraphNode};
use crate::job::{
    AccountingRow, AccountingSnapshot, AccountingSummary, AnnotationCitation,
    AnnotationDraftArtifact, AnnotationToolCallReceipt, AnnotationVerification, AppMetricSeries,
    CollectorCoverage, CollectorCoverageSummary, CollectorStatus, CpuNodeSample, CpuSnapshot,
    CpuSummary, DraftCacheKey, FirstFailure, GitProvenance, GpuDeviceSample, GpuNodeSummary,
    GpuSnapshot, HostFacts, HostGpuFact, JobAnnotationRecord, JobEvent, JobLineage, JobProvenance,
    PhaseConservationSummary, PhaseTelemetryReport, PhaseTelemetryRow, RecordedTelemetry,
    RequestedWalltime, ResolvedImageDigest, RunTelemetrySummary, SamplerSnapshot, SchedulerStatus,
    ServiceWrapProvenance, SlurmSamplerSnapshot, StatsSnapshot, StepStats, SubmissionRecord,
    WatchdogObservation, WatchdogSnapshot, wrap_tool_label,
};
use crate::output::contract::{SamplingAdequacyOutput, StatsOutput};
use crate::redaction::{
    PublishRedactor, REDACTED_CACHE_DIR_PLACEHOLDER, REDACTED_PATH_PLACEHOLDER, RedactKind,
    extract_command_secret_values, is_public_image_ref, name_matched_secret_values,
    redacted_image_placeholder,
};
use crate::tracked_paths;
use crate::trust::ContainerVerificationReceipt;

use super::{
    ARCHIVE_ROOT_PLACEHOLDER, DeviceHeatmapRow, IntegratorDeviceKind, IntegratorInput,
    ReportChainOfCustody, ReportLogExcerpt, ReportLogFindingLine, ReportLogFindings,
    ReportPhaseBand, ReportServiceCustody, ReportServiceLane, SingleRunReportModel,
    VerifiedAnnotationView,
};

struct RedactCtx<'a> {
    redactor: &'a mut PublishRedactor,
    secrets: &'a BTreeSet<String>,
}

impl RedactCtx<'_> {
    fn scrub(&mut self, value: &mut String) {
        let (clean, _) = self.redactor.scrub_text(value, self.secrets);
        *value = clean;
    }

    fn scrub_opt(&mut self, value: &mut Option<String>) {
        if let Some(text) = value.as_mut() {
            self.scrub(text);
        }
    }

    fn scrub_image_ref(&mut self, service: &str, image_ref: &mut String) {
        if !is_public_image_ref(image_ref) {
            let replacement = redacted_image_placeholder(service);
            *image_ref = self.redactor.scrub_path_value(image_ref, &replacement);
        } else {
            self.scrub(image_ref);
        }
    }
}

/// Collects raw node hostnames and GPU/MIG UUIDs from the full recorded GPU
/// and CPU telemetry rows before large runs drop raw integrator samples.
pub(super) fn collect_raw_hosts_and_uuids_from_samples(
    samples: &RecordedTelemetry,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut hosts = BTreeSet::new();
    let mut uuids = BTreeSet::new();
    for row in &samples.gpu_rows {
        if let Some(node) = row.node.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            hosts.insert(node.to_string());
        }
        if let Some(uuid) = row.uuid.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            uuids.insert(uuid.to_string());
        }
        if let Some(parent) = row
            .parent_uuid
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            uuids.insert(parent.to_string());
        }
    }
    for row in &samples.cpu_rows {
        if let Some(node) = row.node.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            hosts.insert(node.to_string());
        }
    }
    (hosts, uuids)
}

/// Recursively scrubs every string leaf inside a JSON value (matching bundle
/// export redaction for annotation `citations[].resolved_value`).
pub(super) fn scrub_json_value_strings(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    secrets: &BTreeSet<String>,
) {
    match value {
        serde_json::Value::String(s) => {
            let (clean, _) = redactor.scrub_text(s, secrets);
            *s = clean;
        }
        serde_json::Value::Array(items) => {
            for item in items {
                scrub_json_value_strings(item, redactor, secrets);
            }
        }
        serde_json::Value::Object(map) => {
            for entry in map.values_mut() {
                scrub_json_value_strings(entry, redactor, secrets);
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

/// Redacts all sensitive hostnames, GPU/MIG UUIDs, paths, site identifiers,
/// and secret values directly on an in-memory live [`SingleRunReportModel`],
/// avoiding ephemeral bundle export and full-log rewriting.
pub(super) fn redact_live_single_run_model(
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

fn register_record_path_roots(redactor: &mut PublishRedactor, record: &SubmissionRecord) {
    if let Ok(home) = std::env::var("HOME") {
        redactor.register_sensitive_path_root(Path::new(&home));
    }
    redactor.register_sensitive_path_root(&record.submit_dir);
    if let Ok(canon) = fs::canonicalize(&record.submit_dir) {
        redactor.register_sensitive_path_root(&canon);
    }
    redactor.register_sensitive_path_root(&record.cache_dir);
    if let Some(parent) = record.compose_file.parent() {
        redactor.register_sensitive_path_root(parent);
    }
    for overlay in &record.overlay_files {
        if let Some(parent) = overlay.parent() {
            redactor.register_sensitive_path_root(parent);
        }
    }
    if let Some(root) = record.runtime_root.as_deref() {
        redactor.register_sensitive_path_root(root);
    }
    if let Some(resume) = record.resume_dir.as_deref() {
        redactor.register_sensitive_path_root(resume);
    }
    if let Some(export_dir) = record.artifact_export_dir.as_deref() {
        redactor.register_sensitive_path_root(Path::new(export_dir));
    }
}

fn collect_and_reserve_identities(
    model: &SingleRunReportModel,
    record: &SubmissionRecord,
    extra_hosts: &BTreeSet<String>,
    extra_gpu_uuids: &BTreeSet<String>,
    redactor: &mut PublishRedactor,
    secrets: &mut BTreeSet<String>,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut raw_hosts: BTreeSet<String> = extra_hosts.clone();
    let mut raw_nodelists: Vec<String> = Vec::new();
    let mut raw_gpu_uuids: BTreeSet<String> = extra_gpu_uuids.clone();
    let mut raw_identifiers: Vec<(RedactKind, String)> = Vec::new();

    if let Some(profile) = record.cluster_profile.as_deref() {
        raw_identifiers.push((RedactKind::ClusterProfile, profile.to_string()));
    }
    if let Some(provenance) = record.provenance.as_ref() {
        for uri in provenance.staged_inputs.keys() {
            redactor.reserve_raw_name(uri);
        }
    }
    if let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref()
        && let Ok(yaml) = serde_norway::from_str::<serde_norway::Value>(snapshot_yaml)
    {
        for section in ["slurm", "x-slurm"] {
            let Some(slurm) = yaml.get(section).and_then(serde_norway::Value::as_mapping) else {
                continue;
            };
            for (field, kind) in [
                ("account", RedactKind::Account),
                ("partition", RedactKind::Partition),
                ("qos", RedactKind::Qos),
                ("reservation", RedactKind::Reservation),
            ] {
                if let Some(value) = slurm.get(field).and_then(serde_norway::Value::as_str) {
                    raw_identifiers.push((kind, value.to_string()));
                }
            }
            for path_key in ["cache_dir", "runtime_root", "chdir"] {
                if let Some(p) = slurm.get(path_key).and_then(serde_norway::Value::as_str) {
                    redactor.register_sensitive_path_root(Path::new(p));
                }
            }
        }
        if let Some(services) = yaml
            .get("services")
            .and_then(serde_norway::Value::as_mapping)
        {
            for (_, svc) in services {
                if let Some(env_map) = svc
                    .get("environment")
                    .and_then(serde_norway::Value::as_mapping)
                {
                    let pairs: Vec<(String, String)> = env_map
                        .iter()
                        .filter_map(|(k, v)| {
                            Some((k.as_str()?.to_string(), v.as_str()?.to_string()))
                        })
                        .collect();
                    secrets.extend(name_matched_secret_values(
                        pairs.iter().map(|(k, v)| (k, v)),
                    ));
                }
            }
        }
    }

    let snapshot = &model.stats_output.inner;
    if let Some(ff) = snapshot.first_failure.as_ref()
        && let Some(node) = ff.node.as_deref().map(str::trim).filter(|s| !s.is_empty())
    {
        raw_hosts.insert(node.to_string());
    }
    if let Some(accounting) = snapshot.accounting.as_ref() {
        for row in &accounting.rows {
            if let Some(acct) = row.account.as_deref() {
                raw_identifiers.push((RedactKind::Account, acct.to_string()));
            }
            if let Some(qos) = row.qos.as_deref() {
                raw_identifiers.push((RedactKind::Qos, qos.to_string()));
            }
            if let Some(part) = row.partition.as_deref() {
                raw_identifiers.push((RedactKind::Partition, part.to_string()));
            }
        }
    }
    for row in &model.device_heatmap {
        if let Some((node, _)) = row.label.split_once(" · ") {
            let trimmed = node.trim();
            if !trimmed.is_empty() {
                raw_hosts.insert(trimmed.to_string());
            }
        }
    }
    if let Some(facts) = snapshot.host_facts.as_ref() {
        if let Some(nodelist) = facts.nodelist.as_deref() {
            raw_nodelists.push(nodelist.to_string());
        }
        if let Some(primary) = facts.primary_node.as_deref() {
            raw_hosts.insert(primary.to_string());
        }
    }
    if let Some(sampler) = snapshot.sampler.as_ref() {
        if let Some(gpu) = sampler.gpu.as_ref() {
            for node in &gpu.nodes {
                if let Some(n) = node.node.as_deref() {
                    raw_hosts.insert(n.to_string());
                }
            }
            for dev in &gpu.gpus {
                if let Some(n) = dev.node.as_deref() {
                    raw_hosts.insert(n.to_string());
                }
                if let Some(u) = dev.parent_uuid.as_deref() {
                    raw_gpu_uuids.insert(u.to_string());
                }
                if let Some(u) = dev.uuid.as_deref() {
                    raw_gpu_uuids.insert(u.to_string());
                }
            }
            for proc in &gpu.processes {
                if let Some(n) = proc.node.as_deref() {
                    raw_hosts.insert(n.to_string());
                }
                if let Some(u) = proc.gpu_uuid.as_deref() {
                    raw_gpu_uuids.insert(u.to_string());
                }
            }
        }
        if let Some(cpu) = sampler.cpu.as_ref() {
            for node in &cpu.nodes {
                if let Some(n) = node.node.as_deref() {
                    raw_hosts.insert(n.to_string());
                }
            }
        }
    }
    for ev in &model.events {
        if let Some(n) = ev.node.as_deref() {
            raw_hosts.insert(n.to_string());
        }
    }
    for row in &model.integrator.gpu_samples {
        if let Some(node_name) = model.integrator.names.get(row.node)
            && !node_name.is_empty()
        {
            raw_hosts.insert(node_name.clone());
        }
        if row.kind != IntegratorDeviceKind::PhysicalWithoutUuid
            && let Some(dev_name) = model.integrator.names.get(row.device)
            && !dev_name.is_empty()
        {
            raw_gpu_uuids.insert(dev_name.clone());
        }
        if let Some(parent_idx) = row.parent
            && let Some(parent_name) = model.integrator.names.get(parent_idx)
            && !parent_name.is_empty()
        {
            raw_gpu_uuids.insert(parent_name.clone());
        }
    }

    for nodelist in &raw_nodelists {
        redactor.reserve_raw_nodelist(nodelist);
    }
    for host in &raw_hosts {
        redactor.reserve_raw_name(host);
    }
    for uuid in &raw_gpu_uuids {
        redactor.reserve_raw_name(uuid);
    }
    for (_, ident) in &raw_identifiers {
        redactor.reserve_raw_name(ident);
    }

    // Assign deterministic aliases in sorted order.
    for nodelist in &raw_nodelists {
        let _ = redactor.pseudonymize_nodelist(nodelist);
    }
    for host in &raw_hosts {
        let _ = redactor.pseudonymize_hostname(host);
    }
    for uuid in &raw_gpu_uuids {
        let _ = redactor.pseudonymize_gpu_uuid(uuid);
    }
    for (kind, ident) in &raw_identifiers {
        let _ = redactor.pseudonymize_identifier(*kind, ident);
    }

    (raw_hosts, raw_gpu_uuids)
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

fn redact_submission_record(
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

fn redact_verification_receipt(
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

fn redact_scheduler_status(scheduler: &mut SchedulerStatus, ctx: &mut RedactCtx<'_>) {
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

fn redact_first_failure(ff: &mut FirstFailure, ctx: &mut RedactCtx<'_>) {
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

fn redact_watchdog_snapshot(watchdog: &mut WatchdogSnapshot, ctx: &mut RedactCtx<'_>) {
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

fn redact_collector_coverage_summary(
    summary: &mut CollectorCoverageSummary,
    ctx: &mut RedactCtx<'_>,
) {
    let CollectorCoverageSummary {
        collector: _,
        coverage,
    } = summary;
    redact_collector_coverage(coverage, ctx);
}

fn redact_collector_coverage(coverage: &mut CollectorCoverage, ctx: &mut RedactCtx<'_>) {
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

fn redact_run_telemetry_summary(summary: &mut RunTelemetrySummary) {
    let RunTelemetrySummary {
        observed_seconds: _,
        uncovered_seconds: _,
        coverage_ratio: _,
        allocation_evidence: _,
        cpu_util_pct: _,
        gpu_util_pct: _,
        peak_gpu_memory_mib: _,
        peak_fleet_gpu_memory_mib: _,
        idle_gpu_seconds: _,
        idle_gpu_threshold_pct: _,
        idle_gpu_basis: _,
        gpu_energy_joules: _,
        gpu_energy_wh: _,
        gpu_power_mean_w: _,
        gpu_power_paired_wall_seconds: _,
        gpu_energy_basis: _,
        queue_wait_seconds: _,
        time_to_ready_seconds: _,
        wall_seconds: _,
        parsed_jsonl_lines: _,
        skipped_jsonl_lines: _,
        unobserved_tail_seconds: _,
        unobserved_tail_known: _,
        summarized_attempt: _,
        total_attempts: _,
        attempt_scope: _,
    } = summary;
}

fn redact_phase_telemetry_report(phases: &mut PhaseTelemetryReport, ctx: &mut RedactCtx<'_>) {
    let PhaseTelemetryReport {
        source: _,
        sampler_interval_seconds: _,
        phases: rows,
        conservation:
            PhaseConservationSummary {
                wall_seconds_total: _,
                main_track_duration_seconds: _,
                unattributed_duration_seconds: _,
                idle_gpu_seconds_total: _,
                main_track_idle_gpu_seconds: _,
                declared_idle_gpu_seconds_total: _,
                undeclared_idle_gpu_seconds_total: _,
                unattributed_idle_gpu_seconds: _,
                idle_gpu_residual_seconds: _,
                gpu_energy_wh_total: _,
                main_track_gpu_energy_wh: _,
                unattributed_gpu_energy_wh: _,
                withheld_sub_interval_gpu_energy_wh: _,
                partial_coverage_residual_gpu_energy_wh: _,
                conserved_within_tolerance: _,
            },
    } = phases;
    for row in rows.iter_mut() {
        redact_phase_telemetry_row(row, ctx);
    }
}

fn redact_phase_telemetry_row(row: &mut PhaseTelemetryRow, ctx: &mut RedactCtx<'_>) {
    let PhaseTelemetryRow {
        name,
        track,
        kind: _,
        iteration_count: _,
        expected_count: _,
        start_unix: _,
        end_unix: _,
        not_before_unix: _,
        boundary_uncertainty_seconds: _,
        boundary_energy_uncertainty_wh: _,
        active: _,
        overrun: _,
        too_short: _,
        expect_seconds: _,
        warn_after_seconds: _,
        min_seconds: _,
        expect_idle: _,
        duration_seconds: _,
        observed_seconds: _,
        uncovered_seconds: _,
        coverage_ratio: _,
        degraded_coverage: _,
        unobserved: _,
        sub_interval: _,
        cpu_util_pct: _,
        gpu_util_pct: _,
        peak_gpu_memory_mib: _,
        idle_gpu_seconds: _,
        declared_idle_gpu_seconds: _,
        undeclared_idle_gpu_seconds: _,
        gpu_energy_joules: _,
        gpu_energy_wh: _,
        gpu_power_mean_w: _,
    } = row;
    ctx.scrub(name);
    ctx.scrub(track);
}

fn redact_host_facts(facts: &mut HostFacts, ctx: &mut RedactCtx<'_>) {
    let HostFacts {
        schema_version: _,
        captured_at_unix: _,
        nodelist,
        node_count: _,
        primary_node,
        kernel,
        arch,
        slurm_version,
        runtime_backend,
        runtime_version,
        gpus,
    } = facts;
    if let Some(raw_nodelist) = nodelist.as_deref() {
        *nodelist = Some(ctx.redactor.pseudonymize_nodelist(raw_nodelist));
    }
    if let Some(raw_primary) = primary_node.as_deref() {
        *primary_node = Some(ctx.redactor.pseudonymize_hostname(raw_primary));
    }
    ctx.scrub_opt(kernel);
    ctx.scrub_opt(arch);
    ctx.scrub_opt(slurm_version);
    ctx.scrub_opt(runtime_backend);
    ctx.scrub_opt(runtime_version);
    for gpu in gpus.iter_mut() {
        let HostGpuFact {
            vendor,
            name,
            driver_version,
            memory_total_mib: _,
            mig_mode,
            mig_profile,
        } = gpu;
        ctx.scrub_opt(vendor);
        ctx.scrub_opt(name);
        ctx.scrub_opt(driver_version);
        ctx.scrub_opt(mig_mode);
        ctx.scrub_opt(mig_profile);
    }
}

fn redact_sampler_snapshot(sampler: &mut SamplerSnapshot, ctx: &mut RedactCtx<'_>) {
    let SamplerSnapshot {
        interval_seconds: _,
        collectors,
        gpu,
        slurm,
        cpu,
    } = sampler;
    for col in collectors.iter_mut() {
        let CollectorStatus {
            name: _,
            enabled: _,
            available: _,
            note,
            last_sampled_at: _,
            coverage,
        } = col;
        ctx.scrub_opt(note);
        if let Some(cov) = coverage.as_mut() {
            redact_collector_coverage(cov, ctx);
        }
    }
    if let Some(GpuSnapshot {
        sampled_at: _,
        nodes,
        gpus,
        processes,
    }) = gpu.as_mut()
    {
        for GpuNodeSummary {
            node,
            gpu_count: _,
            avg_utilization_gpu: _,
            memory_used_mib: _,
            memory_total_mib: _,
            power_draw_w: _,
            power_limit_w: _,
        } in nodes.iter_mut()
        {
            if let Some(raw_node) = node.as_deref() {
                *node = Some(ctx.redactor.pseudonymize_hostname(raw_node));
            }
        }
        for dev in gpus.iter_mut() {
            redact_gpu_device_sample(dev, ctx);
        }
        // Match the publish bundle allowlist (which excludes
        // `gpu_processes.jsonl`) so host OS PIDs and process command names
        // never leak into live-rendered reports.
        processes.clear();
    }
    if let Some(SlurmSamplerSnapshot {
        sampled_at: _,
        steps,
    }) = slurm.as_mut()
    {
        for step in steps.iter_mut() {
            redact_step_stats(step, ctx);
        }
    }
    if let Some(CpuSnapshot {
        sampled_at: _,
        nodes,
        summary:
            CpuSummary {
                node_count: _,
                mean_util_pct: _,
                max_util_pct: _,
                total_core_count: _,
            },
    }) = cpu.as_mut()
    {
        for CpuNodeSample {
            node,
            cpu_util_pct: _,
            core_count: _,
            loadavg_1m: _,
        } in nodes.iter_mut()
        {
            if let Some(raw_node) = node.as_deref() {
                *node = Some(ctx.redactor.pseudonymize_hostname(raw_node));
            }
        }
    }
}

fn redact_gpu_device_sample(dev: &mut GpuDeviceSample, ctx: &mut RedactCtx<'_>) {
    let GpuDeviceSample {
        node,
        rank: _,
        local_rank: _,
        service,
        collector: _,
        vendor: _,
        device_kind: _,
        parent_uuid,
        mig_gi_id: _,
        mig_ci_id: _,
        mig_profile: _,
        index: _,
        uuid,
        name,
        utilization_gpu: _,
        utilization_memory: _,
        memory_used_mib: _,
        memory_total_mib: _,
        temperature_c: _,
        power_draw_w: _,
        power_limit_w: _,
    } = dev;
    if let Some(raw_node) = node.as_deref() {
        *node = Some(ctx.redactor.pseudonymize_hostname(raw_node));
    }
    if let Some(raw_parent) = parent_uuid.as_deref() {
        *parent_uuid = Some(ctx.redactor.pseudonymize_gpu_uuid(raw_parent));
    }
    if let Some(raw_uuid) = uuid.as_deref() {
        *uuid = Some(ctx.redactor.pseudonymize_gpu_uuid(raw_uuid));
    }
    ctx.scrub_opt(name);
    ctx.scrub_opt(service);
}

fn redact_step_stats(step: &mut StepStats, ctx: &mut RedactCtx<'_>) {
    let StepStats {
        step_id: _,
        ntasks: _,
        ave_cpu: _,
        ave_rss: _,
        max_rss: _,
        alloc_tres,
        tres_usage_in_ave,
        alloc_tres_map,
        usage_tres_in_ave_map,
        gpu_count: _,
        gpu_util: _,
        gpu_mem: _,
    } = step;
    ctx.scrub(alloc_tres);
    ctx.scrub(tres_usage_in_ave);
    for val in alloc_tres_map.values_mut() {
        ctx.scrub(val);
    }
    for val in usage_tres_in_ave_map.values_mut() {
        ctx.scrub(val);
    }
}

fn redact_accounting_snapshot(accounting: &mut AccountingSnapshot, ctx: &mut RedactCtx<'_>) {
    let AccountingSnapshot {
        available: _,
        reason,
        source: _,
        summary,
        rows,
    } = accounting;
    ctx.scrub_opt(reason);
    if let Some(AccountingSummary {
        allocated_cpu_hours: _,
        total_cpu_hours: _,
        allocated_gpu_hours: _,
        allocated_memory_byte_seconds: _,
        max_rss_bytes: _,
        memory_basis: _,
    }) = summary.as_mut()
    {
        // Numeric accounting totals; non-sensitive.
    }
    for row in rows.iter_mut() {
        redact_accounting_row(row, ctx);
    }
}

fn redact_accounting_row(row: &mut AccountingRow, ctx: &mut RedactCtx<'_>) {
    let AccountingRow {
        job_id_raw: _,
        job_name,
        state,
        exit_code: _,
        elapsed_raw_seconds: _,
        alloc_cpus: _,
        cpu_time_raw_seconds: _,
        total_cpu_seconds: _,
        alloc_tres,
        req_tres,
        alloc_tres_map,
        req_tres_map,
        max_rss_bytes: _,
        tres_usage_in_tot,
        tres_usage_in_tot_map,
        nnodes: _,
        account,
        qos,
        partition,
        start: _,
        end: _,
    } = row;
    ctx.scrub(job_name);
    ctx.scrub(state);
    ctx.scrub(alloc_tres);
    ctx.scrub(req_tres);
    ctx.scrub(tres_usage_in_tot);
    for val in alloc_tres_map.values_mut() {
        ctx.scrub(val);
    }
    for val in req_tres_map.values_mut() {
        ctx.scrub(val);
    }
    for val in tres_usage_in_tot_map.values_mut() {
        ctx.scrub(val);
    }
    if let Some(raw_acct) = account.as_deref() {
        *account = Some(
            ctx.redactor
                .pseudonymize_identifier(RedactKind::Account, raw_acct),
        );
    }
    if let Some(raw_qos) = qos.as_deref() {
        *qos = Some(
            ctx.redactor
                .pseudonymize_identifier(RedactKind::Qos, raw_qos),
        );
    }
    if let Some(raw_part) = partition.as_deref() {
        *partition = Some(
            ctx.redactor
                .pseudonymize_identifier(RedactKind::Partition, raw_part),
        );
    }
}

fn redact_chain_of_custody(custody: &mut ReportChainOfCustody, ctx: &mut RedactCtx<'_>) {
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

fn redact_device_heatmap_row(row: &mut DeviceHeatmapRow, ctx: &mut RedactCtx<'_>) {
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

fn redact_pattern_finding(finding: &mut PatternFinding, ctx: &mut RedactCtx<'_>) {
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

fn redact_integrator_input(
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

fn redact_coverage_window(cw: &mut CoverageWindow, ctx: &mut RedactCtx<'_>) {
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

fn redact_report_phase_band(band: &mut ReportPhaseBand, ctx: &mut RedactCtx<'_>) {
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

fn redact_report_service_lane(lane: &mut ReportServiceLane, ctx: &mut RedactCtx<'_>) {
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

fn redact_job_event(ev: &mut JobEvent, ctx: &mut RedactCtx<'_>) {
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

fn redact_log_excerpt(excerpt: &mut ReportLogExcerpt, ctx: &mut RedactCtx<'_>) {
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

fn redact_log_findings(finding: &mut ReportLogFindings, ctx: &mut RedactCtx<'_>) {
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

fn redact_verified_annotation(ann: &mut VerifiedAnnotationView, ctx: &mut RedactCtx<'_>) {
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

fn redact_run_health(health: &mut RunHealth, ctx: &mut RedactCtx<'_>) {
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

fn redact_sampling_adequacy(adequacy: &mut SamplingAdequacy, ctx: &mut RedactCtx<'_>) {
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

fn redact_app_metric_series(series: &mut AppMetricSeries, ctx: &mut RedactCtx<'_>) {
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

fn redact_service_graph(graph: &mut ServiceGraph, ctx: &mut RedactCtx<'_>) {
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

fn redact_files_inventory(inventory: &mut JobFilesInventory, ctx: &mut RedactCtx<'_>) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::load_submission_record_from_archive_root;
    use crate::trust::{ContainerVerificationReceipt, VerificationBackendKind};

    #[test]
    fn exhaustive_live_redaction_scrubs_sensitive_fields_and_preserves_public_images() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let run = super::super::super::test_fixtures::FixtureRun::new("99290");
        super::super::super::test_fixtures::write_tracked_job(tmp.path(), &run);

        let mut record =
            load_submission_record_from_archive_root(tmp.path(), Some("99290")).expect("record");
        let canary = "redact-canary-token-99290";
        let private_cache = tmp.path().join("site-private-cache");
        record.cache_dir = private_cache.clone();
        record.resume_dir = Some(tmp.path().join("site-resume-checkpoints"));
        record.provenance = Some(
            serde_json::from_value(serde_json::json!({
                "tool_version": "0.5.4",
                "git": {
                    "sha": "0123456789abcdef0123456789abcdef01234567",
                    "dirty": false,
                    "branch": "private/exp-branch"
                },
                "image_refs": {
                    "api": "nvcr.io/nvidia/pytorch:24.08-py3",
                    "app": "/lustre/team/private/trainer.sqsh"
                },
                "staged_inputs": {
                    "s3://internal-data/train.tar": format!("sha256:aaa {canary}")
                },
                "service_wraps": {
                    "app": {
                        "label": "/opt/site/bin/nsys",
                        "argv_sha256": "a".repeat(64)
                    }
                }
            }))
            .unwrap(),
        );

        let mut model = super::super::load_single_run_model_live_in_window(
            &record,
            &BTreeSet::new(),
            false,
            None,
        )
        .expect("live model");

        // Re-inject raw unredacted fields across substructs to exercise every exhaustive handler.
        model.stats_output.inner.record = Some(record.clone());
        model.stats_output.inner.resume_dir = Some(tmp.path().join("site-resume-checkpoints"));
        if let Some(facts) = model.stats_output.inner.host_facts.as_mut() {
            facts.nodelist = Some("cluster-gpu-[01-02]".to_string());
            facts.primary_node = Some("cluster-gpu-01".to_string());
            facts.gpus.push(HostGpuFact {
                vendor: Some(format!("nvidia-{canary}")),
                name: Some("NVIDIA H100".to_string()),
                driver_version: Some("560.35.03".to_string()),
                memory_total_mib: Some(81920),
                mig_mode: None,
                mig_profile: None,
            });
        }
        model.stats_output.inner.accounting = Some(AccountingSnapshot {
            available: true,
            reason: Some(format!("acct-note {canary}")),
            source: "sacct".to_string(),
            summary: None,
            rows: vec![AccountingRow {
                job_id_raw: "99290".to_string(),
                job_name: format!("job-{canary}"),
                state: "COMPLETED".to_string(),
                exit_code: "0:0".to_string(),
                elapsed_raw_seconds: Some(60),
                alloc_cpus: Some(4),
                cpu_time_raw_seconds: Some(240),
                total_cpu_seconds: Some(240),
                alloc_tres: "cpu=4,mem=16G".to_string(),
                req_tres: "cpu=4,mem=16G".to_string(),
                alloc_tres_map: BTreeMap::new(),
                req_tres_map: BTreeMap::new(),
                max_rss_bytes: None,
                tres_usage_in_tot: String::new(),
                tres_usage_in_tot_map: BTreeMap::new(),
                nnodes: Some(1),
                account: Some("secret-grant-acct".to_string()),
                qos: Some("secret-priority-qos".to_string()),
                partition: Some("secret-gpu-part".to_string()),
                start: None,
                end: None,
            }],
        });
        model.chain_of_custody = Some(ReportChainOfCustody {
            git_sha: Some("0123456789abcdef".to_string()),
            git_dirty: false,
            git_branch: Some("private/exp-branch".to_string()),
            source_content_hash: Some("b".repeat(64)),
            script_sha256: Some("c".repeat(64)),
            effective_config_sha256: Some("d".repeat(64)),
            services: vec![
                ReportServiceCustody {
                    service: "api".to_string(),
                    image_ref: Some("nvcr.io/nvidia/pytorch:24.08-py3".to_string()),
                    registry_digest: Some(format!("sha256:{}", "1".repeat(64))),
                    base_artifact_sha256: None,
                    prepare_recipe_sha256: None,
                    artifact_sha256: None,
                    base_verification: Some(ContainerVerificationReceipt {
                        backend: VerificationBackendKind::SshSig,
                        verified_artifact_sha256: "2".repeat(64),
                        verified_artifact_size_bytes: 1024,
                        verified_at_unix: 1_765_100_000,
                        principal: format!("signer-{canary}@cluster-gpu-01"),
                        key_fingerprint: "SHA256:abcdef".to_string(),
                        namespace: "hpc-compose:container:v1".to_string(),
                        trust_root_sha256: None,
                        offline: true,
                    }),
                    runtime_verification: None,
                    wrap_label: None,
                    wrap_argv_sha256: None,
                },
                ReportServiceCustody {
                    service: "app".to_string(),
                    image_ref: Some("/lustre/team/private/trainer.sqsh".to_string()),
                    registry_digest: None,
                    base_artifact_sha256: None,
                    prepare_recipe_sha256: None,
                    artifact_sha256: None,
                    base_verification: None,
                    runtime_verification: None,
                    wrap_label: Some("/opt/site/bin/nsys".to_string()),
                    wrap_argv_sha256: Some("a".repeat(64)),
                },
            ],
        });
        model.service_graph.nodes = vec![
            ServiceGraphNode {
                name: "api".to_string(),
                layer: 0,
                image: Some("nvcr.io/nvidia/pytorch:24.08-py3".to_string()),
                node_placement: Some("node 0".to_string()),
                gpus: Some(1),
                readiness_label: Some("tcp:8000".to_string()),
                ports: vec!["8000:8000".to_string()],
                completes_job: false,
            },
            ServiceGraphNode {
                name: "app".to_string(),
                layer: 1,
                image: Some("/lustre/team/private/trainer.sqsh".to_string()),
                node_placement: Some(format!("host cluster-gpu-01 {canary}")),
                gpus: Some(1),
                readiness_label: None,
                ports: Vec::new(),
                completes_job: true,
            },
        ];
        model.files_inventory.entries.push(JobFileEntry {
            kind: "artifact",
            label: format!("model-weights {canary}"),
            relative_path: "/lustre/team/private/weights.pt".to_string(),
            size_bytes: Some(4096),
            sha256: None,
            error_lines: None,
            warning_lines: None,
            bundle: Some(format!("bundle-{canary}")),
            cli_command: Some(format!("cat /lustre/team/private/{canary}")),
        });
        model.files_inventory.quick_commands.push((
            format!("Open {canary}"),
            format!("hpc-compose logs --job-id 99290 # {canary} cluster-gpu-01"),
        ));
        let ann_record: JobAnnotationRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "id": format!("ann-{canary}"),
            "created_at_unix": 1_765_100_000,
            "author": format!("operator-{canary}"),
            "kind": "triage",
            "trigger": "phase.overrun",
            "summary": format!("Slow step on cluster-gpu-01 ({canary})"),
            "provenance": "inferred",
            "citations": [{
                "token": "t1",
                "call_id": "c1",
                "json_pointer": "/summary/wall_seconds",
                "provenance": "measured",
                "resolved_value": {"host": "cluster-gpu-01", "secret": canary},
                "formatted": format!("val-{canary}")
            }],
            "tool_calls": [{
                "call_id": "c1",
                "tool": "stats",
                "args_summary": format!("--token {canary}"),
                "payload_bytes": 64,
                "included_log_text": false
            }],
            "draft": {
                "kind": "phases",
                "yaml": format!("phases: [{canary}]"),
                "verified_locally": true,
                "verification_summary": format!("ok {canary}"),
                "cache_key": {
                    "image_digest": format!("/lustre/team/private/{canary}.sqsh"),
                    "command_sha256": "e".repeat(64)
                }
            }
        }))
        .unwrap();
        model.annotations.push(VerifiedAnnotationView {
            record: ann_record,
            verification: AnnotationVerification {
                valid: true,
                unbound_numbers: Vec::new(),
                dangling_refs: Vec::new(),
            },
        });

        let secrets = BTreeSet::from([canary.to_string()]);
        redact_live_single_run_model(
            &mut model,
            &record,
            &secrets,
            &BTreeSet::new(),
            &BTreeSet::new(),
        );

        let rec = model.stats_output.inner.record.as_ref().unwrap();
        assert_eq!(rec.cache_dir, PathBuf::from(REDACTED_CACHE_DIR_PLACEHOLDER));
        assert_eq!(
            model.stats_output.inner.resume_dir.as_deref(),
            Some(Path::new(REDACTED_PATH_PLACEHOLDER))
        );

        let custody = model.chain_of_custody.as_ref().unwrap();
        assert_eq!(custody.git_branch, None);
        assert_eq!(
            custody.services[0].image_ref.as_deref(),
            Some("nvcr.io/nvidia/pytorch:24.08-py3")
        );
        assert_eq!(
            custody.services[1].image_ref.as_deref(),
            Some(redacted_image_placeholder("app").as_str())
        );
        assert_eq!(custody.services[1].wrap_label.as_deref(), Some("nsys"));

        assert_eq!(
            model.service_graph.nodes[0].image.as_deref(),
            Some("nvcr.io/nvidia/pytorch:24.08-py3")
        );
        assert_eq!(
            model.service_graph.nodes[1].image.as_deref(),
            Some(redacted_image_placeholder("app").as_str())
        );
        assert!(model.files_inventory.entries.iter().any(|entry| {
            entry.relative_path == format!("{REDACTED_PATH_PLACEHOLDER}/weights.pt")
        }));

        let serialized = serde_json::to_string(&model).expect("serialize redacted model");
        for forbidden in [
            canary,
            "cluster-gpu-01",
            "cluster-gpu-02",
            "site-private-cache",
            "site-resume-checkpoints",
            "private/exp-branch",
            "/lustre/team/private/trainer.sqsh",
            "/lustre/team/private/weights.pt",
            "/opt/site/bin/nsys",
            "internal-data",
            "secret-grant-acct",
            "secret-priority-qos",
            "secret-gpu-part",
        ] {
            assert!(
                !serialized.contains(forbidden),
                "redacted model leaked `{forbidden}`"
            );
        }
        assert!(
            serialized.contains("nvcr.io/nvidia/pytorch:24.08-py3"),
            "public OCI image ref must be preserved verbatim"
        );
    }
}
