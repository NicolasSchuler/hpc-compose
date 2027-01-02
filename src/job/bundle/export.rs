//! Per-job and per-file exporters feeding staged publish-safe run bundles.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};

use crate::job::artifacts::{
    ArtifactManifest, artifact_manifest_path_for_record, artifact_payload_dir_for_record,
};
use crate::job::events::JobEvent;
use crate::job::file_digest::sha256_file;
use crate::job::model::{SubmissionKind, SubmissionRecord};
use crate::job::record::{
    events_path_for_record_bounded, latest_or_attempt_child_bounded, log_dir_for_record,
    path_within_boundary, runtime_job_root_for_record, state_path_for_record_bounded,
};
use crate::job::telemetry::{
    HostFacts, host_facts_path_for_record_bounded, metrics_dir_for_record_bounded,
};
use crate::redaction::{PublishRedactor, RedactKind};
use crate::secure_io;
use crate::tracked_paths::{self, MetricsFile};

use super::allowlist::{
    ALLOWLISTED_METRIC_FILES, BundleOmission, ExportedJobRunState, JobBundleReceiptEntry,
    LogOffsetMap, RunBundleExportOptions, has_unsupported_bundle_name_chars,
    is_excluded_dotenv_name, is_excluded_dotenv_path, redact_config_snapshot_yaml_with_scope,
    redact_metric_row, scrub_json_strings_recursive, scrub_log_bytes_with_offset_map, sha256_bytes,
    write_pretty_json,
};

fn checked_source_regular_file(path: &Path, boundary: Option<&Path>) -> Result<bool> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to inspect {}", path.display()));
        }
    };
    if meta.file_type().is_symlink() {
        bail!(
            "refusing to read symlink {} during publish-safe bundle export",
            path.display()
        );
    }
    if !meta.file_type().is_file() {
        return Ok(false);
    }
    if let Some(root) = boundary
        && !path_within_boundary(path, Some(root))
    {
        bail!(
            "refusing to read {} outside archive boundary {}",
            path.display(),
            root.display()
        );
    }
    Ok(true)
}

fn checked_source_dir(path: &Path, boundary: Option<&Path>) -> Result<bool> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to inspect {}", path.display()));
        }
    };
    if meta.file_type().is_symlink() {
        bail!(
            "refusing to traverse symlink directory {} during publish-safe bundle export",
            path.display()
        );
    }
    if !meta.file_type().is_dir() {
        return Ok(false);
    }
    if let Some(root) = boundary
        && !path_within_boundary(path, Some(root))
    {
        bail!(
            "refusing to traverse {} outside archive boundary {}",
            path.display(),
            root.display()
        );
    }
    Ok(true)
}

fn read_source_bytes_checked(path: &Path, boundary: Option<&Path>) -> Result<Option<Vec<u8>>> {
    if !checked_source_regular_file(path, boundary)? {
        return Ok(None);
    }
    let bytes =
        fs::read(path).with_context(|| format!("failed to read source file {}", path.display()))?;
    Ok(Some(bytes))
}

fn read_source_string_checked(path: &Path, boundary: Option<&Path>) -> Result<Option<String>> {
    if !checked_source_regular_file(path, boundary)? {
        return Ok(None);
    }
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read source file {}", path.display()))?;
    Ok(Some(raw))
}

/// A raw identifier found in the export input before any alias is assigned.
enum RawName {
    Hostname(String),
    Nodelist(String),
    GpuUuid(String),
    Identifier(RedactKind, String),
    /// Reserved only; its alias is assigned when the file holding it is exported.
    Reserved(String),
}

/// Collects every raw hostname, GPU UUID and site identifier of the export
/// input, reserves all of them, and only then assigns aliases. Reserving first
/// guarantees that no alias equals a raw name present anywhere in the input,
/// which keeps hosts and devices distinct when the input already uses
/// alias-shaped names (`node-01`, or a sealed bundle exported again).
pub(super) fn preregister_pseudonyms(
    records: &[SubmissionRecord],
    options: &RunBundleExportOptions,
    redactor: &mut PublishRedactor,
) -> Result<()> {
    let boundary = options.archive_boundary.as_deref();
    if boundary.is_none()
        && let Ok(home) = std::env::var("HOME")
    {
        redactor.register_sensitive_path_root(Path::new(&home));
    }
    let mut names = Vec::new();
    for record in records {
        redactor.register_sensitive_path_root(&record.submit_dir);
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
        if let Some(profile) = record.cluster_profile.as_deref() {
            names.push(RawName::Identifier(
                RedactKind::ClusterProfile,
                profile.to_string(),
            ));
        }
        if let Some(provenance) = record.provenance.as_ref() {
            for uri in provenance.staged_inputs.keys() {
                names.push(RawName::Reserved(uri.clone()));
            }
        }

        // 1. Slurm site identifiers from config_snapshot_yaml. Both sections are
        //    pseudonymized on export; the first one present is assigned here.
        if let Some(snapshot) = record.config_snapshot_yaml.as_deref()
            && let Ok(yaml) = serde_norway::from_str::<serde_norway::Value>(snapshot)
        {
            let mut assigned_section = false;
            for section in ["slurm", "x-slurm"] {
                let Some(slurm) = yaml.get(section).and_then(serde_norway::Value::as_mapping)
                else {
                    continue;
                };
                for (field, kind) in [
                    ("account", RedactKind::Account),
                    ("partition", RedactKind::Partition),
                    ("qos", RedactKind::Qos),
                    ("reservation", RedactKind::Reservation),
                ] {
                    if let Some(value) = slurm.get(field).and_then(serde_norway::Value::as_str) {
                        names.push(if assigned_section {
                            RawName::Reserved(value.to_string())
                        } else {
                            RawName::Identifier(kind, value.to_string())
                        });
                    }
                }
                if !assigned_section {
                    for path_key in ["cache_dir", "runtime_root", "chdir"] {
                        if let Some(p) = slurm.get(path_key).and_then(serde_norway::Value::as_str) {
                            redactor.register_sensitive_path_root(Path::new(p));
                        }
                    }
                }
                assigned_section = true;
            }
        }

        // 2. Hostnames from host.json.
        let host_path = host_facts_path_for_record_bounded(record, boundary);
        if let Some(raw) = read_source_string_checked(&host_path, boundary)?
            && let Ok(facts) = serde_json::from_str::<HostFacts>(&raw)
        {
            if let Some(nodelist) = facts.nodelist {
                names.push(RawName::Nodelist(nodelist));
            }
            if let Some(primary) = facts.primary_node {
                names.push(RawName::Hostname(primary));
            }
        }

        // 3. Hostnames from state.json.
        let state_path = state_path_for_record_bounded(record, boundary);
        if let Some(raw) = read_source_string_checked(&state_path, boundary)?
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
            && let Some(services) = val.get("services").and_then(serde_json::Value::as_array)
        {
            for svc in services {
                if let Some(nodelist) = svc.get("nodelist").and_then(serde_json::Value::as_str) {
                    names.push(RawName::Nodelist(nodelist.to_string()));
                }
                if let Some(node) = svc
                    .get("first_failure_node")
                    .and_then(serde_json::Value::as_str)
                {
                    names.push(RawName::Hostname(node.to_string()));
                }
            }
        }

        // 3b. Hostnames from events.jsonl.
        let events_path = events_path_for_record_bounded(record, boundary);
        if let Some(raw) = read_source_string_checked(&events_path, boundary)? {
            for line in raw.lines() {
                if let Ok(event) = serde_json::from_str::<JobEvent>(line)
                    && let Some(node) = event.node
                {
                    names.push(RawName::Hostname(node));
                }
            }
        }

        // 4. Hostnames & GPU/MIG UUIDs from gpu.jsonl and cpu.jsonl; the hosts
        //    named by the other allowlisted metric files are reserved.
        let metrics_dir = metrics_dir_for_record_bounded(record, boundary);
        if checked_source_dir(&metrics_dir, boundary)? {
            for &file_name in ALLOWLISTED_METRIC_FILES {
                if file_name == MetricsFile::Meta.file_name() {
                    continue;
                }
                let Some(raw) = read_source_string_checked(&metrics_dir.join(file_name), boundary)?
                else {
                    continue;
                };
                let assigned = file_name == MetricsFile::Gpu.file_name()
                    || file_name == MetricsFile::Cpu.file_name();
                for line in raw.lines() {
                    let Ok(row) = serde_json::from_str::<serde_json::Value>(line) else {
                        continue;
                    };
                    let field = |key: &str| {
                        row.get(key)
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_string)
                    };
                    if let Some(node) = field("node") {
                        names.push(if assigned {
                            RawName::Hostname(node)
                        } else {
                            RawName::Reserved(node)
                        });
                    }
                    if file_name == MetricsFile::Gpu.file_name() {
                        names.extend(field("parent_uuid").map(RawName::GpuUuid));
                        names.extend(field("uuid").map(RawName::GpuUuid));
                    }
                }
            }
        }
    }

    for name in &names {
        match name {
            RawName::Nodelist(raw) => redactor.reserve_raw_nodelist(raw),
            RawName::Hostname(raw)
            | RawName::GpuUuid(raw)
            | RawName::Identifier(_, raw)
            | RawName::Reserved(raw) => redactor.reserve_raw_name(raw),
        }
    }
    for name in &names {
        match name {
            RawName::Hostname(raw) => {
                let _ = redactor.pseudonymize_hostname(raw);
            }
            RawName::Nodelist(raw) => {
                let _ = redactor.pseudonymize_nodelist(raw);
            }
            RawName::GpuUuid(raw) => {
                let _ = redactor.pseudonymize_gpu_uuid(raw);
            }
            RawName::Identifier(kind, raw) => {
                let _ = redactor.pseudonymize_identifier(*kind, raw);
            }
            RawName::Reserved(_) => {}
        }
    }
    Ok(())
}

pub(super) fn export_one_job(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    staging_dir: &Path,
    redactor: &mut PublishRedactor,
    fingerprint_scope_key: &[u8; 32],
    omissions: &mut Vec<BundleOmission>,
) -> Result<(SubmissionRecord, JobBundleReceiptEntry, ExportedJobRunState)> {
    let job_id = &record.job_id;
    let meta_root = staging_dir.join(tracked_paths::METADATA_DIR_NAME);
    let jobs_dir = meta_root.join(tracked_paths::JOBS_DIR_NAME);
    let job_dir = meta_root.join(job_id);
    fs::create_dir_all(&job_dir)
        .with_context(|| format!("failed to create {}", job_dir.display()))?;

    // A snapshot cannot prove which credentials the private launcher used.
    // Never reopen the original, even for an apparently clean legacy record.
    omissions.push(BundleOmission {
        job_id: Some(job_id.clone()),
        category: "submitted_script".into(),
        reason: "Private launcher omitted. Only the recorded digest can be published safely after credential rotation.".into(),
    });

    // 2. Export host.json (allowlisted hardware facts with pseudonymized hostnames).
    let host_facts_sha256 = export_host_facts(record, options, &job_dir, redactor)?;

    // 3. Export state.json (redacted paths, stripped host PIDs, pseudonymized nodelists).
    let (state_sha256, run_state) = export_state_file(record, options, &job_dir, redactor)?;

    // 3b. Export logs before events.jsonl so event `log_offset` cursors can be
    // translated (or omitted if unmappable) when log redaction alters line lengths.
    let (included_logs, log_offset_maps) =
        export_job_logs(record, options, &job_dir, redactor, omissions)?;

    // 3c. Export events.jsonl (pseudonymized node names, scrubbed strings, translated log offsets).
    let events_sha256 = export_events_file(
        record,
        options,
        &job_dir,
        redactor,
        &log_offset_maps,
        omissions,
    )?;

    // 3c2. Export numeric application metrics (`app_metrics.jsonl`, combining sidecar rows
    // and any live `slurm.extract` rules so extracted curves travel safely without raw logs).
    let app_metrics_sha256 = export_app_metrics_file(record, options, &job_dir, redactor)?;

    // 3d. Non-authoritative local annotations.jsonl: excluded by default, opt-in via `--include-annotations`.
    let annotations_path =
        runtime_job_root_for_record(record).join(tracked_paths::ANNOTATIONS_FILE_NAME);
    let annotations_sha256 = if options.include_annotations {
        export_annotations_file(record, options, &job_dir, redactor)?
    } else {
        if fs::symlink_metadata(&annotations_path).is_ok() {
            omissions.push(BundleOmission {
                job_id: Some(job_id.clone()),
                category: "annotations".to_string(),
                reason: "non-authoritative local triage annotations are excluded from publish-safe bundles by default"
                    .to_string(),
            });
        }
        None
    };

    // 3e. Exclude raw application phase marker files under phases/ by default.
    let phases_dir = runtime_job_root_for_record(record).join(tracked_paths::PHASES_DIR_NAME);
    if phases_dir.is_dir()
        && fs::read_dir(&phases_dir)
            .ok()
            .is_some_and(|mut entries| entries.next().is_some())
    {
        omissions.push(BundleOmission {
            job_id: Some(job_id.clone()),
            category: "phases".to_string(),
            reason: "raw application phase marker files are excluded from publish-safe bundles by default; validated phase transitions are preserved in events.jsonl"
                .to_string(),
        });
    }

    // 4. Export allowlisted metrics files (strictly excluding diagnostics & gpu_processes).
    let metrics_file_sha256 = export_metrics_dir(record, options, &job_dir, redactor, omissions)?;

    // 5. Export artifacts when requested & present.
    let artifact_manifest_sha256 =
        export_job_artifacts(record, options, &job_dir, redactor, omissions)?;

    // 7. Build redacted SubmissionRecord & write `.hpc-compose/jobs/<job_id>.json`.
    let exported_record = build_redacted_record(
        record,
        options,
        artifact_manifest_sha256.is_some(),
        redactor,
        fingerprint_scope_key,
    );
    if record.config_snapshot_yaml.is_some() {
        omissions.push(BundleOmission {
            job_id: Some(job_id.clone()),
            category: "execution_configuration".into(),
            reason: if exported_record.config_snapshot_yaml.is_none() {
                "Private or unreadable configuration omitted."
            } else {
                "Only replay metadata and selected numeric settings are included. Commands, other environment values, hooks and preparation instructions are private."
            }.into(),
        });
    }
    let effective_config_sha256 = exported_record
        .config_snapshot_yaml
        .as_deref()
        .map(|s| sha256_bytes(s.as_bytes()));
    let record_out_path = jobs_dir.join(format!("{job_id}.json"));
    write_pretty_json(&record_out_path, &exported_record)?;
    let record_sha256 = sha256_file(&record_out_path)?;

    let entry = JobBundleReceiptEntry {
        job_id: job_id.clone(),
        submitted_at: record.submitted_at,
        record_sha256,
        effective_config_sha256,
        submitted_script_source_sha256: record.script_sha256.clone(),
        submitted_script_exported_sha256: None,
        submitted_script_redacted: false,
        host_facts_sha256,
        state_sha256,
        events_sha256,
        app_metrics_sha256,
        annotations_sha256,
        metrics_file_sha256,
        artifact_manifest_sha256,
        included_logs,
        source_git_sha: exported_record
            .provenance
            .as_ref()
            .and_then(|p| p.git.as_ref())
            .map(|g| g.sha.clone()),
        source_git_dirty: exported_record
            .provenance
            .as_ref()
            .and_then(|p| p.git.as_ref())
            .map(|g| g.dirty),
        source_content_hash: exported_record
            .provenance
            .as_ref()
            .and_then(|p| p.source_content_hash.clone()),
        service_images: exported_record
            .provenance
            .as_ref()
            .map(|p| p.image_digests.clone())
            .unwrap_or_default(),
        service_wraps: exported_record
            .provenance
            .as_ref()
            .map(|p| p.service_wraps.clone())
            .unwrap_or_default(),
    };

    Ok((exported_record, entry, run_state))
}

fn export_host_facts(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<Option<String>> {
    let source_path =
        host_facts_path_for_record_bounded(record, options.archive_boundary.as_deref());
    let Some(raw) = read_source_string_checked(&source_path, options.archive_boundary.as_deref())?
    else {
        return Ok(None);
    };
    let mut facts: HostFacts = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse host facts {}", source_path.display()))?;
    if let Some(nodelist) = facts.nodelist.as_deref() {
        facts.nodelist = Some(redactor.pseudonymize_nodelist(nodelist));
    }
    if let Some(primary) = facts.primary_node.as_deref() {
        facts.primary_node = Some(redactor.pseudonymize_hostname(primary));
    }
    if let Some(kernel) = facts.kernel.as_deref() {
        let (clean, _) = redactor.scrub_text(kernel, &options.known_secrets);
        facts.kernel = Some(clean);
    }
    let out_path = job_dir.join(tracked_paths::HOST_FACTS_FILE_NAME);
    write_pretty_json(&out_path, &facts)?;
    Ok(Some(sha256_file(&out_path)?))
}

fn export_annotations_file(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<Option<String>> {
    let source_path =
        runtime_job_root_for_record(record).join(tracked_paths::ANNOTATIONS_FILE_NAME);
    let Some(raw) = read_source_string_checked(&source_path, options.archive_boundary.as_deref())?
    else {
        return Ok(None);
    };
    let mut sanitized_lines = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(mut val) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };
        scrub_json_strings_recursive(&mut val, redactor, &options.known_secrets);
        sanitized_lines.push(serde_json::to_string(&val)?);
    }
    let out_path = job_dir.join(tracked_paths::ANNOTATIONS_FILE_NAME);
    let mut body = sanitized_lines.join("\n");
    if !body.is_empty() {
        body.push('\n');
    }
    secure_io::write_atomic(&out_path, body.as_bytes(), false).with_context(|| {
        format!(
            "failed to write exported annotations {}",
            out_path.display()
        )
    })?;
    Ok(Some(sha256_file(&out_path)?))
}

fn export_events_file(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    log_offset_maps: &BTreeMap<String, LogOffsetMap>,
    omissions: &mut Vec<BundleOmission>,
) -> Result<Option<String>> {
    let source_path = events_path_for_record_bounded(record, options.archive_boundary.as_deref());
    let Some(raw) = read_source_string_checked(&source_path, options.archive_boundary.as_deref())?
    else {
        return Ok(None);
    };
    let mut out_lines = Vec::new();
    let mut skipped_malformed = 0usize;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut event: JobEvent = match serde_json::from_str(trimmed) {
            Ok(ev) => ev,
            Err(_) => {
                skipped_malformed += 1;
                continue;
            }
        };
        if let Some(node) = event.node.as_deref() {
            event.node = Some(redactor.pseudonymize_hostname(node));
        }
        for field in [
            &mut event.request_id,
            &mut event.stop_reason,
            &mut event.signal,
            &mut event.phase,
            &mut event.track,
        ] {
            if let Some(value) = field.as_deref() {
                *field = Some(redactor.scrub_text(value, &options.known_secrets).0);
            }
        }
        if options.include_logs
            && let (Some(service), Some(offset)) = (event.service.as_deref(), event.log_offset)
            && let Some(offset_map) = log_offset_maps.get(service)
        {
            event.log_offset = offset_map.translate(offset);
        }
        out_lines.push(serde_json::to_string(&event).with_context(|| {
            format!("failed to serialize redacted event for {}", record.job_id)
        })?);
    }
    if skipped_malformed > 0 {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "malformed_events".to_string(),
            reason: format!(
                "skipped {skipped_malformed} malformed/torn JSONL line(s) in events.jsonl during export"
            ),
        });
    }
    let body = if out_lines.is_empty() {
        String::new()
    } else {
        format!("{}\n", out_lines.join("\n"))
    };
    let out_path = job_dir.join(tracked_paths::EVENTS_FILE_NAME);
    secure_io::write_atomic(&out_path, body.as_bytes(), false)
        .with_context(|| format!("failed to write exported events {}", out_path.display()))?;
    Ok(Some(sha256_file(&out_path)?))
}

fn export_state_file(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<(Option<String>, ExportedJobRunState)> {
    let source_path = state_path_for_record_bounded(record, options.archive_boundary.as_deref());
    let Some(raw) = read_source_string_checked(&source_path, options.archive_boundary.as_deref())?
    else {
        return Ok((None, ExportedJobRunState::default()));
    };
    let mut val: serde_json::Value = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse state file {}", source_path.display()))?;
    let mut preserved_service_names: Vec<(usize, Option<String>, Option<String>)> = Vec::new();
    let mut preserved_top_enums: Vec<(&'static str, String)> = Vec::new();
    let mut preserved_service_enums: Vec<(usize, &'static str, String)> = Vec::new();
    let mut preserved_assertion_statuses: Vec<(usize, String)> = Vec::new();
    // Host aliases are restored after the free-text scrub below, which must
    // never map an alias a second time.
    let mut aliased_service_fields: Vec<(usize, &'static str, String)> = Vec::new();
    if let Some(obj) = val.as_object_mut() {
        for key in ["backend", "job_status", "lifecycle"] {
            if let Some(val) = obj.get(key).and_then(serde_json::Value::as_str) {
                preserved_top_enums.push((key, val.to_string()));
            }
        }
        if obj.get("resume_dir").is_some_and(|v| !v.is_null()) {
            let old = obj
                .get("resume_dir")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string();
            let _ = redactor.scrub_path_value(&old, "");
            obj.insert("resume_dir".to_string(), serde_json::Value::Null);
        }
        if obj.contains_key("supervisor_pid") {
            obj.insert("supervisor_pid".to_string(), serde_json::Value::Null);
        }
        if let Some(services) = obj
            .get_mut("services")
            .and_then(serde_json::Value::as_array_mut)
        {
            for (idx, svc) in services.iter_mut().enumerate() {
                let Some(sobj) = svc.as_object_mut() else {
                    continue;
                };
                preserved_service_names.push((
                    idx,
                    sobj.get("service_name")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                    sobj.get("name")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                ));
                for key in ["failure_policy_mode", "stop_reason", "placement_mode"] {
                    if let Some(val) = sobj.get(key).and_then(serde_json::Value::as_str) {
                        preserved_service_enums.push((idx, key, val.to_string()));
                    }
                }
                if let Some(status) = sobj
                    .get("assertions")
                    .and_then(serde_json::Value::as_object)
                    .and_then(|assertions| assertions.get("status"))
                    .and_then(serde_json::Value::as_str)
                {
                    preserved_assertion_statuses.push((idx, status.to_string()));
                }
                if sobj.contains_key("launcher_pid") {
                    sobj.insert("launcher_pid".to_string(), serde_json::Value::Null);
                }
                if sobj.contains_key("pid") {
                    sobj.insert("pid".to_string(), serde_json::Value::Null);
                }
                if let Some(nodelist) = sobj
                    .get("nodelist")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
                {
                    let pseudo = redactor.pseudonymize_nodelist(&nodelist);
                    aliased_service_fields.push((idx, "nodelist", pseudo.clone()));
                    sobj.insert("nodelist".to_string(), serde_json::Value::String(pseudo));
                }
                if let Some(node) = sobj
                    .get("first_failure_node")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
                {
                    let pseudo = redactor.pseudonymize_hostname(&node);
                    aliased_service_fields.push((idx, "first_failure_node", pseudo.clone()));
                    sobj.insert(
                        "first_failure_node".to_string(),
                        serde_json::Value::String(pseudo),
                    );
                }
                if let Some(log_path) = sobj
                    .get("log_path")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
                {
                    let base = Path::new(&log_path)
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("service.log");
                    let rel = format!(
                        "{}/{}/{}/{base}",
                        tracked_paths::METADATA_DIR_NAME,
                        record.job_id,
                        tracked_paths::LOGS_DIR_NAME
                    );
                    let clean = redactor.scrub_path_value(&log_path, &rel);
                    sobj.insert("log_path".to_string(), serde_json::Value::String(clean));
                }
            }
        }
    }
    scrub_json_strings_recursive(&mut val, redactor, &options.known_secrets);
    // Preserve service identity and protocol enum tokens so archive replay joins
    // `state.json` cleanly even when a site identifier overlaps a protocol word.
    if let Some(obj) = val.as_object_mut() {
        for (key, value) in preserved_top_enums {
            obj.insert(key.to_string(), serde_json::Value::String(value));
        }
    }
    if let Some(services) = val
        .as_object_mut()
        .and_then(|obj| obj.get_mut("services"))
        .and_then(serde_json::Value::as_array_mut)
    {
        for (idx, svc_name, name) in preserved_service_names {
            if let Some(sobj) = services
                .get_mut(idx)
                .and_then(serde_json::Value::as_object_mut)
            {
                if let Some(svc_name) = svc_name {
                    sobj.insert(
                        "service_name".to_string(),
                        serde_json::Value::String(svc_name),
                    );
                }
                if let Some(name) = name {
                    sobj.insert("name".to_string(), serde_json::Value::String(name));
                }
            }
        }
        for (idx, key, value) in preserved_service_enums
            .into_iter()
            .chain(aliased_service_fields)
        {
            if let Some(sobj) = services
                .get_mut(idx)
                .and_then(serde_json::Value::as_object_mut)
            {
                sobj.insert(key.to_string(), serde_json::Value::String(value));
            }
        }
        for (idx, status) in preserved_assertion_statuses {
            if let Some(assertions) = services
                .get_mut(idx)
                .and_then(serde_json::Value::as_object_mut)
                .and_then(|sobj| sobj.get_mut("assertions"))
                .and_then(serde_json::Value::as_object_mut)
            {
                assertions.insert("status".to_string(), serde_json::Value::String(status));
            }
        }
    }
    let run_state = ExportedJobRunState {
        job_status: val
            .get("job_status")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string),
        job_started_at: val
            .get("job_started_at")
            .and_then(serde_json::Value::as_u64),
        job_finished_at: val
            .get("job_finished_at")
            .and_then(serde_json::Value::as_u64),
    };
    let out_path = job_dir.join(tracked_paths::STATE_FILE_NAME);
    write_pretty_json(&out_path, &val)?;
    Ok((Some(sha256_file(&out_path)?), run_state))
}

// 3c2 helper: export sanitized purely numeric app_metrics.jsonl.
fn export_app_metrics_file(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<Option<String>> {
    let boundary = options.archive_boundary.as_deref();
    let rows = crate::job::app_metrics::materialize_wire_rows_for_export(record, boundary);
    if rows.is_empty() {
        return Ok(None);
    }
    let mut rendered = String::new();
    for row in rows {
        let mut val = serde_json::to_value(&row)?;
        scrub_json_strings_recursive(&mut val, redactor, &options.known_secrets);
        rendered.push_str(&serde_json::to_string(&val)?);
        rendered.push('\n');
    }
    let out_path = job_dir.join(tracked_paths::APP_METRICS_FILE_NAME);
    secure_io::write_atomic(&out_path, rendered.as_bytes(), false)
        .with_context(|| format!("failed to write {}", out_path.display()))?;
    Ok(Some(sha256_bytes(rendered.as_bytes())))
}

fn export_metrics_dir(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<BTreeMap<String, String>> {
    let boundary = options.archive_boundary.as_deref();
    let source_dir = metrics_dir_for_record_bounded(record, boundary);
    let mut digests = BTreeMap::new();
    if !checked_source_dir(&source_dir, boundary)? {
        return Ok(digests);
    }

    if fs::symlink_metadata(source_dir.join("diagnostics")).is_ok() {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "diagnostics".to_string(),
            reason: "excluded by publish-safe allowlist (metrics/diagnostics/** may contain raw driver, fabric, or environment output)".to_string(),
        });
    }
    if fs::symlink_metadata(MetricsFile::GpuProcesses.path_in(&source_dir)).is_ok() {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "gpu_processes".to_string(),
            reason: "excluded by publish-safe allowlist (gpu_processes.jsonl may contain raw /proc/<pid>/cgroup paths and process names)".to_string(),
        });
    }

    let out_metrics_dir = job_dir.join(tracked_paths::METRICS_DIR_NAME);
    let mut created_dir = false;
    for &file_name in ALLOWLISTED_METRIC_FILES {
        let src = source_dir.join(file_name);
        let Some(raw) = read_source_string_checked(&src, boundary)? else {
            continue;
        };
        if !created_dir {
            fs::create_dir_all(&out_metrics_dir)
                .with_context(|| format!("failed to create {}", out_metrics_dir.display()))?;
            created_dir = true;
        }
        let dst = out_metrics_dir.join(file_name);
        let rendered = if file_name == MetricsFile::Meta.file_name() {
            let mut val: serde_json::Value = serde_json::from_str(&raw)
                .with_context(|| format!("failed to parse {}", src.display()))?;
            if let Some(obj) = val.as_object_mut()
                && obj.contains_key("sampler_pid")
            {
                obj.insert("sampler_pid".to_string(), serde_json::Value::Null);
            }
            scrub_json_strings_recursive(&mut val, redactor, &options.known_secrets);
            let mut s = serde_json::to_string_pretty(&val)?;
            s.push('\n');
            s
        } else {
            let mut out = String::new();
            for line in raw.lines() {
                if line.trim().is_empty() {
                    continue;
                }
                if let Ok(mut row) = serde_json::from_str::<serde_json::Value>(line) {
                    redact_metric_row(&mut row, file_name, redactor, &options.known_secrets);
                    out.push_str(&serde_json::to_string(&row)?);
                    out.push('\n');
                }
            }
            out
        };
        secure_io::write_atomic(&dst, rendered.as_bytes(), false)
            .with_context(|| format!("failed to write {}", dst.display()))?;
        digests.insert(file_name.to_string(), sha256_bytes(rendered.as_bytes()));
    }
    Ok(digests)
}

fn export_job_artifacts(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<Option<String>> {
    let boundary = options.archive_boundary.as_deref();
    let manifest_src = artifact_manifest_path_for_record(record);
    let payload_src = artifact_payload_dir_for_record(record);
    let has_manifest = checked_source_regular_file(&manifest_src, boundary)?;
    let has_payload = checked_source_dir(&payload_src, boundary)?;
    if !has_manifest && !has_payload {
        return Ok(None);
    }
    if !options.include_artifacts {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "artifacts".to_string(),
            reason:
                "omitted by default (pass --include-artifacts to include collected job artifacts)"
                    .to_string(),
        });
        return Ok(None);
    }

    let out_artifacts_dir = job_dir.join(tracked_paths::ARTIFACTS_DIR_NAME);
    let out_payload_dir = out_artifacts_dir.join(tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME);
    fs::create_dir_all(&out_payload_dir)
        .with_context(|| format!("failed to create {}", out_payload_dir.display()))?;

    let copied_rel_paths = if has_payload {
        copy_regular_files_only(
            &payload_src,
            &out_payload_dir,
            &record.job_id,
            boundary,
            omissions,
        )?
    } else {
        BTreeSet::new()
    };

    if let Some(raw) = read_source_string_checked(&manifest_src, boundary)? {
        let mut manifest: ArtifactManifest = serde_json::from_str(&raw).with_context(|| {
            format!(
                "failed to parse artifact manifest {}",
                manifest_src.display()
            )
        })?;
        if let Some(resume_dir) = manifest.resume_dir.take() {
            let _ = redactor.scrub_path_value(&resume_dir.to_string_lossy(), "");
        }
        // Reconcile manifest entries against the files actually copied (dropping
        // skipped symlinks, nested `.env` files, unsupported filenames, or entries
        // whose payload directory is absent) and scrub host paths in matched/declared
        // source lists.
        manifest
            .copied_relative_paths
            .retain(|rel| copied_rel_paths.contains(&rel.replace('\\', "/")));
        manifest
            .file_digests
            .retain(|rel, _| copied_rel_paths.contains(&rel.replace('\\', "/")));
        for bundle in manifest.bundles.values_mut() {
            bundle
                .copied_relative_paths
                .retain(|rel| copied_rel_paths.contains(&rel.replace('\\', "/")));
            bundle
                .matched_source_paths
                .retain(|p| !is_excluded_dotenv_path(Path::new(p)));
            for path in &mut bundle.matched_source_paths {
                *path = redactor.scrub_text(path, &options.known_secrets).0;
            }
            for pat in &mut bundle.declared_source_patterns {
                *pat = redactor.scrub_text(pat, &options.known_secrets).0;
            }
            for warning in &mut bundle.warnings {
                *warning = redactor.scrub_text(warning, &options.known_secrets).0;
            }
        }
        manifest
            .matched_source_paths
            .retain(|p| !is_excluded_dotenv_path(Path::new(p)));
        for path in &mut manifest.matched_source_paths {
            *path = redactor.scrub_text(path, &options.known_secrets).0;
        }
        for pat in &mut manifest.declared_source_patterns {
            *pat = redactor.scrub_text(pat, &options.known_secrets).0;
        }
        for warning in &mut manifest.warnings {
            let (clean, _) = redactor.scrub_text(warning, &options.known_secrets);
            *warning = clean;
        }
        let manifest_dst = out_artifacts_dir.join(tracked_paths::ARTIFACT_MANIFEST_FILE_NAME);
        write_pretty_json(&manifest_dst, &manifest)?;
        Ok(Some(sha256_file(&manifest_dst)?))
    } else {
        Ok(None)
    }
}

struct ArtifactCopyContext<'a> {
    base: &'a Path,
    dst_root: &'a Path,
    job_id: &'a str,
    boundary: Option<&'a Path>,
    omissions: &'a mut Vec<BundleOmission>,
    copied: BTreeSet<String>,
}

impl ArtifactCopyContext<'_> {
    fn walk(&mut self, current: &Path) -> Result<()> {
        let mut entries: Vec<PathBuf> = fs::read_dir(current)
            .with_context(|| format!("failed to read {}", current.display()))?
            .collect::<std::io::Result<Vec<_>>>()?
            .into_iter()
            .map(|e| e.path())
            .collect();
        entries.sort();
        for path in entries {
            let meta = fs::symlink_metadata(&path)
                .with_context(|| format!("failed to stat {}", path.display()))?;
            let rel = path.strip_prefix(self.base).expect("path under base");
            let file_name = path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if meta.file_type().is_symlink() {
                self.omissions.push(BundleOmission {
                    job_id: Some(self.job_id.to_string()),
                    category: "artifact_symlink".to_string(),
                    reason: format!(
                        "skipped symlink {} in artifacts payload to prevent archive escape",
                        rel.display()
                    ),
                });
                continue;
            }
            if has_unsupported_bundle_name_chars(&file_name) {
                self.omissions.push(BundleOmission {
                    job_id: Some(self.job_id.to_string()),
                    category: "unsafe_artifact_filename".to_string(),
                    reason: format!(
                        "skipped artifact {:?} with unsupported filename character (backslash or newline)",
                        rel.display()
                    ),
                });
                continue;
            }
            if is_excluded_dotenv_name(&file_name) {
                self.omissions.push(BundleOmission {
                    job_id: Some(self.job_id.to_string()),
                    category: "dotenv".to_string(),
                    reason: format!(
                        "excluded dotenv file {} inside artifacts payload under publish-safe policy",
                        rel.display()
                    ),
                });
                continue;
            }
            if let Some(root) = self.boundary
                && !path_within_boundary(&path, Some(root))
            {
                bail!(
                    "refusing to copy artifact {} outside archive boundary {}",
                    path.display(),
                    root.display()
                );
            }
            let target = self.dst_root.join(rel);
            if meta.is_dir() {
                fs::create_dir_all(&target)
                    .with_context(|| format!("failed to create {}", target.display()))?;
                self.walk(&path)?;
            } else if meta.is_file() {
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::copy(&path, &target).with_context(|| {
                    format!(
                        "failed to copy artifact {} to {}",
                        path.display(),
                        target.display()
                    )
                })?;
                self.copied.insert(rel.to_string_lossy().replace('\\', "/"));
            }
        }
        Ok(())
    }
}

fn copy_regular_files_only(
    src_root: &Path,
    dst_root: &Path,
    job_id: &str,
    boundary: Option<&Path>,
    omissions: &mut Vec<BundleOmission>,
) -> Result<BTreeSet<String>> {
    let mut ctx = ArtifactCopyContext {
        base: src_root,
        dst_root,
        job_id,
        boundary,
        omissions,
        copied: BTreeSet::new(),
    };
    ctx.walk(src_root)?;
    Ok(ctx.copied)
}

fn resolve_resume_log_dir(record: &SubmissionRecord, boundary: Option<&Path>) -> PathBuf {
    let job_root = runtime_job_root_for_record(record);
    let default_logs = job_root.join(tracked_paths::LOGS_DIR_NAME);
    let raw_log_dir = log_dir_for_record(record);
    if raw_log_dir == default_logs {
        latest_or_attempt_child_bounded(&job_root, boundary, tracked_paths::LOGS_DIR_NAME)
    } else {
        raw_log_dir
    }
}

fn resolve_resume_service_log_path(
    record: &SubmissionRecord,
    raw_path: &Path,
    resolved_log_dir: &Path,
) -> PathBuf {
    let job_root = runtime_job_root_for_record(record);
    let default_logs = job_root.join(tracked_paths::LOGS_DIR_NAME);
    if resolved_log_dir != default_logs
        && let Ok(rel) = raw_path.strip_prefix(&default_logs)
        && rel.components().all(|c| matches!(c, Component::Normal(_)))
        && !rel.as_os_str().is_empty()
    {
        return resolved_log_dir.join(rel);
    }
    raw_path.to_path_buf()
}

fn export_job_logs(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<(Vec<String>, BTreeMap<String, LogOffsetMap>)> {
    // Notebook logs can contain a complete connection URL even after the
    // launch token has been removed from the tracked diagnostic record.
    if record.kind == SubmissionKind::Notebook {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "logs".into(),
            reason: "notebook logs may contain private connection credentials".into(),
        });
        return Ok((Vec::new(), BTreeMap::new()));
    }
    let boundary = options.archive_boundary.as_deref();
    let log_dir = resolve_resume_log_dir(record, boundary);
    let batch_log_present = checked_source_regular_file(&record.batch_log, boundary)?;
    let mut service_log_sources: Vec<(String, String, PathBuf)> = Vec::new();
    for (svc_name, path) in &record.service_logs {
        let resolved = resolve_resume_service_log_path(record, path, &log_dir);
        if checked_source_regular_file(&resolved, boundary)?
            && let Some(name) = resolved.file_name().and_then(|n| n.to_str())
        {
            service_log_sources.push((svc_name.clone(), name.to_string(), resolved));
        }
    }
    let has_log_dir_entries = checked_source_dir(&log_dir, boundary)?
        && fs::read_dir(&log_dir)
            .ok()
            .is_some_and(|mut it| it.next().is_some());
    let has_any_log = batch_log_present || !service_log_sources.is_empty() || has_log_dir_entries;

    if !has_any_log {
        return Ok((Vec::new(), BTreeMap::new()));
    }
    if !options.include_logs {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "logs".to_string(),
            reason: "omitted by default (pass --include-logs to include secret-scrubbed logs)"
                .to_string(),
        });
        return Ok((Vec::new(), BTreeMap::new()));
    }

    let out_logs_dir = job_dir.join(tracked_paths::LOGS_DIR_NAME);
    fs::create_dir_all(&out_logs_dir)
        .with_context(|| format!("failed to create {}", out_logs_dir.display()))?;

    let mut sources: BTreeMap<String, PathBuf> = BTreeMap::new();
    let mut services_by_file: BTreeMap<String, Vec<String>> = BTreeMap::new();
    if batch_log_present && let Some(name) = record.batch_log.file_name().and_then(|n| n.to_str()) {
        sources.insert(name.to_string(), record.batch_log.clone());
    }
    for (svc_name, file_name, path) in service_log_sources {
        sources.insert(file_name.clone(), path);
        services_by_file
            .entry(file_name)
            .or_default()
            .push(svc_name);
    }

    let mut included = Vec::new();
    let mut offset_maps: BTreeMap<String, LogOffsetMap> = BTreeMap::new();
    for (name, src) in sources {
        let Some(raw_bytes) = read_source_bytes_checked(&src, boundary)? else {
            continue;
        };
        let (scrubbed_bytes, offset_map) =
            scrub_log_bytes_with_offset_map(&raw_bytes, redactor, &options.known_secrets);
        let dst = out_logs_dir.join(&name);
        secure_io::write_atomic(&dst, &scrubbed_bytes, false)
            .with_context(|| format!("failed to write scrubbed log {}", dst.display()))?;
        if let Some(svcs) = services_by_file.get(&name) {
            for svc in svcs {
                offset_maps.insert(svc.clone(), offset_map.clone());
            }
        }
        included.push(name);
    }
    Ok((included, offset_maps))
}

fn build_redacted_record(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    artifacts_included: bool,
    redactor: &mut PublishRedactor,
    fingerprint_scope_key: &[u8; 32],
) -> SubmissionRecord {
    let mut out = record.clone();
    let compose_name = record
        .compose_file
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("compose.yaml");
    out.compose_file = PathBuf::from(
        redactor.scrub_path_value(&record.compose_file.to_string_lossy(), compose_name),
    );
    out.overlay_files = record
        .overlay_files
        .iter()
        .enumerate()
        .map(|(index, path)| {
            let fallback = path
                .file_name()
                .and_then(|n| n.to_str())
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("overlay-{index}.yaml"));
            PathBuf::from(redactor.scrub_path_value(&path.to_string_lossy(), &fallback))
        })
        .collect();
    out.submit_dir =
        PathBuf::from(redactor.scrub_path_value(&record.submit_dir.to_string_lossy(), "."));
    out.script_path = PathBuf::from(
        redactor.scrub_path_value(&record.script_path.to_string_lossy(), "hpc-compose.sbatch"),
    );
    out.archived_script_path = None;
    out.cache_dir = PathBuf::from(
        redactor.scrub_path_value(&record.cache_dir.to_string_lossy(), "<redacted-cache-dir>"),
    );
    out.runtime_root = Some(PathBuf::from(tracked_paths::METADATA_DIR_NAME));
    let batch_base = record
        .batch_log
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("hpc-compose.out");
    let batch_rel = format!(
        "{}/{}/{}/{batch_base}",
        tracked_paths::METADATA_DIR_NAME,
        record.job_id,
        tracked_paths::LOGS_DIR_NAME
    );
    out.batch_log =
        PathBuf::from(redactor.scrub_path_value(&record.batch_log.to_string_lossy(), &batch_rel));
    out.batch_log_managed = false;
    out.service_logs = record
        .service_logs
        .iter()
        .map(|(svc, path)| {
            let base = path
                .file_name()
                .and_then(|n| n.to_str())
                .map(String::from)
                .unwrap_or_else(|| tracked_paths::log_file_name_for_service(svc));
            let rel = format!(
                "{}/{}/{}/{base}",
                tracked_paths::METADATA_DIR_NAME,
                record.job_id,
                tracked_paths::LOGS_DIR_NAME
            );
            let scrubbed = redactor.scrub_path_value(&path.to_string_lossy(), &rel);
            (svc.clone(), PathBuf::from(scrubbed))
        })
        .collect();
    if let Some(old_export) = record.artifact_export_dir.as_deref() {
        let replacement = if artifacts_included {
            format!(
                "{}/{}/{}/{}",
                tracked_paths::METADATA_DIR_NAME,
                record.job_id,
                tracked_paths::ARTIFACTS_DIR_NAME,
                tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME
            )
        } else {
            "<redacted-artifacts-dir>".to_string()
        };
        let clean = redactor.scrub_path_value(old_export, &replacement);
        out.artifact_export_dir = artifacts_included.then_some(clean);
    }
    if let Some(old_resume) = record.resume_dir.as_ref() {
        let _ = redactor.scrub_path_value(&old_resume.to_string_lossy(), "");
        out.resume_dir = None;
    }
    out.command_override = None;
    // Scrub host-identifying cached artifact paths (absolute cache/scratch paths).
    out.cached_artifacts = record
        .cached_artifacts
        .iter()
        .map(|path| {
            let base = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("artifact");
            let replacement = format!("<redacted-cache-dir>/{base}");
            PathBuf::from(redactor.scrub_path_value(&path.to_string_lossy(), &replacement))
        })
        .collect();
    // Pseudonymize cluster profile name so site/cluster identity does not leak.
    out.cluster_profile = record
        .cluster_profile
        .as_deref()
        .map(|profile| redactor.pseudonymize_identifier(RedactKind::ClusterProfile, profile));
    // Scrub local host paths and potentially sensitive branch strings in provenance
    // while retaining content digests, tool versions, commit SHAs, and remote OCI refs.
    if let Some(prov) = out.provenance.as_mut() {
        if let Some(git) = prov.git.as_mut() {
            git.branch = None;
        }
        for (svc, image_ref) in &mut prov.image_refs {
            if !crate::job::model::public_image_reference(image_ref) {
                let replacement = format!("<redacted-image:{svc}>");
                *image_ref = redactor.scrub_path_value(image_ref, &replacement);
            } else {
                *image_ref = redactor.scrub_text(image_ref, &options.known_secrets).0;
            }
        }
        let scrubbed_staged: BTreeMap<String, String> = prov
            .staged_inputs
            .iter()
            .map(|(uri, digest)| {
                let clean_uri = redactor.pseudonymize_identifier(RedactKind::StagedInput, uri);
                let clean_digest = redactor.scrub_text(digest, &options.known_secrets).0;
                (clean_uri, clean_digest)
            })
            .collect();
        prov.staged_inputs = scrubbed_staged;
        for wrap in prov.service_wraps.values_mut() {
            wrap.label = crate::job::provenance::wrap_tool_label(&wrap.label);
        }
    }
    if let Some(lineage) = out.lineage.as_mut()
        && let Some(parent_compose) = lineage.parent_compose_file.as_ref()
    {
        let base = parent_compose
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("compose.yaml");
        let clean = redactor.scrub_path_value(&parent_compose.to_string_lossy(), base);
        lineage.parent_compose_file = Some(PathBuf::from(clean));
    }
    out.config_snapshot_yaml = record
        .config_snapshot_yaml
        .as_deref()
        .filter(|_| record.kind == SubmissionKind::Main)
        .and_then(|snapshot| {
            redact_config_snapshot_yaml_with_scope(
                snapshot,
                redactor,
                &options.known_secrets,
                fingerprint_scope_key,
            )
        });
    out
}
