//! Exporters for host facts, supervisor state, events, annotations, app metrics, and telemetry files.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};

use crate::job::bundle::allowlist::{
    ALLOWLISTED_METRIC_FILES, BundleOmission, ExportedJobRunState, LogOffsetMap,
    RunBundleExportOptions, redact_metric_row, scrub_json_strings_recursive, sha256_bytes,
    write_pretty_json,
};
use crate::job::events::JobEvent;
use crate::job::file_digest::sha256_file;
use crate::job::model::SubmissionRecord;
use crate::job::record::{
    events_path_for_record_bounded, runtime_job_root_for_record, state_path_for_record_bounded,
};
use crate::job::telemetry::{
    HostFacts, host_facts_path_for_record_bounded, metrics_dir_for_record_bounded,
};
use crate::redaction::PublishRedactor;
use crate::secure_io;
use crate::tracked_paths::{self, MetricsFile};

use super::{checked_source_dir, read_source_string_checked};

pub(super) fn export_host_facts(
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

pub(super) fn export_annotations_file(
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

pub(super) fn export_events_file(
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

pub(super) fn export_state_file(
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

pub(super) fn export_app_metrics_file(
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

pub(super) fn export_metrics_dir(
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
