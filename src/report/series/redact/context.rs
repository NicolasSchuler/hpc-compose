//! Shared redaction context, path-root registration, and JSON string scrubbing
//! for live single-run report redaction.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use crate::job::{RecordedTelemetry, SubmissionRecord};
use crate::redaction::{PublishRedactor, is_public_image_ref, redacted_image_placeholder};

pub(super) struct RedactCtx<'a> {
    pub(super) redactor: &'a mut PublishRedactor,
    pub(super) secrets: &'a BTreeSet<String>,
}

impl RedactCtx<'_> {
    pub(super) fn scrub(&mut self, value: &mut String) {
        let (clean, _) = self.redactor.scrub_text(value, self.secrets);
        *value = clean;
    }

    pub(super) fn scrub_opt(&mut self, value: &mut Option<String>) {
        if let Some(text) = value.as_mut() {
            self.scrub(text);
        }
    }

    pub(super) fn scrub_image_ref(&mut self, service: &str, image_ref: &mut String) {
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
pub(in super::super) fn collect_raw_hosts_and_uuids_from_samples(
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
pub(in super::super) fn scrub_json_value_strings(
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

pub(super) fn register_record_path_roots(
    redactor: &mut PublishRedactor,
    record: &SubmissionRecord,
) {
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
