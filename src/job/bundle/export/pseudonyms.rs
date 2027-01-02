//! Pre-export pseudonym reservation across submission records, state, events, and metric streams.

use std::path::Path;

use anyhow::Result;

use crate::job::bundle::allowlist::{ALLOWLISTED_METRIC_FILES, RunBundleExportOptions};
use crate::job::events::JobEvent;
use crate::job::model::SubmissionRecord;
use crate::job::record::{events_path_for_record_bounded, state_path_for_record_bounded};
use crate::job::telemetry::{
    HostFacts, host_facts_path_for_record_bounded, metrics_dir_for_record_bounded,
};
use crate::redaction::{PublishRedactor, RedactKind};
use crate::tracked_paths::MetricsFile;

use super::{checked_source_dir, read_source_string_checked};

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
pub(in crate::job::bundle) fn preregister_pseudonyms(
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
