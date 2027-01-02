//! Publish-safe effective config snapshot redaction and keyed redacted-field fingerprinting.

use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};

use crate::job::model::SubmissionRecord;
use crate::redaction::{
    PublishRedactor, REDACTED_CACHE_DIR_PLACEHOLDER, REDACTED_PLACEHOLDER, RedactKind,
    is_public_image_ref, redact_yaml_value, redacted_image_placeholder,
};

use super::scrub::{
    scrub_json_strings_with_sensitive_keys, scrub_yaml_for_fingerprint,
    scrub_yaml_strings_recursive,
};

/// Derives a deterministic per-export 256-bit scope key for redacted field
/// fingerprints. All jobs exported in the same bundle share this key so
/// identical stripped values produce matching `<redacted:xxxxxxxx>`
/// fingerprints and differing values produce distinct fingerprints, while
/// unrelated bundles use distinct keys and identical repeated exports remain
/// byte-deterministic.
pub(in crate::job::bundle) fn compute_export_fingerprint_scope_key(
    records: &[SubmissionRecord],
) -> [u8; 32] {
    let mut keys: Vec<(&str, u64)> = records
        .iter()
        .map(|r| (r.job_id.as_str(), r.submitted_at))
        .collect();
    keys.sort_unstable();
    let mut hasher = Sha256::new();
    hasher.update(b"hpc-compose-redact-scope-v1\0");
    for (job_id, submitted_at) in keys {
        hasher.update(job_id.as_bytes());
        hasher.update(b":");
        hasher.update(submitted_at.to_be_bytes());
        hasher.update(b"\0");
    }
    hasher.finalize().into()
}

pub(in crate::job::bundle) fn is_redacted_fingerprint_token(value: &str) -> bool {
    value
        .strip_prefix("<redacted:")
        .and_then(|rest| rest.strip_suffix('>'))
        .is_some_and(|hex| {
            hex.len() == 8 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

fn canonical_yaml_json_bytes(value: &serde_norway::Value) -> Option<String> {
    fn sort_json(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let mut entries: Vec<(String, serde_json::Value)> =
                    map.into_iter().map(|(k, v)| (k, sort_json(v))).collect();
                entries.sort_by(|a, b| a.0.cmp(&b.0));
                serde_json::Value::Object(entries.into_iter().collect())
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(sort_json).collect())
            }
            other => other,
        }
    }
    let json = serde_json::to_value(value).ok()?;
    serde_json::to_string(&sort_json(json)).ok()
}

fn compute_redacted_field_fingerprint(
    scope_key: &[u8],
    field_path: &str,
    canonical_payload: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"hpc-compose-redact-fp-v1\0");
    hasher.update(scope_key);
    hasher.update(b"\0");
    hasher.update(field_path.as_bytes());
    hasher.update(b"\0");
    hasher.update(canonical_payload.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("<redacted:{}>", &digest[..8])
}

/// Retain the resource, topology and phase fields consumed by offline
/// analysis, recording keyed `<redacted:xxxxxxxx>` fingerprints under
/// `redacted_fingerprints` for stripped non-structural fields (`environment`,
/// `command`, `entrypoint`, `script`, `volumes`, `prepare`, `working_dir`,
/// `readiness.url`, `readiness.pattern`, `readiness.command`) so diffs can
/// distinguish unchanged vs changed inputs without revealing raw values.
#[cfg(test)]
pub(in crate::job::bundle) fn redact_config_snapshot_yaml(
    raw_yaml: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> Option<String> {
    redact_config_snapshot_yaml_with_scope(raw_yaml, redactor, known_secrets, b"unit-export-scope")
}

pub(in crate::job::bundle) fn redact_config_snapshot_yaml_with_scope(
    raw_yaml: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
    scope_key: &[u8],
) -> Option<String> {
    use serde_norway::Value;
    let mut doc: Value = serde_norway::from_str(raw_yaml).ok()?;
    redact_yaml_value(&mut doc, known_secrets, false);
    let root = doc.as_mapping_mut()?;

    // Preserve any pre-existing valid fingerprints when re-exporting an already
    // published bundle, and accumulate new fingerprints for stripped fields.
    let mut fingerprints: BTreeMap<String, String> = BTreeMap::new();
    if let Some(existing_fps) = root
        .get("redacted_fingerprints")
        .and_then(Value::as_mapping)
    {
        for (k, v) in existing_fps {
            if let (Some(path), Some(tok)) = (k.as_str(), v.as_str())
                && is_redacted_fingerprint_token(tok)
            {
                fingerprints.insert(path.to_string(), tok.to_string());
            }
        }
    }

    root.retain(|key, _| {
        matches!(
            key.as_str(),
            Some("name" | "runtime" | "x-slurm" | "slurm" | "services")
        )
    });
    if let Some(runtime) = root.get_mut("runtime") {
        runtime
            .as_mapping_mut()?
            .retain(|key, _| matches!(key.as_str(), Some("backend" | "gpu")));
    }
    let resource = |key: &Value| {
        matches!(
            key.as_str(),
            Some(
                "nodes"
                    | "ntasks"
                    | "ntasks_per_node"
                    | "cpus_per_task"
                    | "mem"
                    | "gres"
                    | "gpus"
                    | "gpus_per_node"
                    | "gpus_per_task"
                    | "cpus_per_gpu"
                    | "mem_per_gpu"
                    | "gpu_bind"
                    | "cpu_bind"
                    | "mem_bind"
                    | "distribution"
                    | "hint"
                    | "parallelism"
            )
        )
    };
    // Site identifier aliases are restored after the free-text scrub below,
    // which must never map an alias a second time.
    let mut aliased_slurm_fields: Vec<(&'static str, &'static str, Value)> = Vec::new();
    for section in ["slurm", "x-slurm"] {
        let Some(slurm) = root.get_mut(section) else {
            continue;
        };
        let slurm = slurm.as_mapping_mut()?;
        slurm.retain(|key, _| {
            resource(key)
                || matches!(
                    key.as_str(),
                    Some(
                        "resources"
                            | "job_name"
                            | "account"
                            | "partition"
                            | "qos"
                            | "reservation"
                            | "time"
                            | "array"
                            | "requeue"
                            | "cache_dir"
                            | "metrics"
                            | "watchdog"
                            | "complete_on"
                            | "phases"
                            | "extract"
                            | "teardown_grace"
                            | "teardown_grace_seconds"
                    )
                )
        });
        for (field, kind) in [
            ("account", RedactKind::Account),
            ("partition", RedactKind::Partition),
            ("qos", RedactKind::Qos),
            ("reservation", RedactKind::Reservation),
        ] {
            pseudonymize_yaml_str_field(slurm, field, kind, redactor);
            if let Some(alias) = slurm.get(field) {
                aliased_slurm_fields.push((section, field, alias.clone()));
            }
        }
        scrub_yaml_path_field(slurm, "cache_dir", REDACTED_CACHE_DIR_PLACEHOLDER, redactor);
        if let Some(phases) = slurm.get_mut("phases") {
            if let Some(entries) = phases.as_sequence_mut() {
                for phase in entries {
                    for trigger in ["enter", "exit"] {
                        if let Some(pattern) =
                            phase.get_mut(trigger).and_then(|t| t.get_mut("pattern"))
                        {
                            *pattern = Value::String(REDACTED_PLACEHOLDER.into());
                        }
                    }
                }
            } else {
                slurm.remove("phases");
            }
        }
        if let Some(extract) = slurm.get_mut("extract") {
            if let Some(rules) = extract.as_sequence_mut() {
                for rule in rules {
                    if let Some(pattern) = rule.get_mut("pattern") {
                        *pattern = Value::String(REDACTED_PLACEHOLDER.into());
                    }
                }
            } else {
                slurm.remove("extract");
            }
        }
    }
    if let Some(services) = root.get_mut("services") {
        for (name, service) in services.as_mapping_mut()?.iter_mut() {
            let svc_name = name.as_str().map(str::to_string);
            let service = service.as_mapping_mut()?;
            // Fingerprint stripped non-structural service fields after scrubbing
            // so raw usernames, host paths, hostnames, and inline credentials
            // never enter the hash preimage.
            if let Some(svc) = svc_name.as_deref() {
                for field in [
                    "command",
                    "entrypoint",
                    "script",
                    "volumes",
                    "prepare",
                    "working_dir",
                ] {
                    if let Some(val) = service.get(field)
                        && !val.is_null()
                    {
                        let scrubbed =
                            scrub_yaml_for_fingerprint(val, field, redactor, known_secrets);
                        if let Some(canonical) = canonical_yaml_json_bytes(&scrubbed) {
                            let path = format!("services.{svc}.{field}");
                            let fp =
                                compute_redacted_field_fingerprint(scope_key, &path, &canonical);
                            fingerprints.insert(path, fp);
                        }
                    }
                }
            }
            service.retain(|key, _| {
                matches!(
                    key.as_str(),
                    Some(
                        "depends_on"
                            | "image"
                            | "readiness"
                            | "slurm"
                            | "x-slurm"
                            | "environment"
                            | "wrap"
                    )
                )
            });
            if let Some(wrap) = service.get_mut("wrap") {
                let first_token = match wrap {
                    Value::Sequence(items) => items.first().and_then(Value::as_str),
                    Value::String(raw) => raw.split_whitespace().next(),
                    _ => None,
                };
                let label = first_token
                    .map(crate::job::provenance::wrap_tool_label)
                    .filter(|label| !label.is_empty())
                    .unwrap_or_else(|| "wrapper".to_string());
                let placeholder = format!("<redacted-wrap:{label}>");
                if let Some(token) = first_token {
                    redactor.scrub_path_value(token, &placeholder);
                }
                *wrap = Value::Sequence(vec![Value::String(placeholder)]);
            }
            if let Some(readiness) = service.get_mut("readiness") {
                let keep = readiness.as_mapping_mut().is_some_and(|map| {
                    if let Some(svc) = svc_name.as_deref() {
                        for field in ["url", "pattern", "command"] {
                            if let Some(val) = map.get(field)
                                && !val.is_null()
                            {
                                let scrubbed =
                                    scrub_yaml_for_fingerprint(val, field, redactor, known_secrets);
                                if let Some(canonical) = canonical_yaml_json_bytes(&scrubbed) {
                                    let path = format!("services.{svc}.readiness.{field}");
                                    let fp = compute_redacted_field_fingerprint(
                                        scope_key, &path, &canonical,
                                    );
                                    fingerprints.insert(path, fp);
                                }
                            }
                        }
                    }
                    // Retain only redaction-safe structural fields (never URLs,
                    // log regex patterns, or probe commands that could contain
                    // hostnames or secrets).
                    map.retain(|k, _| {
                        matches!(
                            k.as_str(),
                            Some(
                                "type"
                                    | "port"
                                    | "duration"
                                    | "seconds"
                                    | "status_code"
                                    | "timeout"
                                    | "timeout_seconds"
                            )
                        )
                    });
                    map.get("type").and_then(Value::as_str).is_some()
                });
                if !keep {
                    service.remove("readiness");
                }
            }
            if let Some(environment) = service.get_mut("environment") {
                let mut stripped_env: BTreeMap<String, serde_json::Value> = BTreeMap::new();
                let keep = environment.as_mapping_mut().is_some_and(|settings| {
                    settings.retain(|name, value| {
                        let Some(key_str) = name.as_str() else {
                            return false;
                        };
                        let number = value
                            .as_str()
                            .map(str::to_owned)
                            .or_else(|| value.as_f64().map(|n| n.to_string()));
                        let is_public = number.is_some_and(|v| {
                            crate::job::model::public_numeric_setting(key_str, &v)
                        });
                        if !is_public && let Ok(val_json) = serde_json::to_value(&*value) {
                            stripped_env.insert(key_str.to_string(), val_json);
                        }
                        is_public
                    });
                    !settings.is_empty()
                });
                if !stripped_env.is_empty()
                    && let Some(svc) = svc_name.as_deref()
                {
                    let mut env_obj = serde_json::Value::Object(stripped_env.into_iter().collect());
                    scrub_json_strings_with_sensitive_keys(&mut env_obj, redactor, known_secrets);
                    if let Ok(canonical) = serde_json::to_string(&env_obj) {
                        let path = format!("services.{svc}.environment");
                        let fp = compute_redacted_field_fingerprint(scope_key, &path, &canonical);
                        fingerprints.insert(path, fp);
                    }
                }
                if !keep {
                    service.remove("environment");
                }
            }
            for section in ["slurm", "x-slurm"] {
                if let Some(slurm) = service.get_mut(section) {
                    slurm.as_mapping_mut()?.retain(|key, _| {
                        resource(key)
                            || matches!(
                                key.as_str(),
                                Some("failure_policy" | "placement" | "time_limit")
                            )
                    });
                }
            }
            if let Some(image) = service.get_mut("image")
                && let Some(raw) = image.as_str()
                && !is_public_image_ref(raw)
            {
                let name = name.as_str()?;
                *image = Value::String(
                    redactor.scrub_path_value(raw, &redacted_image_placeholder(name)),
                );
            }
        }
    }
    scrub_yaml_strings_recursive(&mut doc, redactor, known_secrets);
    for (section, field, alias) in aliased_slurm_fields {
        if let Some(slurm) = doc.get_mut(section).and_then(Value::as_mapping_mut) {
            slurm.insert(Value::String(field.to_string()), alias);
        }
    }
    if !fingerprints.is_empty()
        && let Some(root_map) = doc.as_mapping_mut()
    {
        let mut fp_map = serde_norway::Mapping::new();
        for (path, token) in fingerprints {
            fp_map.insert(Value::String(path), Value::String(token));
        }
        root_map.insert(
            Value::String("redacted_fingerprints".to_string()),
            Value::Mapping(fp_map),
        );
    }
    serde_norway::to_string(&doc).ok()
}

fn pseudonymize_yaml_str_field(
    map: &mut serde_norway::Mapping,
    key: &str,
    kind: RedactKind,
    redactor: &mut PublishRedactor,
) {
    let k = serde_norway::Value::String(key.to_string());
    if let Some(val) = map.get_mut(&k)
        && let Some(raw) = val.as_str().map(str::to_string)
        && !raw.trim().is_empty()
    {
        *val = serde_norway::Value::String(redactor.pseudonymize_identifier(kind, &raw));
    }
}

fn scrub_yaml_path_field(
    map: &mut serde_norway::Mapping,
    key: &str,
    replacement: &str,
    redactor: &mut PublishRedactor,
) {
    let k = serde_norway::Value::String(key.to_string());
    if let Some(val) = map.get_mut(&k)
        && let Some(raw) = val.as_str().map(str::to_string)
        && !raw.trim().is_empty()
    {
        *val = serde_norway::Value::String(redactor.scrub_path_value(&raw, replacement));
    }
}
