//! Metric-row pseudonymization, offset-preserving log scrubbing, and recursive JSON/YAML scrubbers.

use std::collections::BTreeSet;

use crate::redaction::{PublishRedactor, REDACTED_PLACEHOLDER};
use crate::tracked_paths::MetricsFile;

/// Maps one raw metric field value to its publish-safe alias.
type Pseudonymizer = fn(&mut PublishRedactor, &str) -> String;

/// Aliases the host (and, in `gpu.jsonl`, device) identity of one metric row,
/// then scrubs every other string field. The aliased fields never pass
/// through the free-text scrub: an alias that equals some raw name would be
/// mapped a second time there and merge distinct hosts or devices.
pub(in crate::job::bundle) fn redact_metric_row(
    row: &mut serde_json::Value,
    file_name: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) {
    let Some(obj) = row.as_object_mut() else {
        scrub_json_strings_recursive(row, redactor, known_secrets);
        return;
    };
    let aliased_fields: &[(&str, Pseudonymizer)] = if file_name == MetricsFile::Gpu.file_name() {
        &[
            ("node", PublishRedactor::pseudonymize_hostname),
            ("parent_uuid", PublishRedactor::pseudonymize_gpu_uuid),
            ("uuid", PublishRedactor::pseudonymize_gpu_uuid),
        ]
    } else {
        &[("node", PublishRedactor::pseudonymize_hostname)]
    };
    for (key, pseudonymize) in aliased_fields {
        if let Some(value) = obj.get_mut(*key)
            && let Some(raw) = value.as_str()
        {
            *value = serde_json::Value::String(pseudonymize(redactor, raw));
        }
    }
    for (key, value) in obj.iter_mut() {
        if !aliased_fields.iter().any(|(aliased, _)| aliased == key) {
            scrub_json_strings_recursive(value, redactor, known_secrets);
        }
    }
}

#[derive(Debug, Clone)]
struct LogLineOffsetEntry {
    orig_start: u64,
    orig_end: u64,
    new_start: u64,
    unchanged: bool,
}

#[derive(Debug, Clone, Default)]
pub(in crate::job::bundle) struct LogOffsetMap {
    orig_total_len: u64,
    new_total_len: u64,
    lines: Vec<LogLineOffsetEntry>,
}

impl LogOffsetMap {
    pub(in crate::job::bundle) fn translate(&self, orig_offset: u64) -> Option<u64> {
        if orig_offset == self.orig_total_len {
            return Some(self.new_total_len);
        }
        if orig_offset > self.orig_total_len {
            return None;
        }
        let idx = self
            .lines
            .partition_point(|entry| entry.orig_end <= orig_offset);
        let entry = self.lines.get(idx)?;
        if orig_offset < entry.orig_start || orig_offset >= entry.orig_end {
            return None;
        }
        if orig_offset == entry.orig_start {
            Some(entry.new_start)
        } else if entry.unchanged {
            Some(
                entry
                    .new_start
                    .saturating_add(orig_offset - entry.orig_start),
            )
        } else {
            // Offset points inside a line whose byte length/content was
            // rewritten by redaction; omit rather than pointing to wrong bytes.
            None
        }
    }
}

fn scrub_log_line(
    line_body: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> String {
    let trimmed = line_body.trim();
    if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']')))
        && let Ok(mut val) = serde_json::from_str::<serde_json::Value>(trimmed)
    {
        if scrub_json_strings_with_sensitive_keys(&mut val, redactor, known_secrets) {
            if let Ok(serialized) = serde_json::to_string(&val) {
                return serialized;
            }
        } else {
            // Even when JSON scrubbing made no structural edits, check
            // text-level secret/key rules rather than bypassing them.
            let (scrubbed, changed) = redactor.scrub_text(line_body, known_secrets);
            if changed > 0 || scrubbed != line_body {
                return scrubbed;
            }
            return line_body.to_string();
        }
    }
    redactor.scrub_text(line_body, known_secrets).0
}

pub(in crate::job::bundle) fn scrub_log_bytes_with_offset_map(
    raw_bytes: &[u8],
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> (Vec<u8>, LogOffsetMap) {
    let mut out = Vec::with_capacity(raw_bytes.len());
    let mut lines = Vec::new();
    let mut pos = 0usize;
    while pos < raw_bytes.len() {
        let orig_start = pos;
        let line_end = raw_bytes[pos..]
            .iter()
            .position(|&b| b == b'\n')
            .map_or(raw_bytes.len(), |rel| pos + rel + 1);
        let raw_slice = &raw_bytes[orig_start..line_end];
        let (body_slice, eol_slice) = if raw_slice.ends_with(b"\r\n") {
            (&raw_slice[..raw_slice.len() - 2], &b"\r\n"[..])
        } else if raw_slice.ends_with(b"\n") {
            (&raw_slice[..raw_slice.len() - 1], &b"\n"[..])
        } else {
            (raw_slice, &b""[..])
        };
        let body_text = String::from_utf8_lossy(body_slice);
        let scrubbed_body = scrub_log_line(&body_text, redactor, known_secrets);
        let new_start = out.len();
        out.extend_from_slice(scrubbed_body.as_bytes());
        out.extend_from_slice(eol_slice);
        let unchanged = out[new_start..] == *raw_slice;
        lines.push(LogLineOffsetEntry {
            orig_start: orig_start as u64,
            orig_end: line_end as u64,
            new_start: new_start as u64,
            unchanged,
        });
        pos = line_end;
    }
    let map = LogOffsetMap {
        orig_total_len: raw_bytes.len() as u64,
        new_total_len: out.len() as u64,
        lines,
    };
    (out, map)
}

fn scrub_url_authority_and_query(raw: &str) -> String {
    let Some((scheme, rest)) = raw.split_once("://") else {
        return raw.to_string();
    };
    let (before_query, has_query) = match rest.find(['?', '#']) {
        Some(idx) => (&rest[..idx], true),
        None => (rest, false),
    };
    let (authority, path) = match before_query.find('/') {
        Some(idx) => (&before_query[..idx], &before_query[idx..]),
        None => (before_query, ""),
    };
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    let port_suffix = if let Some(bracket_end) = host_port.rfind(']') {
        host_port[bracket_end + 1..]
            .strip_prefix(':')
            .filter(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
            .map(|p| format!(":{p}"))
            .unwrap_or_default()
    } else {
        host_port
            .rsplit_once(':')
            .map(|(_, p)| p)
            .filter(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
            .map(|p| format!(":{p}"))
            .unwrap_or_default()
    };
    let query_suffix = if has_query {
        format!("?{REDACTED_PLACEHOLDER}")
    } else {
        String::new()
    };
    format!("{scheme}://<redacted-host>{port_suffix}{path}{query_suffix}")
}

fn scrub_yaml_cli_secret_flags(value: &mut serde_norway::Value) {
    match value {
        serde_norway::Value::Sequence(items) => {
            let mut redact_next = false;
            for item in items.iter_mut() {
                let Some(token) = item.as_str() else {
                    redact_next = false;
                    continue;
                };
                if redact_next {
                    *item = serde_norway::Value::String(REDACTED_PLACEHOLDER.to_string());
                    redact_next = false;
                    continue;
                }
                if let Some((flag, _)) = token.split_once('=')
                    && crate::redaction::is_sensitive_cli_flag(flag)
                {
                    *item = serde_norway::Value::String(format!("{flag}={REDACTED_PLACEHOLDER}"));
                    continue;
                }
                if crate::redaction::is_sensitive_cli_flag(token) {
                    redact_next = true;
                }
            }
        }
        serde_norway::Value::String(raw) => {
            let mut redact_next = false;
            let mut out = Vec::new();
            for token in raw.split_whitespace() {
                if redact_next {
                    out.push(REDACTED_PLACEHOLDER.to_string());
                    redact_next = false;
                    continue;
                }
                if let Some((flag, _)) = token.split_once('=')
                    && crate::redaction::is_sensitive_cli_flag(flag)
                {
                    out.push(format!("{flag}={REDACTED_PLACEHOLDER}"));
                    continue;
                }
                if crate::redaction::is_sensitive_cli_flag(token) {
                    redact_next = true;
                }
                out.push(token.to_string());
            }
            if !out.is_empty() {
                *raw = out.join(" ");
            }
        }
        _ => {}
    }
}

pub(super) fn scrub_yaml_for_fingerprint(
    value: &serde_norway::Value,
    field: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> serde_norway::Value {
    let mut scrubbed = value.clone();
    if matches!(field, "command" | "entrypoint") {
        scrub_yaml_cli_secret_flags(&mut scrubbed);
    }
    if field == "url"
        && let Some(raw) = scrubbed.as_str()
    {
        scrubbed = serde_norway::Value::String(scrub_url_authority_and_query(raw));
    }
    scrub_yaml_strings_recursive(&mut scrubbed, redactor, known_secrets);
    scrubbed
}

fn redact_sensitive_yaml_value(value: &mut serde_norway::Value) {
    match value {
        serde_norway::Value::Null => {}
        serde_norway::Value::Sequence(items) => {
            for item in items {
                redact_sensitive_yaml_value(item);
            }
        }
        serde_norway::Value::Mapping(entries) => {
            for (_, v) in entries.iter_mut() {
                redact_sensitive_yaml_value(v);
            }
        }
        serde_norway::Value::Tagged(t) => redact_sensitive_yaml_value(&mut t.value),
        _ => *value = serde_norway::Value::String(REDACTED_PLACEHOLDER.to_string()),
    }
}

pub(super) fn scrub_yaml_strings_recursive(
    value: &mut serde_norway::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) {
    match value {
        serde_norway::Value::String(s) => {
            *s = redactor.scrub_text(s, known_secrets).0;
        }
        serde_norway::Value::Sequence(items) => {
            for item in items {
                scrub_yaml_strings_recursive(item, redactor, known_secrets);
            }
        }
        serde_norway::Value::Mapping(entries) => {
            let old = std::mem::take(entries);
            for (mut k, mut v) in old {
                let raw_key = k.as_str().map(str::to_string);
                scrub_yaml_strings_recursive(&mut k, redactor, known_secrets);
                let clean_key = k.as_str().map(str::to_string);
                if raw_key
                    .as_deref()
                    .is_some_and(crate::redaction::is_sensitive_name)
                    || clean_key
                        .as_deref()
                        .is_some_and(crate::redaction::is_sensitive_name)
                {
                    redact_sensitive_yaml_value(&mut v);
                } else {
                    scrub_yaml_strings_recursive(&mut v, redactor, known_secrets);
                }
                entries.insert(k, v);
            }
        }
        serde_norway::Value::Tagged(t) => {
            scrub_yaml_strings_recursive(&mut t.value, redactor, known_secrets);
        }
        _ => {}
    }
}

fn redact_sensitive_json_value(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> bool {
    match value {
        serde_json::Value::Null => false,
        serde_json::Value::String(s) => {
            if s == REDACTED_PLACEHOLDER {
                false
            } else {
                *s = REDACTED_PLACEHOLDER.to_string();
                true
            }
        }
        serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            *value = serde_json::Value::String(REDACTED_PLACEHOLDER.to_string());
            true
        }
        serde_json::Value::Array(items) => {
            let mut changed = false;
            for item in items {
                changed |= redact_sensitive_json_value(item, redactor, known_secrets);
            }
            changed
        }
        serde_json::Value::Object(entries) => {
            let mut changed = false;
            let old_entries = std::mem::take(entries);
            for (raw_key, mut v) in old_entries {
                let (clean_key, key_hits) = redactor.scrub_text(&raw_key, known_secrets);
                if key_hits > 0 || clean_key != raw_key {
                    changed = true;
                }
                changed |= redact_sensitive_json_value(&mut v, redactor, known_secrets);
                entries.insert(clean_key, v);
            }
            changed
        }
    }
}

/// Scrubs object keys and string values in trusted `hpc-compose` JSON schemas
/// (`annotations.jsonl`, `state.json`, `meta.json`, `app_metrics.jsonl`, metric
/// rows) without key-name redaction that would clobber schema fields such as
/// `author` or citation `token`.
pub(in crate::job::bundle) fn scrub_json_strings_recursive(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> bool {
    scrub_json_strings_inner(value, redactor, known_secrets, false)
}

/// Scrubs untrusted user JSON payloads (such as JSON-structured service log
/// lines and stripped environment maps), additionally replacing values under
/// sensitive keys (`is_sensitive_name`) with `<redacted>`.
pub(super) fn scrub_json_strings_with_sensitive_keys(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> bool {
    scrub_json_strings_inner(value, redactor, known_secrets, true)
}

fn scrub_json_strings_inner(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
    redact_sensitive_keys: bool,
) -> bool {
    match value {
        serde_json::Value::String(s) => {
            let (clean, changed) = redactor.scrub_text(s, known_secrets);
            let modified = changed > 0 || clean != *s;
            *s = clean;
            modified
        }
        serde_json::Value::Array(items) => {
            let mut changed = false;
            for item in items {
                changed |=
                    scrub_json_strings_inner(item, redactor, known_secrets, redact_sensitive_keys);
            }
            changed
        }
        serde_json::Value::Object(entries) => {
            let mut changed = false;
            let old_entries = std::mem::take(entries);
            for (raw_key, mut v) in old_entries {
                let (clean_key, key_hits) = redactor.scrub_text(&raw_key, known_secrets);
                if key_hits > 0 || clean_key != raw_key {
                    changed = true;
                }
                if redact_sensitive_keys
                    && (crate::redaction::is_sensitive_name(&raw_key)
                        || crate::redaction::is_sensitive_name(&clean_key))
                {
                    changed |= redact_sensitive_json_value(&mut v, redactor, known_secrets);
                } else {
                    changed |= scrub_json_strings_inner(
                        &mut v,
                        redactor,
                        known_secrets,
                        redact_sensitive_keys,
                    );
                }
                entries.insert(clean_key, v);
            }
            changed
        }
        _ => false,
    }
}
