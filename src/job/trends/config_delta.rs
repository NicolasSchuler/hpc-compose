//! Redacted effective-config snapshot flattening and consecutive-run delta
//! summarization for experiment trend reports.

use std::collections::{BTreeMap, BTreeSet};

use crate::job::model::public_config_value;

pub(super) const MAX_CONFIG_DELTAS_PER_RUN: usize = 3;

pub(super) fn raw_yaml_looks_publish_redacted(raw: &str) -> bool {
    raw.contains("redacted_fingerprints:")
        || raw.contains("<redacted-cache-dir>")
        || raw.contains("<redacted-image:")
        || raw.contains("<redacted-wrap:")
        || raw.contains("<redacted:")
}

pub(super) fn flatten_yaml_snapshot(yaml: &str) -> Option<BTreeMap<String, String>> {
    let mut value = crate::spec::parse_upgraded_snapshot_yaml(yaml).ok()?;
    crate::redaction::redact_yaml_value(&mut value, &BTreeSet::new(), false);
    let mut out = BTreeMap::new();
    let mut path = Vec::new();
    flatten_yaml_value(&value, &mut path, &mut out);
    Some(out)
}

fn is_redacted_fingerprint_token(value: &str) -> bool {
    value
        .strip_prefix("<redacted:")
        .and_then(|rest| rest.strip_suffix('>'))
        .is_some_and(|hex| {
            hex.len() == 8 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

pub(super) fn flatten_yaml_value<'a>(
    value: &'a serde_norway::Value,
    path: &mut Vec<&'a str>,
    out: &mut BTreeMap<String, String>,
) {
    match value {
        serde_norway::Value::Mapping(map) => {
            for (k, v) in map {
                let Some(key) = k.as_str() else {
                    continue;
                };
                path.push(key);
                flatten_yaml_value(v, path, out);
                path.pop();
            }
        }
        serde_norway::Value::Sequence(seq) => {
            if path.is_empty() {
                return;
            }
            let rendered: Vec<String> = seq.iter().map(compact_yaml_scalar).collect();
            let joined = format!("[{}]", rendered.join(", "));
            if public_config_value(path, &joined) {
                out.insert(path.join("."), joined);
            }
        }
        _ => {
            if path.is_empty() {
                return;
            }
            let rendered = compact_yaml_scalar(value);
            if rendered != crate::redaction::REDACTED_PLACEHOLDER
                && (public_config_value(path, &rendered)
                    || (path.first() == Some(&"redacted_fingerprints")
                        && is_redacted_fingerprint_token(&rendered)))
            {
                out.insert(path.join("."), rendered);
            }
        }
    }
}

fn sanitize_scalar_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if matches!(ch, '\n' | '\r' | '\t') {
            out.push(' ');
        } else if !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

fn compact_yaml_scalar(value: &serde_norway::Value) -> String {
    match value {
        serde_norway::Value::Null => "null".to_string(),
        serde_norway::Value::Bool(b) => b.to_string(),
        serde_norway::Value::Number(n) => n.to_string(),
        serde_norway::Value::String(s) => sanitize_scalar_text(s),
        _ => sanitize_scalar_text(serde_norway::to_string(value).unwrap_or_default().trim()),
    }
}

fn short_config_key(path: &str) -> &str {
    path.rsplit('.').next().unwrap_or(path)
}

pub(super) fn truncate_inline(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

pub(super) fn format_changed_pair(old: &str, new: &str, max_chars: usize) -> String {
    let old_chars: Vec<char> = old.chars().collect();
    let new_chars: Vec<char> = new.chars().collect();
    if old_chars.len() <= max_chars && new_chars.len() <= max_chars {
        return format!("{old}→{new}");
    }
    let common_prefix = old_chars
        .iter()
        .zip(&new_chars)
        .take_while(|(a, b)| a == b)
        .count();
    if common_prefix >= 6 {
        let old_tail: String = old_chars[common_prefix..].iter().collect();
        let new_tail: String = new_chars[common_prefix..].iter().collect();
        let tail_budget = max_chars.saturating_sub(1).max(4);
        return format!(
            "…{}→…{}",
            truncate_inline(&old_tail, tail_budget),
            truncate_inline(&new_tail, tail_budget)
        );
    }
    format!(
        "{}→{}",
        truncate_inline(old, max_chars),
        truncate_inline(new, max_chars)
    )
}

pub(super) fn summarize_config_deltas(
    prev: &BTreeMap<String, String>,
    curr: &BTreeMap<String, String>,
) -> (Vec<String>, usize) {
    let mut keys: BTreeSet<&str> = BTreeSet::new();
    for k in prev.keys() {
        keys.insert(k.as_str());
    }
    for k in curr.keys() {
        keys.insert(k.as_str());
    }
    let mut diffs = Vec::new();
    for key in keys {
        // Ignore pure noise fields like cache_dir paths if redacted or identical.
        let p = prev.get(key);
        let c = curr.get(key);
        if p == c {
            continue;
        }
        if let Some(fp_path) = key.strip_prefix("redacted_fingerprints.") {
            let label = fp_path.strip_prefix("services.").unwrap_or(fp_path);
            let desc = match (p, c) {
                (Some(_), Some(_)) => format!("{label} (redacted changed)"),
                (None, Some(_)) => format!("+{label} (redacted)"),
                (Some(_), None) => format!("-{label} (redacted)"),
                (None, None) => continue,
            };
            diffs.push(desc);
            continue;
        }
        let short_k = short_config_key(key);
        let desc = match (p, c) {
            (Some(old), Some(new)) => format!("{short_k}={}", format_changed_pair(old, new, 14)),
            (None, Some(new)) => format!("+{short_k}={}", truncate_inline(new, 16)),
            (Some(_), None) => format!("-{short_k}"),
            (None, None) => continue,
        };
        diffs.push(desc);
    }
    let total = diffs.len();
    diffs.truncate(MAX_CONFIG_DELTAS_PER_RUN);
    (diffs, total)
}
