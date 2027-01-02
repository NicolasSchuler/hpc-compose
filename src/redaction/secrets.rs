//! Secret-value, environment-map, and structured JSON/YAML redaction helpers.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

/// Placeholder substituted for every redacted secret value. Shared so code
/// that *detects* redacted output (e.g. the spec-diff redaction note) cannot
/// drift from the substitution itself.
pub(crate) const REDACTED_PLACEHOLDER: &str = "<redacted>";

/// Placeholder substituted for redacted host filesystem paths in publish-safe
/// bundles and reports.
pub(crate) const REDACTED_PATH_PLACEHOLDER: &str = "<redacted-path>";

/// Placeholder substituted for redacted `slurm.cache_dir` values in
/// publish-safe bundles and reports.
pub(crate) const REDACTED_CACHE_DIR_PLACEHOLDER: &str = "<redacted-cache-dir>";

/// Shortest value of a credential-named variable that is also hidden *by
/// value* wherever it appears (bundle export). Such variables come from
/// settings, profiles and the whole process environment, where names match
/// the heuristic without holding credentials: a login node's
/// `XDG_SESSION_ID=3`, `XDG_SESSION_TYPE=tty` or `XDG_SESSION_CLASS=user`
/// would otherwise blank every `"3"`, `"tty"` or `"user"` in an exported
/// spec. Values declared through `secrets:` are hidden by value at any length,
/// and a credential-named key is always hidden by name.
const MIN_NAME_MATCHED_SECRET_VALUE_LEN: usize = 8;

/// Minimum length for a secret *value* to be scrubbed as a free-form substring.
/// Very short values (e.g. `1`, `dev`, a single path segment) are not
/// meaningfully secret and a blind `String::replace` of them over-redacts
/// unrelated diagnostic text. Name-matched sensitive keys are still fully
/// redacted regardless of length (that path does not call this function).
pub(super) const MIN_SUBSTRING_REDACTION_LEN: usize = 4;

/// Sequence-valued keys whose `[KEY, VALUE]` pair elements are redacted by key
/// name in both JSON and YAML diagnostic payloads.
const ENV_PAIR_KEYS: &[&str] = &["environment", "env"];

/// Canonical publish-safe placeholder for a private or local container image
/// reference belonging to `service`.
#[must_use]
pub(crate) fn redacted_image_placeholder(service: &str) -> String {
    format!("<redacted-image:{service}>")
}

/// Returns `true` when `value` is a public registry image reference safe to
/// preserve verbatim in publish-safe bundles and reports, rejecting local
/// filesystem paths, image archives (`.sqsh`/`.squashfs`/`.sif`), credentials,
/// query strings, and non-OCI URI schemes.
#[must_use]
pub(crate) fn is_public_image_ref(value: &str) -> bool {
    let name = if let Some((name, digest)) = value.split_once("@sha256:") {
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return false;
        }
        name
    } else {
        value
    };
    if name.is_empty()
        || name.contains('@')
        || value.contains(char::is_whitespace)
        || value.contains(['?', '#', '{', '[', '\\'])
        || ["/", "./", "../", "~/"]
            .iter()
            .any(|prefix| value.starts_with(prefix))
    {
        return false;
    }
    let without_scheme = if let Some((scheme, rest)) = name.split_once("://") {
        if !matches!(scheme, "docker" | "dockerd" | "podman") || rest.is_empty() {
            return false;
        }
        rest
    } else {
        name
    };
    if without_scheme.contains("://")
        || without_scheme.starts_with('/')
        || without_scheme.split('/').any(|seg| seg == "..")
    {
        return false;
    }
    let lower = without_scheme.to_ascii_lowercase();
    ![".sqsh", ".squashfs", ".sif"]
        .iter()
        .any(|ext| lower.ends_with(ext))
}

/// Structural origin of an interpolated or environment value for redaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValueOrigin {
    /// Declared via the top-level `secrets:` block; always redacted regardless
    /// of key name.
    DeclaredSecret,
    /// Ordinary variable or environment entry; redacted by name heuristic or
    /// value match against known secrets.
    Standard,
}

/// Returns `true` when *name* matches the sensitive-name heuristic.
#[must_use]
pub(crate) fn is_sensitive_name(name: &str) -> bool {
    crate::domain::is_sensitive_name(name)
}

/// The values of credential-named variables in `vars` that are long enough to
/// be credentials (see [`MIN_NAME_MATCHED_SECRET_VALUE_LEN`]), for
/// value-based redaction. Also registers each value's trimmed form and every
/// trimmed line of multiline secrets (such as PEM private keys) meeting the
/// minimum length threshold.
#[must_use]
pub(crate) fn name_matched_secret_values<'a>(
    vars: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> BTreeSet<String> {
    let mut values = BTreeSet::new();
    for (name, value) in vars {
        if !is_sensitive_name(name) {
            continue;
        }
        let trimmed = value.trim();
        if trimmed.chars().count() < MIN_NAME_MATCHED_SECRET_VALUE_LEN {
            continue;
        }
        values.insert(value.clone());
        if trimmed != value.as_str() {
            values.insert(trimmed.to_string());
        }
        if value.contains('\n') || value.contains('\r') {
            for line in value.lines() {
                let line_trimmed = line.trim();
                if line_trimmed.chars().count() >= MIN_NAME_MATCHED_SECRET_VALUE_LEN {
                    values.insert(line_trimmed.to_string());
                }
            }
        }
    }
    values
}

/// Returns `true` when a value with *name* and *origin* must be redacted.
/// [`ValueOrigin::DeclaredSecret`] is always sensitive regardless of name.
#[must_use]
pub(super) fn is_sensitive(name: &str, origin: ValueOrigin) -> bool {
    match origin {
        ValueOrigin::DeclaredSecret => true,
        ValueOrigin::Standard => is_sensitive_name(name),
    }
}

/// Returns the redacted value for a single env entry unless values are shown.
#[must_use]
pub(crate) fn redact_value(
    name: &str,
    value: &str,
    origin: ValueOrigin,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> String {
    if show_values {
        return value.to_string();
    }
    if is_sensitive(name, origin) {
        REDACTED_PLACEHOLDER.to_string()
    } else {
        redact_secret_value(value, secret_values)
    }
}

/// Redacts sensitive values in a service `environment` map. A value is
/// redacted when its key matches the sensitive-name heuristic, or when the
/// value equals or embeds a known resolved secret value (so
/// `TOKEN: ${hf_token}` and `DATABASE_URL: postgres://u:${db_pass}@db/prod`
/// are hidden even when the key is benign).
#[must_use]
pub(crate) fn redact_env_map(
    map: &BTreeMap<String, String>,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> BTreeMap<String, String> {
    map.iter()
        .map(|(key, value)| {
            (
                key.clone(),
                redact_value(
                    key,
                    value,
                    ValueOrigin::Standard,
                    secret_values,
                    show_values,
                ),
            )
        })
        .collect()
}

/// Redacts known secret substrings from a free-form string unless values are
/// explicitly shown.
#[must_use]
pub(crate) fn redact_freeform_string(
    value: &str,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> String {
    if show_values {
        value.to_string()
    } else {
        redact_secret_value(value, secret_values)
    }
}

/// Serializes a value to JSON and redacts sensitive strings anywhere in that
/// diagnostic surface.
pub(crate) fn redacted_json_value<T>(
    value: &T,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> serde_json::Result<serde_json::Value>
where
    T: Serialize,
{
    let mut value = serde_json::to_value(value)?;
    redact_json_value(&mut value, secret_values, show_values);
    Ok(value)
}

/// Serializes a value to YAML and redacts sensitive strings anywhere in that
/// diagnostic surface.
pub(crate) fn redacted_yaml_value<T>(
    value: &T,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> serde_norway::Result<serde_norway::Value>
where
    T: Serialize,
{
    let mut value = serde_norway::to_value(value)?;
    redact_yaml_value(&mut value, secret_values, show_values);
    Ok(value)
}

/// Redacts sensitive strings in a JSON value in place.
pub(super) fn redact_json_value(
    value: &mut serde_json::Value,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) {
    if show_values {
        return;
    }
    redact_json_value_inner(value, secret_values, None, false);
}

/// Redacts sensitive strings in a YAML value in place.
pub(crate) fn redact_yaml_value(
    value: &mut serde_norway::Value,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) {
    if show_values {
        return;
    }
    redact_yaml_value_inner(value, secret_values, None, false);
}

fn is_env_pair_key(parent_key: Option<&str>) -> bool {
    parent_key.is_some_and(|key| ENV_PAIR_KEYS.contains(&key))
}

fn redact_string_with_sensitivity(
    current: &str,
    sensitive: bool,
    secret_values: &BTreeSet<String>,
) -> String {
    if sensitive {
        REDACTED_PLACEHOLDER.to_string()
    } else {
        redact_secret_value(current, secret_values)
    }
}

fn redact_json_value_inner(
    value: &mut serde_json::Value,
    secret_values: &BTreeSet<String>,
    parent_key: Option<&str>,
    parent_sensitive: bool,
) {
    let sensitive = parent_sensitive || parent_key.is_some_and(is_sensitive_name);
    match value {
        serde_json::Value::String(current) => {
            *current = redact_string_with_sensitivity(current, sensitive, secret_values);
        }
        serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            if sensitive {
                *value = serde_json::Value::String(REDACTED_PLACEHOLDER.to_string());
            }
        }
        serde_json::Value::Array(items) => {
            redact_json_env_pairs(items, parent_key, secret_values);
            for item in items {
                redact_json_value_inner(item, secret_values, None, sensitive);
            }
        }
        serde_json::Value::Object(entries) => {
            for (key, child) in entries {
                redact_json_value_inner(child, secret_values, Some(key), false);
            }
        }
        serde_json::Value::Null => {}
    }
}

fn redact_json_env_pairs(
    items: &mut [serde_json::Value],
    parent_key: Option<&str>,
    secret_values: &BTreeSet<String>,
) {
    if !is_env_pair_key(parent_key) {
        return;
    }
    for item in items {
        let serde_json::Value::Array(pair) = item else {
            continue;
        };
        let Some(env_key) = pair.first().and_then(serde_json::Value::as_str) else {
            continue;
        };
        let env_key = env_key.to_string();
        if let Some(env_value) = pair.get_mut(1) {
            match env_value {
                serde_json::Value::String(current) => {
                    *current = redact_string_for_key(Some(&env_key), current, secret_values);
                }
                serde_json::Value::Bool(_) | serde_json::Value::Number(_)
                    if is_sensitive_name(&env_key) =>
                {
                    *env_value = serde_json::Value::String(REDACTED_PLACEHOLDER.to_string());
                }
                _ => {}
            }
        }
    }
}

fn redact_yaml_value_inner(
    value: &mut serde_norway::Value,
    secret_values: &BTreeSet<String>,
    parent_key: Option<&str>,
    parent_sensitive: bool,
) {
    let sensitive = parent_sensitive || parent_key.is_some_and(is_sensitive_name);
    match value {
        serde_norway::Value::String(current) => {
            *current = redact_string_with_sensitivity(current, sensitive, secret_values);
        }
        serde_norway::Value::Bool(_) | serde_norway::Value::Number(_) => {
            if sensitive {
                *value = serde_norway::Value::String(REDACTED_PLACEHOLDER.to_string());
            }
        }
        serde_norway::Value::Sequence(items) => {
            redact_yaml_env_pairs(items, parent_key, secret_values);
            for item in items {
                redact_yaml_value_inner(item, secret_values, None, sensitive);
            }
        }
        serde_norway::Value::Mapping(entries) => {
            for (key, child) in entries {
                redact_yaml_value_inner(child, secret_values, key.as_str(), false);
            }
        }
        serde_norway::Value::Tagged(tagged) => {
            redact_yaml_value_inner(
                &mut tagged.value,
                secret_values,
                parent_key,
                parent_sensitive,
            );
        }
        serde_norway::Value::Null => {}
    }
}

fn redact_yaml_env_pairs(
    items: &mut [serde_norway::Value],
    parent_key: Option<&str>,
    secret_values: &BTreeSet<String>,
) {
    if !is_env_pair_key(parent_key) {
        return;
    }
    for item in items {
        let serde_norway::Value::Sequence(pair) = item else {
            continue;
        };
        let Some(env_key) = pair.first().and_then(serde_norway::Value::as_str) else {
            continue;
        };
        let env_key = env_key.to_string();
        if let Some(env_value) = pair.get_mut(1) {
            match env_value {
                serde_norway::Value::String(current) => {
                    *current = redact_string_for_key(Some(&env_key), current, secret_values);
                }
                serde_norway::Value::Bool(_) | serde_norway::Value::Number(_)
                    if is_sensitive_name(&env_key) =>
                {
                    *env_value = serde_norway::Value::String(REDACTED_PLACEHOLDER.to_string());
                }
                _ => {}
            }
        }
    }
}

fn redact_string_for_key(
    key: Option<&str>,
    value: &str,
    secret_values: &BTreeSet<String>,
) -> String {
    redact_string_with_sensitivity(value, key.is_some_and(is_sensitive_name), secret_values)
}

fn redact_secret_value(value: &str, secret_values: &BTreeSet<String>) -> String {
    if secret_values.contains(value) {
        REDACTED_PLACEHOLDER.to_string()
    } else {
        redact_secret_substrings(value, secret_values)
    }
}

pub(super) fn replace_secret_substrings_with_sorted<S: AsRef<str>>(
    text: &str,
    secrets: &[S],
) -> Option<(String, usize)> {
    if secrets.is_empty() || !secrets.iter().any(|secret| text.contains(secret.as_ref())) {
        return None;
    }

    // Never re-redact an existing redaction placeholder even when a declared
    // secret happens to be `"redacted"` or another substring of it.
    let mut protected: Vec<(usize, usize)> = Vec::new();
    let mut scan = 0usize;
    while let Some(rel) = text[scan..].find('<') {
        let pos = scan + rel;
        let rest = &text[pos..];
        if rest.starts_with(REDACTED_PLACEHOLDER) {
            let end = pos + REDACTED_PLACEHOLDER.len();
            protected.push((pos, end));
            scan = end;
        } else if rest.starts_with(REDACTED_PATH_PLACEHOLDER) {
            let end = pos + REDACTED_PATH_PLACEHOLDER.len();
            protected.push((pos, end));
            scan = end;
        } else {
            scan = pos + 1;
        }
    }

    // Collect every match range across all secrets so overlapping secrets
    // (e.g. `abcdef` and `cdefgh12345` in `abcdefgh12345`) merge and leave no
    // unredacted tail.
    let mut ranges: Vec<(usize, usize)> = Vec::new();
    for secret in secrets {
        let secret = secret.as_ref();
        if secret.is_empty() {
            continue;
        }
        let mut search = 0usize;
        while let Some(rel) = text[search..].find(secret) {
            let start = search + rel;
            let end = start + secret.len();
            let overlaps_protected = protected.iter().any(|&(ps, pe)| start < pe && end > ps);
            if !overlaps_protected {
                ranges.push((start, end));
            }
            let step = text[start..].chars().next().map_or(1, char::len_utf8);
            search = start + step;
        }
    }

    if ranges.is_empty() {
        return None;
    }
    ranges.sort_unstable();

    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        if let Some(last) = merged.last_mut()
            && start < last.1
        {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }

    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    for &(start, end) in &merged {
        out.push_str(&text[cursor..start]);
        out.push_str(REDACTED_PLACEHOLDER);
        cursor = end;
    }
    out.push_str(&text[cursor..]);
    Some((out, merged.len()))
}

fn replace_secret_substrings_single_pass(
    text: &str,
    secret_values: &BTreeSet<String>,
) -> (String, usize) {
    let mut secrets: Vec<&str> = secret_values
        .iter()
        .map(String::as_str)
        .filter(|secret| {
            secret.len() >= MIN_SUBSTRING_REDACTION_LEN && *secret != REDACTED_PLACEHOLDER
        })
        .collect();
    if secrets.is_empty() {
        return (text.to_string(), 0);
    }
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    replace_secret_substrings_with_sorted(text, &secrets).unwrap_or_else(|| (text.to_string(), 0))
}

pub(super) fn redact_secret_substrings(value: &str, secret_values: &BTreeSet<String>) -> String {
    replace_secret_substrings_single_pass(value, secret_values).0
}
