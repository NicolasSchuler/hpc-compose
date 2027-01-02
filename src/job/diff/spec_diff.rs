//! Semantic comparison of a current Compose specification against a recorded run snapshot.

use std::collections::BTreeSet;
use std::path::Path;

use anyhow::{Context, Result};
use serde_json::Value;

use crate::job::file_digest::sha256_bytes;
use crate::job::model::public_config_value;

use super::sections::{config_changes, resource_changes, value_label};
use super::{JobDiffChange, SpecDiffOptions, SpecDiffReport};

/// Returns `true` when `path` (a dotted diff path emitted by
/// [`build_spec_diff_report`]) affects structural container-launch settings for
/// `service_name` — runtime backend, shared cache/scratch paths, image,
/// volumes, working directory, or image-prepare recipe — where launching a
/// sibling shell against the drifted local spec would mismatch the live job.
#[must_use]
pub(crate) fn is_structural_shell_drift_path(path: &str, service_name: &str) -> bool {
    if matches!(
        path,
        "runtime"
            | "x-runtime"
            | "x-runtime.backend"
            | "slurm.cache_dir"
            | "slurm.scratch"
            | "x-slurm.cache_dir"
            | "x-slurm.scratch"
    ) || path.starts_with("runtime.")
        || path.starts_with("x-runtime.")
        || path.starts_with("slurm.scratch.")
        || path.starts_with("x-slurm.scratch.")
    {
        return true;
    }
    let service_prefix = format!("services.{service_name}");
    if path == service_prefix {
        return true;
    }
    let Some(rest) = path.strip_prefix(&format!("{service_prefix}.")) else {
        return false;
    };
    matches!(
        rest,
        "image" | "volumes" | "working_dir" | "prepare" | "x-runtime" | "x-enroot"
    ) || rest.starts_with("volumes[")
        || rest.starts_with("volumes.")
        || rest.starts_with("prepare.")
        || rest.starts_with("x-runtime.")
        || rest.starts_with("x-enroot.")
}

/// Builds a semantic diff of the current effective config (`current_yaml`)
/// against the config snapshot recorded on a tracked run (`snapshot_yaml`).
/// Left = the past run's snapshot, right = the current spec.
pub fn build_spec_diff_report(
    job_id: &str,
    submitted_at: u64,
    compose_file: &Path,
    snapshot_yaml: &str,
    current_yaml: &str,
) -> Result<SpecDiffReport> {
    build_spec_diff_report_with_options(
        job_id,
        submitted_at,
        compose_file,
        snapshot_yaml,
        current_yaml,
        &SpecDiffOptions::default(),
    )
}

fn parse_upgraded_snapshot_json(raw: &str) -> Result<Value> {
    let yaml = crate::spec::parse_upgraded_snapshot_yaml(raw)
        .or_else(|_| serde_norway::from_str::<serde_norway::Value>(raw))?;
    serde_json::to_value(yaml).map_err(Into::into)
}

/// Builds a semantic diff like [`build_spec_diff_report`] with optional
/// cross-host normalization controls.
pub fn build_spec_diff_report_with_options(
    job_id: &str,
    submitted_at: u64,
    compose_file: &Path,
    snapshot_yaml: &str,
    current_yaml: &str,
    options: &SpecDiffOptions,
) -> Result<SpecDiffReport> {
    let mut snapshot: Value = parse_upgraded_snapshot_json(snapshot_yaml)
        .with_context(|| format!("config snapshot for job {job_id} could not be parsed as yaml"))?;
    let mut current: Value = parse_upgraded_snapshot_json(current_yaml)
        .context("current effective config could not be parsed as yaml")?;
    let mut notes = Vec::new();
    let archive_redacted = snapshot_is_publish_redacted(&snapshot, Some(snapshot_yaml));
    if archive_redacted && let Some(map) = snapshot.as_object_mut() {
        map.remove("redacted_fingerprints");
    }
    if normalize_spec_diff_cache_dir(&mut snapshot, &mut current, options) {
        notes.push(
            "normalized host-default slurm.cache_dir across laptop and remote cluster; pin an absolute slurm.cache_dir to diff cache paths"
                .to_string(),
        );
    }
    let mut config_changes = config_changes(&snapshot, &current);
    let mut resource_changes = resource_changes(&snapshot, &current);
    let mut redacted_paths: BTreeSet<String> = BTreeSet::new();
    if archive_redacted {
        config_changes.retain(|change| {
            if is_uncomparable_archive_change(change) {
                redacted_paths.insert(change.path.clone());
                false
            } else {
                true
            }
        });
        resource_changes.retain(|change| {
            if is_uncomparable_archive_change(change) {
                redacted_paths.insert(change.path.clone());
                false
            } else {
                true
            }
        });
    }
    let redacted_uncomparable_paths: Vec<String> = redacted_paths.into_iter().collect();
    let redacted_uncomparable_count = redacted_uncomparable_paths.len();
    if redacted_uncomparable_count > 0 {
        notes.push(format!(
            "{redacted_uncomparable_count} field{} not comparable (redacted in archive)",
            if redacted_uncomparable_count == 1 {
                ""
            } else {
                "s"
            }
        ));
    }
    if snapshot_yaml.contains(crate::redaction::REDACTED_PLACEHOLDER)
        || current_yaml.contains(crate::redaction::REDACTED_PLACEHOLDER)
    {
        notes.push(
            "secret values are redacted on both sides; a changed secret does not appear here"
                .to_string(),
        );
    }
    Ok(SpecDiffReport {
        job_id: job_id.to_string(),
        submitted_at,
        compose_file: compose_file.to_path_buf(),
        config_changes,
        resource_changes,
        redacted_uncomparable_count,
        redacted_uncomparable_paths,
        notes,
    })
}

/// Prepare an effective configuration for the private SSH comparison protocol.
/// Both peers project the same values. Keep the cache path for cross-host
/// normalization and compare private leaves by digest so a legacy command or
/// environment value never crosses the wire in plaintext. Keep this payload
/// inside the comparison process, as digests disclose equality.
pub fn remote_comparison_yaml(snapshot: &str) -> Result<String> {
    fn project<'a>(value: &'a mut Value, path: &mut Vec<&'a str>) -> Result<()> {
        if let Value::Object(map) = value {
            for (key, child) in map {
                path.push(key);
                project(child, path)?;
                path.pop();
            }
        } else if path.as_slice() != ["slurm", "cache_dir"]
            && path.as_slice() != ["x-slurm", "cache_dir"]
            && value.as_str() != Some(crate::redaction::REDACTED_PLACEHOLDER)
            && !public_config_value(path, &value_label(value))
        {
            let digest = sha256_bytes(&serde_json::to_vec(value)?);
            *value = Value::String(format!("#private-{digest}"));
        }
        Ok(())
    }

    let mut value: Value = parse_upgraded_snapshot_json(snapshot)
        .map_err(|_| anyhow::anyhow!("could not parse configuration for remote comparison"))?;
    project(&mut value, &mut Vec::new())?;
    Ok(serde_norway::to_string(&value)?)
}

pub(super) fn is_redacted_fingerprint_token(value: &str) -> bool {
    value
        .strip_prefix("<redacted:")
        .and_then(|rest| rest.strip_suffix('>'))
        .is_some_and(|hex| {
            hex.len() == 8 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

fn is_redacted_placeholder_value(value: &str) -> bool {
    value == crate::redaction::REDACTED_PLACEHOLDER
        || value == "<redacted-cache-dir>"
        || value.starts_with("<redacted-")
        || is_redacted_fingerprint_token(value)
}

pub(super) fn snapshot_is_publish_redacted(val: &Value, raw_yaml: Option<&str>) -> bool {
    if val.get("redacted_fingerprints").is_some() {
        return true;
    }
    raw_yaml.is_some_and(|raw| {
        raw.contains("<redacted-cache-dir>")
            || raw.contains("<redacted-image:")
            || raw.contains("<redacted-wrap:")
            || raw.contains("<redacted:")
    })
}

fn is_publish_stripped_path(path: &str) -> bool {
    if matches!(path, "slurm.cache_dir" | "x-slurm.cache_dir") {
        return true;
    }
    if let Some(rest) = path.strip_prefix("services.") {
        let stripped_suffixes = [
            ".command",
            ".entrypoint",
            ".script",
            ".volumes",
            ".prepare",
            ".working_dir",
            ".readiness.url",
            ".readiness.pattern",
            ".readiness.command",
        ];
        if stripped_suffixes.iter().any(|suf| rest.ends_with(suf)) {
            return true;
        }
        if rest.contains(".environment.") || rest.ends_with(".environment") {
            return true;
        }
    }
    false
}

fn is_uncomparable_archive_change(change: &JobDiffChange) -> bool {
    if change
        .left
        .as_deref()
        .is_some_and(is_redacted_placeholder_value)
    {
        return true;
    }
    if change.left.is_none()
        && (change.right.as_deref() == Some(crate::redaction::REDACTED_PLACEHOLDER)
            || is_publish_stripped_path(&change.path))
    {
        return true;
    }
    false
}

fn is_builtin_default_cache_dir_path(path: &str) -> bool {
    let normalized = path.replace('\\', "/");
    normalized.ends_with("/.cache/hpc-compose") || normalized == ".cache/hpc-compose"
}

fn normalize_spec_diff_cache_dir(
    snapshot: &mut Value,
    current: &mut Value,
    options: &SpecDiffOptions,
) -> bool {
    let snap_key = if snapshot.get("slurm").is_some() {
        "slurm"
    } else {
        "x-slurm"
    };
    let curr_key = if current.get("slurm").is_some() {
        "slurm"
    } else {
        "x-slurm"
    };
    let Some(snap_cache) = snapshot
        .get(snap_key)
        .and_then(|s| s.get("cache_dir"))
        .and_then(Value::as_str)
        .map(str::to_string)
    else {
        return false;
    };
    let Some(curr_cache) = current
        .get(curr_key)
        .and_then(|s| s.get("cache_dir"))
        .and_then(Value::as_str)
        .map(str::to_string)
    else {
        return false;
    };
    if snap_cache == curr_cache {
        return false;
    }

    let should_normalize = if options.normalize_implicit_cache_dir
        && is_builtin_default_cache_dir_path(&snap_cache)
        && is_builtin_default_cache_dir_path(&curr_cache)
    {
        true
    } else if let Some((stage, rel)) = &options.relative_cache_dir_suffix {
        let stage_trimmed = stage.trim_end_matches('/');
        let rel_trimmed = rel.trim_start_matches('/');
        let expected_remote_suffix = format!("/{stage_trimmed}/{rel_trimmed}");
        let snap_norm = snap_cache.replace('\\', "/");
        snap_norm.ends_with(&expected_remote_suffix)
            || snap_norm == format!("{stage_trimmed}/{rel_trimmed}")
    } else {
        false
    };

    if !should_normalize {
        return false;
    }

    let placeholder = Value::String("<host-default-cache-dir>".to_string());
    if let Some(slot) = snapshot
        .get_mut(snap_key)
        .and_then(Value::as_object_mut)
        .and_then(|m| m.get_mut("cache_dir"))
    {
        *slot = placeholder.clone();
    }
    if let Some(slot) = current
        .get_mut(curr_key)
        .and_then(Value::as_object_mut)
        .and_then(|m| m.get_mut("cache_dir"))
    {
        *slot = placeholder;
    }
    true
}
