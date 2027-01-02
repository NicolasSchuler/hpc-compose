//! Root-confined filesystem checks and tracked service-log path resolution.

use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde_json::Value as JsonValue;

use crate::policy::{validate_ident, validate_job_id};

/// Encodes a service name into core's tracked log filename (`api-worker` ->
/// `api_x2d_worker.log`), matching `src/domain.rs:service_token` and
/// `src/tracked_paths.rs:log_file_name_for_service`.
#[must_use]
pub(super) fn encode_service_log_filename(service: &str) -> String {
    let mut token = String::new();
    for byte in service.bytes() {
        if byte.is_ascii_alphanumeric() {
            token.push(byte as char);
        } else {
            token.push_str(&format!("_x{byte:02x}_"));
        }
    }
    format!("{token}.log")
}

pub(super) fn escape_json_pointer(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

pub(super) fn validate_confined_regular_file(
    canonical_base: &Path,
    candidate: &Path,
) -> Result<PathBuf> {
    let canonical = candidate.canonicalize().with_context(|| {
        format!(
            "policy violation: cannot safely resolve path {}",
            candidate.display()
        )
    })?;
    if !canonical.starts_with(canonical_base) {
        bail!(
            "policy violation: resolved path '{}' escapes allowed root '{}'",
            canonical.display(),
            canonical_base.display()
        );
    }
    let meta = fs::metadata(&canonical)
        .with_context(|| format!("failed to stat {}", canonical.display()))?;
    if !meta.is_file() {
        bail!(
            "policy violation: path '{}' is not a regular file",
            canonical.display()
        );
    }
    Ok(canonical)
}

pub(super) fn resolve_confined_candidate(candidate: &Path) -> Option<PathBuf> {
    let mut current = PathBuf::new();
    let mut tail: Vec<&std::ffi::OsStr> = Vec::new();
    for comp in candidate.components() {
        match comp {
            Component::Prefix(p) => {
                if !tail.is_empty() {
                    return None;
                }
                current.push(p.as_os_str());
            }
            Component::RootDir => {
                if !tail.is_empty() {
                    return None;
                }
                current.push(comp.as_os_str());
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if tail.pop().is_none() {
                    if !current.pop() {
                        return None;
                    }
                    if let Ok(canon) = current.canonicalize() {
                        current = canon;
                    }
                }
            }
            Component::Normal(seg) => {
                if tail.is_empty() {
                    let next = current.join(seg);
                    match next.canonicalize() {
                        Ok(canon) => current = canon,
                        Err(_) => {
                            // Fail closed on dangling symlinks or unreadable symlink targets.
                            if fs::symlink_metadata(&next).is_ok_and(|m| m.file_type().is_symlink())
                            {
                                return None;
                            }
                            tail.push(seg);
                        }
                    }
                } else {
                    tail.push(seg);
                }
            }
        }
    }
    for seg in tail {
        current.push(seg);
    }
    if current
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return None;
    }
    Some(current)
}

pub(super) fn path_starts_with_root(candidate: &Path, canonical_root: &Path) -> bool {
    let resolved_root = canonical_root
        .canonicalize()
        .ok()
        .or_else(|| resolve_confined_candidate(canonical_root))
        .unwrap_or_else(|| canonical_root.to_path_buf());
    let full_candidate = if candidate.is_relative() {
        resolved_root.join(candidate)
    } else {
        candidate.to_path_buf()
    };
    if let Ok(canon) = full_candidate.canonicalize() {
        return canon.starts_with(&resolved_root);
    }
    resolve_confined_candidate(&full_candidate)
        .is_some_and(|resolved| resolved.starts_with(&resolved_root))
}

/// Returns `true` when `job` belongs under `canonical_root`. Entries that carry
/// no host path fields (for example synthetic unit fixtures) are retained.
pub(super) fn job_within_project_root(job: &JsonValue, canonical_root: &Path) -> bool {
    let mut saw_any_path = false;
    for key in ["compose_file", "submit_dir", "compose_metadata_root"] {
        if let Some(raw) = job
            .get(key)
            .and_then(JsonValue::as_str)
            .filter(|s| !s.is_empty())
        {
            saw_any_path = true;
            if path_starts_with_root(Path::new(raw), canonical_root) {
                return true;
            }
        }
    }
    !saw_any_path
}

/// Resolves a local tracked service log inside `archive_root` (when set) or
/// `project_root`, failing closed on symlink escapes and non-regular files.
pub(super) fn resolve_service_log_path(
    project_root: &Path,
    archive_root: Option<&Path>,
    job_id: &str,
    service: &str,
) -> Result<PathBuf> {
    validate_job_id(job_id)?;
    validate_ident("service", service)?;
    let base = archive_root.unwrap_or(project_root);
    let canonical_base = base
        .canonicalize()
        .with_context(|| format!("failed to canonicalize root directory {}", base.display()))?;

    let mut candidates: Vec<PathBuf> = Vec::new();

    // 1. Consult recorded `service_logs[service]` from tracked job record if present.
    for rec_candidate in [
        base.join(".hpc-compose")
            .join("jobs")
            .join(format!("{job_id}.json")),
        base.join("jobs").join(format!("{job_id}.json")),
        base.join(job_id).join("record.json"),
    ] {
        if let Ok(rec_path) = validate_confined_regular_file(&canonical_base, &rec_candidate)
            && let Ok(raw) = fs::read_to_string(&rec_path)
            && let Ok(rec_json) = serde_json::from_str::<JsonValue>(&raw)
            && let Some(recorded_str) = rec_json
                .pointer(&format!("/service_logs/{}", escape_json_pointer(service)))
                .and_then(JsonValue::as_str)
        {
            let recorded = PathBuf::from(recorded_str);
            if recorded.is_relative() {
                candidates.push(base.join(&recorded));
            } else if recorded.starts_with(&canonical_base) || recorded.starts_with(base) {
                candidates.push(recorded.clone());
            }
            if let Some(file_name) = recorded.file_name().and_then(|n| n.to_str())
                && !file_name.is_empty()
                && !file_name.contains(['/', '\\'])
                && file_name != "."
                && file_name != ".."
            {
                candidates.push(
                    base.join(".hpc-compose")
                        .join(job_id)
                        .join("logs")
                        .join(file_name),
                );
                if archive_root.is_some() {
                    candidates.push(base.join(job_id).join("logs").join(file_name));
                }
            }
        }
    }

    // 2. Core safe filename encoding (`api-worker` -> `api_x2d_worker.log`).
    let encoded_name = encode_service_log_filename(service);
    candidates.push(
        base.join(".hpc-compose")
            .join(job_id)
            .join("logs")
            .join(&encoded_name),
    );
    if archive_root.is_some() {
        candidates.push(base.join(job_id).join("logs").join(&encoded_name));
    }

    // 3. Legacy raw `<service>.log` fallback when different from encoded name.
    let raw_name = format!("{service}.log");
    if raw_name != encoded_name {
        candidates.push(
            base.join(".hpc-compose")
                .join(job_id)
                .join("logs")
                .join(&raw_name),
        );
        if archive_root.is_some() {
            candidates.push(base.join(job_id).join("logs").join(&raw_name));
        }
    }

    for candidate in candidates {
        // Check symlink_metadata so escaping symlinks, dangling symlinks, and FIFOs
        // fail closed immediately instead of being silently skipped or opened.
        if fs::symlink_metadata(&candidate).is_ok() {
            return validate_confined_regular_file(&canonical_base, &candidate);
        }
    }

    bail!("service log not found for job '{job_id}' service '{service}'")
}
