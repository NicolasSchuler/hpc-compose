//! Artifact, mount, log-pattern, resume, stage-path, and legacy healthcheck validation.

use std::path::Path;

use anyhow::{Context, Result, bail};

use super::slurm_syntax::validate_non_empty_no_null;
use crate::domain::{MountParts, split_mount_parts};
use crate::spec_error::SpecError;
use crate::tracked_paths::{
    JOB_CONTAINER_DIR, is_under_job_container_dir, under_job_container_dir,
};

pub(in super::super) fn validate_service_assert_artifact_pattern(
    value: &str,
    field: &str,
) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if value.contains('\n') || value.contains('\r') {
        bail!("{field} must not contain line breaks");
    }
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    let normalized = if value.starts_with('/') {
        value.to_string()
    } else {
        under_job_container_dir(value)
    };
    if !is_under_job_container_dir(&normalized) {
        bail!("{field} must be relative or rooted under {JOB_CONTAINER_DIR}");
    }
    if normalized.split('/').any(|part| part == "..") {
        bail!("{field} must not contain '..' path components");
    }
    Ok(())
}

/// Validates a `slurm.output`/`slurm.error` filename pattern. Slurm fills
/// `%`-specifiers at runtime, so we replace them with a harmless placeholder
/// before checking literal path components. Rejects empty / whitespace-only
/// patterns, embedded NULs, and literal `..` traversal. Relative patterns are
/// allowed (resolved against the submit dir, like Slurm); absolute patterns are
/// allowed as-is. Intentionally minimal.
pub(in super::super) fn validate_slurm_log_pattern(value: Option<&str>, field: &str) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    // Replace each Slurm specifier (including optional width, e.g. `%08j`) with
    // a placeholder path-safe token, while preserving escaped `%%` literals.
    let mut normalized = String::new();
    let mut chars = value.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '%' {
            if matches!(chars.peek(), Some('%')) {
                chars.next();
                normalized.push('%');
                continue;
            }
            while matches!(chars.peek(), Some(next) if next.is_ascii_digit()) {
                chars.next();
            }
            if chars.peek().is_some() {
                chars.next();
            }
            normalized.push('x');
            continue;
        }
        normalized.push(ch);
    }
    for component in Path::new(&normalized).components() {
        if matches!(component, std::path::Component::ParentDir) {
            bail!("{field} '{value}' must not use '..' path traversal");
        }
    }
    Ok(())
}

pub(in super::super) fn parse_healthcheck_argv(items: &[String]) -> Result<Vec<String>> {
    if items.is_empty() {
        bail!("healthcheck.test must not be empty");
    }
    match items[0].as_str() {
        "CMD" => {
            if items.len() < 2 {
                bail!("healthcheck.test CMD form must include a command");
            }
            Ok(items[1..].to_vec())
        }
        "CMD-SHELL" => {
            let Some(shell) = items.get(1) else {
                bail!("healthcheck.test CMD-SHELL form must include a shell command");
            };
            Ok(shell.split_whitespace().map(ToString::to_string).collect())
        }
        _ => bail!("healthcheck.test must start with CMD or CMD-SHELL"),
    }
}

pub(in super::super) fn parse_nc_probe(argv: &[String]) -> Result<Option<(String, u16)>> {
    if argv.first().map(String::as_str) != Some("nc") {
        return Ok(None);
    }
    let mut non_flags = Vec::new();
    let mut has_zero_scan = false;
    let mut index = 1;
    while index < argv.len() {
        match argv[index].as_str() {
            "-z" => {
                has_zero_scan = true;
                index += 1;
            }
            flag if flag.starts_with('-') => {
                index += 1;
            }
            value => {
                non_flags.push(value.to_string());
                index += 1;
            }
        }
    }
    if !has_zero_scan {
        bail!("healthcheck nc probes must include '-z'; use explicit readiness otherwise");
    }
    if non_flags.len() != 2 {
        bail!("healthcheck nc probes must use 'nc -z HOST PORT'");
    }
    let port = non_flags[1]
        .parse::<u16>()
        .context("healthcheck nc probe port must be a valid TCP port")?;
    Ok(Some((non_flags[0].clone(), port)))
}

pub(in super::super) fn parse_http_probe(argv: &[String]) -> Option<String> {
    match argv.first().map(String::as_str) {
        Some("curl") => argv.iter().rev().find(|item| looks_like_url(item)).cloned(),
        Some("wget") if argv.iter().any(|item| item == "--spider") => {
            argv.iter().rev().find(|item| looks_like_url(item)).cloned()
        }
        _ => None,
    }
}

fn looks_like_url(value: &str) -> bool {
    value.starts_with("http://") || value.starts_with("https://")
}

pub(in super::super) fn validate_artifact_bundle_name(name: &str) -> Result<()> {
    if name == "default" {
        bail!("slurm.artifacts bundle name 'default' is reserved for top-level artifact paths");
    }
    if name.is_empty()
        || !name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    {
        bail!("slurm.artifacts bundle names must match [A-Za-z0-9_-]+, got '{name}'");
    }
    Ok(())
}

/// Normalizes a declared artifact path: relative paths resolve under
/// `/hpc-compose/job`, while absolute paths remain unchanged.
#[must_use]
pub(in super::super) fn normalize_artifact_path(path: &str) -> String {
    if path.starts_with('/') {
        path.to_string()
    } else {
        under_job_container_dir(path)
    }
}

pub(in super::super) fn validate_artifact_path(path: &str) -> Result<()> {
    if path.trim().is_empty() {
        return Err(SpecError::ArtifactsInvalidPath {
            path: path.to_string(),
        }
        .into());
    }
    if path.contains('\0') || path.contains('\n') || path.contains('\r') {
        bail!("slurm.artifacts.paths entry must not contain line breaks or null bytes");
    }
    if !path.starts_with('/')
        && Path::new(path)
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(SpecError::ArtifactsInvalidPath {
            path: path.to_string(),
        }
        .into());
    }
    let resolved = normalize_artifact_path(path);
    let candidate = Path::new(&resolved);

    let mut normalized = Vec::new();
    for component in candidate.components() {
        match component {
            std::path::Component::RootDir => {}
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normalized.pop().context(format!(
                    "slurm.artifacts.paths entry '{path}' escapes the root path"
                ))?;
            }
            std::path::Component::Normal(part) => {
                normalized.push(part.to_string_lossy().into_owned())
            }
            std::path::Component::Prefix(_) => {
                bail!("slurm.artifacts.paths entry '{path}' must use Unix-style paths");
            }
        }
    }

    if normalized.first().map(String::as_str) != Some("hpc-compose")
        || normalized.get(1).map(String::as_str) != Some("job")
    {
        return Err(SpecError::ArtifactsInvalidPath {
            path: path.to_string(),
        }
        .into());
    }
    if normalized.get(2).map(String::as_str) == Some("artifacts") {
        return Err(SpecError::ArtifactsReadsExportTree.into());
    }
    Ok(())
}

pub(in super::super) fn validate_resume_path(path: &str) -> Result<()> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        bail!("slurm.resume.path must not be empty");
    }

    let candidate = Path::new(trimmed);
    if !candidate.is_absolute() {
        return Err(SpecError::ResumeRelativePath {
            path: path.to_string(),
        }
        .into());
    }

    let mut normalized = Vec::new();
    for component in candidate.components() {
        match component {
            std::path::Component::RootDir => {}
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normalized.pop().context(format!(
                    "slurm.resume.path entry '{path}' escapes the root path"
                ))?;
            }
            std::path::Component::Normal(part) => {
                normalized.push(part.to_string_lossy().into_owned())
            }
            std::path::Component::Prefix(_) => {
                bail!("slurm.resume.path '{path}' must use Unix-style absolute paths");
            }
        }
    }

    if normalized.first().map(String::as_str) == Some("hpc-compose") {
        return Err(SpecError::ResumeContainerPath {
            path: path.to_string(),
        }
        .into());
    }
    Ok(())
}

/// Rule derived from the renderer/planner (`planner::ParsedMount::parse` and
/// `render::build_pyxis_mounts`): a mount is `host_path:container_path[:ro|rw]`
/// with non-empty host and container, an absolute container path, an optional
/// `ro`/`rw` mode, and no embedded null bytes. Relative host paths are allowed
/// (they resolve against the project directory at plan time).
pub(in super::super) fn validate_mount_syntax(value: &str, field: &str) -> Result<()> {
    let invalid = |problem: &str| -> anyhow::Error {
        SpecError::InvalidMountSyntax {
            field: field.to_string(),
            value: value.to_string(),
            problem: problem.to_string(),
        }
        .into()
    };
    match split_mount_parts(value) {
        MountParts::HostContainer {
            host, container, ..
        } => {
            if host.trim().is_empty() {
                return Err(invalid("host path must not be empty"));
            }
            if container.trim().is_empty() {
                return Err(invalid("container path must not be empty"));
            }
            if !Path::new(container.trim()).is_absolute() {
                return Err(invalid("container path must be absolute"));
            }
            if value.contains('\0') {
                return Err(invalid("must not contain null bytes"));
            }
            Ok(())
        }
        MountParts::UnsupportedMode(mode) => {
            Err(invalid(&format!("unsupported mode '{mode}'; use ro or rw")))
        }
        MountParts::InvalidShape => {
            Err(invalid("must use host_path:container_path[:ro|rw] syntax"))
        }
    }
}

pub(in super::super) fn validate_stage_path(value: &str, field: &str) -> Result<()> {
    validate_non_empty_no_null(value, field)
}
