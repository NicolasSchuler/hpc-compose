//! Validate destinations and map local project paths into a remote staging directory.

use super::transport::REMOTE_SSH_OPTS_ENV;
use anyhow::{Result, anyhow, bail};
use hpc_compose::context::ResolvedContext;
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};

/// Env override for the SSH username applied to a bare `up --remote` host.
pub(super) const REMOTE_USER_ENV: &str = "HPC_COMPOSE_REMOTE_USER";

/// Resolve the SSH destination: the explicit `--remote=HOST` value when given,
/// otherwise the configured `login_host`.
pub(crate) fn resolve_remote_host(flag_value: &str, login_host: Option<&str>) -> Result<String> {
    let trimmed = flag_value.trim();
    if !trimmed.is_empty() {
        validate_remote_destination(trimmed)?;
        return Ok(trimmed.to_string());
    }
    match login_host.map(str::trim) {
        Some(host) if !host.is_empty() => {
            validate_remote_destination(host)?;
            Ok(host.to_string())
        }
        _ => bail!(
            "up --remote needs a destination: pass --remote=<host> or set login_host in settings \
             (the host's port, identity, and user belong in your ~/.ssh/config)"
        ),
    }
}

/// Keeps an SSH/rsync destination on the operand side of their command-line
/// grammars. `Command` avoids shell expansion, but both clients still parse a
/// leading dash as a local option; rsync also splits `user@host:path` itself.
/// Ports belong in SSH config, while IPv6 literals use the bracketed spelling
/// required by rsync's remote-destination syntax.
pub(super) fn validate_remote_destination(destination: &str) -> Result<()> {
    let invalid = |reason: &str| {
        anyhow!(
            "invalid SSH destination {destination:?}: {reason}; use a host alias, user@host, or \
             bracketed IPv6 literal, and put ports/options in ~/.ssh/config or \
             {REMOTE_SSH_OPTS_ENV}"
        )
    };

    if destination.is_empty() {
        return Err(invalid("destination must not be empty"));
    }
    if destination.starts_with('-') {
        return Err(invalid("it must not begin with '-'"));
    }
    if destination
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(invalid("whitespace and control characters are not allowed"));
    }
    if destination.contains(['/', '\\']) {
        return Err(invalid("path separators are not allowed"));
    }

    let (user, host) = match destination.split_once('@') {
        Some((user, host)) => {
            if user.is_empty() || host.is_empty() || host.contains('@') {
                return Err(invalid(
                    "user@host must contain exactly one non-empty '@' pair",
                ));
            }
            (Some(user), host)
        }
        None => (None, destination),
    };
    if host.starts_with('-') {
        return Err(invalid("the host component must not begin with '-'"));
    }
    if user.is_some_and(|user| user.contains(['[', ']', ':'])) {
        return Err(invalid("the user component contains destination syntax"));
    }

    if let Some(inner) = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
    {
        if inner.is_empty() || !inner.contains(':') || inner.contains(['[', ']']) {
            return Err(invalid(
                "brackets are reserved for a non-empty IPv6 literal",
            ));
        }
    } else if host.contains(['[', ']', ':']) {
        return Err(invalid(
            "ports are not accepted here and IPv6 literals must be enclosed in brackets",
        ));
    }

    Ok(())
}

/// Remote staging directory (relative to the login node's home), derived from
/// the project directory name so repeated runs of the same project reuse it.
/// Sanitized to a shell- and filesystem-safe basename and suffixed with a short
/// hash of the full local project path, so two different projects that share a
/// basename (`/a/app` and `/b/app`) never sync into — and `--delete` — the same
/// remote stage.
#[cfg(test)]
pub(super) fn remote_stage_path(project_dir: &Path) -> String {
    remote_stage_path_with_base(project_dir, None)
}

/// Derives the remote staging path under `remote_dir` (when configured by a
/// profile/default) or `.hpc-compose-remote` otherwise.
pub(crate) fn remote_stage_path_with_base(project_dir: &Path, remote_dir: Option<&str>) -> String {
    let name = project_dir
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| "project".to_string());
    let safe: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect();
    let digest = Sha256::digest(project_dir.to_string_lossy().as_bytes());
    // 12 hex digits (48 bits) keep accidental collisions between projects
    // that share a basename negligible; a collision would let one project's
    // `--delete` sync wipe another's stage.
    let hash12 = &hex::encode(digest)[..12];
    let base = remote_dir
        .map(str::trim)
        .filter(|b| !b.is_empty())
        .map(|b| b.trim_end_matches('/'))
        .filter(|b| !b.is_empty())
        .unwrap_or(".hpc-compose-remote");
    format!("{base}/{safe}-{hash12}")
}

/// Chooses the directory rsynced into the remote stage. When project settings
/// were discovered, the staged root must include both the compose file and the
/// settings base so the delegated command resolves the same defaults, profiles,
/// env files, and cluster profile.
pub(super) fn remote_stage_root(context: &ResolvedContext, compose_file: &Path) -> Result<PathBuf> {
    let compose_dir = compose_file
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let Some(settings_base) = context.settings_base_dir.as_ref() else {
        return Ok(compose_dir);
    };

    if compose_file.starts_with(settings_base) {
        return Ok(settings_base.clone());
    }
    if settings_base.starts_with(&compose_dir) {
        return Ok(compose_dir);
    }
    bail!(
        "up --remote cannot stage settings from '{}' because they are outside the compose project '{}'",
        settings_base.display(),
        compose_dir.display()
    );
}

/// Computes stage-relative paths for every compose file in `compose_files`
/// (primary + overlays). Any file outside `project_dir` (including symlinks
/// resolving outside the staged project root) is rejected with a usage error
/// because `rsync` only mirrors `project_dir`.
pub(super) fn stage_relative_compose_files(
    compose_files: &[PathBuf],
    project_dir: &Path,
) -> Result<Vec<String>> {
    let canonical_project = fs::canonicalize(project_dir).ok();
    let mut rels = Vec::with_capacity(compose_files.len());
    for path in compose_files {
        let rel = path
            .strip_prefix(project_dir)
            .map(|rel| rel.to_string_lossy().to_string())
            .map_err(|_| {
                crate::exit::UsageError::new(format!(
                    "--remote: compose file '{}' is outside staged project '{}'; move overlay files under the project root (or add a repo-root .hpc-compose/settings.toml) so rsync can stage them",
                    path.display(),
                    project_dir.display()
                ))
            })?;
        if rel.is_empty() {
            return Err(crate::exit::UsageError::new(
                "--remote: compose file path has no file name",
            )
            .into());
        }
        if let Some(canon_root) = canonical_project.as_deref() {
            if let Ok(canon_file) = fs::canonicalize(path) {
                if !canon_file.starts_with(canon_root) {
                    return Err(crate::exit::UsageError::new(format!(
                        "--remote: compose file '{}' resolves via symlink to '{}' outside staged project '{}'; copy or move the file inside the project root so rsync stages the exact file",
                        path.display(),
                        canon_file.display(),
                        project_dir.display()
                    ))
                    .into());
                }
            } else if fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_symlink()) {
                return Err(crate::exit::UsageError::new(format!(
                    "--remote: compose file '{}' is a broken or unresolvable symlink; replace it with a regular file inside '{}'",
                    path.display(),
                    project_dir.display()
                ))
                .into());
            }
        }
        rels.push(rel);
    }
    if rels.is_empty() {
        return Err(crate::exit::UsageError::new(
            "--remote: at least one compose file is required",
        )
        .into());
    }
    Ok(rels)
}

/// Applies an SSH username to a bare destination. A destination that already
/// carries a user (`user@host`) is returned unchanged; otherwise the first
/// non-empty of `env_user` then `settings_user` is prepended as `user@host`.
pub(crate) fn apply_login_user(
    dest: &str,
    settings_user: Option<&str>,
    env_user: Option<&str>,
) -> String {
    if dest.contains('@') {
        return dest.to_string();
    }
    let user = env_user
        .map(str::trim)
        .filter(|user| !user.is_empty())
        .or_else(|| settings_user.map(str::trim).filter(|user| !user.is_empty()));
    match user {
        Some(user) => format!("{user}@{dest}"),
        None => dest.to_string(),
    }
}

/// Lexically resolves `rel` against `base`, collapsing `.`/`..` without touching
/// the filesystem (the path may not exist on this host).
pub(super) fn lexical_join(base: &Path, rel: &Path) -> PathBuf {
    let mut out = base.to_path_buf();
    for component in rel.components() {
        match component {
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Whether a bind-mount `source` is a *relative* path that escapes the staged
/// project dir (so it would be missing from the rsync'd copy on the login node).
/// Absolute sources and still-interpolated (`${...}`) sources are left alone:
/// the former are typically cluster paths (workspace/scratch) outside the staged
/// tree by design, the latter cannot be judged without the runtime environment.
pub(super) fn volume_source_escapes_stage(source: &str, base: &Path, project_dir: &Path) -> bool {
    let source = source.trim();
    if source.is_empty() || source.contains('$') {
        return false;
    }
    let path = Path::new(source);
    if path.is_absolute() {
        return false;
    }
    !lexical_join(base, path).starts_with(project_dir)
}

/// Warn when any service bind-mount uses a relative source outside the
/// staged project. Use the same values that determine the protection rules.
pub(super) fn warn_volumes_outside_stage(
    spec: &hpc_compose::spec::ComposeSpec,
    base: &Path,
    project_dir: &Path,
) {
    let mut offenders = Vec::new();
    for (service_name, service) in &spec.services {
        for volume in &service.volumes {
            let source = volume.split(':').next().unwrap_or("");
            if volume_source_escapes_stage(source, base, project_dir) {
                offenders.push(format!("{service_name}: {}", source.trim()));
            }
        }
    }
    if !offenders.is_empty() {
        hpc_compose::diagnostics::warn(format!(
            "relative bind-mount source(s) escape the staged project '{}' and will be missing on the login node: {}. Move them under the project root, stage from the repo root, or mount an absolute cluster path instead.",
            project_dir.display(),
            offenders.join(", ")
        ));
    }
}
