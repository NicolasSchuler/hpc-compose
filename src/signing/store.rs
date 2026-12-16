//! Detached signature directory/sidecar storage with strict symlink, filename,
//! size (64 KiB), and entry-count (64) DoS guards.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use super::backend::{ensure_regular_non_symlink, read_sshsig_file_bounded};
use crate::trust::{MAX_SIGNATURES_PER_TARGET, validate_signature_filename};

/// Name of the flat post-seal signature directory inside a run bundle.
pub(crate) const SIGNATURES_DIR_NAME: &str = "SIGNATURES";

/// Returns the canonical Role-B author signature filename for a key's 16-hex short ID.
#[must_use]
pub(crate) fn author_signature_filename(short_key_id: &str) -> String {
    format!("01-author-{short_key_id}.sshsig")
}

/// Returns the detached signature path for a container image artifact (`<path>.sshsig`).
#[must_use]
pub(crate) fn container_signature_path(image_path: &Path) -> PathBuf {
    let mut os = image_path.as_os_str().to_os_string();
    os.push(".sshsig");
    PathBuf::from(os)
}

/// Returns the detached signature path for a tarball checksum (`<path>.sshsig`).
#[must_use]
pub(crate) fn sidecar_signature_path(subject_path: &Path) -> PathBuf {
    let mut os = subject_path.as_os_str().to_os_string();
    os.push(".sshsig");
    PathBuf::from(os)
}

/// Atomically writes a PEM signature file, refusing to overwrite a symlink target.
pub(crate) fn write_signature_file(path: &Path, pem: &str) -> Result<()> {
    if let Ok(meta) = fs::symlink_metadata(path)
        && meta.file_type().is_symlink()
    {
        bail!(
            "refusing to write signature over symlink '{}'",
            path.display()
        );
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create signature dir '{}'", parent.display()))?;
    }
    crate::secure_io::write(path, pem, false)
        .with_context(|| format!("failed to write signature '{}'", path.display()))
}

/// Reads and validates a flat detached signature directory (`SIGNATURES/` or
/// `<name>.sigs/`).
///
/// Rejects symlinks, subdirectories, dotfiles, malformed filenames, oversized
/// files (>64 KiB), and directories exceeding 64 entries. Returns sorted
/// `(filename, pem_content)` pairs for `.sshsig` files (while tolerating
/// allowlisted external sidecars `*.tsr` and `*.sigstore.json`).
pub(crate) fn read_signature_dir_checked(dir: &Path) -> Result<Vec<(String, String)>> {
    let dir_meta = fs::symlink_metadata(dir)
        .with_context(|| format!("failed to inspect signature directory '{}'", dir.display()))?;
    if dir_meta.file_type().is_symlink() {
        bail!(
            "refusing to read symlinked signature directory '{}'",
            dir.display()
        );
    }
    if !dir_meta.file_type().is_dir() {
        bail!(
            "expected directory at '{}', found non-directory",
            dir.display()
        );
    }

    let mut entries: Vec<(String, PathBuf)> = Vec::new();
    for entry in fs::read_dir(dir)
        .with_context(|| format!("failed to read signature directory '{}'", dir.display()))?
    {
        let entry =
            entry.with_context(|| format!("failed to read entry in '{}'", dir.display()))?;
        let path = entry.path();
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            bail!(
                "non-UTF-8 filename inside signature directory '{}'",
                dir.display()
            );
        };
        if !validate_signature_filename(&name) {
            bail!(
                "disallowed filename '{}' in signature directory '{}' (only lowercase [a-z0-9._-] ending in .sshsig, .tsr, or .sigstore.json are allowed)",
                name,
                dir.display()
            );
        }
        ensure_regular_non_symlink(&path, &format!("signature entry '{name}'"))?;
        entries.push((name, path));
        if entries.len() > MAX_SIGNATURES_PER_TARGET {
            bail!(
                "signature directory '{}' exceeds maximum entry limit ({MAX_SIGNATURES_PER_TARGET})",
                dir.display()
            );
        }
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    let mut sshsigs = Vec::new();
    for (name, path) in entries {
        if name.ends_with(".sshsig") {
            let pem = read_sshsig_file_bounded(&path)?;
            sshsigs.push((name, pem));
        }
    }
    Ok(sshsigs)
}
