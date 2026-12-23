//! Deterministic `.tar.gz` bundle packaging with no-clobber publication.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use flate2::{Compression, GzBuilder};
use tar::{Builder, Header, HeaderMode};

use crate::job::file_digest::sha256_file;

use super::allowlist::{CHECKSUMS_FILE_NAME, collect_bundle_relative_files};

static BUNDLE_STAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Builds a deterministic `.tar.gz` and `.tar.gz.sha256` alongside `bundle_dir`
/// without clobbering existing files.
pub fn build_bundle_tarball_no_clobber(bundle_dir: &Path) -> Result<(PathBuf, String)> {
    let dir_name = bundle_dir
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow::anyhow!("bundle path {} has no file name", bundle_dir.display()))?;
    let parent = bundle_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let tarball_name = format!("{dir_name}.tar.gz");
    let tarball_path = parent.join(&tarball_name);
    let sha_path = parent.join(format!("{tarball_name}.sha256"));
    if fs::symlink_metadata(&tarball_path).is_ok() {
        bail!(
            "bundle tarball destination {} already exists; remove it or choose a fresh --out path",
            tarball_path.display()
        );
    }
    if fs::symlink_metadata(&sha_path).is_ok() {
        bail!(
            "bundle tarball checksum destination {} already exists; remove it or choose a fresh --out path",
            sha_path.display()
        );
    }
    let stage_id = BUNDLE_STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_tar = parent.join(format!(
        ".{tarball_name}.tmp-{}-{stage_id}",
        std::process::id()
    ));
    let sha = match write_deterministic_bundle_tarball(bundle_dir, dir_name, &tmp_tar) {
        Ok(sha) => sha,
        Err(err) => {
            let _ = fs::remove_file(&tmp_tar);
            return Err(err);
        }
    };
    if let Err(err) = publish_file_no_clobber(&tmp_tar, &tarball_path) {
        let _ = fs::remove_file(&tmp_tar);
        return Err(err);
    }
    write_new_file_no_clobber(&sha_path, format!("{sha}  {tarball_name}\n").as_bytes())?;
    Ok((tarball_path, sha))
}

pub(super) fn write_deterministic_bundle_tarball(
    bundle_dir: &Path,
    archive_root_name: &str,
    tmp_tar: &Path,
) -> Result<String> {
    {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(tmp_tar)
            .with_context(|| format!("failed to create tarball {}", tmp_tar.display()))?;
        let encoder = GzBuilder::new()
            .mtime(0)
            .write(file, Compression::default());
        let mut tar = Builder::new(encoder);
        tar.mode(HeaderMode::Deterministic);
        tar.follow_symlinks(false);
        let mut all_files = collect_bundle_relative_files(bundle_dir)?;
        all_files.push(CHECKSUMS_FILE_NAME.to_string());
        let sig_dir = bundle_dir.join(crate::signing::SIGNATURES_DIR_NAME);
        if fs::symlink_metadata(&sig_dir).is_ok() {
            for (name, _) in crate::signing::read_signature_dir_checked(&sig_dir)? {
                all_files.push(format!("{}/{name}", crate::signing::SIGNATURES_DIR_NAME));
            }
        }
        all_files.sort();
        for rel in all_files {
            let src = bundle_dir.join(&rel);
            let archive_path = Path::new(archive_root_name).join(&rel);
            let mut src_file = File::open(&src)
                .with_context(|| format!("failed to open {} for tarball", src.display()))?;
            let meta = src_file
                .metadata()
                .with_context(|| format!("failed to stat {} for tarball", src.display()))?;
            let mut header = Header::new_gnu();
            header.set_size(meta.len());
            header.set_mode(0o644);
            header.set_uid(0);
            header.set_gid(0);
            header.set_mtime(0);
            let _ = header.set_username("");
            let _ = header.set_groupname("");
            header.set_cksum();
            tar.append_data(&mut header, &archive_path, &mut src_file)
                .with_context(|| format!("failed to add {} to tarball", rel))?;
        }
        let encoder = tar.into_inner()?;
        let mut file = encoder.finish()?;
        file.flush()?;
    }
    sha256_file(tmp_tar)
}

pub(super) fn publish_file_no_clobber(src: &Path, dst: &Path) -> Result<()> {
    match fs::hard_link(src, dst) {
        Ok(()) => {
            let _ = fs::remove_file(src);
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            bail!(
                "bundle destination {} already exists; refusing to overwrite",
                dst.display()
            );
        }
        Err(err) => {
            // Filesystems that do not support hard links fall back to checked rename.
            if fs::symlink_metadata(dst).is_ok() {
                bail!(
                    "bundle destination {} already exists; refusing to overwrite",
                    dst.display()
                );
            }
            fs::rename(src, dst).with_context(|| {
                format!(
                    "failed to finalize {} to {} (hard_link failed: {err})",
                    src.display(),
                    dst.display()
                )
            })
        }
    }
}

pub(super) fn write_new_file_no_clobber(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .with_context(|| {
            format!(
                "failed to create {} without overwriting an existing file",
                path.display()
            )
        })?;
    file.write_all(bytes)
        .with_context(|| format!("failed to write {}", path.display()))?;
    file.flush()
        .with_context(|| format!("failed to flush {}", path.display()))?;
    Ok(())
}
