//! Transactional artifact staging, atomic publish and rollback, path
//! containment validation, and recursive copy utilities.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};

static ARTIFACT_EXPORT_TRANSACTION_COUNTER: AtomicU64 = AtomicU64::new(0);
pub(super) const ARTIFACT_EXPORT_LOCK_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) fn artifact_export_lock_path(export_dir: &Path) -> PathBuf {
    export_dir.join(".hpc-compose-export.lock")
}

#[derive(Debug)]
pub(super) struct PublishEntry {
    pub(super) staged_path: PathBuf,
    final_path: PathBuf,
    backup_path: Option<PathBuf>,
    published: bool,
}

#[derive(Debug)]
pub(super) struct ArtifactExportTransaction {
    root: PathBuf,
    export_dir: PathBuf,
    pub(super) entries: Vec<PublishEntry>,
    created_dirs: Vec<PathBuf>,
    cleanup_on_drop: bool,
}

impl ArtifactExportTransaction {
    pub(super) fn new(export_dir: &Path) -> Result<Self> {
        let mut last_collision = None;
        for _ in 0..16 {
            let counter = ARTIFACT_EXPORT_TRANSACTION_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = crate::time_util::unix_timestamp_nanos();
            let root = export_dir.join(format!(
                ".hpc-compose-export-transaction-{}-{nanos}-{counter}",
                std::process::id()
            ));
            match fs::create_dir(&root) {
                Ok(()) => {
                    return Ok(Self {
                        root,
                        export_dir: export_dir.to_path_buf(),
                        entries: Vec::new(),
                        created_dirs: Vec::new(),
                        cleanup_on_drop: true,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    last_collision = Some(error);
                }
                Err(error) => {
                    return Err(error).context(format!(
                        "failed to create an artifact export transaction under {}",
                        export_dir.display()
                    ));
                }
            }
        }
        Err(last_collision.unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "could not create a unique artifact export transaction",
            )
        }))
        .context(format!(
            "failed to create an artifact export transaction under {}",
            export_dir.display()
        ))
    }

    pub(super) fn bundle_staging_root(&self, index: usize) -> PathBuf {
        self.root.join("staged").join(format!("bundle-{index}"))
    }

    pub(super) fn staged_auxiliary_path(&self, index: usize, name: &str) -> PathBuf {
        self.root
            .join("staged")
            .join(format!("aux-{index}"))
            .join(name)
    }

    pub(super) fn register(&mut self, staged_path: PathBuf, final_path: PathBuf) -> Result<()> {
        self.register_entry(staged_path, final_path, false)
    }

    pub(super) fn register_generated(
        &mut self,
        staged_path: PathBuf,
        final_path: PathBuf,
    ) -> Result<()> {
        self.register_entry(staged_path, final_path, true)
    }

    #[cfg(test)]
    pub(super) fn root(&self) -> &Path {
        &self.root
    }

    fn register_entry(
        &mut self,
        staged_path: PathBuf,
        final_path: PathBuf,
        generated: bool,
    ) -> Result<()> {
        self.validate_final_target(&final_path)?;
        if !staged_path.starts_with(&self.root) {
            bail!(
                "artifact staging target {} must stay within {}",
                staged_path.display(),
                self.root.display()
            );
        }
        if let Some(existing) = self
            .entries
            .iter_mut()
            .find(|entry| entry.final_path == final_path)
        {
            if generated {
                bail!(
                    "artifact payload collides with generated export path {}",
                    final_path.display()
                );
            }
            existing.staged_path = staged_path;
            return Ok(());
        }
        if generated
            && let Some(conflict) = self.entries.iter().find(|entry| {
                final_path.starts_with(&entry.final_path)
                    || entry.final_path.starts_with(&final_path)
            })
        {
            bail!(
                "artifact payload {} collides with generated export path {}",
                conflict.final_path.display(),
                final_path.display()
            );
        }
        self.entries.push(PublishEntry {
            staged_path,
            final_path,
            backup_path: None,
            published: false,
        });
        Ok(())
    }

    pub(super) fn validate_final_target(&self, final_path: &Path) -> Result<()> {
        if !final_path.starts_with(&self.export_dir) || final_path == self.export_dir {
            bail!(
                "artifact export target {} must stay below {}",
                final_path.display(),
                self.export_dir.display()
            );
        }
        if final_path.starts_with(&self.root) || self.root.starts_with(final_path) {
            bail!(
                "artifact export target {} overlaps transaction workspace {}",
                final_path.display(),
                self.root.display()
            );
        }
        let lock_path = artifact_export_lock_path(&self.export_dir);
        if final_path.starts_with(&lock_path) || lock_path.starts_with(final_path) {
            bail!(
                "artifact export target {} is reserved for export serialization",
                final_path.display()
            );
        }
        Ok(())
    }

    pub(super) fn commit(mut self, fail_after_publishes: Option<usize>) -> Result<()> {
        let publish_result = self.publish_all(fail_after_publishes);
        if let Err(publish_error) = publish_result {
            if let Err(rollback_error) = self.rollback() {
                self.cleanup_on_drop = false;
                bail!(
                    "artifact export commit failed: {publish_error:#}; rollback also failed: {rollback_error:#}; recovery data remains at {}",
                    self.root.display()
                );
            }
            return Err(publish_error).context("artifact export commit failed and was rolled back");
        }
        Ok(())
    }

    fn publish_all(&mut self, fail_after_publishes: Option<usize>) -> Result<()> {
        for published in 0..self.entries.len() {
            if fail_after_publishes == Some(published) {
                bail!("injected artifact export commit failure after {published} publish(es)");
            }

            let final_path = self.entries[published].final_path.clone();
            self.prepare_final_parent(&final_path)?;
            if path_entry_exists(&final_path)? {
                let backup_path = self.root.join("backups").join(published.to_string());
                if let Some(parent) = backup_path.parent() {
                    fs::create_dir_all(parent)
                        .context(format!("failed to create {}", parent.display()))?;
                }
                fs::rename(&final_path, &backup_path).context(format!(
                    "failed to back up artifact export target {}",
                    final_path.display()
                ))?;
                self.entries[published].backup_path = Some(backup_path);
            }

            let staged_path = self.entries[published].staged_path.clone();
            fs::rename(&staged_path, &final_path).context(format!(
                "failed to publish artifact export target {}",
                final_path.display()
            ))?;
            self.entries[published].published = true;
        }
        Ok(())
    }

    fn prepare_final_parent(&mut self, final_path: &Path) -> Result<()> {
        validate_destination_parent(&self.export_dir, final_path)?;
        let parent = final_path.parent().context(format!(
            "artifact export target {} has no parent",
            final_path.display()
        ))?;
        let missing_dirs = missing_directories_below(&self.export_dir, parent);
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
        for dir in missing_dirs {
            if !self.created_dirs.contains(&dir) {
                self.created_dirs.push(dir);
            }
        }
        let canonical_root = self.export_dir.canonicalize().context(format!(
            "failed to canonicalize {}",
            self.export_dir.display()
        ))?;
        let canonical_parent = parent
            .canonicalize()
            .context(format!("failed to canonicalize {}", parent.display()))?;
        if !canonical_parent.starts_with(canonical_root) {
            bail!(
                "artifact export destination parent {} resolves outside {}",
                parent.display(),
                self.export_dir.display()
            );
        }
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        let mut rollback_errors = Vec::new();
        for entry in self.entries.iter_mut().rev() {
            if entry.published
                && let Err(error) = remove_existing_destination(&entry.final_path)
            {
                rollback_errors.push(format!(
                    "failed to remove published target {}: {error:#}",
                    entry.final_path.display()
                ));
                continue;
            }
            if let Some(backup_path) = entry.backup_path.as_ref()
                && let Err(error) = fs::rename(backup_path, &entry.final_path)
            {
                rollback_errors.push(format!(
                    "failed to restore {} from {}: {error}",
                    entry.final_path.display(),
                    backup_path.display()
                ));
            }
        }
        for dir in self.created_dirs.iter().rev() {
            let _ = fs::remove_dir(dir);
        }
        if rollback_errors.is_empty() {
            Ok(())
        } else {
            bail!("{}", rollback_errors.join("; "))
        }
    }
}

impl Drop for ArtifactExportTransaction {
    fn drop(&mut self) {
        if self.cleanup_on_drop {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

pub(super) fn path_entry_exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).context(format!("failed to inspect {}", path.display())),
    }
}

pub(super) fn minimal_publish_paths(paths: &[PathBuf]) -> Vec<PathBuf> {
    let mut sorted = paths.to_vec();
    sorted.sort_by(|left, right| {
        left.components()
            .count()
            .cmp(&right.components().count())
            .then_with(|| left.cmp(right))
    });
    let mut minimal = Vec::new();
    for path in sorted {
        if !minimal
            .iter()
            .any(|ancestor: &PathBuf| path.starts_with(ancestor))
        {
            minimal.push(path);
        }
    }
    minimal
}

fn missing_directories_below(root: &Path, parent: &Path) -> Vec<PathBuf> {
    let mut missing = Vec::new();
    let mut current = parent;
    while current != root && fs::symlink_metadata(current).is_err() {
        missing.push(current.to_path_buf());
        let Some(next) = current.parent() else {
            break;
        };
        current = next;
    }
    missing.reverse();
    missing
}

pub(super) fn validate_manifest_relative_path(relative_path: &str) -> Result<PathBuf> {
    if relative_path.trim().is_empty() {
        bail!("artifact manifest copied_relative_paths entries must not be empty");
    }
    if relative_path.contains('\0') {
        bail!("artifact manifest path '{relative_path}' must not contain null bytes");
    }
    let path = PathBuf::from(relative_path);
    if path.is_absolute() {
        bail!("artifact manifest path '{relative_path}' must be relative");
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::Normal(part) => normalized.push(part),
            std::path::Component::CurDir
            | std::path::Component::ParentDir
            | std::path::Component::RootDir
            | std::path::Component::Prefix(_) => {
                bail!("artifact manifest path '{relative_path}' must stay within the payload root")
            }
        }
    }
    if normalized.as_os_str().is_empty() {
        bail!("artifact manifest copied_relative_paths entries must not be empty");
    }
    Ok(normalized)
}

pub(super) fn validate_payload_source(payload_dir: &Path, source: &Path) -> Result<()> {
    let payload_root = payload_dir
        .canonicalize()
        .context(format!("failed to canonicalize {}", payload_dir.display()))?;
    let metadata = fs::symlink_metadata(source)
        .context(format!("failed to read metadata for {}", source.display()))?;
    let path_to_check = if metadata.file_type().is_symlink() {
        source.parent().unwrap_or(payload_dir)
    } else {
        source
    };
    let canonical = path_to_check.canonicalize().context(format!(
        "failed to canonicalize {}",
        path_to_check.display()
    ))?;
    if !canonical.starts_with(&payload_root) {
        bail!(
            "artifact manifest path '{}' escapes payload root {}",
            source.display(),
            payload_dir.display()
        );
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn copy_path_recursive(source: &Path, destination: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(source)
        .context(format!("failed to read metadata for {}", source.display()))?;
    if metadata.file_type().is_symlink() {
        return copy_symlink(source, destination);
    }

    if metadata.is_dir() {
        fs::create_dir_all(destination)
            .context(format!("failed to create {}", destination.display()))?;
        for entry in fs::read_dir(source).context(format!("failed to read {}", source.display()))? {
            let entry = entry?;
            copy_path_recursive(&entry.path(), &destination.join(entry.file_name()))?;
        }
        return Ok(());
    }

    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    }
    fs::copy(source, destination).context(format!(
        "failed to copy {} to {}",
        source.display(),
        destination.display()
    ))?;
    Ok(())
}

pub(super) fn copy_path_recursive_within(
    source: &Path,
    destination: &Path,
    destination_root: &Path,
) -> Result<()> {
    prepare_destination_parent(destination_root, destination)?;
    let metadata = fs::symlink_metadata(source)
        .context(format!("failed to read metadata for {}", source.display()))?;
    if metadata.file_type().is_symlink() {
        remove_existing_destination(destination)?;
        return copy_symlink(source, destination);
    }

    if metadata.is_dir() {
        remove_existing_file_or_symlink(destination)?;
        fs::create_dir_all(destination)
            .context(format!("failed to create {}", destination.display()))?;
        for entry in fs::read_dir(source).context(format!("failed to read {}", source.display()))? {
            let entry = entry?;
            copy_path_recursive_within(
                &entry.path(),
                &destination.join(entry.file_name()),
                destination_root,
            )?;
        }
        return Ok(());
    }

    remove_existing_destination(destination)?;
    fs::copy(source, destination).context(format!(
        "failed to copy {} to {}",
        source.display(),
        destination.display()
    ))?;
    Ok(())
}

pub(super) fn preserve_existing_dir_permissions(
    existing_dest: &Path,
    staged_dest: &Path,
) -> Result<()> {
    let Ok(existing_meta) = fs::symlink_metadata(existing_dest) else {
        return Ok(());
    };
    let Ok(staged_meta) = fs::symlink_metadata(staged_dest) else {
        return Ok(());
    };
    if !existing_meta.is_dir() || !staged_meta.is_dir() {
        return Ok(());
    }
    fs::set_permissions(staged_dest, existing_meta.permissions()).with_context(|| {
        format!(
            "failed to preserve directory permissions on {}",
            staged_dest.display()
        )
    })?;
    for entry in fs::read_dir(staged_dest)
        .with_context(|| format!("failed to read {}", staged_dest.display()))?
    {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            preserve_existing_dir_permissions(
                &existing_dest.join(entry.file_name()),
                &entry.path(),
            )?;
        }
    }
    Ok(())
}

fn prepare_destination_parent(destination_root: &Path, destination: &Path) -> Result<()> {
    validate_destination_parent(destination_root, destination)?;
    let parent = destination.parent().context(format!(
        "destination {} has no parent",
        destination.display()
    ))?;
    fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    let canonical_root = fs::canonicalize(destination_root).context(format!(
        "failed to canonicalize {}",
        destination_root.display()
    ))?;
    let canonical_parent =
        fs::canonicalize(parent).context(format!("failed to canonicalize {}", parent.display()))?;
    if !canonical_parent.starts_with(canonical_root) {
        bail!(
            "artifact export destination parent {} resolves outside {}",
            parent.display(),
            destination_root.display()
        );
    }
    Ok(())
}

pub(super) fn validate_destination_parent(
    destination_root: &Path,
    destination: &Path,
) -> Result<()> {
    if !destination.starts_with(destination_root) {
        bail!(
            "artifact export destination {} must stay within {}",
            destination.display(),
            destination_root.display()
        );
    }
    let parent = destination.parent().context(format!(
        "destination {} has no parent",
        destination.display()
    ))?;
    let canonical_root = fs::canonicalize(destination_root).context(format!(
        "failed to canonicalize {}",
        destination_root.display()
    ))?;
    let nearest_existing = nearest_existing_ancestor(parent)?;
    let canonical_existing = fs::canonicalize(&nearest_existing).context(format!(
        "failed to canonicalize {}",
        nearest_existing.display()
    ))?;
    if !canonical_existing.starts_with(&canonical_root) {
        bail!(
            "artifact export destination parent {} resolves outside {}",
            nearest_existing.display(),
            destination_root.display()
        );
    }
    Ok(())
}

fn nearest_existing_ancestor(path: &Path) -> Result<PathBuf> {
    let mut current = path;
    loop {
        if fs::symlink_metadata(current).is_ok() {
            return Ok(current.to_path_buf());
        }
        current = current
            .parent()
            .context(format!("no existing ancestor for {}", path.display()))?;
    }
}

fn remove_existing_file_or_symlink(path: &Path) -> Result<()> {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return Ok(());
    };
    if metadata.file_type().is_symlink() || metadata.is_file() {
        fs::remove_file(path).context(format!("failed to remove {}", path.display()))?;
    }
    Ok(())
}

pub(crate) fn remove_existing_destination(path: &Path) -> Result<()> {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return Ok(());
    };
    if metadata.file_type().is_symlink() || metadata.is_file() {
        fs::remove_file(path).context(format!("failed to remove {}", path.display()))?;
    } else if metadata.is_dir() {
        fs::remove_dir_all(path).context(format!("failed to remove {}", path.display()))?;
    }
    Ok(())
}

#[cfg(unix)]
fn copy_symlink(source: &Path, destination: &Path) -> Result<()> {
    let target =
        fs::read_link(source).context(format!("failed to read link {}", source.display()))?;
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    }
    remove_existing_destination(destination)?;
    std::os::unix::fs::symlink(&target, destination).context(format!(
        "failed to recreate symlink {} -> {}",
        destination.display(),
        target.display()
    ))?;
    Ok(())
}

#[cfg(not(unix))]
fn copy_symlink(source: &Path, _destination: &Path) -> Result<()> {
    bail!(
        "exporting symlinks is not supported on this platform: {}",
        source.display()
    );
}
