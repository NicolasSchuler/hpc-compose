//! Workspace metadata discovery, `.gitignore` pruning, and owned-path filesystem operations.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};

use crate::tracked_paths;

/// Maximum directory depth walked below `scan_root` during workspace discovery.
/// Depth 0 inspects `<scan_root>/.hpc-compose`; depth 4 reaches up to
/// `<scan_root>/a/b/c/d/.hpc-compose`, keeping scans bounded even on deep or
/// unrooted trees.
pub(super) const MAX_SCAN_DEPTH: usize = 4;

/// Directory names skipped during both protection and inventory scans (VCS and
/// dependency/build-tool caches that never hold user Compose metadata).
pub(in crate::job) const PRUNED_SCAN_DIR_NAMES: &[&str] = &[
    ".git",
    ".hg",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".svn",
    ".tox",
    ".venv",
    "__pycache__",
    "node_modules",
    "target",
    "venv",
];

/// Exact (case-insensitive) heavy data/artifact directory names pruned during
/// non-destructive inventory discovery only. Protection scans never skip these,
/// and exact matching avoids pruning legitimate project directories such as
/// `data-pipeline` or `database`.
const PRUNED_INVENTORY_ONLY_DIR_NAMES: &[&str] = &[
    ".build",
    ".cache",
    "checkpoint",
    "checkpoints",
    "data",
    "dataset",
    "datasets",
    "outputs",
    "paper",
    "wandb",
];

const MAX_GITIGNORE_BYTES: u64 = 128 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ScanMode {
    Inventory,
    Protection,
}

impl ScanMode {
    pub(super) fn can_skip(self, error: &io::Error) -> bool {
        self == Self::Inventory
            && matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            )
    }
}

fn should_prune_scan_dir(name: &str, mode: ScanMode) -> bool {
    if PRUNED_SCAN_DIR_NAMES.contains(&name) {
        return true;
    }
    if mode == ScanMode::Inventory {
        let lower = name.to_ascii_lowercase();
        if PRUNED_INVENTORY_ONLY_DIR_NAMES.contains(&lower.as_str()) {
            return true;
        }
    }
    false
}

#[derive(Debug, Default)]
pub(super) struct ScanIgnoreRules {
    rules: Vec<GitignoreRule>,
}

#[derive(Debug)]
struct GitignoreRule {
    negated: bool,
    anchored: bool,
    pattern: String,
}

impl ScanIgnoreRules {
    pub(super) fn load(root: &Path) -> Self {
        let path = root.join(".gitignore");
        let Ok(meta) = fs::metadata(&path) else {
            return Self::default();
        };
        if !meta.is_file() || meta.len() > MAX_GITIGNORE_BYTES {
            return Self::default();
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            return Self::default();
        };
        let mut rules = Vec::new();
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let (negated, rest) = match trimmed.strip_prefix('!') {
                Some(rest) => (true, rest.trim()),
                None => (false, trimmed),
            };
            let rest = rest.trim_end_matches('/');
            if rest.is_empty() {
                continue;
            }
            let (anchored, pattern) = match rest.strip_prefix('/') {
                Some(stripped) => (true, stripped),
                None => (rest.contains('/'), rest),
            };
            if pattern.is_empty() || pattern == tracked_paths::METADATA_DIR_NAME {
                continue;
            }
            rules.push(GitignoreRule {
                negated,
                anchored,
                pattern: pattern.to_string(),
            });
        }
        Self { rules }
    }

    pub(super) fn is_dir_ignored(&self, rel_path: &str, name: &str) -> bool {
        if name == tracked_paths::METADATA_DIR_NAME {
            return false;
        }
        let mut ignored = false;
        for rule in &self.rules {
            let matched = if rule.anchored {
                wildcard_path_matches(&rule.pattern, rel_path)
            } else {
                wildcard_segment_matches(&rule.pattern, name)
            };
            if matched {
                ignored = !rule.negated;
            }
        }
        ignored
    }
}

fn wildcard_path_matches(pattern: &str, rel_path: &str) -> bool {
    let pat_parts: Vec<&str> = pattern.split('/').collect();
    let path_parts: Vec<&str> = rel_path.split('/').collect();
    if pat_parts.len() != path_parts.len() {
        return false;
    }
    pat_parts
        .iter()
        .zip(path_parts.iter())
        .all(|(pat, seg)| wildcard_segment_matches(pat, seg))
}

pub(super) fn wildcard_segment_matches(pattern: &str, text: &str) -> bool {
    if !pattern.contains('*') {
        return pattern == text;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    let mut rest = text;
    if !parts[0].is_empty() {
        let Some(after) = rest.strip_prefix(parts[0]) else {
            return false;
        };
        rest = after;
    }
    if parts.len() == 1 {
        return rest.is_empty();
    }
    let last = parts[parts.len() - 1];
    if !last.is_empty() {
        let Some(before) = rest.strip_suffix(last) else {
            return false;
        };
        rest = before;
    }
    for middle in &parts[1..parts.len() - 1] {
        if middle.is_empty() {
            continue;
        }
        let Some(idx) = rest.find(middle) else {
            return false;
        };
        rest = &rest[idx + middle.len()..];
    }
    true
}

pub(super) fn visit_ancestor_metadata_roots(
    start: &Path,
    stop_at: &Path,
    visit: &mut impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    let comparable_stop = crate::path_util::comparable_path(stop_at);
    let comparable_start = crate::path_util::comparable_path(start);
    if !comparable_start.starts_with(&comparable_stop) {
        return Ok(());
    }
    for dir in start.ancestors() {
        let candidate = dir.join(tracked_paths::METADATA_DIR_NAME);
        if fs::symlink_metadata(&candidate)
            .is_ok_and(|meta| meta.file_type().is_dir() && !meta.file_type().is_symlink())
        {
            visit(&candidate)?;
        }
        if crate::path_util::comparable_path(dir) == comparable_stop {
            break;
        }
    }
    Ok(())
}

pub(super) fn visit_metadata_roots(
    root: &Path,
    mode: ScanMode,
    visit: &mut impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    let ignore = if mode == ScanMode::Inventory {
        ScanIgnoreRules::load(root)
    } else {
        ScanIgnoreRules::default()
    };
    visit_metadata_roots_depth(root, root, 0, mode, &ignore, visit)
}

fn visit_metadata_roots_depth(
    scan_root: &Path,
    dir: &Path,
    depth: usize,
    mode: ScanMode,
    ignore: &ScanIgnoreRules,
    visit: &mut impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    if mode == ScanMode::Inventory && !dir.is_dir() {
        return Ok(());
    }

    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if mode.can_skip(&err) => return Ok(()),
        Err(err) => return Err(err).context(format!("failed to read {}", dir.display())),
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) if mode.can_skip(&err) => continue,
            Err(err) => {
                return Err(err).context(format!("failed to read entry under {}", dir.display()));
            }
        };
        let path = entry.path();
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(err) if mode.can_skip(&err) => continue,
            Err(err) => return Err(err).context(format!("failed to stat {}", path.display())),
        };
        if !file_type.is_dir() {
            if mode == ScanMode::Protection && entry.file_name() == tracked_paths::METADATA_DIR_NAME
            {
                bail!(
                    "managed metadata directory {} must be a real directory",
                    path.display()
                );
            }
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name == tracked_paths::METADATA_DIR_NAME {
            visit(&path)?;
            continue;
        }
        if should_prune_scan_dir(name.as_ref(), mode) {
            continue;
        }
        if mode == ScanMode::Inventory
            && let Ok(rel) = path.strip_prefix(scan_root)
        {
            let rel_posix = rel.to_string_lossy().replace('\\', "/");
            if ignore.is_dir_ignored(&rel_posix, name.as_ref()) {
                continue;
            }
        }
        if depth >= MAX_SCAN_DEPTH {
            if mode == ScanMode::Protection {
                bail!(
                    "protection scan reached maximum directory depth ({MAX_SCAN_DEPTH}) at {}; refusing to assume deeper directories contain no tracked submissions",
                    path.display()
                );
            }
            continue;
        }
        visit_metadata_roots_depth(scan_root, &path, depth + 1, mode, ignore, visit)?;
    }

    Ok(())
}

pub(in crate::job) fn removable_paths_from_paths(
    record_path: &Path,
    archived_script_path: Option<&Path>,
    runtime_job_root: &Path,
    legacy_runtime_job_root: &Path,
    runtime_cache_dir: &Path,
    managed_batch_log: Option<&Path>,
) -> Vec<PathBuf> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for path in [runtime_job_root, legacy_runtime_job_root, runtime_cache_dir]
        .into_iter()
        .chain(managed_batch_log)
        .chain(archived_script_path)
        .chain(std::iter::once(record_path))
    {
        // Tolerate an empty path (e.g. the serde default for an inventory entry
        // persisted before this field existed) so we never `rm` a bare/relative path.
        if path.as_os_str().is_empty() {
            continue;
        }
        let normalized = crate::path_util::normalize_path(path.to_path_buf());
        if seen.insert(normalized.clone()) {
            out.push(normalized);
        }
    }
    out
}

pub(super) fn size_of_paths(paths: &[PathBuf]) -> Result<u64> {
    paths.iter().try_fold(0_u64, |total, path| {
        Ok(total.saturating_add(size_of_path(path)?))
    })
}

pub(in crate::job) fn size_of_path(path: &Path) -> Result<u64> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err).context(format!("failed to stat {}", path.display())),
    };
    let file_type = metadata.file_type();
    if file_type.is_symlink() || file_type.is_file() {
        return Ok(metadata.len());
    }
    if !file_type.is_dir() {
        return Ok(0);
    }

    let mut total = metadata.len();
    for entry in fs::read_dir(path).context(format!("failed to read {}", path.display()))? {
        let entry = entry?;
        total = total.saturating_add(size_of_path(&entry.path())?);
    }
    Ok(total)
}

pub(in crate::job) fn remove_regular_file_if_present(path: &Path) -> Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err).context(format!("failed to stat {}", path.display())),
    };
    let file_type = metadata.file_type();
    ensure!(
        file_type.is_file() && !file_type.is_symlink(),
        "refusing to remove non-regular file {}",
        path.display()
    );
    fs::remove_file(path).context(format!("failed to remove {}", path.display()))
}

pub(in crate::job) fn remove_path_if_present(path: &Path) -> Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err).context(format!("failed to stat {}", path.display())),
    };

    let file_type = metadata.file_type();
    if file_type.is_dir() && !file_type.is_symlink() {
        let mut attempts = 0;
        loop {
            match fs::remove_dir_all(path) {
                Ok(()) => break,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
                Err(err)
                    if err.kind() == std::io::ErrorKind::DirectoryNotEmpty && attempts < 20 =>
                {
                    attempts += 1;
                    thread::sleep(Duration::from_millis(50));
                }
                Err(err) => {
                    return Err(err).context(format!("failed to remove {}", path.display()));
                }
            }
        }
    } else {
        fs::remove_file(path).context(format!("failed to remove {}", path.display()))?;
    }
    Ok(())
}
