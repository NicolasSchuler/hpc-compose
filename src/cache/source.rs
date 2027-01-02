//! Content-addressed snapshots of a project's working-tree *source* into the CAS.
//!
//! This is the login-node-side half of the dual-mode source-sync design: it
//! captures the working tree (including uncommitted edits) into an immutable,
//! deduplicated directory under `cache_dir/source/<key>` and returns its content
//! hash. The same primitive is what a laptop client would ship to the cluster
//! CAS over SSH — only the transport differs.
//!
//! Unlike the dataset/model store ([`crate::cache::dataset`]), which keys an
//! entry by an immutable upstream `(uri, revision)` and avoids re-reading large
//! trees, a source snapshot has no upstream pin: a *dirty* tree at a given git
//! SHA differs from a clean one. So the snapshot is keyed by the **content hash**
//! of the enumerated file set — identical content (anywhere on disk) dedups to
//! one entry, and any change to a file's path, bytes, or executable bit yields a
//! new hash and a new entry. That makes a dirty tree recoverable and pins the
//! exact source a run used (the hash is recorded into `JobProvenance`).
//!
//! Enumeration prefers git (`git ls-files -z --cached --others
//! --exclude-standard`) so it sees working-tree bytes and honors `.gitignore`
//! (excluding `.git/`, build output, virtualenvs); it falls back to a conservative
//! conventional walk that honors a root `.gitignore` and skips common generated
//! metadata/cache roots when the tree is not a git repo or git is unavailable.
//! Both paths exclude the resolved cache subtree, tracked job state and
//! generated launchers so a snapshot cannot recursively include prior captures.
//!
//! A `.hpcignore` at the snapshot root (gitignore/dockerignore-style) excludes
//! additional paths on top of `.gitignore`, so a tracked file can still be kept
//! out of the snapshot (e.g. large fixtures, generated docs).

use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result};
use regex::Regex;
use sha2::{Digest, Sha256};

use crate::cache::dataset::{
    StagedInputAction, StagedInputKind, StagedInputProof, StagedInputSpec, ensure_staged_input,
};
use crate::process_probe::{self, ProbeOptions};

/// The synthetic URI marker recorded in a source snapshot's manifest. A
/// snapshot's identity is its content hash (carried in the spec `revision`), so
/// the uri is a constant: two trees with identical content share one CAS entry
/// regardless of where they were snapshotted, so a laptop and a login node
/// dedup to the same key.
const SOURCE_SNAPSHOT_URI: &str = "source-tree";

/// Domain/version tag mixed into every source hash so the hashing scheme can
/// evolve later without silently colliding with snapshots from an older layout.
const SOURCE_HASH_DOMAIN: &[u8] = b"hpc-compose-source-v1\0";
const MAX_CAPTURE_ATTEMPTS: usize = 3;
const GIT_LIST_TIMEOUT: Duration = Duration::from_secs(30);
const GIT_LIST_MAX_OUTPUT_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
#[error("source changed while it was being captured (expected {expected}, copied {copied})")]
struct SourceChangedDuringCapture {
    expected: String,
    copied: String,
}

/// The result of staging a working tree into the content-addressed store.
#[derive(Debug, Clone)]
pub struct SourceSnapshot {
    /// The immutable staged directory (`cache_dir/source/<key>`).
    pub dir: PathBuf,
    /// The full hex SHA-256 content hash of the snapshot (also its manifest
    /// `content_digest`); record this into provenance.
    pub content_hash: String,
    /// Whether the snapshot was materialized fresh or an identical one reused.
    pub action: StagedInputAction,
    /// The number of files (and symlinks) captured.
    pub file_count: usize,
}

/// One enumerated working-tree entry, relative to the snapshot root.
struct SourceEntry {
    /// Path relative to the root, always using `/` separators (stable identity).
    rel: String,
    /// Absolute on-disk path to read content/link target from.
    abs: PathBuf,
    /// Whether the on-disk entry is a symlink (captured as a link, not followed).
    is_symlink: bool,
    /// Whether a regular file has any executable bit set (preserved in the hash).
    is_exec: bool,
}

/// Snapshots the working tree at `root` into `cache_dir/source/<key>` and returns
/// the staged directory plus its content hash.
///
/// Identical content reuses the existing entry without copying
/// ([`StagedInputAction::Reused`]); any change to a file's path, bytes, or exec
/// bit produces a new hash and a fresh entry ([`StagedInputAction::Built`]), so
/// distinct (e.g. dirty) states are captured independently and remain
/// retrievable.
///
/// # Errors
///
/// Returns an error when the tree cannot be enumerated or read, or when the
/// snapshot cannot be materialized into the store.
pub fn stage_source(root: &Path, cache_dir: &Path) -> Result<SourceSnapshot> {
    stage_source_excluding(root, cache_dir, &[])
}

/// Also exclude this invocation's generated launcher and any dedicated runtime
/// directory. Exclusions use the resolved paths, never filenames or globs.
pub(crate) fn stage_source_excluding(
    root: &Path,
    cache_dir: &Path,
    generated: &[PathBuf],
) -> Result<SourceSnapshot> {
    stage_source_with_hook(root, cache_dir, generated, |_| {})
}

fn stage_source_with_hook(
    root: &Path,
    cache_dir: &Path,
    generated: &[PathBuf],
    mut before_copy: impl FnMut(usize),
) -> Result<SourceSnapshot> {
    let source_root = root
        .canonicalize()
        .with_context(|| format!("failed to resolve source root {}", root.display()))?;
    // Resolve the actual cache location before listing files. A symlink in a
    // parent directory can put an apparently external cache inside the tree.
    fs::create_dir_all(cache_dir)
        .with_context(|| format!("failed to create cache directory {}", cache_dir.display()))?;
    let cache_root = cache_dir
        .canonicalize()
        .with_context(|| format!("failed to resolve cache directory {}", cache_dir.display()))?;
    anyhow::ensure!(
        cache_root != source_root,
        "cache directory is the source root at {}. Choose a separate cache directory or a dedicated subdirectory",
        root.display()
    );
    let mut excluded = Vec::new();
    if let Ok(rel) = cache_root.strip_prefix(&source_root) {
        excluded.push(rel.to_owned());
    }
    for path in generated {
        // A preview or first submission may not have written these yet.
        let resolved = match path.canonicalize() {
            Ok(path) => path,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("failed to resolve generated output {}", path.display())
                });
            }
        };
        if let Ok(rel) = resolved.strip_prefix(&source_root) {
            anyhow::ensure!(
                !rel.as_os_str().is_empty(),
                "generated output is the source root at {}. Choose a dedicated runtime directory",
                root.display()
            );
            excluded.push(rel.to_owned());
        }
    }
    for attempt in 0..MAX_CAPTURE_ATTEMPTS {
        let entries = enumerate_source(root, &excluded)
            .with_context(|| format!("failed to enumerate source tree at {}", root.display()))?;
        let content_hash = hash_source(&entries)
            .with_context(|| format!("failed to hash source tree at {}", root.display()))?;

        let spec = StagedInputSpec::new(
            StagedInputKind::Source,
            SOURCE_SNAPSHOT_URI,
            Some(content_hash.clone()),
        );
        let digest = content_hash.clone();
        let staged = ensure_staged_input(cache_dir, &spec, |dest| {
            before_copy(attempt);
            let copied = copy_and_hash_entries(&entries, dest)?;
            if copied != digest {
                return Err(SourceChangedDuringCapture {
                    expected: digest.clone(),
                    copied,
                }
                .into());
            }
            Ok(StagedInputProof {
                content_digest: Some(digest.clone()),
            })
        });

        match staged {
            Ok((dir, action)) => {
                return Ok(SourceSnapshot {
                    dir,
                    content_hash,
                    action,
                    file_count: entries.len(),
                });
            }
            Err(err)
                if err.downcast_ref::<SourceChangedDuringCapture>().is_some()
                    && attempt + 1 < MAX_CAPTURE_ATTEMPTS =>
            {
                continue;
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to stage a stable source snapshot into {} after {} capture attempt(s)",
                        cache_dir.display(),
                        attempt + 1
                    )
                });
            }
        }
    }
    unreachable!("capture loop always returns on its final attempt")
}

/// Enumerates the working-tree source file set rooted at `root`, sorted by
/// relative path. Prefers git (working-tree bytes, `.gitignore`-aware) and falls
/// back to a conventional `.gitignore`-aware walk.
fn enumerate_source(root: &Path, excluded: &[PathBuf]) -> Result<Vec<SourceEntry>> {
    let rels = match git_listed_files(root, excluded) {
        Some(rels) => rels,
        None => walk_files(root, excluded)?,
    };
    let ignore = HpcIgnore::load(root);
    let mut entries = Vec::with_capacity(rels.len());
    let mut excluded_by_hpcignore: Vec<String> = Vec::new();
    for rel in rels {
        // Defense in depth: never let an odd path (`..`, absolute) escape the
        // destination directory when the snapshot is copied.
        if !is_safe_rel(&rel) || is_generated_path(Path::new(&rel), excluded) {
            continue;
        }
        // Honor a repo-root .hpcignore (extra excludes on top of .gitignore).
        if ignore.is_ignored(&rel) {
            excluded_by_hpcignore.push(rel);
            continue;
        }
        let abs = root.join(&rel);
        // A listed path can be absent on disk (e.g. a tracked file deleted in
        // the working tree); the snapshot reflects the tree as it IS, so skip it.
        let meta = match fs::symlink_metadata(&abs) {
            Ok(meta) => meta,
            Err(_) => continue,
        };
        let file_type = meta.file_type();
        if file_type.is_symlink() {
            entries.push(SourceEntry {
                rel,
                abs,
                is_symlink: true,
                is_exec: false,
            });
        } else if file_type.is_file() {
            if is_generated_launcher(&abs)? {
                continue;
            }
            let is_exec = is_executable(&meta);
            entries.push(SourceEntry {
                rel,
                abs,
                is_symlink: false,
                is_exec,
            });
        }
        // Directories are implied by their files; special files (sockets, fifos,
        // devices) are not source and are skipped.
    }
    warn_hpcignore_exclusions(&excluded_by_hpcignore);
    entries.sort_by(|a, b| a.rel.cmp(&b.rel));
    entries.dedup_by(|a, b| a.rel == b.rel);
    Ok(entries)
}

/// Keep authored settings and cluster profiles, including those in a nested
/// Compose project, while excluding job records and runtime output.
fn is_generated_path(rel: &Path, excluded: &[PathBuf]) -> bool {
    if excluded.iter().any(|generated| rel.starts_with(generated)) {
        return true;
    }
    let mut parts = rel.iter().peekable();
    while let Some(part) = parts.next() {
        if part == ".hpc-compose"
            && let Some(state) = parts.peek().and_then(|part| part.to_str())
            && (matches!(state, "jobs" | "logs" | "locks")
                || state.starts_with("local-")
                || state.starts_with(|c: char| c.is_ascii_digit())
                || (state.starts_with("latest")
                    && (state.ends_with(".json") || state.ends_with(".json.lock"))))
        {
            return true;
        }
    }
    false
}

/// A default script name alone is not evidence that we generated the file.
fn is_generated_launcher(path: &Path) -> Result<bool> {
    use std::io::Read;
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return Ok(false);
    };
    if !name.starts_with("hpc-compose")
        || !(name.ends_with(".sbatch") || name.ends_with(".local.sh"))
    {
        return Ok(false);
    }
    let mut header = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(256).read_to_end(&mut header))
        .with_context(|| format!("failed to check script header at {}", path.display()))?;
    Ok(header.split(|byte| *byte == b'\n').take(4).any(|line| {
        line.starts_with(b"# Generated by hpc-compose for job ")
            || line == b"# Local launcher generated by hpc-compose"
    }))
}

/// The `.py` files among a set of `.hpcignore`-excluded paths. Excluding Python
/// source is almost always an accident, since `.hpcignore` is meant for build
/// artifacts and data, not code — the classic case is a broad `data/` pattern
/// matching a package subtree such as `src/pkg/data/`.
fn excluded_python_sources(excluded: &[String]) -> Vec<&str> {
    excluded
        .iter()
        .filter(|path| path.ends_with(".py"))
        .map(String::as_str)
        .collect()
}

/// Whether staging should dump the full list of `.hpcignore`-excluded paths (a
/// "staged file manifest" debug aid).
fn staging_debug_enabled() -> bool {
    std::env::var("HPC_COMPOSE_DEBUG_STAGING")
        .ok()
        .map(|value| value.trim().to_ascii_lowercase())
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"))
}

/// Formats the structured notice body emitted when `HPC_COMPOSE_DEBUG_STAGING`
/// is enabled and `.hpcignore` excluded one or more paths from staging.
fn format_hpcignore_debug_notice(excluded: &[String]) -> String {
    let mut message = format!(
        ".hpcignore excluded {} path(s) from staging:",
        excluded.len()
    );
    for path in excluded {
        message.push_str("\n  - ");
        message.push_str(path);
    }
    message
}

/// Warns when `.hpcignore` excluded Python source files (likely a package subtree
/// caught by a broad artifact pattern), and — when `HPC_COMPOSE_DEBUG_STAGING` is
/// set — emits a structured notice listing every excluded path so the effect of
/// the ignore rules is visible without bypassing `--format json` stderr hygiene.
fn warn_hpcignore_exclusions(excluded: &[String]) {
    let python = excluded_python_sources(excluded);
    if !python.is_empty() {
        let sample = python
            .iter()
            .take(3)
            .copied()
            .collect::<Vec<_>>()
            .join(", ");
        let more = python.len().saturating_sub(3);
        let suffix = if more > 0 {
            format!(", … (+{more} more)")
        } else {
            String::new()
        };
        crate::diagnostics::warn(format!(
            ".hpcignore excluded {} Python source file(s) from staging ({sample}{suffix}). \
             A broad pattern like `data/` matches nested package subtrees such as `src/pkg/data/`; \
             anchor artifact patterns to the repo root (use `/data/` instead of `data/`). Set \
             HPC_COMPOSE_DEBUG_STAGING=1 to list every excluded path.",
            python.len()
        ));
    }
    if staging_debug_enabled() && !excluded.is_empty() {
        crate::diagnostics::notice(format_hpcignore_debug_notice(excluded));
    }
}

/// Lists working-tree files via git, or `None` when `root` is not a git repo or
/// git is unavailable. Tracked files are reported at their current on-disk bytes;
/// untracked-but-not-ignored files are included; `.gitignore`d paths are not.
fn git_listed_files(root: &Path, excluded: &[PathBuf]) -> Option<Vec<String>> {
    git_listed_files_with(
        "git",
        root,
        excluded,
        ProbeOptions {
            timeout: GIT_LIST_TIMEOUT,
            max_output_bytes: GIT_LIST_MAX_OUTPUT_BYTES,
        },
    )
}

fn git_listed_files_with(
    git_bin: &str,
    root: &Path,
    excluded: &[PathBuf],
    options: ProbeOptions,
) -> Option<Vec<String>> {
    let mut command = Command::new(git_bin);
    command.arg("-C").arg(root).args([
        "ls-files",
        "-z",
        "--cached",
        "--others",
        "--exclude-standard",
    ]);
    if !excluded.is_empty() {
        // Omit previous snapshots and job outputs before buffering git's list.
        // Literal pathspecs protect names containing glob syntax.
        command.args(["--", "."]);
        for generated in excluded {
            let mut exclude = std::ffi::OsString::from(":(exclude,literal)");
            exclude.push(generated);
            command.arg(exclude);
        }
    }
    let output = process_probe::run(&mut command, "git", options).ok()?;
    if !output.status.success() {
        return None;
    }
    let mut rels = Vec::new();
    for chunk in output.stdout.split(|&byte| byte == 0) {
        if chunk.is_empty() {
            continue;
        }
        // `-z` emits raw, unquoted paths. Assume UTF-8: a non-UTF-8 path would
        // change identity under lossy conversion, so skip it rather than guess.
        if let Ok(rel) = std::str::from_utf8(chunk) {
            rels.push(rel.to_string());
        }
    }
    Some(rels)
}

/// Recursively lists files under `root` (relative, `/`-separated). This is only
/// the non-git fallback, so it conservatively honors root `.gitignore` rules and
/// skips conventional generated/cache directories that should never be source.
fn walk_files(root: &Path, excluded: &[PathBuf]) -> Result<Vec<String>> {
    let gitignore = HpcIgnore::load_named(root, ".gitignore");
    let mut rels = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let listing =
            fs::read_dir(&dir).with_context(|| format!("failed to read {}", dir.display()))?;
        for entry in listing {
            let entry =
                entry.with_context(|| format!("failed to read entry in {}", dir.display()))?;
            let path = entry.path();
            let file_type = entry
                .file_type()
                .with_context(|| format!("failed to read file type for {}", path.display()))?;
            // A symlink (even to a directory) reports as a symlink here, so we
            // never recurse through it — no traversal cycles.
            if file_type.is_dir() {
                let rel = path
                    .strip_prefix(root)
                    .ok()
                    .and_then(Path::to_str)
                    .map(|rel| rel.replace('\\', "/"));
                if is_conventional_fallback_exclusion(&entry.file_name())
                    || rel
                        .as_deref()
                        .is_some_and(|rel| is_generated_path(Path::new(rel), excluded))
                    || rel
                        .as_deref()
                        .is_some_and(|rel| gitignore.can_prune_dir(rel))
                {
                    continue;
                }
                stack.push(path);
                continue;
            }
            if let Ok(rel) = path.strip_prefix(root)
                && let Some(rel) = rel.to_str()
            {
                let rel = rel.replace('\\', "/");
                if !gitignore.is_ignored(&rel) {
                    rels.push(rel);
                }
            }
        }
    }
    Ok(rels)
}

fn is_conventional_fallback_exclusion(name: &std::ffi::OsStr) -> bool {
    matches!(
        name.to_str(),
        Some(
            ".git"
                | "target"
                | "node_modules"
                | ".venv"
                | "venv"
                | "__pycache__"
                | ".pytest_cache"
                | ".mypy_cache"
                | ".ruff_cache"
        )
    )
}

/// Whether a relative path is safe to materialize under the destination: only
/// normal/current-dir components, never `..`, an absolute root, or a prefix.
fn is_safe_rel(rel: &str) -> bool {
    !rel.is_empty()
        && Path::new(rel)
            .components()
            .all(|component| matches!(component, Component::Normal(_) | Component::CurDir))
}

/// Computes the deterministic SHA-256 content hash of the enumerated file set.
///
/// Each entry contributes its relative path, a type tag (`f`/`x`/`l`), and its
/// content: regular files mix a length prefix then the bytes (so no two files
/// can run together ambiguously); symlinks mix their target. The domain tag and
/// `NUL` separators make the framing unambiguous.
fn hash_source(entries: &[SourceEntry]) -> Result<String> {
    let mut hasher = Sha256::new();
    hasher.update(SOURCE_HASH_DOMAIN);
    for entry in entries {
        hasher.update(entry.rel.as_bytes());
        hasher.update([0]);
        if entry.is_symlink {
            let target = fs::read_link(&entry.abs)
                .with_context(|| format!("failed to read symlink {}", entry.abs.display()))?;
            hasher.update(b"l\0");
            hasher.update(target.to_string_lossy().as_bytes());
            hasher.update([0]);
        } else {
            use std::io::Read;
            // Stream the file in fixed chunks so peak memory stays O(buffer)
            // regardless of file size (a forgotten-to-`.hpcignore` multi-GB data
            // file would otherwise OOM the login node). The length prefix is taken
            // from the same handle's metadata, preserving the existing framing.
            let mut file = fs::File::open(&entry.abs)
                .with_context(|| format!("failed to open {}", entry.abs.display()))?;
            let len = file
                .metadata()
                .with_context(|| format!("failed to stat {}", entry.abs.display()))?
                .len();
            hasher.update(if entry.is_exec { b"x\0" } else { b"f\0" });
            hasher.update(len.to_le_bytes());
            let mut buf = [0u8; 64 * 1024];
            loop {
                let read = file
                    .read(&mut buf)
                    .with_context(|| format!("failed to read {}", entry.abs.display()))?;
                if read == 0 {
                    break;
                }
                hasher.update(&buf[..read]);
            }
        }
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Copies the enumerated entries into `dest` while streaming their exact
/// written bytes through the source SHA-256 framing in a single pass, avoiding
/// a full read-back pass over `dest` on network/shared filesystems while still
/// catching any concurrent modification during capture.
fn copy_and_hash_entries(entries: &[SourceEntry], dest: &Path) -> Result<String> {
    use std::io::{Read, Write};

    let mut hasher = Sha256::new();
    hasher.update(SOURCE_HASH_DOMAIN);
    let mut buf = [0u8; 64 * 1024];

    for entry in entries {
        let target = dest.join(&entry.rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        hasher.update(entry.rel.as_bytes());
        hasher.update([0]);

        let meta = fs::symlink_metadata(&entry.abs)
            .with_context(|| format!("failed to inspect {}", entry.abs.display()))?;
        let file_type = meta.file_type();
        if file_type.is_symlink() {
            let link_target = fs::read_link(&entry.abs)
                .with_context(|| format!("failed to read symlink {}", entry.abs.display()))?;
            symlink_file(&link_target, &target)
                .with_context(|| format!("failed to recreate symlink {}", target.display()))?;
            hasher.update(b"l\0");
            hasher.update(link_target.to_string_lossy().as_bytes());
            hasher.update([0]);
        } else if file_type.is_file() {
            let mut src_file = fs::File::open(&entry.abs)
                .with_context(|| format!("failed to open {}", entry.abs.display()))?;
            let src_meta = src_file
                .metadata()
                .with_context(|| format!("failed to stat {}", entry.abs.display()))?;
            if !src_meta.file_type().is_file() {
                anyhow::bail!(
                    "source entry {} changed type during capture",
                    entry.abs.display()
                );
            }
            let expected_len = src_meta.len();
            let is_exec = is_executable(&src_meta);
            hasher.update(if is_exec { b"x\0" } else { b"f\0" });
            hasher.update(expected_len.to_le_bytes());

            let mut dst_file = fs::File::create(&target)
                .with_context(|| format!("failed to create {}", target.display()))?;
            let mut copied_len: u64 = 0;
            loop {
                let read = src_file
                    .read(&mut buf)
                    .with_context(|| format!("failed to read {}", entry.abs.display()))?;
                if read == 0 {
                    break;
                }
                dst_file
                    .write_all(&buf[..read])
                    .with_context(|| format!("failed to write {}", target.display()))?;
                hasher.update(&buf[..read]);
                copied_len = copied_len.saturating_add(read as u64);
            }
            dst_file
                .flush()
                .with_context(|| format!("failed to flush {}", target.display()))?;
            fs::set_permissions(&target, src_meta.permissions())
                .with_context(|| format!("failed to set permissions on {}", target.display()))?;
            if copied_len != expected_len {
                return Ok(format!("size-changed:{copied_len}!={expected_len}"));
            }
        } else {
            anyhow::bail!(
                "source entry {} has an unsupported type during capture",
                entry.abs.display()
            );
        }
    }

    Ok(hex::encode(hasher.finalize()))
}

#[cfg(test)]
fn hash_materialized_entries(entries: &[SourceEntry], dest: &Path) -> Result<String> {
    let mut copied = Vec::with_capacity(entries.len());
    for entry in entries {
        let abs = dest.join(&entry.rel);
        let meta = fs::symlink_metadata(&abs)
            .with_context(|| format!("failed to inspect copied source entry {}", abs.display()))?;
        let file_type = meta.file_type();
        if !file_type.is_file() && !file_type.is_symlink() {
            anyhow::bail!(
                "copied source entry {} has an unsupported type",
                abs.display()
            );
        }
        copied.push(SourceEntry {
            rel: entry.rel.clone(),
            abs,
            is_symlink: file_type.is_symlink(),
            is_exec: file_type.is_file() && is_executable(&meta),
        });
    }
    hash_source(&copied)
}

#[cfg(unix)]
fn is_executable(meta: &fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o111 != 0
}

#[cfg(not(unix))]
fn is_executable(_meta: &fs::Metadata) -> bool {
    false
}

#[cfg(unix)]
fn symlink_file(target: &Path, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(not(unix))]
fn symlink_file(_target: &Path, _link: &Path) -> std::io::Result<()> {
    // Source snapshots are only ever materialized on Unix (macOS authoring /
    // Linux login node). This stub keeps the crate compiling elsewhere.
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "symlinks are not supported on this platform",
    ))
}

/// A parsed `.hpcignore`: gitignore/dockerignore-style exclusion patterns applied
/// on top of git's `.gitignore`, so a *tracked* file can still be kept out of the
/// source snapshot. An absent file yields no rules (the snapshot is unchanged).
///
/// Supports `#` comments and blank lines, `!` negation (last matching rule wins),
/// a trailing `/` (directory only), a leading or internal `/` (root-anchored;
/// otherwise the pattern matches a path component at any depth), and `*`/`**`/`?`
/// globs (`**` spans `/`, `*` and `?` do not).
struct HpcIgnore {
    rules: Vec<IgnoreRule>,
}

struct IgnoreRule {
    regex: Regex,
    negated: bool,
    dir_only: bool,
    anchored: bool,
}

impl HpcIgnore {
    /// Loads `<root>/.hpcignore`; a missing or unreadable file yields no rules.
    fn load(root: &Path) -> Self {
        Self::load_named(root, ".hpcignore")
    }

    fn load_named(root: &Path, name: &str) -> Self {
        let contents = fs::read_to_string(root.join(name)).unwrap_or_default();
        let rules = contents.lines().filter_map(IgnoreRule::parse).collect();
        HpcIgnore { rules }
    }

    /// Whether the `/`-separated relative file path is excluded. Each matching
    /// rule flips the verdict; a `!`-negated rule re-includes (last match wins).
    fn is_ignored(&self, rel: &str) -> bool {
        if self.rules.is_empty() {
            return false;
        }
        let components: Vec<&str> = rel.split('/').filter(|c| !c.is_empty()).collect();
        let mut ignored = false;
        for rule in &self.rules {
            if rule.matches(&components) {
                ignored = !rule.negated;
            }
        }
        ignored
    }

    fn can_prune_dir(&self, rel: &str) -> bool {
        // Negation may re-include a descendant, so retain traversal in that
        // case and filter individual files instead.
        !self.rules.iter().any(|rule| rule.negated)
            && self.is_ignored(&format!("{rel}/.hpc-compose-ignore-probe"))
    }
}

impl IgnoreRule {
    fn parse(raw: &str) -> Option<Self> {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            return None;
        }
        let (negated, rest) = match line.strip_prefix('!') {
            Some(rest) => (true, rest),
            None => (false, line),
        };
        let dir_only = rest.ends_with('/');
        let trimmed = rest.trim_end_matches('/');
        let anchored = trimmed.starts_with('/') || trimmed.contains('/');
        let pattern = trimmed.trim_start_matches('/');
        if pattern.is_empty() {
            return None;
        }
        let regex = Regex::new(&glob_to_regex(pattern)).ok()?;
        Some(IgnoreRule {
            regex,
            negated,
            dir_only,
            anchored,
        })
    }

    /// Matches against a file's path components. Anchored rules test each path
    /// prefix (root-relative); unanchored rules test each component (basename at
    /// any depth). A directory-only rule never matches the final (file)
    /// component — only an ancestor.
    fn matches(&self, components: &[&str]) -> bool {
        if components.is_empty() {
            return false;
        }
        let last = components.len() - 1;
        if self.anchored {
            for end in 0..components.len() {
                if self.dir_only && end == last {
                    continue;
                }
                if self.regex.is_match(&components[..=end].join("/")) {
                    return true;
                }
            }
        } else {
            for (index, component) in components.iter().enumerate() {
                if self.dir_only && index == last {
                    continue;
                }
                if self.regex.is_match(component) {
                    return true;
                }
            }
        }
        false
    }
}

/// Translates a gitignore-style glob into an anchored regex string. `**` spans
/// path separators; `*` and `?` do not. Other regex metacharacters are escaped.
fn glob_to_regex(glob: &str) -> String {
    let chars: Vec<char> = glob.chars().collect();
    let mut regex = String::from("^");
    let mut index = 0;
    while index < chars.len() {
        match chars[index] {
            '*' => {
                if chars.get(index + 1) == Some(&'*') {
                    regex.push_str(".*");
                    index += 2;
                    if chars.get(index) == Some(&'/') {
                        index += 1;
                    }
                    continue;
                }
                regex.push_str("[^/]*");
            }
            '?' => regex.push_str("[^/]"),
            c => {
                if ".+()[]{}^$|\\".contains(c) {
                    regex.push('\\');
                }
                regex.push(c);
            }
        }
        index += 1;
    }
    regex.push('$');
    regex
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(root: &Path, rel: &str, contents: &[u8]) {
        let path = root.join(rel);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("mkdir");
        }
        fs::write(path, contents).expect("write");
    }

    fn hash_at(root: &Path) -> String {
        hash_source(&enumerate_source(root, &[]).expect("enumerate")).expect("hash")
    }

    #[test]
    fn hash_is_deterministic_and_content_addressed_across_dirs() {
        let a = tempfile::tempdir().expect("a");
        let b = tempfile::tempdir().expect("b");
        for root in [a.path(), b.path()] {
            write(root, "src/main.rs", b"fn main() {}");
            write(root, "README.md", b"hi");
        }
        let ha = hash_at(a.path());
        assert_eq!(ha.len(), 64, "full sha-256 hex");
        assert!(ha.chars().all(|c| c.is_ascii_hexdigit()));
        // Identical content in different directories hashes identically.
        assert_eq!(ha, hash_at(b.path()));
        // Deterministic across repeated enumeration of the same tree.
        assert_eq!(ha, hash_at(a.path()));
    }

    #[test]
    fn hash_changes_with_content_and_path() {
        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path();
        write(root, "a.txt", b"one");
        let base = hash_at(root);

        write(root, "a.txt", b"two");
        let changed_content = hash_at(root);
        assert_ne!(
            base, changed_content,
            "a content change must alter the hash"
        );

        fs::remove_file(root.join("a.txt")).expect("rm");
        write(root, "b.txt", b"two");
        let changed_path = hash_at(root);
        assert_ne!(
            changed_content, changed_path,
            "a path change must alter the hash"
        );
    }

    #[cfg(unix)]
    #[test]
    fn hash_changes_with_exec_bit() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path();
        write(root, "run.sh", b"echo hi");
        let before = hash_at(root);
        let mut perms = fs::metadata(root.join("run.sh"))
            .expect("meta")
            .permissions();
        perms.set_mode(0o755);
        fs::set_permissions(root.join("run.sh"), perms).expect("chmod");
        assert_ne!(before, hash_at(root), "the exec bit must alter the hash");
    }

    #[test]
    fn stage_source_materializes_copies_tree_then_reuses() {
        let src = tempfile::tempdir().expect("src");
        let cache = tempfile::tempdir().expect("cache");
        write(src.path(), "src/main.rs", b"fn main() {}");
        write(src.path(), "data/note.txt", b"note");

        let first = stage_source(src.path(), cache.path()).expect("first");
        assert_eq!(first.action, StagedInputAction::Built);
        assert_eq!(first.file_count, 2);
        assert!(first.dir.starts_with(cache.path().join("source")));
        assert_eq!(
            fs::read(first.dir.join("src/main.rs")).expect("read main"),
            b"fn main() {}"
        );
        assert_eq!(
            fs::read(first.dir.join("data/note.txt")).expect("read note"),
            b"note"
        );
        // Tracked by a sidecar so `cache list`/`prune` discover it.
        let sidecar = crate::cache::dataset::sidecar_manifest_path_for_suffix(&first.dir, "source");
        assert!(sidecar.is_file(), "source sidecar manifest written");

        // Re-staging identical content reuses the same entry without copying.
        let second = stage_source(src.path(), cache.path()).expect("second");
        assert_eq!(second.action, StagedInputAction::Reused);
        assert_eq!(second.dir, first.dir);
        assert_eq!(second.content_hash, first.content_hash);
    }

    #[test]
    fn in_tree_cache_and_generated_jobs_stay_out_of_repeated_snapshots() {
        for use_git in [false, true] {
            let tmp = tempfile::tempdir().expect("project");
            let root = tmp.path();
            let cache = root.join("output/cache[1]");
            let generated = [
                root.join("work/runs[1]"),
                root.join("work/command with spaces"),
            ];
            write(root, "work/runs1/keep.txt", b"unrelated runtime sibling");
            write(root, "work/notes", b"authored file beside the script");
            write(root, "output/cache1/keep.txt", b"unrelated sibling");
            write(root, "hpc-compose.sbatch", b"#!/bin/bash\necho authored\n");
            write(root, ".hpc-compose/settings.toml", b"version = 1\n");
            write(root, "src/main.rs", b"source");
            if use_git {
                for args in [vec!["init", "-q"], vec!["add", "-f", "."]] {
                    let status = Command::new("git")
                        .arg("-C")
                        .arg(root)
                        .args(args)
                        .status()
                        .expect("test repository");
                    assert!(status.success());
                }
            }
            assert_eq!(git_listed_files(root, &[]).is_some(), use_git);
            let first = stage_source_excluding(root, &cache, &generated).expect("first capture");
            assert_eq!(first.file_count, 6);
            assert!(first.dir.join("hpc-compose.sbatch").is_file());
            assert!(first.dir.join(".hpc-compose/settings.toml").is_file());
            write(root, ".hpc-compose/jobs/42.json", b"record");
            write(root, ".hpc-compose/latest.json", b"pointer");
            write(root, "app/.hpc-compose/local-42/state.json", b"runtime");
            write(
                root,
                "app/hpc-compose.sbatch",
                b"#!/bin/bash\n# Generated by hpc-compose for job example\n",
            );
            write(
                root,
                "app/hpc-compose.local.sh",
                b"#!/bin/bash\n# Local launcher generated by hpc-compose\n",
            );
            write(&cache, "base/image.sqsh", b"generated image");
            write(root, "work/runs[1]/42/state.json", b"private job state");
            write(root, "work/command with spaces", b"generated script");
            let second =
                stage_source_excluding(root, &cache, &generated).expect("repeated capture");
            assert_eq!(second.action, StagedInputAction::Reused);
            assert_eq!(second.dir, first.dir);
            assert_eq!(second.file_count, first.file_count);
            assert_eq!(second.content_hash, first.content_hash);
            write(root, "src/main.rs", b"edited source");
            let changed = stage_source_excluding(root, &cache, &generated).expect("source change");
            assert_ne!(changed.content_hash, first.content_hash);
            assert!(changed.dir.join("work/runs1/keep.txt").is_file());
            assert!(changed.dir.join("work/notes").is_file());
            assert!(!changed.dir.join("work/runs[1]").exists());
            assert!(!changed.dir.join("work/command with spaces").exists());
            assert!(changed.dir.join("output/cache1/keep.txt").is_file());
            assert!(!changed.dir.join("output/cache[1]").exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn cache_under_a_symlinked_parent_is_excluded_and_root_aliases_are_rejected() {
        let tmp = tempfile::tempdir().expect("project");
        let root = tmp.path().join("project");
        write(&root, "src/lib.rs", b"source");
        let alias = tmp.path().join("alias");
        std::os::unix::fs::symlink(&root, &alias).expect("external alias");
        let cache = alias.join("nested/cache");
        let first = stage_source(&root, &cache).expect("first capture");
        let second = stage_source(&root, &cache).expect("second capture");
        assert_eq!(first.content_hash, second.content_hash);
        assert_eq!(second.file_count, 1);
        let err = stage_source(&root, &alias).expect_err("cache and source root coincide");
        assert!(
            err.to_string()
                .contains("cache directory is the source root")
        );
        let err = stage_source_excluding(&root, &cache, &[alias])
            .expect_err("runtime and source root coincide");
        assert!(
            err.to_string()
                .contains("generated output is the source root")
        );
    }

    #[test]
    fn stage_source_distinguishes_and_retains_dirty_state() {
        let src = tempfile::tempdir().expect("src");
        let cache = tempfile::tempdir().expect("cache");
        write(src.path(), "a.txt", b"clean");
        let clean = stage_source(src.path(), cache.path()).expect("clean");

        write(src.path(), "a.txt", b"dirty");
        let dirty = stage_source(src.path(), cache.path()).expect("dirty");

        assert_ne!(clean.content_hash, dirty.content_hash);
        assert_ne!(clean.dir, dirty.dir, "distinct content => distinct CAS dir");
        // Both snapshots remain independently retrievable (recoverable history).
        assert_eq!(
            fs::read(clean.dir.join("a.txt")).expect("clean read"),
            b"clean"
        );
        assert_eq!(
            fs::read(dirty.dir.join("a.txt")).expect("dirty read"),
            b"dirty"
        );
    }

    #[test]
    fn stage_source_retries_when_source_changes_between_hash_and_copy() {
        let src = tempfile::tempdir().expect("src");
        let cache = tempfile::tempdir().expect("cache");
        write(src.path(), "changing.txt", b"before");

        let snapshot = stage_source_with_hook(src.path(), cache.path(), &[], |attempt| {
            if attempt == 0 {
                write(src.path(), "changing.txt", b"after");
            }
        })
        .expect("capture stabilizes on retry");

        assert_eq!(
            fs::read(snapshot.dir.join("changing.txt")).expect("staged bytes"),
            b"after"
        );
        let current_entries = enumerate_source(src.path(), &[]).expect("current entries");
        let copied_hash =
            hash_materialized_entries(&current_entries, &snapshot.dir).expect("copied hash");
        assert_eq!(snapshot.content_hash, copied_hash);
        assert_eq!(
            snapshot.content_hash,
            hash_source(&current_entries).expect("live hash")
        );
    }

    #[cfg(unix)]
    #[test]
    fn stage_source_preserves_symlinks() {
        let src = tempfile::tempdir().expect("src");
        let cache = tempfile::tempdir().expect("cache");
        write(src.path(), "real.txt", b"payload");
        std::os::unix::fs::symlink("real.txt", src.path().join("link.txt")).expect("symlink");

        let snap = stage_source(src.path(), cache.path()).expect("stage");
        let link = snap.dir.join("link.txt");
        assert!(
            fs::symlink_metadata(&link)
                .expect("lstat")
                .file_type()
                .is_symlink(),
            "symlink captured as a link, not dereferenced"
        );
        assert_eq!(
            fs::read_link(&link).expect("readlink"),
            Path::new("real.txt")
        );
    }

    #[test]
    fn walk_files_skips_git_directory() {
        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path();
        write(root, "keep.rs", b"x");
        write(root, "nested/mod.rs", b"y");
        write(root, ".git/config", b"[core]");
        let mut rels = walk_files(root, &[]).expect("walk");
        rels.sort();
        assert!(rels.contains(&"keep.rs".to_string()));
        assert!(rels.contains(&"nested/mod.rs".to_string()));
        assert!(
            !rels.iter().any(|rel| rel.starts_with(".git")),
            "the .git dir must never be snapshotted: {rels:?}"
        );
    }

    #[test]
    fn fallback_walk_honors_gitignore_and_skips_generated_roots() {
        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path();
        write(root, "src/main.rs", b"keep");
        write(root, ".gitignore", b"ignored/\n*.log\n");
        write(root, "ignored/data.bin", b"ignored");
        write(root, "notes.log", b"ignored");
        write(root, ".hpc-compose/jobs/state.json", b"state");
        write(root, "target/debug/binary", b"binary");
        write(root, "node_modules/pkg/index.js", b"package");

        let rels = walk_files(root, &[]).expect("fallback walk");
        assert!(rels.contains(&"src/main.rs".to_string()));
        assert!(rels.contains(&".gitignore".to_string()));
        for excluded in [
            "ignored/data.bin",
            "notes.log",
            ".hpc-compose/jobs/state.json",
            "target/debug/binary",
            "node_modules/pkg/index.js",
        ] {
            assert!(
                !rels.contains(&excluded.to_string()),
                "fallback should exclude {excluded}: {rels:?}"
            );
        }
    }

    #[test]
    fn is_safe_rel_rejects_traversal_and_absolute() {
        assert!(is_safe_rel("src/main.rs"));
        assert!(is_safe_rel("./a/b"));
        assert!(!is_safe_rel("../escape"));
        assert!(!is_safe_rel("a/../../escape"));
        assert!(!is_safe_rel("/abs/path"));
        assert!(!is_safe_rel(""));
    }

    fn ignore_from(lines: &str) -> HpcIgnore {
        HpcIgnore {
            rules: lines.lines().filter_map(IgnoreRule::parse).collect(),
        }
    }

    #[test]
    fn excluded_python_sources_flags_package_subtrees() {
        let excluded = vec![
            "data/raw/train.bin".to_string(),
            "src/pkg/data/__init__.py".to_string(),
            "src/pkg/data/loader.py".to_string(),
            "runs/metrics.csv".to_string(),
        ];
        let python = excluded_python_sources(&excluded);
        assert_eq!(
            python,
            vec!["src/pkg/data/__init__.py", "src/pkg/data/loader.py"]
        );

        // An artifact-only exclusion set produces no warning.
        let artifacts = vec!["data/x.bin".to_string(), "runs/y.csv".to_string()];
        assert!(excluded_python_sources(&artifacts).is_empty());
    }

    #[test]
    fn hpcignore_matches_common_patterns() {
        // Basename glob at any depth.
        let i = ignore_from("*.log");
        assert!(i.is_ignored("a/b/c.log"));
        assert!(i.is_ignored("x.log"));
        assert!(!i.is_ignored("a/b/c.txt"));

        // Directory (slashless) at any depth.
        let i = ignore_from("build/");
        assert!(i.is_ignored("build/out.o"));
        assert!(i.is_ignored("src/build/out.o"));
        assert!(!i.is_ignored("buildx"));

        // Root-anchored (leading slash).
        let i = ignore_from("/secret.txt");
        assert!(i.is_ignored("secret.txt"));
        assert!(!i.is_ignored("sub/secret.txt"));

        // Anchored relative path (internal slash).
        let i = ignore_from("docs/api");
        assert!(i.is_ignored("docs/api/index.html"));
        assert!(!i.is_ignored("src/docs/api/x"));

        // Negation re-includes (last match wins).
        let i = ignore_from("*.log\n!keep.log");
        assert!(i.is_ignored("debug.log"));
        assert!(!i.is_ignored("keep.log"));

        // Comments / blanks are skipped; an empty file ignores nothing.
        let i = ignore_from("# comment\n\n*.tmp");
        assert!(i.is_ignored("a.tmp"));
        assert!(!ignore_from("").is_ignored("anything"));
    }

    #[test]
    fn stage_source_honors_hpcignore() {
        let src = tempfile::tempdir().expect("src");
        let cache = tempfile::tempdir().expect("cache");
        write(src.path(), "keep.rs", b"keep");
        write(src.path(), "big/data.bin", b"excluded");
        write(src.path(), "notes.tmp", b"tmp");
        write(src.path(), ".hpcignore", b"big/\n*.tmp\n");

        let snap = stage_source(src.path(), cache.path()).expect("stage");
        assert!(snap.dir.join("keep.rs").exists());
        assert!(
            !snap.dir.join("big/data.bin").exists(),
            "an .hpcignore'd directory is excluded from the snapshot"
        );
        assert!(
            !snap.dir.join("notes.tmp").exists(),
            "an .hpcignore'd glob is excluded from the snapshot"
        );
        // The .hpcignore file itself is a tracked source file and is kept.
        assert!(snap.dir.join(".hpcignore").exists());
    }

    #[test]
    fn is_generated_path_inspects_nested_hpc_compose_segments_after_custom_dirs() {
        assert!(!is_generated_path(
            Path::new(".hpc-compose/settings.toml"),
            &[]
        ));
        assert!(!is_generated_path(
            Path::new(".hpc-compose/custom/notes.txt"),
            &[]
        ));
        assert!(!is_generated_path(
            Path::new(".hpc-compose/custom/.hpc-compose/settings.toml"),
            &[]
        ));
        assert!(is_generated_path(
            Path::new(".hpc-compose/custom/.hpc-compose/jobs/123.json"),
            &[]
        ));
        assert!(is_generated_path(
            Path::new(".hpc-compose/.hpc-compose/jobs/456.json"),
            &[]
        ));
        assert!(is_generated_path(
            Path::new(".hpc-compose/custom/.hpc-compose/98765/state.json"),
            &[]
        ));
        assert!(is_generated_path(
            Path::new(".hpc-compose/custom/.hpc-compose/latest.json"),
            &[]
        ));
    }

    #[test]
    fn hpcignore_handles_double_star_question_mark_empty_and_dir_only_rules() {
        assert!(IgnoreRule::parse("/").is_none());
        assert!(IgnoreRule::parse("!/").is_none());

        let anchored_dir = ignore_from("/build/");
        assert!(!anchored_dir.is_ignored("build"));
        assert!(!anchored_dir.is_ignored("/"));
        assert!(anchored_dir.is_ignored("build/out.o"));

        let glob_ignore = ignore_from("**/cache/*.bin\na/**/item?.txt\n");
        assert!(glob_ignore.is_ignored("cache/a.bin"));
        assert!(glob_ignore.is_ignored("x/y/cache/a.bin"));
        assert!(glob_ignore.is_ignored("a/item1.txt"));
        assert!(glob_ignore.is_ignored("a/deep/nested/item2.txt"));
        assert!(!glob_ignore.is_ignored("a/item12.txt"));
        assert_eq!(glob_to_regex("src/**/mod?.rs"), "^src/.*mod[^/]\\.rs$");
    }

    #[test]
    fn warn_hpcignore_exclusions_formats_compact_and_overflow_python_samples() {
        warn_hpcignore_exclusions(&[
            "src/pkg/data/a.py".to_string(),
            "src/pkg/data/b.py".to_string(),
        ]);
        warn_hpcignore_exclusions(&[
            "src/pkg/data/a.py".to_string(),
            "src/pkg/data/b.py".to_string(),
            "src/pkg/data/c.py".to_string(),
            "src/pkg/data/d.py".to_string(),
            "src/pkg/data/e.py".to_string(),
        ]);
    }

    #[test]
    fn staging_debug_exclusions_emit_structured_json_notice_on_stderr() {
        const CHILD_ENV: &str = "HPC_COMPOSE_TEST_DEBUG_STAGING_JSON_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            crate::diagnostics::set_notice_format(crate::diagnostics::NoticeFormat::Json);
            warn_hpcignore_exclusions(&[
                "build/weights.bin".to_string(),
                "data/cache.parquet".to_string(),
            ]);
            return;
        }

        let output = Command::new(std::env::current_exe().expect("test exe"))
            .env(CHILD_ENV, "1")
            .env("HPC_COMPOSE_DEBUG_STAGING", "1")
            .args([
                "--exact",
                "cache::source::tests::staging_debug_exclusions_emit_structured_json_notice_on_stderr",
                "--nocapture",
            ])
            .output()
            .expect("spawn child test");
        assert!(
            output.status.success(),
            "child test failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8(output.stderr).expect("utf8 stderr");
        let lines: Vec<&str> = stderr
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        assert_eq!(
            lines.len(),
            1,
            "expected exactly one JSON notice line on stderr, got: {stderr:?}"
        );
        let parsed: serde_json::Value =
            serde_json::from_str(lines[0]).expect("stderr line must be valid JSON");
        assert_eq!(parsed["schema_version"], serde_json::json!(1));
        assert_eq!(parsed["level"], serde_json::json!("notice"));
        let message = parsed["message"].as_str().expect("notice message string");
        assert!(
            message.contains(".hpcignore excluded 2 path(s) from staging:"),
            "unexpected notice message: {message}"
        );
        assert!(message.contains("build/weights.bin"), "{message}");
        assert!(message.contains("data/cache.parquet"), "{message}");
    }

    #[test]
    fn stage_source_and_helpers_surface_clear_errors_on_bad_paths_and_unstable_trees() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let missing = tmp.path().join("no-such-root");
        let cache = tmp.path().join("cache");
        let err = stage_source(&missing, &cache).expect_err("missing source root");
        assert!(err.to_string().contains("failed to resolve source root"));

        let src = tmp.path().join("src");
        write(&src, "file.txt", b"v0");
        let blocking_file = tmp.path().join("blocking");
        fs::write(&blocking_file, b"x").expect("write blocking");

        let bad_cache = blocking_file.join("cache");
        let err = stage_source(&src, &bad_cache).expect_err("cache under file");
        assert!(err.to_string().contains("failed to create cache directory"));

        let bad_generated = blocking_file.join("generated");
        let err = stage_source_excluding(&src, &cache, &[bad_generated])
            .expect_err("generated under file");
        assert!(
            err.to_string()
                .contains("failed to resolve generated output")
        );

        // Mutating the file on every capture attempt exhausts retries and reports the failure.
        let err = stage_source_with_hook(&src, &cache, &[], |attempt| {
            write(&src, "file.txt", format!("mutated-{attempt}").as_bytes());
        })
        .expect_err("persistently changing source should fail after retries");
        assert!(
            err.to_string()
                .contains("failed to stage a stable source snapshot")
        );

        // Launcher header detection edge cases.
        assert!(!is_generated_launcher(Path::new("/")).expect("root path"));
        let missing_sbatch = tmp.path().join("hpc-compose-missing.sbatch");
        let err = is_generated_launcher(&missing_sbatch).expect_err("missing launcher");
        assert!(err.to_string().contains("failed to check script header"));

        // copy_and_hash_entries and hash_materialized_entries reject missing/unsupported entries.
        let dest = tmp.path().join("dest");
        fs::create_dir_all(&dest).expect("mkdir dest");
        let missing_entry = SourceEntry {
            rel: "ghost.txt".to_string(),
            abs: tmp.path().join("ghost.txt"),
            is_symlink: false,
            is_exec: false,
        };
        let err = copy_and_hash_entries(std::slice::from_ref(&missing_entry), &dest)
            .expect_err("missing abs");
        assert!(err.to_string().contains("failed to inspect"));

        let dir_entry = SourceEntry {
            rel: "subdir".to_string(),
            abs: src.clone(),
            is_symlink: false,
            is_exec: false,
        };
        let err = copy_and_hash_entries(&[dir_entry], &dest).expect_err("directory entry");
        assert!(err.to_string().contains("unsupported type during capture"));

        let err =
            hash_materialized_entries(&[missing_entry], &dest).expect_err("missing copied entry");
        assert!(
            err.to_string()
                .contains("failed to inspect copied source entry")
        );

        let copied_dir = dest.join("a-dir");
        fs::create_dir_all(&copied_dir).expect("mkdir copied dir");
        let copied_dir_entry = SourceEntry {
            rel: "a-dir".to_string(),
            abs: copied_dir,
            is_symlink: false,
            is_exec: false,
        };
        let err = hash_materialized_entries(&[copied_dir_entry], &dest)
            .expect_err("directory copied entry");
        assert!(err.to_string().contains("unsupported type"));
    }

    #[test]
    fn enumerate_source_skips_tracked_files_deleted_in_working_tree() {
        let tmp = tempfile::tempdir().expect("git repo");
        let root = tmp.path();
        write(root, "keep.txt", b"keep");
        write(root, "gone.txt", b"gone");
        for args in [vec!["init", "-q"], vec!["add", "-f", "."]] {
            let status = Command::new("git")
                .arg("-C")
                .arg(root)
                .args(args)
                .status()
                .expect("git");
            assert!(status.success());
        }
        fs::remove_file(root.join("gone.txt")).expect("delete tracked file");
        let entries = enumerate_source(root, &[]).expect("enumerate");
        assert!(entries.iter().any(|e| e.rel == "keep.txt"));
        assert!(!entries.iter().any(|e| e.rel == "gone.txt"));
    }

    #[cfg(unix)]
    #[test]
    fn git_listed_files_enforces_timeout_and_output_limit() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let slow_git = tmp.path().join("slow-git");
        crate::platform::write_test_script(&slow_git, "#!/bin/sh\nsleep 10\n");
        let started = std::time::Instant::now();
        assert!(
            git_listed_files_with(
                slow_git.to_str().expect("utf8 path"),
                tmp.path(),
                &[],
                ProbeOptions {
                    timeout: Duration::from_millis(100),
                    max_output_bytes: 1024,
                },
            )
            .is_none()
        );
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "hanging git subprocess must be terminated at the probe timeout"
        );

        let verbose_git = tmp.path().join("verbose-git");
        crate::platform::write_test_script(
            &verbose_git,
            "#!/bin/sh\nprintf 'alpha.rs\\0beta.rs\\0gamma.rs\\0'\n",
        );
        assert!(
            git_listed_files_with(
                verbose_git.to_str().expect("utf8 path"),
                tmp.path(),
                &[],
                ProbeOptions {
                    timeout: Duration::from_secs(5),
                    max_output_bytes: 4,
                },
            )
            .is_none()
        );
        assert_eq!(
            git_listed_files_with(
                verbose_git.to_str().expect("utf8 path"),
                tmp.path(),
                &[],
                ProbeOptions {
                    timeout: Duration::from_secs(5),
                    max_output_bytes: 1024,
                },
            ),
            Some(vec![
                "alpha.rs".to_string(),
                "beta.rs".to_string(),
                "gamma.rs".to_string(),
            ])
        );
    }
}
