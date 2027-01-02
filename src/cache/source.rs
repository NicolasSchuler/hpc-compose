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
#[path = "source_tests.rs"]
mod tests;
