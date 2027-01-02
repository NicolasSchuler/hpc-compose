//! Inventory of the files one tracked job produced: artifact bundles and
//! files, service and batch logs, sampler telemetry, and the submitted batch
//! script, each with its size, SHA-256 digest, and the command that opens it.
//!
//! In archive mode every path is resolved inside the unpacked archive and
//! shown relative to it; files that resolve outside the archive (for example
//! through a symlink) are left out, so no absolute home path can leak.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use serde::Serialize;

use crate::job::{
    ArtifactManifest, SubmissionRecord, artifact_manifest_path_for_record,
    artifact_payload_dir_for_record, metrics_dir_for_record_bounded, sha256_file,
};
use crate::shell_quote::quote_if_needed_for_display;
use crate::tracked_paths::MetricsFile;

/// Files larger than this are listed without a digest.
const MAX_DIGEST_BYTES: u64 = 64 * 1024 * 1024;
/// Error and warning lines are counted over at most this many trailing log
/// bytes.
const ERROR_SCAN_TAIL_BYTES: u64 = 4 * 1024 * 1024;
/// Artifact manifests larger than this are ignored.
const MAX_MANIFEST_BYTES: u64 = 8 * 1024 * 1024;
/// At most this many individual artifact files are examined and listed; the
/// rest are counted in [`JobFilesInventory::omitted_artifact_files`].
const MAX_ARTIFACT_FILES: usize = 64;
/// Directory walks for bundle sizes stop after this many entries.
const MAX_WALK_ENTRIES: usize = 10_000;
/// Display order rank for each standard sampler file in the job inventory.
/// Matching exhaustively on [`MetricsFile`] guarantees any newly added metrics
/// output file is explicitly ordered rather than silently omitted.
const fn telemetry_file_display_rank(file: MetricsFile) -> usize {
    match file {
        MetricsFile::Gpu => 0,
        MetricsFile::GpuProcesses => 1,
        MetricsFile::Cpu => 2,
        MetricsFile::Slurm => 3,
        MetricsFile::Coverage => 4,
        MetricsFile::Meta => 5,
    }
}

fn ordered_telemetry_files() -> Vec<MetricsFile> {
    let mut files = MetricsFile::ALL.to_vec();
    files.sort_by_key(|file| telemetry_file_display_rank(*file));
    files
}

/// One file (or artifact bundle) produced by a job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct JobFileEntry {
    /// `bundle`, `artifact`, `log`, `telemetry`, or `script`.
    pub(crate) kind: &'static str,
    pub(crate) label: String,
    /// Path relative to the archive root (archive mode) or the submit
    /// directory; absolute only for live files outside the submit directory.
    pub(crate) relative_path: String,
    pub(crate) size_bytes: Option<u64>,
    /// Lowercase hex SHA-256. Artifact files use the compute-node digest from
    /// the artifact manifest; other files are hashed when small enough.
    pub(crate) sha256: Option<String>,
    /// Error-looking lines in the last 4 MiB of a log.
    pub(crate) error_lines: Option<usize>,
    /// Warning-looking lines in the same last 4 MiB of a log.
    pub(crate) warning_lines: Option<usize>,
    /// Artifact bundle a `bundle` or `artifact` entry belongs to. An artifact
    /// file belongs to the first bundle of the manifest one of whose copied
    /// paths is the file or a parent directory of it; `None` when no bundle
    /// names it, and for every other kind.
    pub(crate) bundle: Option<String>,
    /// Command that opens or exports this entry.
    pub(crate) cli_command: Option<String>,
}

/// Everything a job produced plus a few ready-to-copy commands.
///
/// Entries are ordered as logs, then each artifact bundle followed by its
/// files, then artifact files no bundle names, then telemetry, then the
/// batch script.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(crate) struct JobFilesInventory {
    pub(crate) entries: Vec<JobFileEntry>,
    /// Artifact files the manifest lists beyond the cap on listed files, in
    /// the order above. They are neither examined nor listed, so a surface
    /// can state how many more there are.
    pub(crate) omitted_artifact_files: usize,
    /// True when a bundle directory walk hit [`MAX_WALK_ENTRIES`] and stopped
    /// early, so the affected bundle's file count and size are lower bounds.
    #[serde(default)]
    pub(crate) truncated: bool,
    /// `(label, command)` pairs such as `("View logs", "hpc-compose logs …")`.
    pub(crate) quick_commands: Vec<(String, String)>,
}

/// Severity inferred from a log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogSeverity {
    Error,
    Warn,
}

/// Heuristically classifies a plain (ANSI-free) log line by severity. Level
/// tokens are matched at word starts so `errored` and `panicked` count while
/// `terror` does not.
#[must_use]
pub(crate) fn log_severity(line: &str) -> Option<LogSeverity> {
    let lower = line.to_ascii_lowercase();
    if ["error", "fatal", "panic", "traceback"]
        .iter()
        .any(|word| contains_word(&lower, word))
    {
        Some(LogSeverity::Error)
    } else if ["warn", "warning"]
        .iter()
        .any(|word| contains_word(&lower, word))
    {
        Some(LogSeverity::Warn)
    } else {
        None
    }
}

/// Returns true if `needle` starts a word in `haystack` (the preceding
/// character is non-alphanumeric). `haystack` is assumed already lowercased.
fn contains_word(haystack: &str, needle: &str) -> bool {
    let bytes = haystack.as_bytes();
    let mut from = 0;
    while let Some(offset) = haystack[from..].find(needle) {
        let start = from + offset;
        if start == 0 || !bytes[start - 1].is_ascii_alphanumeric() {
            return true;
        }
        from = start + 1;
    }
    false
}

/// Builds the inventory with plain `hpc-compose <subcommand> --job-id <id>`
/// commands, adding `--archive-root <archive_label>` in archive mode.
#[must_use]
pub(crate) fn build_job_files_inventory(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
    archive_label: Option<&str>,
) -> JobFilesInventory {
    let archive_mode = archive_boundary.is_some() || archive_label.is_some();
    let label = archive_label.unwrap_or("<archive-root>");
    let format = |subcommand: &str, extra: &[String]| {
        let mut parts = vec!["hpc-compose".to_string(), subcommand.to_string()];
        if archive_mode {
            parts.push("--archive-root".to_string());
            parts.push(quote_if_needed_for_display(label));
        }
        parts.push("--job-id".to_string());
        parts.push(quote_if_needed_for_display(&record.job_id));
        parts.extend(extra.iter().cloned());
        parts.join(" ")
    };
    build_job_files_inventory_with(
        record,
        archive_boundary,
        archive_mode.then_some(label),
        &format,
    )
}

/// Builds the inventory, formatting every `hpc-compose` command through
/// `format_command(subcommand, extra_args)`, which must add the job id and
/// any target context (`--remote`, `--profile`, `--archive-root`) itself.
/// `archive_label` is `Some` exactly in archive mode and names the archive
/// root in shell commands such as `tail`.
#[must_use]
pub(crate) fn build_job_files_inventory_with(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
    archive_label: Option<&str>,
    format_command: &dyn Fn(&str, &[String]) -> String,
) -> JobFilesInventory {
    build_job_files_inventory_with_digests(
        record,
        archive_boundary,
        archive_label,
        format_command,
        None,
    )
}

/// Reuse file hashes already computed by the archive reader. The report
/// and inventory then describe the same input bytes, even for large files.
pub(crate) fn build_job_files_inventory_with_digests(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
    archive_label: Option<&str>,
    format_command: &dyn Fn(&str, &[String]) -> String,
    digests: Option<&BTreeMap<PathBuf, String>>,
) -> JobFilesInventory {
    let mut scope = PathScope::new(record, archive_boundary, archive_label);
    scope.digests = digests;
    let mut entries = Vec::new();
    push_log_entries(record, &scope, format_command, &mut entries);
    let (omitted_artifact_files, truncated) =
        push_artifact_entries(record, &scope, format_command, &mut entries);
    push_telemetry_entries(
        record,
        &scope,
        archive_boundary,
        format_command,
        &mut entries,
    );
    if let Some(script) = record.archived_script_path.as_deref()
        && let Some(entry) = file_entry(&scope, script, "script", "batch script")
    {
        entries.push(entry);
    }

    let lines = ["--lines".to_string(), "200".to_string()];
    let mut quick_commands = vec![("View logs".to_string(), format_command("logs", &lines))];
    if scope.archive_mode() {
        quick_commands.push((
            "Verify archive".to_string(),
            format_command("status", &["--verify".to_string()]),
        ));
        quick_commands.push(("Telemetry stats".to_string(), format_command("stats", &[])));
    } else {
        quick_commands.push((
            "Export artifacts".to_string(),
            format_command("artifacts", &["--tarball".to_string()]),
        ));
        quick_commands.push(("Pull results".to_string(), format_command("pull", &[])));
        if let Some(service) = record.service_logs.keys().next() {
            quick_commands.push((
                "Interactive shell".to_string(),
                format_command(
                    "shell",
                    &[
                        "--service".to_string(),
                        quote_if_needed_for_display(service),
                    ],
                ),
            ));
        }
    }
    JobFilesInventory {
        entries,
        omitted_artifact_files,
        truncated,
        quick_commands,
    }
}

/// Resolves and displays paths, enforcing the archive boundary.
struct PathScope<'a> {
    /// Canonical archive root in archive mode.
    boundary: Option<PathBuf>,
    submit_dir: &'a Path,
    archive_label: Option<&'a str>,
    digests: Option<&'a BTreeMap<PathBuf, String>>,
}

impl<'a> PathScope<'a> {
    fn new(
        record: &'a SubmissionRecord,
        archive_boundary: Option<&Path>,
        archive_label: Option<&'a str>,
    ) -> Self {
        let boundary = archive_boundary
            .map(|root| fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf()))
            .or_else(|| {
                // Archive mode without an explicit boundary: the rebased
                // submit directory is the archive root.
                archive_label.map(|_| {
                    fs::canonicalize(&record.submit_dir)
                        .unwrap_or_else(|_| record.submit_dir.clone())
                })
            });
        Self {
            boundary,
            submit_dir: &record.submit_dir,
            archive_label,
            digests: None,
        }
    }

    fn archive_mode(&self) -> bool {
        self.boundary.is_some()
    }

    /// Display path for an existing entry, or `None` when it is missing or
    /// (in archive mode) resolves outside the archive.
    fn display(&self, path: &Path) -> Option<String> {
        match &self.boundary {
            Some(boundary) => {
                let canonical = fs::canonicalize(path).ok()?;
                let relative = canonical.strip_prefix(boundary).ok()?;
                let text = relative.to_string_lossy().into_owned();
                Some(if text.is_empty() {
                    ".".to_string()
                } else {
                    text
                })
            }
            None => {
                fs::symlink_metadata(path).ok()?;
                Some(match path.strip_prefix(self.submit_dir) {
                    Ok(relative) => relative.to_string_lossy().into_owned(),
                    Err(_) => path.to_string_lossy().into_owned(),
                })
            }
        }
    }

    /// Path as typed in a shell command: under the archive label in archive
    /// mode (never the absolute unpack location), absolute otherwise.
    fn shell_path(&self, path: &Path, display: &str) -> String {
        if self.archive_mode() {
            let label = self.archive_label.unwrap_or("<archive-root>");
            quote_if_needed_for_display(&format!("{}/{display}", label.trim_end_matches('/')))
        } else {
            quote_if_needed_for_display(&path.to_string_lossy())
        }
    }
}

fn file_entry(
    scope: &PathScope<'_>,
    path: &Path,
    kind: &'static str,
    label: &str,
) -> Option<JobFileEntry> {
    let relative_path = scope.display(path)?;
    let metadata = fs::metadata(path).ok().filter(fs::Metadata::is_file)?;
    let sha256 = if metadata.len() <= MAX_DIGEST_BYTES {
        // Flat or legacy archives can list logs outside the hashed metadata
        // subtree. Keep their existing digest when the cache has no entry.
        scope
            .digests
            .and_then(|digests| digests.get(&fs::canonicalize(path).ok()?).cloned())
            .or_else(|| sha256_file(path).ok())
    } else {
        None
    };
    Some(JobFileEntry {
        kind,
        label: label.to_string(),
        relative_path,
        size_bytes: Some(metadata.len()),
        sha256,
        error_lines: None,
        warning_lines: None,
        bundle: None,
        cli_command: None,
    })
}

/// Appends each artifact bundle followed by its files, then the artifact
/// files no bundle names. Returns `(omitted_artifact_files, truncated)` where
/// `omitted_artifact_files` counts manifest files beyond [`MAX_ARTIFACT_FILES`]
/// and `truncated` is true when any bundle directory walk hit
/// [`MAX_WALK_ENTRIES`].
fn push_artifact_entries(
    record: &SubmissionRecord,
    scope: &PathScope<'_>,
    format_command: &dyn Fn(&str, &[String]) -> String,
    entries: &mut Vec<JobFileEntry>,
) -> (usize, bool) {
    push_artifact_entries_with_walk_limit(record, scope, format_command, entries, MAX_WALK_ENTRIES)
}

fn push_artifact_entries_with_walk_limit(
    record: &SubmissionRecord,
    scope: &PathScope<'_>,
    format_command: &dyn Fn(&str, &[String]) -> String,
    entries: &mut Vec<JobFileEntry>,
    max_walk_entries: usize,
) -> (usize, bool) {
    let manifest_path = artifact_manifest_path_for_record(record);
    if scope.display(&manifest_path).is_none() {
        return (0, false);
    }
    let Some(manifest) = fs::metadata(&manifest_path)
        .ok()
        .filter(|meta| meta.is_file() && meta.len() <= MAX_MANIFEST_BYTES)
        .and_then(|_| fs::read_to_string(&manifest_path).ok())
        .and_then(|raw| serde_json::from_str::<ArtifactManifest>(&raw).ok())
    else {
        return (0, false);
    };
    let payload = artifact_payload_dir_for_record(record);
    let Some(payload_display) = scope.display(&payload) else {
        return (0, false);
    };

    let mut bundles: Vec<(&str, &[String])> = manifest
        .bundles
        .iter()
        .map(|(name, bundle)| (name.as_str(), bundle.copied_relative_paths.as_slice()))
        .collect();
    if bundles.is_empty() && !manifest.copied_relative_paths.is_empty() {
        bundles.push(("artifacts", manifest.copied_relative_paths.as_slice()));
    }
    // Per-file digests list exactly the regular files that were collected;
    // older manifests without digests fall back to the copied paths.
    let files: Vec<(&str, Option<&str>)> = if manifest.file_digests.is_empty() {
        manifest
            .copied_relative_paths
            .iter()
            .map(|relative| (relative.as_str(), None))
            .collect()
    } else {
        manifest
            .file_digests
            .iter()
            .map(|(relative, digest)| (relative.as_str(), digest.as_deref()))
            .collect()
    };
    // Files in emission order: by bundle in manifest order (the stable sort
    // keeps the manifest's file order inside a bundle), then the files no
    // bundle names. The cap applies across that order.
    let unbundled = bundles.len();
    let mut candidates: Vec<(usize, &str, Option<&str>)> = files
        .into_iter()
        .map(|(relative, digest)| {
            let owner = bundle_index_of(&bundles, relative).unwrap_or(unbundled);
            (owner, relative, digest)
        })
        .collect();
    candidates.sort_by_key(|(owner, _, _)| *owner);
    let omitted = candidates.len().saturating_sub(MAX_ARTIFACT_FILES);
    candidates.truncate(MAX_ARTIFACT_FILES);

    let mut any_truncated = false;
    let mut candidates = candidates.into_iter().peekable();
    for (index, (name, relatives)) in bundles.iter().enumerate() {
        let mut size = 0u64;
        let mut files = 0usize;
        let mut bundle_truncated = false;
        let mut remaining = max_walk_entries;
        for relative in *relatives {
            let Some(path) = payload_child(&payload, relative) else {
                continue;
            };
            if scope.display(&path).is_none() {
                continue;
            }
            let (bytes, count, walk_truncated) = tree_size_bounded(&path, &mut remaining);
            size = size.saturating_add(bytes);
            files += count;
            bundle_truncated |= walk_truncated;
        }
        any_truncated |= bundle_truncated;
        let label = if bundle_truncated {
            format!("{name} · {files}+ files")
        } else {
            format!("{name} · {files} file{}", if files == 1 { "" } else { "s" })
        };
        entries.push(JobFileEntry {
            kind: "bundle",
            label,
            relative_path: payload_display.clone(),
            size_bytes: Some(size),
            sha256: None,
            error_lines: None,
            warning_lines: None,
            bundle: Some((*name).to_string()),
            cli_command: (!scope.archive_mode()).then(|| {
                format_command(
                    "artifacts",
                    &[
                        "--bundle".to_string(),
                        quote_if_needed_for_display(name),
                        "--tarball".to_string(),
                    ],
                )
            }),
        });
        while let Some((_, relative, digest)) = candidates.next_if(|(owner, _, _)| *owner == index)
        {
            entries.extend(artifact_file_entry(
                scope,
                &payload,
                relative,
                digest,
                Some(name),
            ));
        }
    }
    for (_, relative, digest) in candidates {
        entries.extend(artifact_file_entry(scope, &payload, relative, digest, None));
    }
    (omitted, any_truncated)
}

/// Index of the first bundle one of whose copied paths is `relative` or a
/// parent directory of it (compared component by component, so `results`
/// owns `results/a.txt` and not `results-old/a.txt`).
fn bundle_index_of(bundles: &[(&str, &[String])], relative: &str) -> Option<usize> {
    let file = Path::new(relative);
    bundles.iter().position(|(_, copied)| {
        copied
            .iter()
            .any(|root| !root.is_empty() && file.starts_with(Path::new(root)))
    })
}

/// Entry for one collected artifact file, or `None` when the manifest path
/// is unsafe, missing, outside the archive, or not a regular file.
fn artifact_file_entry(
    scope: &PathScope<'_>,
    payload: &Path,
    relative: &str,
    digest: Option<&str>,
    bundle: Option<&str>,
) -> Option<JobFileEntry> {
    let path = payload_child(payload, relative)?;
    let relative_path = scope.display(&path)?;
    let metadata = fs::metadata(&path).ok().filter(fs::Metadata::is_file)?;
    Some(JobFileEntry {
        kind: "artifact",
        label: relative.to_string(),
        relative_path,
        size_bytes: Some(metadata.len()),
        sha256: digest
            .map(|value| {
                value
                    .trim()
                    .trim_start_matches("sha256:")
                    .to_ascii_lowercase()
            })
            .filter(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit())),
        error_lines: None,
        warning_lines: None,
        bundle: bundle.map(str::to_string),
        cli_command: None,
    })
}

/// Joins a manifest-relative path onto the payload directory, refusing
/// absolute paths and `..` components.
fn payload_child(payload: &Path, relative: &str) -> Option<PathBuf> {
    let relative = Path::new(relative);
    let safe = relative
        .components()
        .all(|component| matches!(component, std::path::Component::Normal(_)));
    (safe && !relative.as_os_str().is_empty()).then(|| payload.join(relative))
}

/// Total bytes and regular-file count under `path` without following
/// symlinks, enforcing `remaining` while enumerating directory entries so a
/// huge directory is never buffered in memory before stopping. Returns
/// `(bytes, files, truncated)`.
fn tree_size_bounded(path: &Path, remaining: &mut usize) -> (u64, usize, bool) {
    if *remaining == 0 {
        return (0, 0, true);
    }
    *remaining -= 1;
    let mut bytes = 0u64;
    let mut files = 0usize;
    let mut truncated = false;
    let mut stack = vec![path.to_path_buf()];
    while let Some(current) = stack.pop() {
        let Ok(metadata) = fs::symlink_metadata(&current) else {
            continue;
        };
        if metadata.is_file() {
            bytes = bytes.saturating_add(metadata.len());
            files += 1;
        } else if metadata.is_dir() && !truncated {
            let Ok(children) = fs::read_dir(&current) else {
                continue;
            };
            for child in children.flatten() {
                if *remaining == 0 {
                    truncated = true;
                    break;
                }
                *remaining -= 1;
                stack.push(child.path());
            }
        }
    }
    (bytes, files, truncated)
}

fn push_log_entries(
    record: &SubmissionRecord,
    scope: &PathScope<'_>,
    format_command: &dyn Fn(&str, &[String]) -> String,
    entries: &mut Vec<JobFileEntry>,
) {
    for (service, path) in &record.service_logs {
        let Some(mut entry) = file_entry(scope, path, "log", service) else {
            continue;
        };
        set_log_line_counts(&mut entry, path);
        entry.cli_command = Some(format_command(
            "logs",
            &[
                "--service".to_string(),
                quote_if_needed_for_display(service),
                "--lines".to_string(),
                "200".to_string(),
            ],
        ));
        entries.push(entry);
    }
    if let Some(mut entry) = file_entry(scope, &record.batch_log, "log", "batch") {
        set_log_line_counts(&mut entry, &record.batch_log);
        entry.cli_command = Some(format!(
            "tail -n 200 {}",
            scope.shell_path(&record.batch_log, &entry.relative_path)
        ));
        entries.push(entry);
    }
}

fn push_telemetry_entries(
    record: &SubmissionRecord,
    scope: &PathScope<'_>,
    archive_boundary: Option<&Path>,
    format_command: &dyn Fn(&str, &[String]) -> String,
    entries: &mut Vec<JobFileEntry>,
) {
    let metrics_dir =
        metrics_dir_for_record_bounded(record, scope.boundary.as_deref().or(archive_boundary));
    for file in ordered_telemetry_files() {
        let name = file.file_name();
        if let Some(mut entry) = file_entry(scope, &file.path_in(&metrics_dir), "telemetry", name) {
            entry.cli_command = Some(format_command("stats", &[]));
            entries.push(entry);
        }
    }
}

/// Error- and warning-looking lines in the scanned tail of a log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct LogLineCounts {
    errors: usize,
    warnings: usize,
}

fn set_log_line_counts(entry: &mut JobFileEntry, path: &Path) {
    let counts = count_log_lines_by_severity(path);
    entry.error_lines = counts.map(|counts| counts.errors);
    entry.warning_lines = counts.map(|counts| counts.warnings);
}

/// Counts error- and warning-looking lines in the last
/// [`ERROR_SCAN_TAIL_BYTES`] of a log, reading it once.
fn count_log_lines_by_severity(path: &Path) -> Option<LogLineCounts> {
    let metadata = fs::metadata(path).ok().filter(fs::Metadata::is_file)?;
    let len = metadata.len();
    let mut file = fs::File::open(path).ok()?;
    let start = len.saturating_sub(ERROR_SCAN_TAIL_BYTES);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut bytes = Vec::with_capacity((len - start) as usize);
    file.take(ERROR_SCAN_TAIL_BYTES)
        .read_to_end(&mut bytes)
        .ok()?;
    let text = String::from_utf8_lossy(&bytes);
    let mut lines = text.lines();
    if start > 0 {
        // The first line of a mid-file window is usually partial.
        lines.next();
    }
    let mut counts = LogLineCounts::default();
    for line in lines {
        match log_severity(&strip_ansi_sequences(line)) {
            Some(LogSeverity::Error) => counts.errors += 1,
            Some(LogSeverity::Warn) => counts.warnings += 1,
            None => {}
        }
    }
    Some(counts)
}

/// Removes ANSI CSI (`ESC [ … final`) and OSC (`ESC ] … BEL|ESC \`) sequences
/// so colored level tokens such as `\x1b[31mERROR` still match.
#[must_use]
pub(crate) fn strip_ansi_sequences(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\u{1b}' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('[') => {
                for next in chars.by_ref() {
                    if ('@'..='~').contains(&next) {
                        break;
                    }
                }
            }
            Some(']') => {
                while let Some(next) = chars.next() {
                    if next == '\u{7}' {
                        break;
                    }
                    if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                        chars.next();
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record_in(root: &Path) -> SubmissionRecord {
        let logs = root.join(".hpc-compose/7/logs");
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "7",
            "submitted_at": 1_000,
            "compose_file": root.join("compose.yaml"),
            "submit_dir": root,
            "script_path": root.join("job.sbatch"),
            "cache_dir": root.join("cache"),
            "batch_log": root.join(".hpc-compose/7/logs/hpc-compose-7.out"),
            "service_logs": {
                "api": logs.join("api.log"),
                "worker": logs.join("worker.log"),
            }
        }))
        .expect("submission record")
    }

    /// Writes a job tree with logs, telemetry, a script, and one artifact
    /// bundle under `root`.
    fn write_job(root: &Path) -> SubmissionRecord {
        let job = root.join(".hpc-compose/7");
        fs::create_dir_all(job.join("logs")).unwrap();
        fs::write(
            job.join("logs/api.log"),
            "starting\n\x1b[31mERROR\x1b[0m boom\nTraceback (most recent call last)\nterror is fine\n",
        )
        .unwrap();
        fs::write(job.join("logs/worker.log"), "ok\nwarning: slow\n").unwrap();
        fs::write(job.join("logs/hpc-compose-7.out"), "batch FATAL: oom\n").unwrap();
        fs::create_dir_all(job.join("metrics")).unwrap();
        fs::write(job.join("metrics/gpu.jsonl"), "{}\n").unwrap();
        fs::write(job.join("metrics/meta.json"), "{}").unwrap();
        let payload = job.join("artifacts/payload");
        fs::create_dir_all(payload.join("results")).unwrap();
        fs::write(payload.join("results/a.txt"), "alpha\n").unwrap();
        fs::write(payload.join("results/b.txt"), "bravo!\n").unwrap();
        let manifest = serde_json::json!({
            "schema_version": 4,
            "job_id": "7",
            "collect_policy": "always",
            "collected_at": "2026-12-01T00:00:00Z",
            "job_outcome": "success",
            "copied_relative_paths": ["results"],
            "bundles": {
                "results": { "copied_relative_paths": ["results", "../escape"] }
            },
            "file_digests": {
                "results/a.txt": "2D139E5F0FBA0A4E5E3E9B3E5D3C1F8C0D0B9D2F1F2C3A4B5C6D7E8F9A0B1C2D",
                "results/b.txt": null
            }
        });
        fs::write(
            job.join("artifacts/manifest.json"),
            serde_json::to_string(&manifest).unwrap(),
        )
        .unwrap();
        let script = root.join(".hpc-compose/jobs/7.sbatch");
        fs::create_dir_all(script.parent().unwrap()).unwrap();
        fs::write(&script, "#!/bin/bash\n#SBATCH --job-name=demo\n").unwrap();
        let mut record = record_in(root);
        record.archived_script_path = Some(script);
        record
    }

    fn entry<'a>(inventory: &'a JobFilesInventory, kind: &str, label: &str) -> &'a JobFileEntry {
        inventory
            .entries
            .iter()
            .find(|e| e.kind == kind && e.label == label)
            .unwrap_or_else(|| panic!("missing {kind}/{label} in {:#?}", inventory.entries))
    }

    #[test]
    fn live_inventory_lists_bundles_artifacts_logs_telemetry_and_script() {
        let tmp = tempfile::tempdir().unwrap();
        let record = write_job(tmp.path());
        let inventory = build_job_files_inventory(&record, None, None);

        // Logs first, then the bundle followed by its files, then telemetry,
        // then the batch script.
        let order: Vec<(&str, &str)> = inventory
            .entries
            .iter()
            .map(|e| (e.kind, e.label.as_str()))
            .collect();
        assert_eq!(
            order,
            [
                ("log", "api"),
                ("log", "worker"),
                ("log", "batch"),
                ("bundle", "results · 2 files"),
                ("artifact", "results/a.txt"),
                ("artifact", "results/b.txt"),
                ("telemetry", "gpu.jsonl"),
                ("telemetry", "meta.json"),
                ("script", "batch script"),
            ]
        );
        assert_eq!(inventory.omitted_artifact_files, 0);

        let bundle = entry(&inventory, "bundle", "results · 2 files");
        assert_eq!(bundle.size_bytes, Some(13));
        assert_eq!(bundle.relative_path, ".hpc-compose/7/artifacts/payload");
        assert_eq!(bundle.bundle.as_deref(), Some("results"));
        assert_eq!(
            bundle.cli_command.as_deref(),
            Some("hpc-compose artifacts --job-id 7 --bundle results --tarball")
        );

        let alpha = entry(&inventory, "artifact", "results/a.txt");
        assert_eq!(
            alpha.sha256.as_deref(),
            Some("2d139e5f0fba0a4e5e3e9b3e5d3c1f8c0d0b9d2f1f2c3a4b5c6d7e8f9a0b1c2d")
        );
        assert_eq!(alpha.size_bytes, Some(6));
        assert_eq!(alpha.bundle.as_deref(), Some("results"));
        assert_eq!(alpha.warning_lines, None);
        assert_eq!(entry(&inventory, "artifact", "results/b.txt").sha256, None);

        let api = entry(&inventory, "log", "api");
        assert_eq!(api.error_lines, Some(2));
        assert_eq!(api.warning_lines, Some(0));
        assert_eq!(api.bundle, None);
        assert_eq!(api.relative_path, ".hpc-compose/7/logs/api.log");
        assert_eq!(api.sha256.as_ref().map(String::len), Some(64));
        assert_eq!(
            api.cli_command.as_deref(),
            Some("hpc-compose logs --job-id 7 --service api --lines 200")
        );
        let worker = entry(&inventory, "log", "worker");
        assert_eq!(
            (worker.error_lines, worker.warning_lines),
            (Some(0), Some(1))
        );
        let batch = entry(&inventory, "log", "batch");
        assert_eq!((batch.error_lines, batch.warning_lines), (Some(1), Some(0)));
        assert!(
            batch
                .cli_command
                .as_deref()
                .is_some_and(|cmd| cmd.starts_with("tail -n 200 /"))
        );

        let gpu = entry(&inventory, "telemetry", "gpu.jsonl");
        assert_eq!(
            gpu.cli_command.as_deref(),
            Some("hpc-compose stats --job-id 7")
        );
        entry(&inventory, "telemetry", "meta.json");
        assert!(
            !inventory.entries.iter().any(|e| e.label == "cpu.jsonl"),
            "absent telemetry files are not listed"
        );
        let script = entry(&inventory, "script", "batch script");
        assert_eq!(script.relative_path, ".hpc-compose/jobs/7.sbatch");

        let labels: Vec<&str> = inventory
            .quick_commands
            .iter()
            .map(|(label, _)| label.as_str())
            .collect();
        assert_eq!(
            labels,
            vec![
                "View logs",
                "Export artifacts",
                "Pull results",
                "Interactive shell"
            ]
        );
        assert_eq!(
            inventory.quick_commands[3].1,
            "hpc-compose shell --job-id 7 --service api"
        );
        assert!(
            inventory
                .quick_commands
                .iter()
                .all(|(_, cmd)| !cmd.contains("--yes"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn archive_inventory_stays_inside_the_archive_and_never_shows_absolute_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let archive = tmp.path().join("bundle");
        fs::create_dir_all(&archive).unwrap();
        let record = write_job(&archive);
        // A log that escapes the archive through a symlink must be dropped.
        let outside = tmp.path().join("home-secret.log");
        fs::write(&outside, "ERROR secret\n").unwrap();
        let mut record = record;
        let escape = archive.join(".hpc-compose/7/logs/escape.log");
        std::os::unix::fs::symlink(&outside, &escape).unwrap();
        record.service_logs.insert("escape".to_string(), escape);

        let canonical = fs::canonicalize(&archive).unwrap();
        let inventory = build_job_files_inventory(&record, Some(&canonical), Some("./bundle"));
        assert!(
            inventory
                .entries
                .iter()
                .all(|e| !e.relative_path.starts_with('/')
                    && !e.relative_path.contains("home-secret")),
            "{:#?}",
            inventory.entries
        );
        assert!(!inventory.entries.iter().any(|e| e.label == "escape"));
        assert_eq!(
            entry(&inventory, "log", "api").cli_command.as_deref(),
            Some("hpc-compose logs --archive-root ./bundle --job-id 7 --service api --lines 200")
        );
        assert_eq!(
            entry(&inventory, "log", "batch").cli_command.as_deref(),
            Some("tail -n 200 ./bundle/.hpc-compose/7/logs/hpc-compose-7.out")
        );
        assert_eq!(
            entry(&inventory, "bundle", "results · 2 files").cli_command,
            None
        );
        let labels: Vec<&str> = inventory
            .quick_commands
            .iter()
            .map(|(label, _)| label.as_str())
            .collect();
        assert_eq!(
            labels,
            vec!["View logs", "Verify archive", "Telemetry stats"]
        );
        assert!(
            inventory
                .quick_commands
                .iter()
                .all(|(_, cmd)| !cmd.contains(&tmp.path().to_string_lossy().to_string()))
        );
    }

    #[test]
    fn log_tail_scan_counts_errors_and_warnings_in_one_pass() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("service.log");
        fs::write(
            &log,
            "INFO start\n\x1b[33mWARNING\x1b[0m slow disk\nlevel=warn retry 1\nERROR boom\n\
             a forewarned line stays quiet\nwarn: again\npanic: gone\n",
        )
        .unwrap();
        assert_eq!(
            count_log_lines_by_severity(&log),
            Some(LogLineCounts {
                errors: 2,
                warnings: 3
            })
        );
        // A line with both tokens counts once, as an error.
        fs::write(&log, "warning: recovered from error\n").unwrap();
        assert_eq!(
            count_log_lines_by_severity(&log),
            Some(LogLineCounts {
                errors: 1,
                warnings: 0
            })
        );
        assert_eq!(
            count_log_lines_by_severity(&tmp.path().join("absent.log")),
            None
        );
    }

    /// Writes an artifact manifest and payload for job 7 under `root`:
    /// `bundles` maps each bundle name to its copied paths, `files` are the
    /// collected files.
    fn write_artifacts(root: &Path, bundles: &[(&str, &[&str])], files: &[String]) {
        let artifacts = root.join(".hpc-compose/7/artifacts");
        let payload = artifacts.join("payload");
        for file in files {
            let path = payload.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "x").unwrap();
        }
        let bundles: serde_json::Map<String, serde_json::Value> = bundles
            .iter()
            .map(|(name, copied)| {
                (
                    name.to_string(),
                    serde_json::json!({ "copied_relative_paths": copied }),
                )
            })
            .collect();
        let digests: serde_json::Map<String, serde_json::Value> = files
            .iter()
            .map(|file| (file.clone(), serde_json::Value::Null))
            .collect();
        let manifest = serde_json::json!({
            "schema_version": 4,
            "job_id": "7",
            "collect_policy": "always",
            "collected_at": "2026-12-01T00:00:00Z",
            "job_outcome": "success",
            "copied_relative_paths": files,
            "bundles": bundles,
            "file_digests": digests
        });
        fs::write(artifacts.join("manifest.json"), manifest.to_string()).unwrap();
    }

    fn artifact_rows(inventory: &JobFilesInventory) -> Vec<(&str, &str, Option<&str>)> {
        inventory
            .entries
            .iter()
            .map(|e| (e.kind, e.label.as_str(), e.bundle.as_deref()))
            .collect()
    }

    #[test]
    fn artifact_files_follow_the_first_bundle_that_names_them() {
        let tmp = tempfile::tempdir().unwrap();
        let files: Vec<String> = [
            "ckpt-old/x.bin",
            "ckpt/a.bin",
            "ckpt/shared.bin",
            "eval/metrics.json",
            "loose.txt",
        ]
        .map(str::to_string)
        .to_vec();
        write_artifacts(
            tmp.path(),
            &[
                // A copied directory owns everything below it.
                ("checkpoints", &["ckpt"]),
                // `ckpt/shared.bin` is also named here; the first bundle wins.
                ("default", &["eval/metrics.json", "ckpt/shared.bin"]),
            ],
            &files,
        );
        let inventory = build_job_files_inventory(&record_in(tmp.path()), None, None);
        assert_eq!(
            artifact_rows(&inventory),
            [
                ("bundle", "checkpoints · 2 files", Some("checkpoints")),
                ("artifact", "ckpt/a.bin", Some("checkpoints")),
                ("artifact", "ckpt/shared.bin", Some("checkpoints")),
                ("bundle", "default · 2 files", Some("default")),
                ("artifact", "eval/metrics.json", Some("default")),
                // `ckpt-old` only shares a name prefix with `ckpt`.
                ("artifact", "ckpt-old/x.bin", None),
                ("artifact", "loose.txt", None),
            ]
        );
        assert_eq!(inventory.omitted_artifact_files, 0);
    }

    #[test]
    fn artifact_file_cap_applies_in_bundle_order_and_counts_the_rest() {
        let tmp = tempfile::tempdir().unwrap();
        let mut files: Vec<String> = Vec::new();
        for index in 0..40 {
            files.push(format!("b/file-{index:02}.bin"));
            files.push(format!("a/file-{index:02}.bin"));
        }
        // By name the manifest lists these first; bundle order moves the
        // files no bundle names to the end.
        files.extend((0..5).map(|index| format!("0-loose-{index}.txt")));
        write_artifacts(tmp.path(), &[("a", &["a"]), ("b", &["b"])], &files);

        let inventory = build_job_files_inventory(&record_in(tmp.path()), None, None);
        let rows = artifact_rows(&inventory);
        assert_eq!(rows.len(), 2 + MAX_ARTIFACT_FILES);
        assert_eq!(rows[0], ("bundle", "a · 40 files", Some("a")));
        assert!(
            rows[1..41]
                .iter()
                .all(|(kind, label, bundle)| *kind == "artifact"
                    && label.starts_with("a/")
                    && *bundle == Some("a")),
            "{rows:?}"
        );
        assert_eq!(rows[41], ("bundle", "b · 40 files", Some("b")));
        assert!(
            rows[42..]
                .iter()
                .all(|(kind, label, bundle)| *kind == "artifact"
                    && label.starts_with("b/")
                    && *bundle == Some("b")),
            "{rows:?}"
        );
        assert_eq!(rows[42].1, "b/file-00.bin");
        assert_eq!(rows[65].1, "b/file-23.bin");
        // 16 files of bundle `b` and the 5 loose files are not listed.
        assert_eq!(inventory.omitted_artifact_files, 21);
    }

    #[test]
    fn custom_formatter_controls_every_hpc_compose_command() {
        let tmp = tempfile::tempdir().unwrap();
        let record = write_job(tmp.path());
        let format = |sub: &str, extra: &[String]| {
            format!(
                "hpc-compose {sub} --remote=me@login --job-id 7 {}",
                extra.join(" ")
            )
            .trim_end()
            .to_string()
        };
        let inventory = build_job_files_inventory_with(&record, None, None, &format);
        assert!(
            inventory
                .quick_commands
                .iter()
                .all(|(_, cmd)| cmd.contains("--remote=me@login"))
        );
        assert!(
            entry(&inventory, "log", "api")
                .cli_command
                .as_deref()
                .is_some_and(|cmd| cmd.contains("--remote=me@login"))
        );
    }

    #[test]
    fn missing_job_tree_yields_only_quick_commands() {
        let tmp = tempfile::tempdir().unwrap();
        let record = record_in(tmp.path());
        let inventory = build_job_files_inventory(&record, None, None);
        assert!(inventory.entries.is_empty());
        assert_eq!(inventory.quick_commands[0].0, "View logs");
    }

    #[test]
    fn payload_children_reject_traversal_and_severity_matches_word_starts() {
        let payload = Path::new("/p");
        assert!(payload_child(payload, "../x").is_none());
        assert!(payload_child(payload, "/etc/passwd").is_none());
        assert!(payload_child(payload, "").is_none());
        assert_eq!(payload_child(payload, "a/b"), Some(PathBuf::from("/p/a/b")));

        assert_eq!(log_severity("[ERROR] boom"), Some(LogSeverity::Error));
        assert_eq!(
            log_severity("thread 'main' panicked"),
            Some(LogSeverity::Error)
        );
        assert_eq!(log_severity("level=warn retrying"), Some(LogSeverity::Warn));
        assert_eq!(log_severity("terror is not a level"), None);
        assert_eq!(
            strip_ansi_sequences("\x1b[1;31mERROR\x1b[0m \x1b]8;;http://x\x07link\x1b]8;;\x1b\\"),
            "ERROR link"
        );
    }

    #[test]
    fn tree_size_enforces_entry_budget_during_enumeration_and_flags_truncation() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("many");
        fs::create_dir_all(dir.join("empty")).unwrap();
        for index in 0..8 {
            fs::write(dir.join(format!("file-{index}.bin")), "abcd").unwrap();
        }

        // Exact budget: root + 8 files + 1 empty subdir = 10 entries -> not truncated.
        let mut exact = 10;
        let (bytes, files, truncated) = tree_size_bounded(&dir, &mut exact);
        assert_eq!((bytes, files, truncated), (32, 8, false));
        assert_eq!(exact, 0);

        // Smaller budget stops mid-directory without buffering remaining children.
        let mut tight = 4;
        let (bytes, files, truncated) = tree_size_bounded(&dir, &mut tight);
        assert!(truncated);
        assert_eq!(tight, 0);
        assert!(files <= 3, "files={files}");
        assert_eq!(bytes, files as u64 * 4);

        // Zero budget immediately flags truncation without touching disk.
        let mut zero = 0;
        assert_eq!(tree_size_bounded(&dir, &mut zero), (0, 0, true));

        // Bundle inventory surfaces `truncated = true` and marks the bundle count as a lower bound.
        let job_tmp = tempfile::tempdir().unwrap();
        let artifact_files: Vec<String> = (0..5)
            .map(|index| format!("results/f{index}.txt"))
            .collect();
        write_artifacts(
            job_tmp.path(),
            &[("results", &["results"])],
            &artifact_files,
        );
        let record = record_in(job_tmp.path());
        let scope = PathScope::new(&record, None, None);
        let format = |sub: &str, extra: &[String]| format!("{sub} {}", extra.join(" "));
        let mut entries = Vec::new();
        let (omitted, truncated) =
            push_artifact_entries_with_walk_limit(&record, &scope, &format, &mut entries, 3);
        assert_eq!(omitted, 0);
        assert!(truncated);
        assert_eq!(entries[0].kind, "bundle");
        assert_eq!(entries[0].label, "results · 2+ files");

        // Normal full walk leaves `truncated = false`.
        let normal = build_job_files_inventory(&record, None, None);
        assert!(!normal.truncated);
        assert_eq!(normal.entries[0].label, "results · 5 files");
    }

    #[test]
    fn telemetry_inventory_includes_all_standard_metrics_files_including_slurm_and_gpu_processes() {
        let tmp = tempfile::tempdir().unwrap();
        let record = record_in(tmp.path());
        let metrics_dir = tmp.path().join(".hpc-compose/7/metrics");
        fs::create_dir_all(&metrics_dir).unwrap();
        for file in MetricsFile::ALL {
            fs::write(file.path_in(&metrics_dir), "{}\n").unwrap();
        }
        let inventory = build_job_files_inventory(&record, None, None);
        let labels: Vec<&str> = inventory
            .entries
            .iter()
            .filter(|e| e.kind == "telemetry")
            .map(|e| e.label.as_str())
            .collect();
        assert_eq!(
            labels,
            vec![
                "gpu.jsonl",
                "gpu_processes.jsonl",
                "cpu.jsonl",
                "slurm.jsonl",
                "coverage.jsonl",
                "meta.json",
            ]
        );
    }
}
