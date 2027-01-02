//! Archive and live-job dataset fingerprinting, path relabeling, and produced
//! files inventories for single-run and comparison reports.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::Result;
use sha2::{Digest, Sha256};

use crate::insight::files::{JobFilesInventory, build_job_files_inventory_with_digests};
use crate::job::{
    StatsSnapshot, SubmissionRecord, metrics_dir_for_record, runtime_job_root_for_record,
    sha256_file,
};
use crate::shell_quote::quote_if_needed_for_display;
use crate::tracked_paths;

use super::logs::confined_file;
use super::model::{ARCHIVE_ROOT_PLACEHOLDER, ReportSource};

#[cfg(test)]
thread_local! {
    pub(in super::super) static DATASET_TRAVERSALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(in super::super) static RUN_MODELS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Maximum live log file size hashed directly during live report dataset
/// fingerprinting so multi-hundred-MB logs are never hashed or staged.
pub(super) const MAX_LIVE_LOG_DIGEST_BYTES: u64 = 16 * 1024 * 1024;

/// Immutable identifiers of the input archive. A comparison and all of its
/// nested reports share the same traversal, labels and checksum file.
pub(in super::super) struct ReportDataset<'a> {
    pub(in super::super) canonical_root: PathBuf,
    pub(in super::super) source: ReportSource<'a>,
    pub(in super::super) archive_root: &'a Path,
    pub(in super::super) dataset_sha256: String,
    pub(super) digests: BTreeMap<PathBuf, String>,
    pub(super) bundle_sha256sums_digest: Option<String>,
}

impl<'a> ReportDataset<'a> {
    pub(in super::super) fn load(archive_root: &'a Path, source: ReportSource<'a>) -> Result<Self> {
        let canonical_root = fs::canonicalize(archive_root)?;
        let (dataset_sha256, digests) = compute_dataset_digests(&canonical_root);
        let bundle_sha256sums_digest = if source.is_live() {
            None
        } else {
            confined_file(&canonical_root.join("SHA256SUMS"), &canonical_root)
                .and_then(|sums| sha256_file(&sums).ok())
        };
        Ok(Self {
            canonical_root,
            source,
            archive_root,
            dataset_sha256,
            digests,
            bundle_sha256sums_digest,
        })
    }

    /// Scoped dataset metadata for a live job: hashes ONLY this
    /// job's tracked metadata and bounded logs instead of walking sibling jobs,
    /// `artifacts/`, or staging a temporary bundle export.
    pub(in super::super) fn load_live_job(record: &'a SubmissionRecord) -> Result<Self> {
        let canonical_root =
            fs::canonicalize(&record.submit_dir).unwrap_or_else(|_| record.submit_dir.clone());
        let (dataset_sha256, digests) = compute_live_job_digests(record, &canonical_root);
        Ok(Self {
            canonical_root,
            source: ReportSource::Live,
            archive_root: &record.submit_dir,
            dataset_sha256,
            digests,
            bundle_sha256sums_digest: None,
        })
    }

    pub(in super::super) fn read_roots(&self) -> Vec<&Path> {
        let mut roots = vec![self.canonical_root.as_path()];
        if self.archive_root.is_absolute() && self.archive_root != self.canonical_root {
            roots.push(self.archive_root);
        }
        roots
    }
}

/// States every path under the directory a report read its run from (the
/// thrown-away export of a live report, or an archive) relative to the
/// [`ARCHIVE_ROOT_PLACEHOLDER`], so the report names neither a temporary
/// directory nor the place an archive sits, and does not differ between two
/// renderings of the same run. `export_roots` are the absolute spellings of
/// that directory.
pub(super) fn relabel_archive_root_paths(snapshot: &mut StatsSnapshot, export_roots: &[&Path]) {
    let label = Path::new(ARCHIVE_ROOT_PLACEHOLDER);
    let relabel = |path: &mut PathBuf| {
        if let Some(rest) = export_roots
            .iter()
            .find_map(|root| path.strip_prefix(root).ok())
        {
            *path = if rest.as_os_str().is_empty() {
                label.to_path_buf()
            } else {
                label.join(rest)
            };
        }
    };
    let relabel_text = |text: &mut String| {
        for root in export_roots {
            let root = root.to_string_lossy();
            if !root.is_empty() && text.contains(root.as_ref()) {
                *text = text.replace(root.as_ref(), ARCHIVE_ROOT_PLACEHOLDER);
            }
        }
    };
    if let Some(record) = snapshot.record.as_mut() {
        relabel(&mut record.compose_file);
        record.overlay_files.iter_mut().for_each(&relabel);
        relabel(&mut record.submit_dir);
        relabel(&mut record.script_path);
        relabel(&mut record.cache_dir);
        record.runtime_root.iter_mut().for_each(&relabel);
        relabel(&mut record.batch_log);
        record.service_logs.values_mut().for_each(&relabel);
        record
            .artifact_export_dir
            .iter_mut()
            .for_each(&relabel_text);
        record.resume_dir.iter_mut().for_each(&relabel);
        record.cached_artifacts.iter_mut().for_each(&relabel);
        record.archived_script_path.iter_mut().for_each(&relabel);
    }
    snapshot.metrics_dir.iter_mut().for_each(&relabel);
    snapshot.resume_dir.iter_mut().for_each(&relabel);
    snapshot.notes.iter_mut().for_each(&relabel_text);
    if let Some(reason) = snapshot.reason.as_mut() {
        relabel_text(reason);
    }
}

/// Inventory of produced files with commands that work where the report is
/// read: `--archive-root` commands for archives, plain commands for live runs
/// (whose ephemeral export directory no longer exists).
pub(super) fn build_report_files_inventory(
    record: &SubmissionRecord,
    dataset: &ReportDataset<'_>,
    shell_service: Option<&str>,
    window: Option<(u64, u64)>,
) -> JobFilesInventory {
    let canonical_root = dataset.canonical_root.as_path();
    let source = dataset.source;
    let live = source.is_live();
    let archive_label = source.archive_label();
    let job = quote_if_needed_for_display(&record.job_id);
    let root = quote_if_needed_for_display(archive_label);
    let format = |subcommand: &str, extra: &[String]| -> String {
        let mut parts = vec!["hpc-compose".to_string(), subcommand.to_string()];
        if !live {
            parts.push("--archive-root".to_string());
            parts.push(root.clone());
        }
        parts.push("--job-id".to_string());
        parts.push(job.clone());
        parts.extend(extra.iter().cloned());
        parts.join(" ")
    };
    let mut inventory = build_job_files_inventory_with_digests(
        record,
        (!live).then_some(canonical_root),
        (!live).then_some(archive_label),
        &format,
        Some(&dataset.digests),
    );
    if live {
        // Live reports never list artifacts or bundle manifests (`Artifacts
        // are not listed in a live report`).
        inventory
            .entries
            .retain(|entry| entry.kind != "artifact" && entry.kind != "bundle");
        inventory.omitted_artifact_files = 0;
        inventory.truncated = false;
        // Keep a batch log inside `submit_dir` at its project-relative path;
        // a batch log kept outside `submit_dir` uses the staged spelling so no
        // absolute host path can appear in the report.
        let batch_file_name = record
            .batch_log
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::to_string);
        let batch_in_project = record
            .batch_log
            .strip_prefix(&record.submit_dir)
            .ok()
            .map(|rel| rel.to_string_lossy().replace('\\', "/"));
        for entry in &mut inventory.entries {
            if entry.kind == "log"
                && entry.label == "batch"
                && batch_in_project.is_none()
                && let Some(file_name) = batch_file_name.as_deref()
            {
                entry.relative_path = format!(
                    "{}/{}/{}/{file_name}",
                    tracked_paths::METADATA_DIR_NAME,
                    record.job_id,
                    tracked_paths::LOGS_DIR_NAME
                );
            }
            // Plain shell commands such as `tail` name host paths; keep only
            // `hpc-compose` subcommands in live reports.
            if entry
                .cli_command
                .as_deref()
                .is_some_and(|command| !command.starts_with("hpc-compose "))
            {
                entry.cli_command = None;
            }
        }
    }
    inventory.quick_commands =
        report_quick_commands_in_window(&record.job_id, source, shell_service, window);
    // An archive without logs cannot show any: offer no command that reads
    // them, the files section says the logs were left out.
    if !live && !inventory.entries.iter().any(|entry| entry.kind == "log") {
        inventory
            .quick_commands
            .retain(|(label, _)| label != QUICK_COMMAND_VIEW_LOGS);
    }
    inventory
}

/// Label of the quick command that prints the run's logs.
pub(super) const QUICK_COMMAND_VIEW_LOGS: &str = "View logs";

/// Copyable commands for the report's quick-access bar. Archive reports only
/// list subcommands that accept `--archive-root`.
#[cfg(test)]
pub(super) fn report_quick_commands(
    job_id: &str,
    source: ReportSource<'_>,
    shell_service: Option<&str>,
) -> Vec<(String, String)> {
    report_quick_commands_in_window(job_id, source, shell_service, None)
}

pub(super) fn report_quick_commands_in_window(
    job_id: &str,
    source: ReportSource<'_>,
    shell_service: Option<&str>,
    window: Option<(u64, u64)>,
) -> Vec<(String, String)> {
    let job = quote_if_needed_for_display(job_id);
    let window_flag = window
        .map(|(from, to)| format!(" --window {from}..{to}"))
        .unwrap_or_default();
    let mut commands: Vec<(&str, String)> = Vec::new();
    if source.is_live() {
        commands.push((
            QUICK_COMMAND_VIEW_LOGS,
            format!("hpc-compose logs --job-id {job} --lines 200"),
        ));
        commands.push((
            "Inspect artifacts",
            format!("hpc-compose artifacts --job-id {job}"),
        ));
        commands.push(("Pull results", format!("hpc-compose pull --job-id {job}")));
        if let Some(service) = shell_service {
            commands.push((
                "Interactive shell",
                format!(
                    "hpc-compose shell --service {} --job-id {job}",
                    quote_if_needed_for_display(service)
                ),
            ));
        }
        commands.push((
            "Stats",
            format!("hpc-compose stats --job-id {job} --summary --by-phase{window_flag}"),
        ));
        commands.push(("Debug", format!("hpc-compose debug --job-id {job}")));
    } else {
        let root = quote_if_needed_for_display(source.archive_label());
        let scoped = |subcommand: &str, extra: &str| {
            format!("hpc-compose {subcommand} --archive-root {root} --job-id {job}{extra}")
        };
        commands.push((QUICK_COMMAND_VIEW_LOGS, scoped("logs", " --lines 200")));
        commands.push(("Verify archive", scoped("status", " --verify")));
        commands.push((
            "Stats",
            scoped("stats", &format!(" --summary --by-phase{window_flag}")),
        ));
        commands.push(("Lifecycle events", scoped("events", "")));
        commands.push(("Debug", scoped("debug", "")));
    }
    commands
        .into_iter()
        .map(|(label, command)| (label.to_string(), command))
        .collect()
}

/// Top-level export files excluded when hashing a flat archive root so the
/// dataset digest stays invariant to export-time artifacts.
const FLAT_ARCHIVE_EXCLUDED_ROOT_FILES: &[&str] = &[
    "report.html",
    "SHA256SUMS",
    "bundle-receipt.json",
    "provenance-statement.json",
    "ro-crate-metadata.json",
    "redaction-report.json",
];

/// Computes a deterministic SHA-256 over the tracked metadata and bounded logs
/// of one live job, skipping sibling jobs, `artifacts/`, symlinks,
/// and logs exceeding [`MAX_LIVE_LOG_DIGEST_BYTES`].
pub(super) fn compute_live_job_digests(
    record: &SubmissionRecord,
    canonical_submit_dir: &Path,
) -> (String, BTreeMap<PathBuf, String>) {
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    let mut add_file = |rel: String, path: PathBuf, max_bytes: Option<u64>| {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            return;
        };
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return;
        }
        if max_bytes.is_some_and(|limit| meta.len() > limit) {
            return;
        }
        let canonical = fs::canonicalize(&path).unwrap_or(path);
        files.push((rel, canonical));
    };

    let meta_root = canonical_submit_dir.join(tracked_paths::METADATA_DIR_NAME);
    add_file(
        format!("jobs/{}.json", record.job_id),
        meta_root
            .join(tracked_paths::JOBS_DIR_NAME)
            .join(format!("{}.json", record.job_id)),
        None,
    );
    if let Some(archived_script) = record.archived_script_path.as_ref() {
        add_file(
            format!("jobs/{}.sbatch", record.job_id),
            archived_script.clone(),
            None,
        );
    }

    let job_dir = runtime_job_root_for_record(record);
    for name in [
        tracked_paths::HOST_FACTS_FILE_NAME,
        tracked_paths::STATE_FILE_NAME,
        tracked_paths::EVENTS_FILE_NAME,
        tracked_paths::APP_METRICS_FILE_NAME,
    ] {
        add_file(
            format!("{}/{name}", record.job_id),
            job_dir.join(name),
            None,
        );
    }

    let metrics_dir = metrics_dir_for_record(record);
    if let Ok(entries) = fs::read_dir(&metrics_dir) {
        let mut names: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
        names.sort();
        for path in names {
            if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                add_file(
                    format!(
                        "{}/{}/{name}",
                        record.job_id,
                        tracked_paths::METRICS_DIR_NAME
                    ),
                    path,
                    None,
                );
            }
        }
    }

    for (svc, log_path) in &record.service_logs {
        add_file(
            format!(
                "{}/{}/{svc}.log",
                record.job_id,
                tracked_paths::LOGS_DIR_NAME
            ),
            log_path.clone(),
            Some(MAX_LIVE_LOG_DIGEST_BYTES),
        );
    }
    if let Some(batch_name) = record.batch_log.file_name().and_then(|n| n.to_str()) {
        add_file(
            format!(
                "{}/{}/{batch_name}",
                record.job_id,
                tracked_paths::LOGS_DIR_NAME
            ),
            record.batch_log.clone(),
            Some(MAX_LIVE_LOG_DIGEST_BYTES),
        );
    }

    files.sort_by(|a, b| a.0.cmp(&b.0));
    files.dedup_by(|a, b| a.0 == b.0);
    let mut hasher = Sha256::new();
    let mut digests = BTreeMap::new();
    for (rel, path) in files {
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        if let Ok(digest) = sha256_file(&path) {
            hasher.update(digest.as_bytes());
            digests.insert(path, digest);
        }
        hasher.update(b"\n");
    }
    (hex::encode(hasher.finalize()), digests)
}

/// Computes a deterministic SHA-256 over all files under `.hpc-compose/` in
/// `archive_root` (or directly under `archive_root` for flat archives where
/// `.hpc-compose/` is absent), ignoring export-generated metadata and
/// rejecting symlinks (including a symlinked `.hpc-compose` root).
fn compute_dataset_digests(archive_root: &Path) -> (String, BTreeMap<PathBuf, String>) {
    #[cfg(test)]
    DATASET_TRAVERSALS.set(DATASET_TRAVERSALS.get() + 1);
    let meta_root = archive_root.join(tracked_paths::METADATA_DIR_NAME);
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    match fs::symlink_metadata(&meta_root) {
        Ok(meta) if meta.file_type().is_symlink() => {
            // Never traverse or fall back when `.hpc-compose` is a symlink.
        }
        Ok(meta) if meta.file_type().is_dir() => {
            collect_files_sorted(&meta_root, &meta_root, false, &mut files);
        }
        _ => {
            if fs::symlink_metadata(archive_root)
                .is_ok_and(|meta| !meta.file_type().is_symlink() && meta.file_type().is_dir())
            {
                collect_files_sorted(archive_root, archive_root, true, &mut files);
            }
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = Sha256::new();
    let mut digests = BTreeMap::new();
    for (rel, path) in files {
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        if let Ok(digest) = sha256_file(&path) {
            hasher.update(digest.as_bytes());
            digests.insert(path, digest);
        }
        hasher.update(b"\n");
    }
    (hex::encode(hasher.finalize()), digests)
}

#[cfg(test)]
pub(super) fn compute_dataset_sha256(archive_root: &Path) -> String {
    compute_dataset_digests(archive_root).0
}

fn collect_files_sorted(
    base: &Path,
    dir: &Path,
    skip_export_root_files: bool,
    out: &mut Vec<(String, PathBuf)>,
) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for path in paths {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.file_type().is_dir() {
            collect_files_sorted(base, &path, skip_export_root_files, out);
        } else if meta.file_type().is_file()
            && let Ok(rel) = path.strip_prefix(base)
        {
            if skip_export_root_files
                && dir == base
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| FLAT_ARCHIVE_EXCLUDED_ROOT_FILES.contains(&name))
            {
                continue;
            }
            out.push((rel.to_string_lossy().replace('\\', "/"), path));
        }
    }
}
