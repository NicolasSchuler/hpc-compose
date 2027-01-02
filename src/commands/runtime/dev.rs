use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, UNIX_EPOCH};

use anyhow::{Result, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat};
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    observations::{SchedulerOptions, WatchOutcome, build_status_snapshot},
    repository::{SubmissionRecord, runtime_job_root_for_record},
};
use hpc_compose::runtime_plan::RuntimePlan;

use super::common::PrepareFlags;
use super::local::{
    LocalPrepareOptions, prepare_local_launch, print_local_launch_outcome,
    start_prepared_local_launch, stop_local_supervisor,
};
use crate::job::lifecycle::acquire_up_invocation_lock;
use crate::term::StyleContext;
use crate::watch_ui;

static DEV_SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);

/// Directory names the dev watcher never descends into: hpc-compose's own
/// metadata and runtime tree, version control, build output, and conventional
/// dependency and tool caches (the same names the job inventory scan prunes).
const DEV_IGNORED_DIR_NAMES: &[&str] = &[
    crate::tracked_paths::METADATA_DIR_NAME,
    ".git",
    ".hg",
    ".svn",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".tox",
    ".venv",
    "target",
    "node_modules",
    "__pycache__",
    "venv",
];

/// How many changed paths a reload message names before summarizing the rest.
const DEV_RELOAD_SHOWN_PATHS: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DevPathState {
    modified_nanos: Option<u128>,
    len: u64,
    is_dir: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct DevWatchTarget {
    pub(crate) root: PathBuf,
    pub(crate) services: BTreeSet<String>,
    pub(crate) snapshot: BTreeMap<PathBuf, DevPathState>,
}

pub(crate) type DevWatchSnapshot = BTreeMap<PathBuf, DevPathState>;

/// Paths the dev watcher never snapshots, so hpc-compose's own writes (cache,
/// runtime state, logs) cannot trigger a restart loop when a service mounts
/// the project root.
#[derive(Debug, Clone, Default)]
pub(crate) struct DevWatchFilter {
    /// Canonical paths skipped together with everything below them.
    ignored_paths: Vec<PathBuf>,
}

impl DevWatchFilter {
    /// Ignores the plan's cache directory and runtime root (resolved against
    /// `cwd`, the submit directory) on top of [`DEV_IGNORED_DIR_NAMES`].
    pub(crate) fn for_plan(plan: &RuntimePlan, cwd: &Path) -> Self {
        let mut filter = Self::default();
        let project = canonical_dev_path_lenient(cwd);
        for path in [
            absolute_dev_path(cwd, &plan.cache_dir),
            crate::tracked_paths::resolve_runtime_root(cwd, plan.slurm.runtime_root.as_deref()),
        ] {
            // A directory containing the project (say `runtime_root: .`) would
            // hide every source; the job's own paths are ignored after launch.
            if !project.starts_with(canonical_dev_path_lenient(&path)) {
                filter.ignore_path(&path);
            }
        }
        filter
    }

    /// Also ignores the launched job's runtime root and its batch and service
    /// logs, which may live outside the runtime root (`slurm.output`).
    fn ignore_record(&mut self, record: &SubmissionRecord) {
        self.ignore_path(&runtime_job_root_for_record(record));
        self.ignore_path(&record.batch_log);
        for log in record.service_logs.values() {
            self.ignore_path(log);
        }
    }

    fn ignore_path(&mut self, path: &Path) {
        let path = canonical_dev_path_lenient(path);
        if !self.ignored_paths.contains(&path) {
            self.ignored_paths.push(path);
        }
    }

    /// Whether `path` is skipped: an ignored directory name, or at or below an
    /// ignored path.
    fn ignores(&self, path: &Path, is_dir: bool) -> bool {
        (is_dir
            && path
                .file_name()
                .and_then(OsStr::to_str)
                .is_some_and(|name| DEV_IGNORED_DIR_NAMES.contains(&name)))
            || self
                .ignored_paths
                .iter()
                .any(|ignored| path.starts_with(ignored))
    }
}

/// Services to restart and the changed paths (relative to their watch root)
/// that triggered the restart.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DevChanges {
    pub(crate) services: BTreeSet<String>,
    pub(crate) paths: BTreeSet<String>,
}

impl DevChanges {
    pub(crate) fn is_empty(&self) -> bool {
        self.services.is_empty()
    }

    fn merge(&mut self, other: DevChanges) {
        self.services.extend(other.services);
        self.paths.extend(other.paths);
    }
}

fn normalize_dev_path(path: PathBuf) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normalized.pop();
            }
            _ => normalized.push(component.as_os_str()),
        }
    }
    normalized
}

fn absolute_dev_path(cwd: &Path, path: &Path) -> PathBuf {
    normalize_dev_path(if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    })
}

pub(crate) fn canonical_dev_path(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Canonicalizes the longest existing ancestor of `path` and re-appends the
/// rest, so a not-yet-created path still compares equal to snapshot paths
/// under a symlinked parent (for example macOS `/var` -> `/private/var`).
fn canonical_dev_path_lenient(path: &Path) -> PathBuf {
    let mut missing = Vec::new();
    let mut current = path;
    loop {
        if let Ok(canonical) = fs::canonicalize(current) {
            return missing
                .iter()
                .rev()
                .fold(canonical, |acc, part| acc.join(part));
        }
        match (current.parent(), current.file_name()) {
            (Some(parent), Some(name)) => {
                missing.push(name.to_os_string());
                current = parent;
            }
            _ => return path.to_path_buf(),
        }
    }
}

fn mount_host_path(mount: &str) -> Option<PathBuf> {
    let (host, rest) = mount.split_once(':')?;
    if host.is_empty() || rest.is_empty() {
        return None;
    }
    Some(PathBuf::from(host))
}

pub(crate) fn infer_dev_watch_targets(
    plan: &RuntimePlan,
    cwd: &Path,
    explicit_paths: &[PathBuf],
) -> Result<Vec<DevWatchTarget>> {
    let mut roots: BTreeMap<PathBuf, BTreeSet<String>> = BTreeMap::new();
    let filter = DevWatchFilter::for_plan(plan, cwd);
    for service in &plan.ordered_services {
        for mount in &service.volumes {
            let Some(host) = mount_host_path(mount) else {
                continue;
            };
            let host = absolute_dev_path(cwd, &host);
            if !host.is_dir() {
                continue;
            }
            let host = canonical_dev_path(&host);
            if filter.ignores(&host, true) {
                continue;
            }
            roots.entry(host).or_default().insert(service.name.clone());
        }
    }
    let all_services = plan
        .ordered_services
        .iter()
        .map(|service| service.name.clone())
        .collect::<BTreeSet<_>>();
    for raw_path in explicit_paths {
        let path = absolute_dev_path(cwd, raw_path);
        if !path.is_dir() {
            bail!(
                "dev --watch-paths must point to an existing directory: {}",
                path.display()
            );
        }
        let path = canonical_dev_path(&path);
        roots.entry(path).or_default().extend(all_services.clone());
    }
    if roots.is_empty() {
        bail!(
            "dev could not infer any watchable source directories from service volumes; add --watch-paths PATH"
        );
    }
    Ok(roots
        .into_iter()
        .map(|(root, services)| DevWatchTarget {
            snapshot: snapshot_dev_root(&root, &filter),
            root,
            services,
        })
        .collect())
}

fn path_modified_nanos(path: &Path) -> Option<u128> {
    fs::metadata(path)
        .ok()
        .and_then(|metadata| metadata.modified().ok())
        .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos())
}

/// Snapshots `root` with only the built-in directory-name filter (tests).
#[cfg(test)]
pub(crate) fn collect_dev_snapshot(root: &Path) -> Result<DevWatchSnapshot> {
    Ok(snapshot_dev_root(root, &DevWatchFilter::default()))
}

/// Records the state of every path under `root` that `filter` keeps.
/// Unreadable entries are skipped rather than failing the watch.
fn snapshot_dev_root(root: &Path, filter: &DevWatchFilter) -> DevWatchSnapshot {
    let mut snapshot = BTreeMap::new();
    snapshot_dev_path(root, filter, &mut snapshot);
    snapshot
}

fn snapshot_dev_path(path: &Path, filter: &DevWatchFilter, snapshot: &mut DevWatchSnapshot) {
    let Ok(metadata) = fs::metadata(path) else {
        return;
    };
    let is_dir = metadata.is_dir();
    // Directory mtimes change whenever an entry is added or removed, including
    // ignored ones such as `.hpc-compose`. Child entries already reveal every
    // relevant add/remove/rename, so directories record only their presence.
    let state = if is_dir {
        DevPathState {
            modified_nanos: None,
            len: 0,
            is_dir,
        }
    } else {
        DevPathState {
            modified_nanos: path_modified_nanos(path),
            len: metadata.len(),
            is_dir,
        }
    };
    snapshot.insert(path.to_path_buf(), state);
    if !is_dir {
        return;
    }
    let Ok(entries) = fs::read_dir(path) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_symlink() {
            continue;
        }
        let child = entry.path();
        if filter.ignores(&child, file_type.is_dir()) {
            continue;
        }
        snapshot_dev_path(&child, filter, snapshot);
    }
}

/// Paths whose state differs between two snapshots. File changes are reported
/// in preference to the directories that contain them; a change touching only
/// directories (say, a new empty folder) reports those directories.
fn changed_dev_paths<'a>(
    before: &'a DevWatchSnapshot,
    after: &'a DevWatchSnapshot,
) -> Vec<&'a Path> {
    let mut files = Vec::new();
    let mut dirs = Vec::new();
    let removed = before.iter().filter(|(path, _)| !after.contains_key(*path));
    let added_or_modified = after
        .iter()
        .filter(|(path, state)| before.get(*path) != Some(*state));
    for (path, state) in removed.chain(added_or_modified) {
        if state.is_dir {
            dirs.push(path.as_path());
        } else {
            files.push(path.as_path());
        }
    }
    if files.is_empty() { dirs } else { files }
}

fn relative_dev_path(root: &Path, path: &Path) -> String {
    match path.strip_prefix(root) {
        Ok(relative) if relative.as_os_str().is_empty() => ".".to_string(),
        Ok(relative) => relative.display().to_string(),
        Err(_) => path.display().to_string(),
    }
}

pub(super) fn write_dev_restart_request(
    control_dir: &Path,
    services: &BTreeSet<String>,
) -> Result<PathBuf> {
    crate::runtime_control::write_restart_request(control_dir, services)
}

/// Re-baselines every target's snapshot under `filter` without reporting
/// changes (used once the launched job's own paths are known).
fn rebaseline_dev_targets(targets: &mut [DevWatchTarget], filter: &DevWatchFilter) {
    for target in targets {
        target.snapshot = snapshot_dev_root(&target.root, filter);
    }
}

/// Scans every dev watch target once, returning the services to restart and
/// the changed paths, and advancing each changed target's snapshot.
pub(crate) fn scan_dev_changes(
    targets: &mut [DevWatchTarget],
    filter: &DevWatchFilter,
) -> DevChanges {
    let mut changes = DevChanges::default();
    for target in targets {
        let current = snapshot_dev_root(&target.root, filter);
        if current == target.snapshot {
            continue;
        }
        changes.services.extend(target.services.iter().cloned());
        changes.paths.extend(
            changed_dev_paths(&target.snapshot, &current)
                .into_iter()
                .map(|path| relative_dev_path(&target.root, path)),
        );
        target.snapshot = current;
    }
    changes
}

/// [`scan_dev_changes`] with only the built-in directory-name filter,
/// returning just the affected services (tests).
#[cfg(test)]
pub(crate) fn detect_dev_changes(targets: &mut [DevWatchTarget]) -> BTreeSet<String> {
    scan_dev_changes(targets, &DevWatchFilter::default()).services
}

/// Scans once, waits out the debounce window, and folds in the follow-up
/// edits of the same burst (editors often write several files per save).
fn scan_dev_changes_debounced(
    targets: &mut [DevWatchTarget],
    filter: &DevWatchFilter,
    debounce_ms: u64,
) -> DevChanges {
    let mut changes = scan_dev_changes(targets, filter);
    if !changes.is_empty() {
        thread::sleep(Duration::from_millis(debounce_ms));
        changes.merge(scan_dev_changes(targets, filter));
    }
    changes
}

/// One-line reload notice, e.g. `dev reload: changed src/app.py -> restarting
/// api, worker`. Names at most [`DEV_RELOAD_SHOWN_PATHS`] paths.
fn dev_reload_message(changes: &DevChanges, style: &StyleContext) -> String {
    let mut shown = changes
        .paths
        .iter()
        .take(DEV_RELOAD_SHOWN_PATHS)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    let hidden = changes.paths.len().saturating_sub(DEV_RELOAD_SHOWN_PATHS);
    if hidden > 0 {
        shown.push_str(&format!(" and {hidden} more"));
    }
    if shown.is_empty() {
        shown.push_str("watched files");
    }
    format!(
        "{} changed {shown} {} restarting {}",
        style.info("dev reload:"),
        style.glyph_arrow(),
        changes
            .services
            .iter()
            .cloned()
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// Upper bound on buffered bytes of an unterminated log line before it is
/// printed anyway.
const LOG_TAIL_MAX_PENDING_BYTES: usize = 64 * 1024;

/// Most bytes one poll reads from a log, so a burst of output is streamed over
/// several polls instead of being read into memory at once.
const LOG_TAIL_MAX_READ_BYTES: u64 = 64 * 1024;

/// Incremental reader for one growing log file: remembers how far it has read
/// and the trailing partial line, so each poll yields only new complete lines.
#[derive(Debug, Default)]
struct LogTail {
    offset: u64,
    pending: Vec<u8>,
}

impl LogTail {
    /// Returns the complete lines among the next (at most
    /// [`LOG_TAIL_MAX_READ_BYTES`]) bytes appended since the last call. A file
    /// that shrank (truncated or replaced) is read again from the start; a
    /// missing or unreadable file yields nothing.
    fn read_new_lines(&mut self, path: &Path) -> Vec<String> {
        let Ok(mut file) = fs::File::open(path) else {
            return Vec::new();
        };
        let Ok(len) = file.metadata().map(|metadata| metadata.len()) else {
            return Vec::new();
        };
        if len < self.offset {
            self.offset = 0;
            self.pending.clear();
        }
        if len == self.offset || file.seek(SeekFrom::Start(self.offset)).is_err() {
            return Vec::new();
        }
        let budget = (len - self.offset).min(LOG_TAIL_MAX_READ_BYTES);
        let buffered = self.pending.len();
        match file.take(budget).read_to_end(&mut self.pending) {
            Ok(read) => self.offset += read as u64,
            Err(_) => {
                // Bytes of a failed read are not counted in `offset`, so drop
                // them to read them again on the next poll.
                self.pending.truncate(buffered);
                return Vec::new();
            }
        }
        self.take_complete_lines()
    }

    /// Reads everything left in a log whose job ended (up to its current
    /// length), including a final line that never got its newline.
    fn read_remaining_lines(&mut self, path: &Path) -> Vec<String> {
        let end = fs::metadata(path).map_or(0, |metadata| metadata.len());
        let mut lines = Vec::new();
        loop {
            let offset = self.offset;
            lines.extend(self.read_new_lines(path));
            if self.offset <= offset || self.offset >= end {
                break;
            }
        }
        if !self.pending.is_empty() {
            lines.push(display_log_line(&self.pending));
            self.pending.clear();
        }
        lines
    }

    /// Splits every complete line off the buffered bytes in one pass and drops
    /// them from the buffer with a single drain.
    fn take_complete_lines(&mut self) -> Vec<String> {
        let mut lines = Vec::new();
        let mut consumed = 0;
        for (index, byte) in self.pending.iter().enumerate() {
            if *byte == b'\n' {
                lines.push(display_log_line(&self.pending[consumed..index]));
                consumed = index + 1;
            }
        }
        self.pending.drain(..consumed);
        // Progress bars redraw with `\r` and may never end their line. Only the
        // segment after the last `\r` is ever shown, so drop the rest (keeping
        // a trailing `\r` that may be the first half of a CRLF).
        let body = self.pending.len().saturating_sub(1);
        if let Some(carriage_return) = self.pending[..body].iter().rposition(|b| *b == b'\r') {
            self.pending.drain(..=carriage_return);
        }
        if self.pending.len() > LOG_TAIL_MAX_PENDING_BYTES {
            lines.push(display_log_line(&self.pending));
            self.pending.clear();
        }
        lines
    }
}

/// Renders one raw log line: lossy UTF-8, a CRLF ending removed, and only the
/// text after the last carriage return so `\r`-redrawn progress shows its final
/// state.
fn display_log_line(raw: &[u8]) -> String {
    let text = String::from_utf8_lossy(raw);
    let text = text.strip_suffix('\r').unwrap_or(&text);
    text.rsplit('\r').next().unwrap_or_default().to_string()
}

/// Streams one service's log file to stdout with a `[service]` prefix.
struct ServiceLogStream {
    service: String,
    /// Position in the job's recorded service order, which picks the color.
    index: usize,
    path: PathBuf,
    tail: LogTail,
}

/// Prints each stream's new lines. Once the job has `finished`, every stream is
/// read to its end and a trailing unterminated line is printed too.
fn print_new_service_log_lines(
    streams: &mut [ServiceLogStream],
    style: &StyleContext,
    finished: bool,
) {
    for stream in streams {
        let lines = if finished {
            stream.tail.read_remaining_lines(&stream.path)
        } else {
            stream.tail.read_new_lines(&stream.path)
        };
        if lines.is_empty() {
            continue;
        }
        let prefix = style.service_log_prefix_indexed(&stream.service, stream.index);
        for line in lines {
            println!("{prefix} {line}");
        }
    }
}

/// Spawns a background thread that watches the dev source directories and writes
/// restart requests on change, mirroring the text-mode dev loop. It runs until
/// [`DEV_SHUTDOWN_REQUESTED`] is set so the foreground watch UI stays in control.
fn spawn_dev_file_watch(
    mut targets: Vec<DevWatchTarget>,
    filter: DevWatchFilter,
    control_dir: PathBuf,
    debounce_ms: u64,
) -> std::thread::JoinHandle<()> {
    thread::spawn(move || {
        while !DEV_SHUTDOWN_REQUESTED.load(Ordering::SeqCst) {
            let changes = scan_dev_changes_debounced(&mut targets, &filter, debounce_ms);
            if !changes.is_empty()
                && let Err(err) = write_dev_restart_request(&control_dir, &changes.services)
            {
                hpc_compose::diagnostics::warn(format!(
                    "failed to write dev restart request in {}: {err}",
                    control_dir.display()
                ));
            }
            thread::sleep(Duration::from_millis(250));
        }
    })
}

#[cfg(unix)]
extern "C" fn handle_dev_signal(_: libc::c_int) {
    DEV_SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
}

fn install_dev_signal_handlers() {
    DEV_SHUTDOWN_REQUESTED.store(false, Ordering::SeqCst);
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGINT, handle_dev_signal as *const () as usize);
        libc::signal(libc::SIGTERM, handle_dev_signal as *const () as usize);
    }
}

/// The error for a local dev job that reached a failed terminal state, shared
/// by text mode and `--tui` so both exit non-zero the same way.
fn dev_job_failed_error(record: &SubmissionRecord, state: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "local dev job {} reached terminal state {state}",
        record.job_id
    )
}

/// Stops the local dev job's supervisor (never one whose runtime state is
/// already terminal or whose PID was reused) and says so unless `quiet`.
fn stop_local_dev_job(record: &SubmissionRecord, quiet: bool) -> Result<()> {
    if stop_local_supervisor(record, false)? && !quiet {
        println!("stopped local dev job: {}", record.job_id);
    }
    Ok(())
}

/// Ends `dev --tui` once the watch UI returned. Unless `keep_running`, the
/// local dev job is stopped before anything else, even when the UI never
/// started (no terminal, setup error), so the background supervisor is never
/// orphaned. A failed job maps to the same error as text-mode `dev`.
fn finish_dev_tui(
    record: &SubmissionRecord,
    ui_result: Result<WatchOutcome>,
    keep_running: bool,
    quiet: bool,
) -> Result<()> {
    let stopped = if keep_running {
        Ok(())
    } else {
        stop_local_dev_job(record, quiet)
    };
    let outcome = match ui_result {
        Ok(outcome) => outcome,
        Err(err) => {
            // The UI failure is the primary error; still report a failed stop.
            if let Err(stop_err) = stopped {
                hpc_compose::diagnostics::warn(format!(
                    "failed to stop local dev job {}: {stop_err:#}",
                    record.job_id
                ));
            }
            if let Some(sig) = err
                .chain()
                .find_map(|cause| cause.downcast_ref::<watch_ui::WatchTerminatedBySignal>())
            {
                watch_ui::exit_for_terminal_signal(sig.signum);
            }
            return Err(err);
        }
    };
    stopped?;
    match outcome {
        WatchOutcome::Failed(status) => Err(dev_job_failed_error(record, &status.state)),
        WatchOutcome::Completed(_) | WatchOutcome::Unknown(_) | WatchOutcome::Interrupted(_) => {
            Ok(())
        }
    }
}

/// Options for `hpc-compose dev`.
#[derive(Debug, Clone)]
pub(crate) struct DevOptions {
    pub(crate) watch_paths: Vec<PathBuf>,
    pub(crate) debounce_ms: u64,
    pub(crate) keep_running: bool,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) flags: PrepareFlags,
    pub(crate) quiet: bool,
    pub(crate) tui: bool,
}

pub(crate) fn dev(context: ResolvedContext, options: DevOptions) -> Result<()> {
    let DevOptions {
        watch_paths,
        debounce_ms,
        keep_running,
        script_out,
        flags,
        quiet,
        tui,
    } = options;
    let _up_lock = acquire_up_invocation_lock(&context.compose_file.value)?;
    let prepared = prepare_local_launch(
        &context,
        LocalPrepareOptions {
            script_out,
            wrap: &[],
            flags,
            output_format: OutputFormat::Text,
            quiet,
            dev_reload: true,
        },
        |plan| infer_dev_watch_targets(plan, &context.cwd, &watch_paths).map(|_| ()),
    )?;
    let mut targets = infer_dev_watch_targets(&prepared.runtime_plan, &context.cwd, &watch_paths)?;
    let outcome = start_prepared_local_launch(&prepared)?;
    // The launched job writes state and logs that a project-root mount would
    // otherwise see; ignore them and re-baseline before the first scan.
    let mut filter = DevWatchFilter::for_plan(&prepared.runtime_plan, &context.cwd);
    filter.ignore_record(&outcome.record);
    rebaseline_dev_targets(&mut targets, &filter);
    if !quiet {
        print_local_launch_outcome(&context, &prepared, &outcome)?;
        println!("watching source directories:");
        for target in &targets {
            println!(
                "  {} -> {}",
                target.root.display(),
                target
                    .services
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
    }
    let control_dir = runtime_job_root_for_record(&outcome.record).join("dev-control");
    install_dev_signal_handlers();
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };

    if tui {
        // Drive file-watch reloads from a background thread while the live watch
        // UI runs in the foreground. The in-job supervisor consumes the restart
        // requests both threads write (auto-reloads here, the `r` key in the UI).
        let mut prefs = watch_ui::WatchPrefs::from_context(&context);
        if !keep_running {
            prefs.quit_action = watch_ui::QuitAction::StopJob;
        }
        let watcher = spawn_dev_file_watch(targets, filter, control_dir, debounce_ms);
        let ui_result = watch_ui::run_watch_ui(
            &outcome.record,
            &scheduler_options,
            None,
            200,
            HoldOnExit::Failure,
            prefs,
        );
        DEV_SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
        let _ = watcher.join();
        return finish_dev_tui(&outcome.record, ui_result, keep_running, quiet);
    }

    let style = StyleContext::stdout();
    // Text mode streams every service log with a `[service]` prefix.
    let mut log_streams = if quiet {
        Vec::new()
    } else {
        outcome
            .record
            .service_logs
            .iter()
            .enumerate()
            .map(|(index, (service, path))| ServiceLogStream {
                service: service.clone(),
                index,
                path: path.clone(),
                tail: LogTail::default(),
            })
            .collect::<Vec<_>>()
    };
    loop {
        if DEV_SHUTDOWN_REQUESTED.load(Ordering::SeqCst) {
            if !keep_running {
                stop_local_dev_job(&outcome.record, quiet)?;
            }
            return Ok(());
        }
        let snapshot = build_status_snapshot(
            &outcome.record.compose_file,
            Some(&outcome.record.job_id),
            &scheduler_options,
        )?;
        // Drain after the status probe so a job that just ended still shows
        // its final lines (including an unterminated last one) before dev mode
        // exits.
        print_new_service_log_lines(&mut log_streams, &style, snapshot.scheduler.terminal);
        if snapshot.scheduler.terminal {
            if snapshot.scheduler.failed {
                return Err(dev_job_failed_error(
                    &outcome.record,
                    &snapshot.scheduler.state,
                ));
            }
            if !quiet {
                println!(
                    "local dev job {} completed; leaving dev mode",
                    outcome.record.job_id
                );
            }
            return Ok(());
        }

        let changes = scan_dev_changes_debounced(&mut targets, &filter, debounce_ms);
        if !changes.is_empty() {
            write_dev_restart_request(&control_dir, &changes.services)?;
            if !quiet {
                println!("{}", dev_reload_message(&changes, &style));
            }
        }
        thread::sleep(Duration::from_millis(250));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(path: &Path, contents: &str) {
        fs::create_dir_all(path.parent().expect("parent")).expect("create parent");
        fs::write(path, contents).expect("write");
    }

    fn append(path: &Path, contents: &str) {
        use std::io::Write;
        let mut file = fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(path)
            .expect("open for append");
        file.write_all(contents.as_bytes()).expect("append");
    }

    #[test]
    fn dev_watch_ignores_hpc_compose_writes_noise_dirs_and_ignored_paths() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = canonical_dev_path(tmpdir.path());
        write(&root.join("src/app.py"), "print('v1')\n");
        write(&root.join(".git/HEAD"), "ref\n");
        write(&root.join("node_modules/pkg/index.js"), "x\n");
        write(&root.join("cache/blob"), "x\n");
        let mut filter = DevWatchFilter::default();
        // Not created yet: the lenient canonical form must still match.
        filter.ignore_path(&tmpdir.path().join("runs"));
        filter.ignore_path(&tmpdir.path().join("cache"));

        let snapshot = snapshot_dev_root(&root, &filter);
        assert!(snapshot.contains_key(&root.join("src/app.py")));
        for skipped in [".git", "node_modules", "cache"] {
            assert!(
                !snapshot
                    .keys()
                    .any(|path| path.starts_with(root.join(skipped))),
                "{skipped} should not be watched: {snapshot:#?}"
            );
        }

        let mut targets = vec![DevWatchTarget {
            root: root.clone(),
            services: BTreeSet::from(["api".to_string()]),
            snapshot,
        }];
        // hpc-compose's own state, logs, and cache writes never trigger a reload,
        // even though creating them changes the project root's mtime.
        write(&root.join(".hpc-compose/jobs/1/state.json"), "{}\n");
        write(&root.join("runs/job-1/logs/api.log"), "line\n");
        write(&root.join("cache/other"), "x\n");
        write(&root.join("target/debug/out"), "x\n");
        assert_eq!(
            scan_dev_changes(&mut targets, &filter),
            DevChanges::default()
        );

        write(&root.join("src/app.py"), "print('version two')\n");
        write(&root.join("src/new.py"), "x\n");
        let changes = scan_dev_changes(&mut targets, &filter);
        assert_eq!(changes.services, BTreeSet::from(["api".to_string()]));
        assert_eq!(
            changes.paths,
            BTreeSet::from(["src/app.py".to_string(), "src/new.py".to_string()])
        );
        assert!(scan_dev_changes(&mut targets, &filter).is_empty());

        // Removing a file reports it; an empty new directory reports itself.
        fs::remove_file(root.join("src/new.py")).expect("remove");
        assert_eq!(
            scan_dev_changes(&mut targets, &filter).paths,
            BTreeSet::from(["src/new.py".to_string()])
        );
        fs::create_dir(root.join("assets")).expect("mkdir");
        assert_eq!(
            scan_dev_changes(&mut targets, &filter).paths,
            BTreeSet::from(["assets".to_string()])
        );
    }

    #[test]
    fn dev_watch_filter_name_rule_applies_only_to_directories() {
        let filter = DevWatchFilter::default();
        assert!(filter.ignores(Path::new("/p/.hpc-compose"), true));
        assert!(filter.ignores(Path::new("/p/target"), true));
        assert!(!filter.ignores(Path::new("/p/target"), false));
        assert!(!filter.ignores(Path::new("/p/src"), true));
    }

    #[test]
    fn dev_reload_message_names_paths_and_services() {
        let style = StyleContext::plain();
        let changes = DevChanges {
            services: BTreeSet::from(["api".to_string(), "worker".to_string()]),
            paths: BTreeSet::from(["src/app.py".to_string()]),
        };
        assert_eq!(
            dev_reload_message(&changes, &style),
            "dev reload: changed src/app.py -> restarting api, worker"
        );
        let many = DevChanges {
            services: BTreeSet::from(["api".to_string()]),
            paths: ["a.py", "b.py", "c.py", "d.py", "e.py"]
                .into_iter()
                .map(String::from)
                .collect(),
        };
        assert_eq!(
            dev_reload_message(&many, &style),
            "dev reload: changed a.py, b.py, c.py and 2 more -> restarting api"
        );
    }

    #[test]
    fn log_tail_yields_only_new_complete_lines() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("api.log");
        let mut tail = LogTail::default();
        assert!(tail.read_new_lines(&log).is_empty(), "missing file");

        write(&log, "one\ntw");
        assert_eq!(tail.read_new_lines(&log), vec!["one"]);
        assert!(tail.read_new_lines(&log).is_empty(), "no new bytes");
        append(&log, "o\r\nthree\n");
        assert_eq!(tail.read_new_lines(&log), vec!["two", "three"]);

        // Progress redraws keep only the final segment, even across polls.
        append(&log, "10%\r50%\r");
        assert!(tail.read_new_lines(&log).is_empty());
        append(&log, "100%\ndone\n");
        assert_eq!(tail.read_new_lines(&log), vec!["100%", "done"]);

        // Truncation (or replacement by a shorter file) restarts from the top.
        write(&log, "fresh\n");
        assert_eq!(tail.read_new_lines(&log), vec!["fresh"]);
    }

    #[test]
    fn log_tail_bounds_unterminated_output() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("worker.log");
        let mut tail = LogTail::default();
        write(&log, &"x".repeat(LOG_TAIL_MAX_PENDING_BYTES + 1));
        // The first poll reads one bounded chunk and keeps it pending; the
        // next byte pushes the partial line over the cap and prints it.
        assert!(tail.read_new_lines(&log).is_empty());
        let lines = tail.read_new_lines(&log);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].len(), LOG_TAIL_MAX_PENDING_BYTES + 1);
        assert!(tail.pending.is_empty());
    }

    #[test]
    fn log_tail_reads_a_bounded_chunk_per_poll_without_losing_lines() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("api.log");
        let expected = (0..20_000)
            .map(|index| format!("line {index:05}"))
            .collect::<Vec<_>>();
        write(&log, &format!("{}\n", expected.join("\n")));
        let total = fs::metadata(&log).expect("metadata").len();
        assert!(total > 2 * LOG_TAIL_MAX_READ_BYTES, "fixture spans polls");

        let mut tail = LogTail::default();
        let mut seen = Vec::new();
        let mut polls = 0;
        while tail.offset < total {
            let before = tail.offset;
            seen.extend(tail.read_new_lines(&log));
            assert!(
                tail.offset - before <= LOG_TAIL_MAX_READ_BYTES,
                "one poll read {} bytes",
                tail.offset - before
            );
            assert!(tail.pending.len() < LOG_TAIL_MAX_READ_BYTES as usize);
            polls += 1;
        }
        assert!(polls > 2, "a large backlog is spread over several polls");
        assert_eq!(seen, expected);
        assert!(tail.pending.is_empty());
    }

    #[test]
    fn log_tail_prints_the_unterminated_last_line_once_the_job_ended() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("api.log");
        let mut tail = LogTail::default();
        write(&log, "starting\nfatal: out of memory");
        assert_eq!(tail.read_new_lines(&log), vec!["starting"]);
        // Still running: the partial line waits for its newline.
        assert!(tail.read_new_lines(&log).is_empty());
        // Ended: the partial line is printed, and only once.
        assert_eq!(
            tail.read_remaining_lines(&log),
            vec!["fatal: out of memory"]
        );
        assert!(tail.read_remaining_lines(&log).is_empty());

        // A backlog larger than one poll is read to its end in one call.
        let backlog = tmpdir.path().join("backlog.log");
        let body = "y".repeat(80);
        let count = 3 * LOG_TAIL_MAX_READ_BYTES as usize / body.len();
        write(
            &backlog,
            &format!("{}tail-without-newline", format!("{body}\n").repeat(count)),
        );
        let mut tail = LogTail::default();
        let lines = tail.read_remaining_lines(&backlog);
        assert_eq!(lines.len(), count + 1);
        assert_eq!(
            lines.last().map(String::as_str),
            Some("tail-without-newline")
        );
    }

    /// Follow the dev launch path so the stored PID names the sealed launcher.
    fn running_local_dev(root: &Path) -> (SubmissionRecord, std::process::Child) {
        let launcher = root.join("dev.local.sh");
        write(&launcher, "while :; do sleep 1; done\n");
        let image = root.join("local.sqsh");
        write(&image, "sqsh");
        let compose = root.join("compose.yaml");
        write(
            &compose,
            &format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                image.display(),
                root.join("cache").display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &launcher,
            &plan,
            "local-dev-1",
            hpc_compose::job::repository::SubmissionBackend::Local,
        )
        .expect("record");
        hpc_compose::job::repository::write_submission_record(&record).expect("seal launcher");
        let supervisor = std::process::Command::new("bash")
            .arg(record.archived_script_path.as_deref().expect("sealed path"))
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn supervisor");
        crate::commands::runtime::local::write_local_runtime_state_stub(
            &record,
            &plan,
            supervisor.id(),
        )
        .expect("runtime state");
        (record, supervisor)
    }

    /// Waits up to ten seconds for `child` to exit (killing it otherwise) and
    /// reports whether it exited on its own.
    fn exited_within_timeout(child: &mut std::process::Child) -> bool {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if child.try_wait().expect("poll supervisor").is_some() {
                return true;
            }
            thread::sleep(Duration::from_millis(20));
        }
        let _ = child.kill();
        let _ = child.wait();
        false
    }

    fn scheduler_status(
        state: &str,
        failed: bool,
    ) -> hpc_compose::job::observations::SchedulerStatus {
        hpc_compose::job::observations::SchedulerStatus {
            state: state.to_string(),
            source: hpc_compose::job::repository::SchedulerSource::LocalOnly,
            terminal: state != "RUNNING",
            failed,
            detail: None,
        }
    }

    #[test]
    fn dev_tui_stops_the_local_job_even_when_the_watch_ui_fails_to_start() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let (record, mut supervisor) = running_local_dev(tmpdir.path());

        let err = finish_dev_tui(
            &record,
            Err(anyhow::anyhow!("watch UI needs an interactive terminal")),
            false,
            true,
        )
        .expect_err("the UI error is still reported");
        assert!(err.to_string().contains("interactive terminal"), "{err:#}");
        // The background supervisor was signaled instead of being orphaned.
        assert!(
            exited_within_timeout(&mut supervisor),
            "the local dev job must be stopped"
        );
    }

    #[test]
    fn dev_tui_keep_running_leaves_the_local_job_alone() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let (record, mut supervisor) = running_local_dev(tmpdir.path());

        finish_dev_tui(
            &record,
            Ok(WatchOutcome::Interrupted(scheduler_status(
                "RUNNING", false,
            ))),
            true,
            true,
        )
        .expect("detaching keeps the job");
        thread::sleep(Duration::from_millis(200));
        assert!(
            supervisor.try_wait().expect("poll supervisor").is_none(),
            "--keep-running must not stop the job"
        );
        supervisor.kill().expect("kill supervisor");
        supervisor.wait().expect("reap supervisor");
    }

    #[test]
    fn dev_tui_failed_job_exits_non_zero_like_text_mode() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let (record, mut supervisor) = running_local_dev(tmpdir.path());

        let err = finish_dev_tui(
            &record,
            Ok(WatchOutcome::Failed(scheduler_status("FAILED", true))),
            false,
            true,
        )
        .expect_err("a failed job is an error");
        assert_eq!(
            err.to_string(),
            dev_job_failed_error(&record, "FAILED").to_string()
        );
        assert_eq!(
            err.to_string(),
            "local dev job local-dev-1 reached terminal state FAILED"
        );
        assert!(exited_within_timeout(&mut supervisor));

        finish_dev_tui(
            &record,
            Ok(WatchOutcome::Completed(scheduler_status(
                "COMPLETED",
                false,
            ))),
            false,
            true,
        )
        .expect("a completed job is a success");
    }

    fn terminal_local_dev_record(root: &Path, job_id: &str) -> (SubmissionRecord, RuntimePlan) {
        let image = root.join("local.sqsh");
        write(&image, "sqsh");
        let compose = root.join("compose.yaml");
        write(
            &compose,
            &format!(
                "name: dev-term\nservices:\n  api:\n    image: {}\n    command: /bin/true\n    volumes:\n      - ./src:/app/src\nslurm:\n  cache_dir: {}\n",
                image.display(),
                root.join("cache").display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("dev.local.sh"),
            &plan,
            job_id,
            hpc_compose::job::repository::SubmissionBackend::Local,
        )
        .expect("record");
        let state_path = hpc_compose::job::repository::state_path_for_record(&record);
        write(
            &state_path,
            r#"{"job_status":"COMPLETED","job_exit_code":0,"supervisor_pid":999999}"#,
        );
        (record, plan)
    }

    #[test]
    fn finish_dev_tui_handles_all_outcomes_with_terminal_record_without_spawning_ps() {
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("dev-tui-term-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let (record, _plan) = terminal_local_dev_record(tmpdir.path(), "local-dev-term-1");

        // Completed -> Ok(())
        finish_dev_tui(
            &record,
            Ok(WatchOutcome::Completed(scheduler_status(
                "COMPLETED",
                false,
            ))),
            false,
            false,
        )
        .expect("completed succeeds");

        // Interrupted -> Ok(())
        finish_dev_tui(
            &record,
            Ok(WatchOutcome::Interrupted(scheduler_status(
                "RUNNING", false,
            ))),
            false,
            true,
        )
        .expect("interrupted succeeds");

        // Unknown -> Ok(())
        finish_dev_tui(
            &record,
            Ok(WatchOutcome::Unknown(scheduler_status("UNKNOWN", false))),
            false,
            true,
        )
        .expect("unknown succeeds");

        // keep_running = true -> skips stop and succeeds
        finish_dev_tui(
            &record,
            Ok(WatchOutcome::Completed(scheduler_status(
                "COMPLETED",
                false,
            ))),
            true,
            false,
        )
        .expect("keep_running succeeds");

        // Failed -> returns dev_job_failed_error
        let failed = finish_dev_tui(
            &record,
            Ok(WatchOutcome::Failed(scheduler_status("TIMEOUT", true))),
            false,
            true,
        )
        .expect_err("failed outcome must error");
        assert_eq!(
            failed.to_string(),
            dev_job_failed_error(&record, "TIMEOUT").to_string()
        );
        assert_eq!(
            failed.to_string(),
            "local dev job local-dev-term-1 reached terminal state TIMEOUT"
        );

        // UI Err -> propagates error
        let ui_err = finish_dev_tui(
            &record,
            Err(anyhow::anyhow!("terminal unavailable")),
            false,
            true,
        )
        .expect_err("ui error propagates");
        assert!(ui_err.to_string().contains("terminal unavailable"));
    }

    #[test]
    fn spawn_dev_file_watch_writes_restart_request_on_edit_and_stops_on_shutdown() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = canonical_dev_path(tmpdir.path());
        let watched_file = root.join("src/app.py");
        write(&watched_file, "print('v1')\n");
        let control_dir = root.join("dev-control");
        let filter = DevWatchFilter::default();
        let targets = vec![DevWatchTarget {
            root: root.clone(),
            services: BTreeSet::from(["api".to_string()]),
            snapshot: snapshot_dev_root(&root, &filter),
        }];

        DEV_SHUTDOWN_REQUESTED.store(false, Ordering::SeqCst);
        let handle = spawn_dev_file_watch(targets, filter, control_dir.clone(), 10);

        // Change file length so the watcher detects the edit even with coarse mtime resolution.
        write(&watched_file, "print('version two with longer content')\n");

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut request_contents = None;
        while std::time::Instant::now() < deadline {
            if let Ok(entries) = fs::read_dir(control_dir.join("restart")) {
                for entry in entries.flatten() {
                    if entry.path().is_file() {
                        request_contents = fs::read_to_string(entry.path()).ok();
                        break;
                    }
                }
            }
            if request_contents.is_some() {
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }

        DEV_SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
        handle.join().expect("dev file watch thread joins cleanly");

        let body = request_contents.expect("restart request file must be written");
        assert!(
            body.contains("api"),
            "restart request should name service: {body}"
        );
    }

    #[test]
    fn print_new_service_log_lines_and_watch_target_helpers_work() {
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("dev-logs-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let src_dir = tmpdir.path().join("src");
        fs::create_dir_all(&src_dir).expect("src dir");
        let (record, plan) = terminal_local_dev_record(tmpdir.path(), "local-dev-logs-1");

        // infer_dev_watch_targets infers ./src volume and validates explicit watch paths.
        let inferred = infer_dev_watch_targets(&plan, tmpdir.path(), &[]).expect("infer targets");
        assert_eq!(inferred.len(), 1);
        assert!(inferred[0].services.contains("api"));
        let missing_err =
            infer_dev_watch_targets(&plan, tmpdir.path(), &[PathBuf::from("no-such-dir")])
                .expect_err("missing explicit watch path must fail");
        assert!(missing_err.to_string().contains("--watch-paths"));

        let mut filter = DevWatchFilter::for_plan(&plan, tmpdir.path());
        filter.ignore_record(&record);
        assert!(filter.ignores(&record.batch_log, false));

        // dev_reload_message falls back to "watched files" when paths is empty.
        let empty_paths = DevChanges {
            services: BTreeSet::from(["api".to_string()]),
            paths: BTreeSet::new(),
        };
        assert_eq!(
            dev_reload_message(&empty_paths, &StyleContext::plain()),
            "dev reload: changed watched files -> restarting api"
        );
        assert_eq!(relative_dev_path(tmpdir.path(), tmpdir.path()), ".");
        assert_eq!(
            relative_dev_path(tmpdir.path(), Path::new("/outside/file.py")),
            "/outside/file.py"
        );

        // print_new_service_log_lines streams complete lines while running and flushes trailing line when finished.
        let api_log = tmpdir.path().join("api.log");
        let missing_log = tmpdir.path().join("missing.log");
        write(&api_log, "line 1\npartial tail");
        let mut streams = vec![
            ServiceLogStream {
                service: "api".to_string(),
                index: 0,
                path: api_log.clone(),
                tail: LogTail::default(),
            },
            ServiceLogStream {
                service: "worker".to_string(),
                index: 1,
                path: missing_log,
                tail: LogTail::default(),
            },
        ];
        let style = StyleContext::plain();
        print_new_service_log_lines(&mut streams, &style, false);
        assert_eq!(streams[0].tail.pending, b"partial tail");
        print_new_service_log_lines(&mut streams, &style, true);
        assert!(streams[0].tail.pending.is_empty());
        assert_eq!(
            streams[0].tail.offset,
            fs::metadata(&api_log).expect("log meta").len()
        );
    }
}
