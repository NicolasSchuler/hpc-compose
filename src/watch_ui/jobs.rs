//! Prepare live and archived observations, discover jobs and resolve service graphs.

use super::preferences::{QuitAction, WatchPrefs};
use super::telemetry::{
    FinishedRun, WatchTelemetry, finished_run_from_loaded, watch_telemetry_from_stats,
};
use super::widgets::Glyphs;
use crate::insight::run_telemetry::{
    RunHealthInput, RunHealthTone, derive_run_health, run_telemetry_from_measurement,
};
use crate::insight::service_graph::{ServiceGraph, build_service_graph};
use crate::job::measurements::MeasuredRun;
use crate::job::observations::{
    JobEvent, JobEventsQuery, JobObservation, JobState, PsSnapshot, SchedulerOptions,
    ServiceRuntimeStateFile, build_ps_snapshot_from_observation, load_job_events_bounded,
    load_runtime_state_bounded,
};
use crate::job::repository::{
    SubmissionRecord, load_submission_record, load_submission_record_from_archive_root,
};
use crate::term::StyleContext;
use anyhow::{Context, Result};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

/// All initial evidence for a session, including the clock for archive replay.
pub(super) struct WatchObservation {
    pub(super) snapshot: PsSnapshot,
    pub(super) telemetry: Option<WatchTelemetry>,
    pub(super) finished_run: Option<FinishedRun>,
    pub(super) events: Vec<JobEvent>,
    pub(super) archive_time: Option<u64>,
    /// Unreadable `state.json` captured while loading the observation, surfaced
    /// in the session status area instead of leaking a raw stderr warning.
    pub(super) state_error: Option<String>,
}

impl WatchObservation {
    pub(super) fn live(snapshot: PsSnapshot) -> Self {
        Self {
            snapshot,
            telemetry: None,
            finished_run: None,
            events: Vec::new(),
            archive_time: None,
            state_error: None,
        }
    }

    /// Session entry and job switching both use the same observation path.
    /// Live polling reads bounded tails. Archive replay reads history once
    /// for the service rows, resource gauges and charts.
    pub(super) fn load(
        record: &SubmissionRecord,
        prefs: &WatchPrefs,
        options: &SchedulerOptions,
    ) -> Result<Self> {
        let muted = ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
        let _stale = muted.take_read_failure();
        if !prefs.archive_mode {
            let observation =
                JobObservation::for_polling(record, crate::time_util::unix_timestamp_now());
            let snapshot = build_ps_snapshot_from_observation(record, options, None, &observation)?;
            let state_error = muted
                .take_read_failure()
                .map(|error| format!("state.json could not be read: {error}"));
            return Ok(Self {
                state_error,
                ..Self::live(snapshot)
            });
        }
        let boundary = prefs
            .archive_root
            .as_deref()
            .context("missing archive root for watch replay")?;
        let measured = MeasuredRun::load(record, true, Some(boundary), true, None);
        let snapshot =
            build_ps_snapshot_from_observation(record, options, None, &measured.observation)?;
        let observed_at = measured.observed_at();
        // A missing telemetry stream should still allow service and log inspection.
        let loaded = run_telemetry_from_measurement(record, measured).ok();
        let events = loaded
            .as_ref()
            .map(|run| run.events.clone())
            .unwrap_or_else(|| {
                load_job_events_bounded(record, &JobEventsQuery::default(), Some(boundary))
                    .map(|report| report.events)
                    .unwrap_or_default()
            });
        let telemetry = loaded
            .as_ref()
            .and_then(|run| watch_telemetry_from_stats(&run.snapshot, observed_at, false));
        let state_error = muted
            .take_read_failure()
            .map(|error| format!("state.json could not be read: {error}"));
        Ok(Self {
            snapshot,
            telemetry,
            finished_run: loaded.as_ref().map(finished_run_from_loaded),
            events,
            archive_time: Some(observed_at),
            state_error,
        })
    }
}

/// Most recent tracked jobs offered by the jobs strip and picker.
const MAX_LISTED_JOBS: usize = 12;

/// Coarse state of a listed job. Other jobs are classified from their
/// runtime `state.json` (never a scheduler call); the watched job uses the
/// live snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ListedJobState {
    Running,
    Pending,
    Completed,
    Failed,
    Unknown,
}

impl ListedJobState {
    pub(super) fn classify(state: &str, failed: bool) -> Self {
        let health = derive_run_health(&RunHealthInput {
            scheduler_state: state,
            terminal: false,
            failed,
            ..RunHealthInput::default()
        });
        match health.tone {
            RunHealthTone::Failed => Self::Failed,
            RunHealthTone::Healthy | RunHealthTone::Warning => Self::Completed,
            RunHealthTone::Progressing => {
                let parsed = JobState::parse(state);
                if matches!(
                    parsed,
                    JobState::Pending | JobState::Configuring | JobState::WaitingForScheduler
                ) {
                    Self::Pending
                } else if parsed.is_live() {
                    Self::Running
                } else {
                    Self::Unknown
                }
            }
        }
    }

    pub(super) fn glyph(self, g: &Glyphs) -> &'static str {
        match self {
            Self::Running => g.active,
            Self::Pending => g.starting,
            Self::Completed => g.ok,
            Self::Failed => g.fail,
            Self::Unknown => g.dot,
        }
    }

    pub(super) fn styled(self, style: &StyleContext, text: &str) -> String {
        match self {
            Self::Running | Self::Completed => style.success(text),
            Self::Pending => style.warning(text),
            Self::Failed => style.danger(text),
            Self::Unknown => style.muted(text),
        }
    }

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Pending => "pending",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
}

/// Whether two records are the same tracked job: the same scheduler ID in
/// the same project and cluster profile. A numeric ID alone can repeat
/// across clusters and projects.
pub(super) fn same_job(left: &SubmissionRecord, right: &SubmissionRecord) -> bool {
    left.job_id == right.job_id
        && left.compose_file == right.compose_file
        && left.cluster_profile == right.cluster_profile
}

/// One tracked job offered by the jobs strip and picker.
#[derive(Debug, Clone)]
pub(super) struct ListedJob {
    pub(super) record: SubmissionRecord,
    /// `slurm.job_name`, the compose `name`, or the compose file stem.
    pub(super) name: String,
    pub(super) state: ListedJobState,
    /// When the job's `state.json` was last written: other jobs' states are
    /// read from disk, not polled, so the picker says how old they are.
    pub(super) state_at_unix: Option<u64>,
}

/// Display name of a job: the spec's job name, else the compose file stem.
fn job_display_name(record: &SubmissionRecord) -> String {
    build_service_graph(record, &[])
        .job_name
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| {
            record
                .compose_file
                .file_stem()
                .map(|stem| stem.to_string_lossy().into_owned())
                .unwrap_or_else(|| "job".to_string())
        })
}

fn listed_job(record: SubmissionRecord, archive_root: Option<&Path>) -> ListedJob {
    let runtime = load_runtime_state_bounded(&record, archive_root);
    let state_at_unix = runtime.as_ref().and_then(|state| state.updated_at_unix);
    let state = runtime
        .and_then(|state| state.job_status)
        .map_or(ListedJobState::Unknown, |status| {
            ListedJobState::classify(&status, false)
        });
    ListedJob {
        name: job_display_name(&record),
        state,
        state_at_unix,
        record,
    }
}

/// Dependency graph of the watched job. Every service row appears in it,
/// even when the spec cannot be read.
pub(super) fn watch_service_graph(
    record: &SubmissionRecord,
    snapshot: &PsSnapshot,
) -> ServiceGraph {
    let names = snapshot
        .services
        .iter()
        .map(|row| row.service_name.clone())
        .collect::<Vec<_>>();
    build_service_graph(record, &names)
}

/// Maximum 1-level sibling directories inspected under the compose directory's
/// parent when populating the live jobs strip.
const MAX_SIBLING_DIRS_SCANNED: usize = 128;

/// Resolves the directory containing `current.compose_file`, handling relative
/// compose paths (where `Path::parent` can return `Some("")`) by anchoring them
/// on `current.submit_dir`, and canonicalizing symlinks when possible.
fn resolved_compose_dir(current: &SubmissionRecord) -> PathBuf {
    let raw = if current.compose_file.is_absolute() {
        current
            .compose_file
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .map(Path::to_path_buf)
    } else {
        let joined = if !current.submit_dir.as_os_str().is_empty() {
            current.submit_dir.join(&current.compose_file)
        } else {
            current.compose_file.clone()
        };
        joined
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .map(Path::to_path_buf)
    };
    let dir = raw.unwrap_or_else(|| current.submit_dir.clone());
    std::fs::canonicalize(&dir).unwrap_or(dir)
}

/// True when `parent` is a scoped workspace directory whose immediate sibling
/// directories may be scanned for tracked jobs (excluding filesystem roots,
/// `$HOME`, and shared system temp directories).
fn is_safe_sibling_parent(parent: &Path) -> bool {
    if parent.parent().is_none() {
        return false;
    }
    let canonical = std::fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
    if canonical.parent().is_none() {
        return false;
    }
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        let canonical_home = std::fs::canonicalize(&home).unwrap_or(home);
        if canonical == canonical_home {
            return false;
        }
    }
    for tmp in [
        std::env::temp_dir(),
        PathBuf::from("/tmp"),
        PathBuf::from("/var/tmp"),
    ] {
        let canonical_tmp = std::fs::canonicalize(&tmp).unwrap_or(tmp);
        if canonical == canonical_tmp {
            return false;
        }
    }
    true
}

/// [`discover_job_list`] without the count of jobs found.
#[cfg(test)]
pub(super) fn discover_jobs(
    current: &SubmissionRecord,
    archive_root: Option<&Path>,
) -> Vec<ListedJob> {
    discover_job_list(current, archive_root).0
}

/// Lists the most recent tracked jobs next to `current`, newest first, and
/// how many distinct jobs were found before the list was cut. Live
/// mode inspects `current`'s compose directory plus bounded 1-level sibling
/// compose directories under a scoped parent (avoiding unbounded recursive
/// walks over monorepos or network storage); archive mode reads the records
/// bundled under the archive root. Unreadable records are skipped; `current`
/// is always included.
pub(super) fn discover_job_list(
    current: &SubmissionRecord,
    archive_root: Option<&Path>,
) -> (Vec<ListedJob>, usize) {
    let mut jobs = match archive_root {
        Some(root) => archive_job_ids(root)
            .into_iter()
            .filter_map(|id| load_submission_record_from_archive_root(root, Some(&id)).ok())
            .map(|record| listed_job(record, Some(root)))
            .collect::<Vec<_>>(),
        None => {
            let compose_dir = resolved_compose_dir(current);
            let mut candidate_dirs = vec![compose_dir.clone()];
            if let Some(parent) = compose_dir.parent()
                && is_safe_sibling_parent(parent)
                && let Ok(entries) = std::fs::read_dir(parent)
            {
                let mut siblings: Vec<PathBuf> = entries
                    .flatten()
                    .take(MAX_SIBLING_DIRS_SCANNED)
                    .filter(|entry| entry.file_type().is_ok_and(|ft| ft.is_dir()))
                    .map(|entry| entry.path())
                    .filter(|dir| {
                        let canonical = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.clone());
                        canonical != compose_dir
                            && dir.join(crate::tracked_paths::METADATA_DIR_NAME).is_dir()
                    })
                    .collect();
                siblings.sort();
                candidate_dirs.extend(siblings);
            }
            let mut found = Vec::new();
            for dir in candidate_dirs {
                let probe_compose = dir.join("compose.yaml");
                for id in archive_job_ids(&dir) {
                    if let Ok(record) = load_submission_record(&probe_compose, Some(&id)) {
                        found.push(listed_job(record, None));
                    }
                }
            }
            found
        }
    };
    jobs.sort_by(|left, right| {
        right
            .record
            .submitted_at
            .cmp(&left.record.submitted_at)
            .then_with(|| right.record.job_id.cmp(&left.record.job_id))
    });
    // Equal IDs from different projects or profiles stay separate jobs.
    let mut distinct: Vec<ListedJob> = Vec::with_capacity(jobs.len());
    for job in jobs {
        if !distinct
            .iter()
            .any(|seen| same_job(&seen.record, &job.record))
        {
            distinct.push(job);
        }
    }
    let mut jobs = distinct;
    let mut total = jobs.len();
    let had_current = jobs.iter().any(|job| same_job(&job.record, current));
    jobs.truncate(MAX_LISTED_JOBS);
    if !jobs.iter().any(|job| same_job(&job.record, current)) {
        jobs.insert(0, listed_job(current.clone(), archive_root));
        jobs.truncate(MAX_LISTED_JOBS.max(1));
        if !had_current {
            total += 1;
        }
    }
    (jobs, total)
}

/// Jobs offered by the jobs strip in a live session. When quitting stops
/// the watched job (dev mode), switching away would leave `q` stopping a
/// job other than the one on screen, so that session watches its job only.
#[cfg(test)]
pub(super) fn switchable_jobs(
    record: &SubmissionRecord,
    quit_action: QuitAction,
) -> Vec<ListedJob> {
    switchable_job_list(record, quit_action).0
}

/// [`switchable_jobs`] with the count of jobs found before the cut.
pub(super) fn switchable_job_list(
    record: &SubmissionRecord,
    quit_action: QuitAction,
) -> (Vec<ListedJob>, usize) {
    match quit_action {
        QuitAction::Detach => discover_job_list(record, None),
        QuitAction::StopJob => (Vec::new(), 0),
    }
}

/// Job ids of the records bundled in an archive root (`.hpc-compose/jobs/*.json`,
/// `jobs/*.json`, and `<id>/record.json` layouts).
pub(super) fn archive_job_ids(root: &Path) -> Vec<String> {
    let mut ids = Vec::new();
    let meta = root.join(crate::tracked_paths::METADATA_DIR_NAME);
    for jobs_dir in [
        meta.join(crate::tracked_paths::JOBS_DIR_NAME),
        root.join(crate::tracked_paths::JOBS_DIR_NAME),
    ] {
        if let Ok(entries) = std::fs::read_dir(&jobs_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file()
                    && path.extension().and_then(OsStr::to_str) == Some("json")
                    && let Some(stem) = path.file_stem().and_then(OsStr::to_str)
                {
                    ids.push(stem.to_string());
                }
            }
        }
    }
    for dir in [meta.as_path(), root] {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                if entry.path().join("record.json").is_file()
                    && let Some(name) = entry.file_name().to_str()
                {
                    ids.push(name.to_string());
                }
            }
        }
    }
    ids.sort();
    ids.dedup();
    ids
}
