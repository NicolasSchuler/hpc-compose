//! Probe scheduling, message delivery and worker shutdown. No terminal access.

use super::preferences::{RefreshCadence, WatchPrefs};
use super::sampler::{SamplerGapState, SamplerTail, WatchMetricsTail};
use super::telemetry::{TelemetryTickSample, WatchTelemetry, watch_telemetry_from_stats};
use crate::job::measurements::{StatsOptions, StatsSnapshot};
use crate::job::observations::{
    JobObservation, JobState, PsSnapshot, QueueDiagnostics, SchedulerOptions, SchedulerStatus,
    ServiceRuntimeStateFile, build_ps_snapshot_from_observation,
    probe_scheduler_status_with_queue_diagnostics,
};
use crate::job::repository::{SchedulerSource, SubmissionBackend, SubmissionRecord};
use anyhow::{Context, Result, bail};
use std::cell::OnceCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// `sstat` is a scheduler RPC; never run it more often than this.
const SSTAT_MIN_INTERVAL: Duration = Duration::from_secs(30);
/// How often the worker tails sampler JSONL files for live telemetry ticks.
const SAMPLER_TAIL_INTERVAL: Duration = Duration::from_millis(250);

/// How often the background probe worker wakes to check its refresh timers and
/// the shutdown flag between probes. Small enough that quit is observed
/// promptly, large enough to avoid a busy-loop.
const WORKER_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Upper bound the UI thread waits for the probe worker to finish on shutdown
/// before detaching it. Kept short so a worker parked in a ~10s sstat/squeue
/// timeout never delays terminal restore.
const WORKER_JOIN_TIMEOUT: Duration = Duration::from_millis(200);

/// Progress of one scheduler probe, used for the header liveness badge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ProbeEvent {
    Started,
    Finished { error: Option<String> },
}

/// Complete sampler ticks plus updated `O(nodes)` gap state streamed from the
/// background worker to the UI thread.
pub(super) struct SamplerTailBatch {
    pub(super) ticks: Vec<TelemetryTickSample>,
    pub(super) gap_state: SamplerGapState,
}

/// A refresh produced by the background probe worker and handed to the UI
/// thread over an [`mpsc`] channel.
pub(super) enum WatchWorkerMsg {
    /// Fresh service rows (from `state.json`) merged with the latest scheduler
    /// status. Errors are reported, never fatal.
    Snapshot(Result<Box<PsSnapshot>, String>),
    /// Scheduler probe lifecycle.
    Probe(ProbeEvent),
    /// Refreshed telemetry, or `None` when nothing is available.
    Telemetry(Option<Box<WatchTelemetry>>),
    /// Newly complete sampler ticks tailed on the background worker thread.
    SamplerTicks(SamplerTailBatch),
}

/// Everything drained from the worker channel in one UI tick: the freshest
/// snapshot and telemetry (last write wins, so a backlog never rewinds the
/// view), every probe event in order, and all newly streamed sampler ticks.
#[derive(Default)]
pub(super) struct DrainedWorker {
    pub(super) snapshot: Option<Result<Box<PsSnapshot>, String>>,
    pub(super) telemetry: Option<Option<Box<WatchTelemetry>>>,
    pub(super) probes: Vec<ProbeEvent>,
    pub(super) sampler_ticks: Vec<TelemetryTickSample>,
    pub(super) sampler_gap_state: Option<SamplerGapState>,
}

pub(super) fn drain_worker_messages<I>(messages: I) -> DrainedWorker
where
    I: IntoIterator<Item = WatchWorkerMsg>,
{
    let mut drained = DrainedWorker::default();
    for message in messages {
        match message {
            WatchWorkerMsg::Snapshot(snapshot) => drained.snapshot = Some(snapshot),
            WatchWorkerMsg::Telemetry(telemetry) => drained.telemetry = Some(telemetry),
            WatchWorkerMsg::Probe(event) => drained.probes.push(event),
            WatchWorkerMsg::SamplerTicks(batch) => {
                drained.sampler_ticks.extend(batch.ticks);
                drained.sampler_gap_state = Some(batch.gap_state);
            }
        }
    }
    drained
}

/// Drains pending messages from the probe worker channel and reports whether
/// the sender has disconnected (for example because the worker thread panicked).
pub(super) fn drain_worker_channel(rx: &mpsc::Receiver<WatchWorkerMsg>) -> (DrainedWorker, bool) {
    let mut messages = Vec::new();
    let mut disconnected = false;
    loop {
        match rx.try_recv() {
            Ok(message) => messages.push(message),
            Err(mpsc::TryRecvError::Empty) => break,
            Err(mpsc::TryRecvError::Disconnected) => {
                disconnected = true;
                break;
            }
        }
    }
    (drain_worker_messages(messages), disconnected)
}

/// Owns the background probe worker and guarantees it is torn down when the watch
/// loop exits by any path (quit key, terminal state, error, panic). On drop it
/// signals shutdown then waits a bounded time for the worker to finish; if the
/// worker is parked mid-probe (a scheduler probe can block up to ~10s), it
/// detaches rather than joining so quit — and the terminal restore that follows —
/// is never held hostage to a hung sstat/squeue call.
pub(super) struct WatchWorker {
    signals: WorkerSignals,
    receiver: mpsc::Receiver<WatchWorkerMsg>,
    handle: Option<JoinHandle<()>>,
}

impl WatchWorker {
    /// Archive replay has no worker, channel, or scheduler access.
    pub(super) fn start(
        snapshot: &PsSnapshot,
        prefs: &WatchPrefs,
        scheduler: &SchedulerOptions,
    ) -> Result<Option<Self>> {
        if prefs.archive_mode {
            return Ok(None);
        }
        let config = WorkerConfig {
            record: snapshot.record.clone(),
            stats_options: StatsOptions {
                scheduler: scheduler.clone(),
                sstat_bin: prefs.sstat_bin.clone(),
                ..StatsOptions::default()
            },
            cadence: RefreshCadence::from_prefs(prefs),
            metrics_refresh: prefs.metrics_refresh,
            initial_scheduler: snapshot.scheduler.clone(),
            initial_queue: snapshot.queue_diagnostics.clone(),
        };
        let (sender, receiver) = mpsc::channel();
        let signals = WorkerSignals::default();
        let worker_signals = signals.clone();
        let handle = std::thread::Builder::new()
            .name("hpc-watch-probe".to_string())
            .spawn(move || run_watch_worker(config, sender, worker_signals))
            .context("failed to spawn watch probe worker")?;
        Ok(Some(Self {
            signals,
            receiver,
            handle: Some(handle),
        }))
    }

    pub(super) fn drain(&self) -> Result<DrainedWorker> {
        let (messages, disconnected) = drain_worker_channel(&self.receiver);
        if disconnected {
            bail!("watch probe worker stopped unexpectedly");
        }
        Ok(messages)
    }

    pub(super) fn refresh(&self) {
        self.signals.refresh.store(true, Ordering::SeqCst);
    }

    pub(super) fn pause(&self, paused: bool) {
        self.signals.paused.store(paused, Ordering::SeqCst);
    }
}

impl Drop for WatchWorker {
    fn drop(&mut self) {
        self.signals.shutdown.store(true, Ordering::SeqCst);
        let Some(handle) = self.handle.take() else {
            return;
        };
        let deadline = Instant::now() + WORKER_JOIN_TIMEOUT;
        while !handle.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        if handle.is_finished() {
            let _ = handle.join();
        }
        // Otherwise detach: dropping `handle` lets the worker keep running
        // until its in-flight probe returns and observes `shutdown`.
    }
}

pub(super) struct WorkerConfig {
    pub(super) record: SubmissionRecord,
    pub(super) stats_options: StatsOptions,
    pub(super) cadence: RefreshCadence,
    pub(super) metrics_refresh: Duration,
    pub(super) initial_scheduler: SchedulerStatus,
    pub(super) initial_queue: Option<QueueDiagnostics>,
}

/// Returns the failure detail of a raw scheduler probe whose commands could not
/// run (missing binary, timeout), or `None` for a usable answer.
pub(super) fn probe_failure(raw: &SchedulerStatus) -> Option<String> {
    (raw.source == SchedulerSource::LocalOnly)
        .then(|| raw.detail.clone())
        .flatten()
        .filter(|detail| detail.contains("not available"))
}

fn send(tx: &mpsc::Sender<WatchWorkerMsg>, message: WatchWorkerMsg) -> bool {
    tx.send(message).is_ok()
}

/// Scheduler state the probe worker threads into every snapshot.
#[derive(Debug, Clone)]
pub(super) struct WorkerScheduler {
    pub(super) status: SchedulerStatus,
    pub(super) queue: Option<QueueDiagnostics>,
    /// Unix time the job was last visible to squeue or sacct.
    pub(super) last_visible_at: Option<u64>,
    /// Start of the job's current pending stretch.
    pub(super) pending_since: Option<Instant>,
}

impl WorkerScheduler {
    pub(super) fn new(
        status: SchedulerStatus,
        queue: Option<QueueDiagnostics>,
        now_unix: u64,
        now: Instant,
    ) -> Self {
        Self {
            last_visible_at: (status.source != SchedulerSource::LocalOnly).then_some(now_unix),
            pending_since: (JobState::parse(&status.state) == JobState::Pending).then_some(now),
            status,
            queue,
        }
    }

    /// Folds one raw scheduler probe in and returns its failure detail, if
    /// any. A probe whose commands could not run (timeout, missing binary)
    /// keeps the last good status, pending reason, and pending clock: the
    /// failure only raises the error badge and never turns `RUNNING` or
    /// `PENDING` into `unknown`.
    pub(super) fn apply_probe(
        &mut self,
        raw: SchedulerStatus,
        queue: Option<QueueDiagnostics>,
        submitted_at: u64,
        now_unix: u64,
        now: Instant,
    ) -> Option<String> {
        if let Some(error) = probe_failure(&raw) {
            return Some(error);
        }
        if raw.source != SchedulerSource::LocalOnly {
            self.last_visible_at = Some(now_unix);
        }
        // Threading `last_visible_at` keeps a job that just left squeue (and
        // is not in sacct yet) "waiting for accounting" instead of flashing an
        // unknown state.
        let status = crate::job::observations::reconcile_scheduler_status(
            raw,
            submitted_at,
            self.last_visible_at,
            now_unix,
        );
        let pending = JobState::parse(&status.state) == JobState::Pending;
        self.pending_since = match (pending, self.pending_since) {
            (true, Some(since)) => Some(since),
            (true, None) => Some(now),
            (false, _) => None,
        };
        self.status = status;
        self.queue = queue;
        None
    }
}

/// Whether a telemetry refresh may run at `now`.
///
/// Sampler files are cheap to read at the metrics cadence or on a forced
/// refresh, but a refresh that may fall back to `sstat` is a scheduler RPC:
/// within [`SSTAT_MIN_INTERVAL`] of the last such attempt, successful or not,
/// no refresh runs, not even a forced one.
pub(super) fn metrics_refresh_due(
    now: Instant,
    forced: bool,
    last_metrics: Option<Instant>,
    metrics_refresh: Duration,
    last_sstat_attempt: Option<Instant>,
) -> bool {
    if last_sstat_attempt.is_some_and(|at| now.saturating_duration_since(at) < SSTAT_MIN_INTERVAL) {
        return false;
    }
    forced || last_metrics.is_none_or(|at| now.saturating_duration_since(at) >= metrics_refresh)
}

/// Whether building `stats` may have run `sstat`: Slurm jobs fall back to it
/// whenever the sampler has no step data, and a failed build is assumed to
/// have tried.
pub(super) fn stats_may_have_run_sstat(slurm: bool, stats: &Result<StatsSnapshot>) -> bool {
    slurm
        && match stats {
            Ok(stats) => stats
                .sampler
                .as_ref()
                .and_then(|sampler| sampler.slurm.as_ref())
                .is_none_or(|slurm| slurm.steps.is_empty()),
            Err(_) => true,
        }
}

/// Flags the UI thread uses to steer the probe worker.
#[derive(Clone, Default)]
pub(super) struct WorkerSignals {
    /// Set when the watch loop exits.
    pub(super) shutdown: Arc<AtomicBool>,
    /// Set by `R`: refresh now (telemetry still respects the `sstat` floor).
    pub(super) refresh: Arc<AtomicBool>,
    /// Set while the pager owns the terminal: probe and send nothing.
    pub(super) paused: Arc<AtomicBool>,
}

/// Background probe loop. See the module docs for the cadences.
pub(super) fn run_watch_worker(
    config: WorkerConfig,
    tx: mpsc::Sender<WatchWorkerMsg>,
    signals: WorkerSignals,
) {
    let WorkerConfig {
        record,
        stats_options,
        cadence,
        metrics_refresh,
        initial_scheduler,
        initial_queue,
    } = config;
    let WorkerSignals {
        shutdown,
        refresh,
        paused,
    } = signals;
    // The UI reports an unreadable state.json in its status area; a raw
    // warning from this thread would draw over the alternate screen.
    let muted = ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
    let slurm = record.backend == SubmissionBackend::Slurm;
    let mut scheduler = WorkerScheduler::new(
        initial_scheduler,
        initial_queue,
        crate::time_util::unix_timestamp_now(),
        Instant::now(),
    );
    let mut terminal_confirmed = scheduler.status.terminal;
    // The UI thread fetched the initial snapshot synchronously, so the state
    // and scheduler timers start now; telemetry is fetched immediately.
    let mut last_scheduler = Instant::now();
    let mut last_state = Instant::now();
    let mut last_metrics: Option<Instant> = None;
    let mut last_sstat_attempt: Option<Instant> = None;
    let mut final_metrics_sent = false;
    let mut metrics_tail = WatchMetricsTail::new(record.clone());
    let mut sampler_tail = SamplerTail::new(record.clone());
    let mut last_sent_gap_state = sampler_tail.gap_state();
    let mut last_sampler_tail: Option<Instant> = None;
    let mut final_sampler_flushed = false;
    while !shutdown.load(Ordering::Relaxed) {
        if paused.load(Ordering::SeqCst) {
            std::thread::sleep(WORKER_POLL_INTERVAL);
            continue;
        }
        let forced = refresh.swap(false, Ordering::SeqCst);
        let mut state_due = forced || last_state.elapsed() >= cadence.local_state;

        let scheduler_due = !terminal_confirmed
            && last_scheduler.elapsed()
                >= cadence.scheduler_interval(
                    &scheduler.status,
                    scheduler.pending_since.map(|at| at.elapsed()),
                );
        if slurm && (forced || scheduler_due) {
            if !send(&tx, WatchWorkerMsg::Probe(ProbeEvent::Started)) {
                return;
            }
            let (raw, queue) = probe_scheduler_status_with_queue_diagnostics(
                &record.job_id,
                &stats_options.scheduler,
            );
            if shutdown.load(Ordering::Relaxed) {
                return;
            }
            let error = scheduler.apply_probe(
                raw,
                queue,
                record.submitted_at,
                crate::time_util::unix_timestamp_now(),
                Instant::now(),
            );
            terminal_confirmed = scheduler.status.terminal;
            last_scheduler = Instant::now();
            state_due = true;
            if !send(&tx, WatchWorkerMsg::Probe(ProbeEvent::Finished { error })) {
                return;
            }
        }

        // State and metrics have independent cadences. Share one bounded read
        // on a joint refresh and skip all file access on idle ticks.
        let observation = OnceCell::new();
        let observe = || {
            observation.get_or_init(|| {
                JobObservation::for_polling(&record, crate::time_util::unix_timestamp_now())
            })
        };
        if state_due {
            // A state.json caught mid-write would turn every service unknown:
            // report the read error and let the UI keep its last good view.
            let _stale = muted.take_read_failure();
            let observation = observe();
            let snapshot = match muted.take_read_failure() {
                Some(error) => Err(anyhow::anyhow!("state.json could not be read: {error}")),
                None => build_ps_snapshot_from_observation(
                    &record,
                    &stats_options.scheduler,
                    Some((scheduler.status.clone(), scheduler.queue.clone())),
                    observation,
                ),
            };
            if !slurm && let Ok(snapshot) = &snapshot {
                terminal_confirmed = snapshot.scheduler.terminal;
                scheduler.status = snapshot.scheduler.clone();
                scheduler.queue = None;
            }
            last_state = Instant::now();
            let message = snapshot.map(Box::new).map_err(|err| format!("{err:#}"));
            if !send(&tx, WatchWorkerMsg::Snapshot(message)) {
                return;
            }
            if shutdown.load(Ordering::Relaxed) {
                return;
            }
        }

        let queued = JobState::parse(&scheduler.status.state) == JobState::Pending;
        if !queued
            && !final_metrics_sent
            && metrics_refresh_due(
                Instant::now(),
                forced,
                last_metrics,
                metrics_refresh,
                last_sstat_attempt,
            )
        {
            let stats = metrics_tail.poll_live_stats(
                crate::time_util::unix_timestamp_now(),
                &stats_options,
                scheduler.status.clone(),
                observe(),
            );
            let finished = Instant::now();
            if stats_may_have_run_sstat(slurm, &stats) {
                last_sstat_attempt = Some(finished);
            }
            last_metrics = Some(finished);
            if let Ok(stats) = stats {
                update_final_metrics_sent(&mut final_metrics_sent, terminal_confirmed, true);
                let running = !scheduler.status.terminal;
                let telemetry = watch_telemetry_from_stats(
                    &stats,
                    crate::time_util::unix_timestamp_now(),
                    running,
                );
                if !send(&tx, WatchWorkerMsg::Telemetry(telemetry.map(Box::new))) {
                    return;
                }
            } else {
                update_final_metrics_sent(&mut final_metrics_sent, terminal_confirmed, false);
            }
        }
        if !queued
            && !final_sampler_flushed
            && (forced
                || terminal_confirmed
                || last_sampler_tail.is_none_or(|at| at.elapsed() >= SAMPLER_TAIL_INTERVAL))
        {
            let batch = poll_sampler_tail_batch(
                &mut sampler_tail,
                &mut last_sent_gap_state,
                terminal_confirmed,
            );
            last_sampler_tail = Some(Instant::now());
            if terminal_confirmed {
                final_sampler_flushed = true;
            }
            if let Some(batch) = batch
                && !send(&tx, WatchWorkerMsg::SamplerTicks(batch))
            {
                return;
            }
            if shutdown.load(Ordering::Relaxed) {
                return;
            }
        }
        std::thread::sleep(WORKER_POLL_INTERVAL);
    }
}

fn poll_sampler_tail_batch(
    sampler_tail: &mut SamplerTail,
    last_sent_gap_state: &mut SamplerGapState,
    terminal_confirmed: bool,
) -> Option<SamplerTailBatch> {
    let ticks = sampler_tail.poll(terminal_confirmed);
    let gap_state = sampler_tail.gap_state();
    if !ticks.is_empty() || gap_state != *last_sent_gap_state {
        *last_sent_gap_state = gap_state.clone();
        Some(SamplerTailBatch { ticks, gap_state })
    } else {
        None
    }
}

fn update_final_metrics_sent(
    final_metrics_sent: &mut bool,
    terminal_confirmed: bool,
    read_succeeded: bool,
) {
    if read_succeeded {
        *final_metrics_sent = terminal_confirmed;
    }
}

#[cfg(test)]
mod tests {
    use super::{
        SamplerTailBatch, WatchWorker, WatchWorkerMsg, WorkerSignals, drain_worker_messages,
        poll_sampler_tail_batch, update_final_metrics_sent,
    };
    use crate::watch_ui::sampler::{SamplerGapState, SamplerTail};
    use crate::watch_ui::telemetry::TelemetryTickSample;
    use std::sync::mpsc;

    #[test]
    fn drain_worker_messages_concatenates_sampler_tick_batches_and_keeps_latest_gap_state() {
        let mut g1 = SamplerGapState::default();
        g1.interval_seconds = 5;
        let mut g2 = SamplerGapState::default();
        g2.interval_seconds = 10;
        let t1 = TelemetryTickSample {
            at: Some(1_000),
            gpu_util_pct: Some(40.0),
            ..TelemetryTickSample::default()
        };
        let t2 = TelemetryTickSample {
            at: Some(1_005),
            gpu_util_pct: Some(80.0),
            ..TelemetryTickSample::default()
        };
        let drained = drain_worker_messages([
            WatchWorkerMsg::SamplerTicks(SamplerTailBatch {
                ticks: vec![t1.clone()],
                gap_state: g1,
            }),
            WatchWorkerMsg::SamplerTicks(SamplerTailBatch {
                ticks: vec![t2.clone()],
                gap_state: g2.clone(),
            }),
        ]);
        assert_eq!(drained.sampler_ticks, vec![t1, t2]);
        assert_eq!(drained.sampler_gap_state, Some(g2));
    }

    #[test]
    fn worker_streams_sampler_ticks_without_ui_thread_disk_io() {
        use super::{WorkerConfig, run_watch_worker};
        use crate::job::measurements::{StatsOptions, metrics_dir_for_record};
        use crate::job::observations::{SchedulerOptions, SchedulerStatus};
        use crate::job::repository::{
            SchedulerSource, SubmissionBackend, SubmissionKind, SubmissionRecord,
        };
        use crate::watch_ui::preferences::RefreshCadence;
        use std::collections::BTreeMap;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();
        let record = SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Local,
            kind: SubmissionKind::Main,
            job_id: "local-worker-stream".to_string(),
            submitted_at: 1_765_100_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: Some(root.join("runtime")),
            batch_log: root.join("batch.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        let metrics_dir = metrics_dir_for_record(&record);
        std::fs::create_dir_all(&metrics_dir).expect("metrics dir");
        std::fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"55\",\"memory_used_mib\":\"1024\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"150.0\",\"power_limit_w\":\"400.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T09:33:25Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"75\",\"memory_used_mib\":\"2048\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"220.0\",\"power_limit_w\":\"400.0\"}\n"
            ),
        )
        .expect("write gpu.jsonl");
        let (tx, rx) = mpsc::channel();
        let shutdown = Arc::new(AtomicBool::new(false));
        let signals = WorkerSignals {
            shutdown: Arc::clone(&shutdown),
            refresh: Arc::new(AtomicBool::new(false)),
            paused: Arc::new(AtomicBool::new(false)),
        };
        let config = WorkerConfig {
            record,
            stats_options: StatsOptions {
                scheduler: SchedulerOptions::default(),
                ..StatsOptions::default()
            },
            cadence: RefreshCadence::from_prefs(&crate::watch_ui::preferences::WatchPrefs {
                data_refresh: Some(Duration::from_secs(60)),
                ..crate::watch_ui::preferences::WatchPrefs::default()
            }),
            metrics_refresh: Duration::from_secs(60),
            initial_scheduler: SchedulerStatus {
                state: "RUNNING".to_string(),
                source: SchedulerSource::LocalOnly,
                terminal: false,
                failed: false,
                detail: None,
            },
            initial_queue: None,
        };
        let handle = std::thread::spawn(move || run_watch_worker(config, tx, signals));
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut streamed_ticks = Vec::new();
        while Instant::now() < deadline {
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(WatchWorkerMsg::SamplerTicks(batch)) => {
                    streamed_ticks.extend(batch.ticks);
                    if !streamed_ticks.is_empty() {
                        break;
                    }
                }
                Ok(_) => {}
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        shutdown.store(true, Ordering::SeqCst);
        handle.join().expect("worker exits");
        assert!(
            !streamed_ticks.is_empty(),
            "worker must stream sampler ticks over WatchWorkerMsg::SamplerTicks"
        );
        assert_eq!(streamed_ticks[0].gpu_util_pct, Some(55.0));
    }

    #[test]
    fn poll_sampler_tail_batch_emits_gap_state_reset_across_requeue_without_ticks() {
        use crate::job::repository::{SubmissionBackend, SubmissionKind, SubmissionRecord};
        use std::collections::BTreeMap;

        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();
        let runtime_root = root.join("runtime");
        let record = SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "90042".to_string(),
            submitted_at: 1_765_100_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: Some(runtime_root.clone()),
            batch_log: root.join("batch.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        let job_root = runtime_root.join("90042");
        let attempt0_metrics = job_root.join("attempts/0/metrics");
        std::fs::create_dir_all(&attempt0_metrics).expect("attempt 0 metrics");
        std::fs::write(
            attempt0_metrics.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"55\",\"memory_used_mib\":\"1024\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"150.0\",\"power_limit_w\":\"400.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T09:33:25Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"75\",\"memory_used_mib\":\"2048\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"220.0\",\"power_limit_w\":\"400.0\"}\n"
            ),
        )
        .expect("write attempt 0 gpu.jsonl");

        let mut sampler_tail = SamplerTail::new(record);
        let mut last_sent_gap_state = sampler_tail.gap_state();
        let probe_now = 1_765_100_060;

        let first = poll_sampler_tail_batch(&mut sampler_tail, &mut last_sent_gap_state, false)
            .expect("attempt 0 emits ticks and records node last_seen");
        assert_eq!(first.ticks.len(), 1);
        assert!(
            first
                .gap_state
                .max_per_node_gap_seconds(true, Some(probe_now))
                > 0,
            "attempt 0 should record node last_seen timestamp"
        );
        assert!(
            poll_sampler_tail_batch(&mut sampler_tail, &mut last_sent_gap_state, false).is_none(),
            "unchanged state with no new ticks must not emit empty batches"
        );

        // Requeue transitions to attempt 1 before attempt 1 has emitted any ticks.
        std::fs::create_dir_all(job_root.join("attempts/1/metrics")).expect("attempt 1 metrics");
        let requeue = poll_sampler_tail_batch(&mut sampler_tail, &mut last_sent_gap_state, false)
            .expect("requeue reset must emit updated gap_state even with zero ticks");
        assert!(requeue.ticks.is_empty());
        assert_eq!(
            requeue
                .gap_state
                .max_per_node_gap_seconds(true, Some(probe_now)),
            0,
            "reset gap_state must clear attempt 0 last_seen timestamps"
        );
        assert!(
            poll_sampler_tail_batch(&mut sampler_tail, &mut last_sent_gap_state, false).is_none(),
            "subsequent empty polls on attempt 1 must not re-send identical gap_state"
        );
    }

    #[test]
    fn final_metrics_sent_waits_for_successful_read_so_transient_errors_retry() {
        let mut final_metrics_sent = false;
        // Transient error after terminal confirmation must NOT lock out retries.
        update_final_metrics_sent(&mut final_metrics_sent, true, false);
        assert!(!final_metrics_sent);
        // Successful non-terminal read keeps polling.
        update_final_metrics_sent(&mut final_metrics_sent, false, true);
        assert!(!final_metrics_sent);
        // Successful terminal read marks final metrics sent.
        update_final_metrics_sent(&mut final_metrics_sent, true, true);
        assert!(final_metrics_sent);
    }

    #[test]
    fn idle_worker_and_disconnected_worker_have_distinct_outcomes() {
        let (sender, receiver) = mpsc::channel();
        let worker = WatchWorker {
            signals: WorkerSignals::default(),
            receiver,
            handle: None,
        };
        let initial = worker.drain().expect("connected but idle");
        assert!(initial.snapshot.is_none() && initial.telemetry.is_none());
        drop(sender);
        let error = worker
            .drain()
            .err()
            .expect("a dropped live worker is fatal");
        assert!(
            error
                .to_string()
                .contains("watch probe worker stopped unexpectedly")
        );
    }
}
