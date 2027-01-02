//! Worker snapshot absorption, sampler tick ingestion, replay sync, and findings.

use super::{
    DECLARED_IDLE_REFRESH_INTERVAL, LIVE_FINDINGS_INTERVAL, NEWLY_READY_DURATION, WatchSession,
    order_services_topologically,
};
use crate::insight::files::{
    JobFilesInventory, build_job_files_inventory, build_job_files_inventory_with,
};
use crate::insight::patterns::PatternSeverity;
use crate::insight::run_telemetry::declared_idle_gpu_intervals;
use crate::job::observations::PsSnapshot;
use crate::job::repository::{SchedulerSource, SubmissionBackend};
use crate::watch_ui::jobs::ListedJobState;
use crate::watch_ui::liveness::LivenessBadge;
use crate::watch_ui::logs::AllLogs;
use crate::watch_ui::replay::ArchiveReplayState;
use crate::watch_ui::sampler::SamplerGapState;
use crate::watch_ui::selection::first_failed_service_name;
use crate::watch_ui::services::{newly_ready, service_is_live_ready};
use crate::watch_ui::telemetry::{
    FinishedRun, LiveRunStats, TelemetryTickSample, finished_run_history, live_chart_origin,
    live_pattern_findings, push_recent_sample, push_telemetry_sample,
};
use crate::watch_ui::worker::{DrainedWorker, ProbeEvent};
use std::time::{Duration, Instant};

impl<'r> WatchSession<'r> {
    /// Builds the files drawer contents. Runs once per `F` press: digests and
    /// sizes need disk reads, so the frame never recomputes them.
    pub(super) fn load_files_inventory(&self) -> JobFilesInventory {
        match self
            .replay
            .archive_root
            .as_deref()
            .filter(|_| self.archive_mode)
        {
            Some(root) => {
                let label = root.display().to_string();
                build_job_files_inventory(self.record, Some(root), Some(&label))
            }
            None => {
                let job_id = self.record.job_id.clone();
                let hints = &self.hint_context;
                build_job_files_inventory_with(self.record, None, None, &|subcommand, extra| {
                    hints.format_command(subcommand, Some(&job_id), extra)
                })
            }
        }
    }

    fn apply_snapshot(&mut self, mut snapshot: PsSnapshot) {
        let name = self.anchor_name();
        order_services_topologically(&mut snapshot.services, self.service_graph.as_ref());
        self.snapshot = snapshot;
        // The watched job's strip glyph follows the live scheduler state.
        if let Some(index) = self.current_job_index() {
            self.jobs.jobs[index].state = ListedJobState::classify(
                &self.snapshot.scheduler.state,
                self.snapshot.scheduler.failed,
            );
        }
        let fallback = self.selected_index;
        self.select_service(name.as_deref(), fallback);
        if self
            .logs
            .all
            .as_ref()
            .is_some_and(|all| !all.tracks(&self.snapshot.services))
        {
            self.logs.all = Some(AllLogs::build(
                &self.snapshot.services,
                self.seed_lines,
                &self.style,
            ));
            self.reset_log_view();
        }
    }

    /// Applies everything the worker produced; returns whether to repaint.
    pub(in crate::watch_ui) fn apply_worker(
        &mut self,
        drained: DrainedWorker,
        now: Instant,
    ) -> bool {
        let mut changed = false;
        for event in drained.probes {
            self.notices.liveness.record(event, now);
            changed = true;
        }
        let local = self.record.backend == SubmissionBackend::Local;
        if let Some(result) = drained.snapshot {
            changed = true;
            match result {
                Ok(snapshot) => {
                    let ready = newly_ready(&self.snapshot.services, &snapshot.services);
                    self.notices
                        .newly_ready_expiries
                        .retain(|(name, deadline)| {
                            now < *deadline
                                && snapshot.services.iter().any(|service| {
                                    service.service_name == *name && service_is_live_ready(service)
                                })
                        });
                    for name in ready {
                        let deadline = now + NEWLY_READY_DURATION;
                        if let Some(entry) = self
                            .notices
                            .newly_ready_expiries
                            .iter_mut()
                            .find(|(existing, _)| *existing == name)
                        {
                            entry.1 = deadline;
                        } else {
                            self.notices.newly_ready_expiries.push((name, deadline));
                        }
                    }
                    self.notices.newly_ready = self
                        .notices
                        .newly_ready_expiries
                        .iter()
                        .map(|(name, _)| name.clone())
                        .collect();
                    self.apply_snapshot(*snapshot);
                    self.notices.status_error = None;
                    self.notices.status_ok_at = now;
                    if local {
                        self.notices
                            .liveness
                            .record(ProbeEvent::Finished { error: None }, now);
                    }
                }
                Err(error) => {
                    if local {
                        self.notices.liveness.record(
                            ProbeEvent::Finished {
                                error: Some(error.clone()),
                            },
                            now,
                        );
                    }
                    self.notices.status_error = Some(error);
                }
            }
        }
        if let Some(Some(boxed)) = drained.telemetry {
            let mut telemetry = *boxed;
            // Preserve a latched one-shot terminal summary across subsequent ticks.
            if let Some(existing_summary) = self
                .telemetry
                .current
                .as_ref()
                .and_then(|t| t.terminal_summary.clone())
                && telemetry.terminal_summary.is_none()
            {
                telemetry.terminal_summary = Some(existing_summary);
            }
            // Without sampler files (an `sstat`-only job), the refreshes are
            // the only history there is.
            if !self.telemetry.tail_has_data && self.telemetry.finished_run.is_none() {
                let tick = telemetry.to_tick_sample();
                self.telemetry.live_run_stats.push(&tick);
                self.telemetry.live_run_stats.refresh();
                push_telemetry_sample(&mut self.telemetry.history, tick);
                self.telemetry.live_findings_stale = true;
            }
            let incoming = Some(telemetry);
            if self.telemetry.current != incoming {
                self.telemetry.current = incoming;
                changed = true;
            }
        }
        if !drained.sampler_ticks.is_empty() || drained.sampler_gap_state.is_some() {
            changed |= self.apply_sampler_ticks(drained.sampler_ticks, drained.sampler_gap_state);
        }
        changed
    }

    pub(in crate::watch_ui) fn advance_replay(&mut self, dt: Duration) -> bool {
        if !self.replay.active {
            return false;
        }
        let changed = self
            .replay
            .controller
            .as_mut()
            .is_some_and(|state| state.advance(dt));
        if changed {
            self.sync_replay_projection();
        }
        changed
    }

    pub(super) fn sync_replay_projection(&mut self) {
        if let Some(state) = self.replay.controller.as_mut() {
            state.sync_cache();
            let tel = state.materialize_telemetry(self.replay.base_telemetry.as_ref());
            let snapshot = state.materialize_snapshot(&self.replay.base_snapshot);
            let cursor = state.cursor_unix();
            self.telemetry.current = tel;
            self.replay.archive_time = Some(cursor);
            self.snapshot = snapshot;
            if let Some(index) = self.current_job_index() {
                self.jobs.jobs[index].state = ListedJobState::classify(
                    &self.snapshot.scheduler.state,
                    self.snapshot.scheduler.failed,
                );
            }
            let anchor = self.anchor_name();
            let fallback = self.selected_index;
            self.select_service(anchor.as_deref(), fallback);
        }
    }

    /// Returns `(t0_unix, t_end_unix)` of the replay timeline, when available.
    #[must_use]
    pub(in crate::watch_ui) fn replay_bounds(&self) -> Option<(u64, u64)> {
        self.replay
            .controller
            .as_ref()
            .map(ArchiveReplayState::bounds)
    }

    /// Keyframe timestamps across the archived run for deterministic `.cast` export.
    #[must_use]
    pub(in crate::watch_ui) fn replay_keyframe_timestamps(&self, max_frames: usize) -> Vec<u64> {
        self.replay
            .controller
            .as_ref()
            .map(|r| r.keyframe_timestamps(max_frames))
            .unwrap_or_default()
    }

    /// Seeks the archive replay state directly to `ts_unix` for headless `.cast` export.
    pub(in crate::watch_ui) fn seek_replay_to_unix(&mut self, ts_unix: u64, speed: f64) {
        if let Some(state) = self.replay.controller.as_mut() {
            self.replay.active = true;
            state.seek_to_unix(ts_unix, speed);
            self.sync_replay_projection();
        }
    }

    /// Restores the full finished-run summary projection for the closing `.cast` frame.
    pub(in crate::watch_ui) fn finish_replay_to_final_summary(&mut self) {
        self.replay.active = false;
        self.snapshot = self.replay.base_snapshot.clone();
        if let Some(index) = self.current_job_index() {
            self.jobs.jobs[index].state = ListedJobState::classify(
                &self.snapshot.scheduler.state,
                self.snapshot.scheduler.failed,
            );
        }
        let anchor = self.anchor_name();
        let fallback = self.selected_index;
        self.select_service(anchor.as_deref(), fallback);
        if let Some(run) = self.telemetry.finished_run.as_ref() {
            let (hist, rec) = finished_run_history(run);
            self.telemetry.history = hist;
            self.telemetry.recent = rec;
            self.replay.archive_time = Some(run.t_end_unix);
        } else if let Some(replay) = self.replay.controller.as_ref() {
            self.replay.archive_time = Some(replay.bounds().1);
        }
        self.telemetry.current = self.replay.base_telemetry.clone();
    }

    pub(in crate::watch_ui) fn badge(&self, now: Instant) -> LivenessBadge {
        let label = match self.record.backend {
            SubmissionBackend::Local => "state",
            SubmissionBackend::Slurm => match self.snapshot.scheduler.source {
                SchedulerSource::Sacct => "sacct",
                _ => "squeue",
            },
        };
        self.notices.liveness.badge(label, now)
    }

    /// Absorbs complete sampler ticks streamed from the background worker into
    /// the whole-run history and recent window; returns whether any arrived.
    pub(in crate::watch_ui) fn apply_sampler_ticks(
        &mut self,
        ticks: Vec<TelemetryTickSample>,
        gap_state: Option<SamplerGapState>,
    ) -> bool {
        if self.telemetry.finished_run.is_some() {
            return false;
        }
        let mut gap_changed = false;
        if let Some(gap_state) = gap_state {
            gap_changed = self.telemetry.sampler_gap_state != gap_state;
            self.telemetry.sampler_gap_state = gap_state;
        }
        if ticks.is_empty() {
            return gap_changed;
        }
        if !self.telemetry.tail_has_data {
            // Refresh-built buckets carry no per-device readings; the
            // sampler's own ticks replace them.
            self.telemetry.history.clear();
            self.telemetry.live_run_stats = LiveRunStats::default();
            self.telemetry.tail_has_data = true;
        }
        for tick in ticks {
            self.telemetry.live_run_stats.push(&tick);
            push_telemetry_sample(&mut self.telemetry.history, tick.clone());
            push_recent_sample(&mut self.telemetry.recent, tick);
        }
        self.telemetry.live_run_stats.refresh();
        self.telemetry.live_findings_stale = true;
        true
    }

    /// Recomputes the live pattern findings when the history grew, at most
    /// every [`LIVE_FINDINGS_INTERVAL`]; returns whether they changed.
    pub(in crate::watch_ui) fn refresh_live_findings(&mut self, now: Instant) -> bool {
        if self.archive_mode
            || self.telemetry.finished_run.is_some()
            || !self.telemetry.live_findings_stale
            || self
                .telemetry
                .live_findings_at
                .is_some_and(|at| now.saturating_duration_since(at) < LIVE_FINDINGS_INTERVAL)
        {
            return false;
        }
        let unix_now = crate::time_util::unix_timestamp_now();
        if self
            .telemetry
            .declared_idle_at
            .is_none_or(|at| now.saturating_duration_since(at) >= DECLARED_IDLE_REFRESH_INTERVAL)
        {
            self.telemetry.declared_idle = declared_idle_gpu_intervals(self.record, unix_now);
            self.telemetry.declared_idle_at = Some(now);
        }
        let origin = live_chart_origin(&self.snapshot, &self.telemetry.history);
        let fallback = self
            .telemetry
            .current
            .as_ref()
            .and_then(|t| t.interval_seconds);
        let findings = live_pattern_findings(
            &self.telemetry.history,
            fallback,
            origin,
            &self.telemetry.declared_idle,
        );
        self.telemetry.live_findings_stale = false;
        self.telemetry.live_findings_at = Some(now);
        if findings != self.telemetry.live_findings {
            self.telemetry.live_findings = findings;
            return true;
        }
        false
    }

    /// Takes the finished run from the shared derivation (once): its chart
    /// series replace the live history and further live ticks are ignored.
    pub(in crate::watch_ui) fn adopt_finished_run(&mut self, run: FinishedRun) {
        (self.telemetry.history, self.telemetry.recent) = finished_run_history(&run);
        self.telemetry.sampler_gap_state = SamplerGapState::default();
        self.telemetry.live_findings.clear();
        self.telemetry.finished_run = Some(run);
    }

    /// Returns a brief one-line alert string when a service fails or a critical
    /// live telemetry pattern triggers, suitable for terminal notifications.
    pub(in crate::watch_ui) fn notification_alert(&self) -> Option<String> {
        if let Some(failed) = first_failed_service_name(&self.snapshot.services) {
            return Some(format!("service {failed} failed"));
        }
        self.telemetry
            .live_findings
            .iter()
            .find(|finding| finding.severity == PatternSeverity::Critical)
            .map(|finding| format!("{}: {}", finding.title, finding.short_summary))
    }

    /// Replayed measurements and walltime stay at the same recorded instant.
    pub(in crate::watch_ui) fn observation_time(&self) -> u64 {
        self.replay
            .archive_time
            .unwrap_or_else(crate::time_util::unix_timestamp_now)
    }

    /// Recorded archive timestamp, if any (never falls back to wall clock).
    pub(in crate::watch_ui) fn archive_time(&self) -> Option<u64> {
        self.replay.archive_time
    }
}
