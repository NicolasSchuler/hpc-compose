//! DVR-style playback scrubber for offline archive replay in `watch --archive-root --replay`.
//!
//! Pure state machine: takes a completed run's recorded ticks and elapsed
//! bounds, tracks a playback cursor (`cursor_unix`), play/pause state, and
//! playback speed (`1x`–`60x`), and produces sliced tick histories plus a
//! header progress badge without mutating any archive files or spawning
//! background threads.

use super::telemetry::{
    LiveRunStats, TelemetryTickSample, WatchTelemetry, push_recent_sample_deque,
    push_telemetry_sample,
};
use crate::job::measurements::{
    LivePhaseOverlayItem, LivePhaseStrip, LivePhaseStripItem, LivePhaseStripItemState,
};
use crate::job::observations::{JobEvent, JobState, PsServiceRow, PsSnapshot};
use crate::spec::PhaseSpec;
use crate::time_util::format_duration_human;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

const DEFAULT_PHASE_TRACK: &str = "main";

/// Allowed DVR playback speeds (`+`/`-` steps through this table).
pub(super) const REPLAY_SPEEDS: &[f64] = &[1.0, 2.0, 5.0, 10.0, 30.0, 60.0];
/// Default speed index (`10x`) when `watch --archive-root --replay` starts.
const DEFAULT_SPEED_INDEX: usize = 3;

/// Compact snapshot of replay playback state rendered in the header & footer.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ReplayBadge {
    pub(super) playing: bool,
    pub(super) speed: f64,
    pub(super) elapsed_seconds: u64,
    pub(super) total_seconds: u64,
    pub(super) cursor_index: usize,
    pub(super) total_ticks: usize,
}

impl ReplayBadge {
    /// Formats `00:45 / 01:33 · 10x` (or ASCII `00:45 / 01:33 - 10x`) for the watch header badge.
    #[must_use]
    pub(super) fn summary_text(&self, dot: &str) -> String {
        let elapsed = format_duration_human(self.elapsed_seconds);
        let total = format_duration_human(self.total_seconds);
        let speed = if (self.speed - self.speed.round()).abs() < 1e-6 {
            format!("{}x", self.speed.round() as u64)
        } else if self.speed < 1.0 {
            let s = format!("{:.2}", self.speed);
            format!("{}x", s.trim_end_matches('0').trim_end_matches('.'))
        } else {
            format!("{:.1}x", self.speed)
        };
        format!("{elapsed}/{total} {dot} {speed}")
    }
}

/// Incremental materialization state cached across forward DVR replay steps
/// (`PERF-11`), avoiding O(ticks) history rebuilds on every playback frame.
#[derive(Debug, Clone, Default)]
struct ReplayMaterializeCache {
    materialized_count: usize,
    history: Vec<TelemetryTickSample>,
    recent: VecDeque<TelemetryTickSample>,
    stats: LiveRunStats,
    #[cfg(test)]
    rebuilds: usize,
}

/// Interactive DVR playback controller over an archived run's recorded ticks
/// and supervisor lifecycle events (`events.jsonl`).
#[derive(Debug, Clone)]
pub(super) struct ArchiveReplayState {
    full_ticks: Vec<TelemetryTickSample>,
    ticks_sorted: bool,
    events: Vec<JobEvent>,
    declared_phases: Vec<PhaseSpec>,
    t0_unix: u64,
    t_end_unix: u64,
    cursor_unix: f64,
    playing: bool,
    speed_index: usize,
    speed_override: Option<f64>,
    cache: RefCell<ReplayMaterializeCache>,
}

impl ArchiveReplayState {
    /// Initializes replay state from a run's recorded ticks, lifecycle events,
    /// declared phases, and bounds. When `autoplay` is `true` (`--replay`),
    /// starts at `t0_unix` playing at `10x`.
    #[must_use]
    pub(super) fn new(
        full_ticks: Vec<TelemetryTickSample>,
        events: Vec<JobEvent>,
        declared_phases: Vec<PhaseSpec>,
        t0_unix: u64,
        t_end_unix: u64,
        autoplay: bool,
    ) -> Self {
        let end = t_end_unix.max(t0_unix);
        let cursor_unix = if autoplay { t0_unix as f64 } else { end as f64 };
        let ticks_sorted = full_ticks
            .windows(2)
            .all(|w| w[0].at.unwrap_or(t0_unix) <= w[1].at.unwrap_or(t0_unix));
        Self {
            full_ticks,
            ticks_sorted,
            events,
            declared_phases,
            t0_unix,
            t_end_unix: end,
            cursor_unix,
            playing: autoplay && end > t0_unix,
            speed_index: DEFAULT_SPEED_INDEX,
            speed_override: None,
            cache: RefCell::new(ReplayMaterializeCache::default()),
        }
    }

    #[cfg(test)]
    #[must_use]
    pub(super) fn is_playing(&self) -> bool {
        self.playing
    }

    #[must_use]
    pub(super) fn speed(&self) -> f64 {
        self.speed_override
            .unwrap_or(REPLAY_SPEEDS[self.speed_index])
    }

    #[must_use]
    pub(super) fn bounds(&self) -> (u64, u64) {
        (self.t0_unix, self.t_end_unix)
    }

    /// Moves the playback cursor directly to `ts_unix` (used by deterministic `.cast` export).
    pub(super) fn seek_to_unix(&mut self, ts_unix: u64, speed: f64) {
        self.cursor_unix = ts_unix.clamp(self.t0_unix, self.t_end_unix) as f64;
        self.playing = true;
        self.speed_override = Some(speed);
    }

    /// Returns deterministically ordered keyframe timestamps across `[t0_unix, t_end_unix]`,
    /// merging telemetry ticks and lifecycle event transitions, evenly downsampled to
    /// at most `max_frames` while always retaining start and end.
    #[must_use]
    pub(super) fn keyframe_timestamps(&self, max_frames: usize) -> Vec<u64> {
        let max_frames = max_frames.max(2);
        let mut raw: Vec<u64> = Vec::with_capacity(self.full_ticks.len() + self.events.len() + 2);
        raw.push(self.t0_unix);
        for tick in &self.full_ticks {
            if let Some(ts) = tick.at {
                raw.push(ts.clamp(self.t0_unix, self.t_end_unix));
            }
        }
        for ev in &self.events {
            raw.push(ev.ts_unix.clamp(self.t0_unix, self.t_end_unix));
        }
        raw.push(self.t_end_unix);
        raw.sort_unstable();
        raw.dedup();
        if raw.len() <= max_frames {
            return raw;
        }
        let mut sampled = Vec::with_capacity(max_frames);
        let last_idx = raw.len() - 1;
        for step in 0..max_frames {
            let idx = (step * last_idx) / (max_frames - 1);
            let ts = raw[idx];
            if sampled.last().copied() != Some(ts) {
                sampled.push(ts);
            }
        }
        if sampled.last().copied() != Some(self.t_end_unix) {
            sampled.push(self.t_end_unix);
        }
        sampled
    }

    #[must_use]
    pub(super) fn cursor_unix(&self) -> u64 {
        (self.cursor_unix.floor() as u64).clamp(self.t0_unix, self.t_end_unix)
    }

    /// Toggles play/pause; restarting from `t0` if currently parked at the end.
    pub(super) fn toggle_play(&mut self) -> bool {
        if self.playing {
            self.playing = false;
        } else {
            if self.cursor_unix >= self.t_end_unix as f64 && self.t_end_unix > self.t0_unix {
                self.cursor_unix = self.t0_unix as f64;
            }
            self.playing = self.t_end_unix > self.t0_unix;
        }
        self.playing
    }

    /// Steps playback speed up (`delta > 0`) or down (`delta < 0`).
    pub(super) fn adjust_speed(&mut self, delta: isize) -> f64 {
        let next = (self.speed_index as isize + delta)
            .clamp(0, (REPLAY_SPEEDS.len().saturating_sub(1)) as isize) as usize;
        self.speed_index = next;
        self.speed_override = None;
        self.speed()
    }

    /// Advances playback by wall-clock `dt` scaled by `speed()`; returns `true`
    /// when the integer cursor timestamp or visible tick count changed.
    pub(super) fn advance(&mut self, dt: Duration) -> bool {
        if !self.playing {
            return false;
        }
        let prev_sec = self.cursor_unix();
        let prev_idx = self.visible_tick_count();
        self.cursor_unix =
            (self.cursor_unix + dt.as_secs_f64() * self.speed()).min(self.t_end_unix as f64);
        if self.cursor_unix >= self.t_end_unix as f64 {
            self.playing = false;
        }
        self.cursor_unix() != prev_sec || self.visible_tick_count() != prev_idx || !self.playing
    }

    /// Scrubs backward (`delta < 0`) or forward (`delta > 0`) by recorded tick
    /// steps (or event timestamps / 5s increments when no ticks exist), pausing
    /// playback cleanly.
    pub(super) fn step(&mut self, delta: isize) -> bool {
        self.playing = false;
        let prev = self.cursor_unix();
        if self.full_ticks.is_empty() {
            if !self.events.is_empty() {
                let mut stamps: Vec<u64> = self
                    .events
                    .iter()
                    .map(|e| e.ts_unix.clamp(self.t0_unix, self.t_end_unix))
                    .collect();
                stamps.push(self.t0_unix);
                stamps.push(self.t_end_unix);
                stamps.sort_unstable();
                stamps.dedup();
                let pos = stamps.partition_point(|&ts| ts <= prev).saturating_sub(1);
                let target = (pos as isize + delta).clamp(0, (stamps.len() - 1) as isize) as usize;
                self.cursor_unix = stamps[target] as f64;
                return self.cursor_unix() != prev;
            }
            let step_s = (delta * 5) as f64;
            self.cursor_unix =
                (self.cursor_unix + step_s).clamp(self.t0_unix as f64, self.t_end_unix as f64);
            return self.cursor_unix() != prev;
        }
        if delta == 0 {
            return false;
        }
        let cur_count = self.visible_tick_count();
        let last_tick_ts = self
            .full_ticks
            .last()
            .and_then(|tick| tick.newest_at().or(tick.at))
            .unwrap_or(self.t0_unix)
            .clamp(self.t0_unix, self.t_end_unix);
        if delta > 0 {
            if cur_count >= self.full_ticks.len() {
                if prev < self.t_end_unix {
                    self.cursor_unix = self.t_end_unix as f64;
                    return true;
                }
                return false;
            }
            let desired = cur_count as isize + delta;
            if desired > self.full_ticks.len() as isize && self.t_end_unix > last_tick_ts {
                self.cursor_unix = self.t_end_unix as f64;
                return self.cursor_unix() != prev || self.visible_tick_count() != cur_count;
            }
            let target_count = desired.clamp(1, self.full_ticks.len() as isize) as usize;
            let tick = &self.full_ticks[target_count - 1];
            let target_ts = tick
                .newest_at()
                .or(tick.at)
                .unwrap_or(self.t0_unix)
                .clamp(self.t0_unix, self.t_end_unix)
                .max(prev);
            self.cursor_unix = target_ts as f64;
            return self.cursor_unix() != prev || self.visible_tick_count() != cur_count;
        }
        if cur_count == 0 {
            self.cursor_unix = self.t0_unix as f64;
            return self.cursor_unix() != prev;
        }
        let base_count = if cur_count == self.full_ticks.len() && prev > last_tick_ts {
            self.full_ticks.len() as isize + 1
        } else {
            cur_count as isize
        };
        let target_count = (base_count + delta).clamp(1, self.full_ticks.len() as isize) as usize;
        let tick = &self.full_ticks[target_count - 1];
        let target_ts = tick
            .newest_at()
            .or(tick.at)
            .unwrap_or(self.t0_unix)
            .clamp(self.t0_unix, self.t_end_unix);
        self.cursor_unix = target_ts as f64;
        self.cursor_unix() != prev || self.visible_tick_count() != cur_count
    }

    #[must_use]
    pub(super) fn visible_tick_count(&self) -> usize {
        let cutoff = self.cursor_unix();
        if self.ticks_sorted {
            self.full_ticks
                .partition_point(|tick| tick.at.unwrap_or(self.t0_unix) <= cutoff)
        } else {
            self.full_ticks
                .iter()
                .take_while(|tick| tick.at.unwrap_or(self.t0_unix) <= cutoff)
                .count()
        }
    }

    /// Builds sliced `(history, recent, live_stats, latest_telemetry_override)`
    /// as of the current playback cursor, extending cached state incrementally
    /// on forward playback and rebuilding from tick 0 only on backward seeks
    /// (`PERF-11`).
    #[must_use]
    pub(super) fn materialize(
        &self,
        base_telemetry: Option<&WatchTelemetry>,
    ) -> (
        Vec<TelemetryTickSample>,
        Vec<TelemetryTickSample>,
        LiveRunStats,
        Option<WatchTelemetry>,
    ) {
        let cutoff = self.cursor_unix();
        let count = self.visible_tick_count();
        let (history, recent, stats) = {
            let mut cache = self.cache.borrow_mut();
            if count < cache.materialized_count {
                cache.history.clear();
                cache.recent.clear();
                cache.stats = LiveRunStats::default();
                cache.materialized_count = 0;
                #[cfg(test)]
                {
                    cache.rebuilds += 1;
                }
            }
            if count > cache.materialized_count {
                let start = cache.materialized_count;
                for tick in &self.full_ticks[start..count] {
                    cache.stats.push(tick);
                    push_telemetry_sample(&mut cache.history, tick.clone());
                    push_recent_sample_deque(&mut cache.recent, tick.clone());
                }
                cache.materialized_count = count;
                cache.stats.refresh();
            } else if count == 0 {
                cache.stats.refresh();
            }
            let recent_vec: Vec<TelemetryTickSample> = cache.recent.iter().cloned().collect();
            (cache.history.clone(), recent_vec, cache.stats.clone())
        };
        let latest_tick = count
            .checked_sub(1)
            .and_then(|idx| self.full_ticks.get(idx));
        let at_end = cutoff >= self.t_end_unix;
        let telemetry = base_telemetry.cloned().map(|mut tel| {
            tel.terminal_summary = None;
            if !at_end {
                // Suppress future/final-run coverage warnings and final peak
                // RSS so early replay frames reflect only state observed at `cutoff`.
                tel.warnings.clear();
                tel.watchdog_summary = None;
                tel.max_rss_bytes = None;
            }
            if let Some(tick) = latest_tick {
                let tick_partial = tick.is_partial();
                for cov in &mut tel.collector_coverages {
                    cov.coverage.degraded = tick_partial;
                    cov.coverage.currently_degraded = Some(tick_partial);
                    if !tick_partial {
                        cov.coverage.observed_nodes = cov.coverage.expected_nodes.max(1);
                    }
                }
                tel.fleet_gpu_util_pct = tick.gpu_util_pct;
                tel.cpu_util_pct = tick.cpu_util_pct;
                tel.sampled_at = tick.newest_at().or(tick.at);
                tel.sample_age_seconds = tel.sampled_at.map(|ts| cutoff.saturating_sub(ts));
                if !tick.gpu_nodes.is_empty() {
                    tel.gpu_nodes = tick.gpu_nodes.clone();
                } else if tel.gpu_nodes.len() > 1 {
                    // Without per-node tick breakdowns on a multi-node run,
                    // replace the final-tick per-node list with a single
                    // fleet-aggregate entry so node[1..] never stay frozen at t_end.
                    let mut aggregate = super::telemetry::aggregate_gpu_nodes(&tel.gpu_nodes);
                    aggregate.node = None;
                    aggregate.avg_utilization_gpu = tick.gpu_util_pct;
                    aggregate.memory_used_mib = tick.vram_used_mib.map(|v| v.round() as u64);
                    aggregate.memory_total_mib = tick.vram_total_mib.map(|v| v.round() as u64);
                    aggregate.power_draw_w = tick.power_w;
                    aggregate.power_limit_w = tick.power_limit_w;
                    tel.gpu_nodes = vec![aggregate];
                } else if let Some(first) = tel.gpu_nodes.first_mut() {
                    first.avg_utilization_gpu = tick.gpu_util_pct;
                    first.memory_used_mib = tick.vram_used_mib.map(|v| v.round() as u64);
                    first.memory_total_mib = tick.vram_total_mib.map(|v| v.round() as u64);
                    first.power_draw_w = tick.power_w;
                    first.power_limit_w = tick.power_limit_w;
                }
            } else {
                // Before the first recorded sample, clear instantaneous
                // readings rather than leaking the final tick into frame 0.
                tel.fleet_gpu_util_pct = None;
                tel.cpu_util_pct = None;
                tel.sampled_at = None;
                tel.sample_age_seconds = None;
                tel.gpu_nodes.clear();
            }
            tel
        });
        (history, recent, stats, telemetry)
    }

    /// Reconstructs job scheduler state, per-service states/readiness/uptimes/exits,
    /// and the semantic phase strip as of the current replay cursor from `events.jsonl`.
    /// Falls back gracefully to `base_snapshot` when `events.jsonl` is empty/missing.
    #[must_use]
    pub(super) fn materialize_snapshot(&self, base_snapshot: &PsSnapshot) -> PsSnapshot {
        if self.events.is_empty() {
            return base_snapshot.clone();
        }
        let cursor = self.cursor_unix();
        let mut snapshot = base_snapshot.clone();
        snapshot.scheduler.state = "PENDING".to_string();
        snapshot.scheduler.terminal = false;
        snapshot.scheduler.failed = false;
        snapshot.scheduler.detail = None;
        snapshot.job_started_at_unix = None;

        for row in &mut snapshot.services {
            reset_service_for_replay(row);
        }

        let service_index: BTreeMap<String, usize> = snapshot
            .services
            .iter()
            .enumerate()
            .map(|(idx, row)| (row.service_name.clone(), idx))
            .collect();

        let mut current_attempt: Option<u32> = None;
        let mut stopping_trigger: Option<&'static str> = None;
        let mut saw_job_finished = false;

        for ev in self.events.iter().filter(|ev| ev.ts_unix <= cursor) {
            if ev.kind == "job.started" {
                if current_attempt.is_some_and(|prev| prev != ev.attempt) {
                    for row in &mut snapshot.services {
                        reset_service_for_replay(row);
                    }
                    stopping_trigger = None;
                }
                current_attempt = Some(ev.attempt);
                snapshot.attempt = Some(ev.attempt);
                if ev.is_resume.is_some() {
                    snapshot.is_resume = ev.is_resume;
                }
                snapshot.scheduler.state = "RUNNING".to_string();
                snapshot.scheduler.terminal = false;
                snapshot.scheduler.failed = false;
                snapshot.scheduler.detail = None;
                snapshot.job_started_at_unix = Some(ev.ts_unix);
                continue;
            }

            if !matches!(ev.kind.as_str(), "job.requeued" | "job.finished")
                && snapshot.job_started_at_unix.is_none()
            {
                current_attempt = Some(ev.attempt);
                snapshot.scheduler.state = "RUNNING".to_string();
                snapshot.scheduler.terminal = false;
                snapshot.scheduler.failed = false;
                snapshot.scheduler.detail = None;
                snapshot.job_started_at_unix = Some(ev.ts_unix);
            }

            match ev.kind.as_str() {
                "job.requeued" => {
                    snapshot.is_resume = Some(true);
                    if snapshot.job_started_at_unix.is_none() {
                        snapshot.scheduler.state = "PENDING".to_string();
                        snapshot.scheduler.terminal = false;
                        snapshot.scheduler.failed = false;
                        snapshot.scheduler.detail = Some("requeued".to_string());
                        stopping_trigger = None;
                        for row in &mut snapshot.services {
                            reset_service_for_replay(row);
                        }
                    }
                }
                "job.complete_on_triggered" => {
                    stopping_trigger = Some("complete_on triggered");
                }
                "job.graceful_stop_requested" => {
                    stopping_trigger = Some("graceful stop requested");
                }
                "job.signal_received" => {
                    stopping_trigger = Some("signal received");
                }
                "job.finished" => {
                    saw_job_finished = true;
                    stopping_trigger = None;
                    let status = ev.job_status.clone().unwrap_or_else(|| {
                        if ev.exit_code.unwrap_or(0) == 0 {
                            "COMPLETED".to_string()
                        } else {
                            "FAILED".to_string()
                        }
                    });
                    let parsed = JobState::parse(&status);
                    snapshot.scheduler.state = status;
                    snapshot.scheduler.terminal = true;
                    snapshot.scheduler.failed =
                        ev.is_failure() || (parsed.is_terminal() && !parsed.is_success());
                    snapshot.scheduler.detail = None;
                }
                "service.started" => {
                    if let Some(svc) = service_by_name_mut(
                        &mut snapshot.services,
                        &service_index,
                        ev.service.as_deref(),
                    ) {
                        svc.started_at = Some(ev.ts_unix);
                        svc.ready_at = None;
                        svc.finished_at = None;
                        svc.last_exit_code = None;
                        svc.stop_reason = None;
                        svc.completed_successfully = None;
                        svc.status = Some(
                            if svc.readiness_configured == Some(true) {
                                "starting"
                            } else {
                                "running"
                            }
                            .to_string(),
                        );
                        svc.healthy = if svc.readiness_configured == Some(true) {
                            Some(false)
                        } else {
                            None
                        };
                        if let Some(node) = &ev.node {
                            svc.nodelist = Some(node.clone());
                        }
                    }
                }
                "service.ready" => {
                    if let Some(svc) = service_by_name_mut(
                        &mut snapshot.services,
                        &service_index,
                        ev.service.as_deref(),
                    ) {
                        svc.started_at = svc.started_at.or(Some(ev.ts_unix));
                        svc.ready_at = Some(ev.ts_unix);
                        svc.healthy = Some(true);
                        if svc.finished_at.is_none() {
                            svc.status = Some("ready".to_string());
                        }
                        if let Some(node) = &ev.node {
                            svc.nodelist = Some(node.clone());
                        }
                    }
                }
                "service.readiness_failed" => {
                    if let Some(svc) = service_by_name_mut(
                        &mut snapshot.services,
                        &service_index,
                        ev.service.as_deref(),
                    ) {
                        svc.healthy = Some(false);
                        svc.status = Some("failed".to_string());
                        svc.finished_at = Some(ev.ts_unix);
                        if ev.exit_code.is_some() {
                            svc.last_exit_code = ev.exit_code;
                        }
                    }
                }
                "service.restart_requested" | "service.backoff" => {
                    if let Some(svc) = service_by_name_mut(
                        &mut snapshot.services,
                        &service_index,
                        ev.service.as_deref(),
                    ) {
                        svc.status = Some("restarting".to_string());
                        if svc.readiness_configured == Some(true) {
                            svc.healthy = Some(false);
                        }
                        if let Some(cnt) = ev.failure_restart_count {
                            svc.restart_failures_in_window = Some(cnt);
                        }
                    }
                }
                "service.restarted" => {
                    if let Some(svc) = service_by_name_mut(
                        &mut snapshot.services,
                        &service_index,
                        ev.service.as_deref(),
                    ) {
                        svc.started_at = Some(ev.ts_unix);
                        svc.ready_at = None;
                        svc.finished_at = None;
                        svc.last_exit_code = None;
                        svc.stop_reason = None;
                        svc.completed_successfully = None;
                        svc.status = Some(
                            if svc.readiness_configured == Some(true) {
                                "starting"
                            } else {
                                "running"
                            }
                            .to_string(),
                        );
                        svc.healthy = if svc.readiness_configured == Some(true) {
                            Some(false)
                        } else {
                            None
                        };
                        svc.restart_count = ev
                            .restart_count
                            .or_else(|| Some(svc.restart_count.unwrap_or(0).saturating_add(1)));
                        if let Some(cnt) = ev.failure_restart_count {
                            svc.restart_failures_in_window = Some(cnt);
                        }
                    }
                }
                "service.exited" => {
                    if let Some(svc) = service_by_name_mut(
                        &mut snapshot.services,
                        &service_index,
                        ev.service.as_deref(),
                    ) {
                        svc.finished_at = Some(ev.ts_unix);
                        svc.last_exit_code = ev.exit_code;
                        svc.stop_reason = ev.stop_reason.clone();
                        if let Some(node) = &ev.node {
                            svc.nodelist = Some(node.clone());
                        }
                        if ev.stop_reason.is_some() {
                            svc.status = Some("stopped".to_string());
                            svc.completed_successfully = Some(false);
                        } else if ev.exit_code == Some(0) {
                            svc.status = Some("exited".to_string());
                            svc.completed_successfully = Some(true);
                        } else if ev.exit_code.is_some() {
                            svc.status = Some("failed".to_string());
                            svc.completed_successfully = Some(false);
                        } else {
                            svc.status = Some("exited".to_string());
                        }
                    }
                }
                _ => {}
            }
        }

        // Runs killed externally by Slurm (e.g. OOM/TIMEOUT) may lack a
        // `job.finished` event; at the final timestamp adopt the recorded
        // terminal scheduler state so replay still ends cleanly.
        if !saw_job_finished && cursor >= self.t_end_unix && base_snapshot.scheduler.terminal {
            snapshot.scheduler = base_snapshot.scheduler.clone();
            stopping_trigger = None;
        }

        for svc in &mut snapshot.services {
            svc.duration_seconds = svc.started_at.map(|start| {
                let end = svc.finished_at.unwrap_or(cursor);
                end.saturating_sub(start)
            });
        }

        if !snapshot.scheduler.terminal
            && let Some(trigger) = stopping_trigger
        {
            let still_running: Vec<&str> = snapshot
                .services
                .iter()
                .filter(|svc| svc.started_at.is_some() && svc.finished_at.is_none())
                .map(|svc| svc.service_name.as_str())
                .collect();
            if !still_running.is_empty() {
                snapshot.scheduler.detail =
                    Some(format!("stopping {} ({trigger})", still_running.join(", ")));
            }
        }

        snapshot.phase_strip = reconstruct_phase_strip(
            &self.declared_phases,
            &self.events,
            current_attempt,
            cursor,
            snapshot.scheduler.terminal,
        );
        snapshot
    }

    #[must_use]
    pub(super) fn badge(&self) -> ReplayBadge {
        let cur = self.cursor_unix();
        ReplayBadge {
            playing: self.playing,
            speed: self.speed(),
            elapsed_seconds: cur.saturating_sub(self.t0_unix),
            total_seconds: self.t_end_unix.saturating_sub(self.t0_unix),
            cursor_index: self.visible_tick_count(),
            total_ticks: self.full_ticks.len(),
        }
    }
}

fn reset_service_for_replay(row: &mut PsServiceRow) {
    row.status = Some("unknown".to_string());
    row.healthy = None;
    row.completed_successfully = None;
    row.started_at = None;
    row.ready_at = None;
    row.finished_at = None;
    row.duration_seconds = None;
    row.last_exit_code = None;
    row.stop_reason = None;
    row.launcher_pid = None;
    row.updated_at = None;
    row.updated_age_seconds = None;
    if row.restart_count.is_some() {
        row.restart_count = Some(0);
    }
    if row.restart_failures_in_window.is_some() {
        row.restart_failures_in_window = Some(0);
    }
    if let Some(assertions) = row.assertions.as_mut() {
        assertions.status = None;
        assertions.failures.clear();
    }
}

fn service_by_name_mut<'a>(
    services: &'a mut [PsServiceRow],
    index: &BTreeMap<String, usize>,
    name: Option<&str>,
) -> Option<&'a mut PsServiceRow> {
    let idx = *index.get(name?)?;
    services.get_mut(idx)
}

#[derive(Debug, Clone)]
struct ReplayPhaseEntry {
    name: String,
    track: String,
    completed_duration_s: u64,
    iteration_count: u32,
    expect_count: Option<u32>,
    active: bool,
    active_entered_at: Option<u64>,
    overrun: bool,
    current_overrun: bool,
    expect_seconds: Option<u64>,
    warn_after_seconds: Option<u64>,
}

fn reconstruct_phase_strip(
    declared: &[PhaseSpec],
    events: &[JobEvent],
    attempt: Option<u32>,
    cursor_unix: u64,
    terminal: bool,
) -> Option<LivePhaseStrip> {
    let has_any_phase_events = events.iter().any(|ev| ev.kind.starts_with("phase."));
    if declared.is_empty() && !has_any_phase_events {
        return None;
    }

    let mut entries: Vec<ReplayPhaseEntry> = declared
        .iter()
        .map(|spec| ReplayPhaseEntry {
            name: spec.name.clone(),
            track: spec.effective_track().to_string(),
            completed_duration_s: 0,
            iteration_count: 0,
            expect_count: spec.expect_count,
            active: false,
            active_entered_at: None,
            overrun: false,
            current_overrun: false,
            expect_seconds: spec.expect_seconds(),
            warn_after_seconds: spec.warn_after_seconds(),
        })
        .collect();
    let mut index_by_name: BTreeMap<String, usize> = entries
        .iter()
        .enumerate()
        .map(|(idx, entry)| (entry.name.clone(), idx))
        .collect();

    // Seed any event-only phase names (e.g. archives without declared phases in
    // config snapshot) so upcoming phases render as Pending before entry.
    for ev in events {
        if !ev.kind.starts_with("phase.") {
            continue;
        }
        if let Some(att) = attempt
            && ev.attempt != att
        {
            continue;
        }
        let Some(phase_name) = ev.phase.as_deref() else {
            continue;
        };
        if !index_by_name.contains_key(phase_name) {
            let new_idx = entries.len();
            entries.push(ReplayPhaseEntry {
                name: phase_name.to_string(),
                track: ev
                    .track
                    .as_deref()
                    .unwrap_or(DEFAULT_PHASE_TRACK)
                    .to_string(),
                completed_duration_s: 0,
                iteration_count: 0,
                expect_count: None,
                active: false,
                active_entered_at: None,
                overrun: false,
                current_overrun: false,
                expect_seconds: None,
                warn_after_seconds: ev.warn_after_seconds,
            });
            index_by_name.insert(phase_name.to_string(), new_idx);
        }
    }

    for ev in events.iter().filter(|ev| ev.ts_unix <= cursor_unix) {
        if !ev.kind.starts_with("phase.") {
            continue;
        }
        if let Some(att) = attempt
            && ev.attempt != att
        {
            continue;
        }
        let Some(phase_name) = ev.phase.as_deref() else {
            continue;
        };
        let Some(&idx) = index_by_name.get(phase_name) else {
            continue;
        };
        let entry_track = entries[idx].track.clone();
        match ev.kind.as_str() {
            "phase.entered" => {
                for (other_idx, other) in entries.iter_mut().enumerate() {
                    if other_idx != idx && other.track == entry_track {
                        if let Some(prev_start) = other.active_entered_at.take() {
                            let dur = ev.ts_unix.saturating_sub(prev_start);
                            other.completed_duration_s =
                                other.completed_duration_s.saturating_add(dur);
                            if other.warn_after_seconds.is_some_and(|w| dur >= w) {
                                other.overrun = true;
                            }
                        }
                        other.active = false;
                        other.current_overrun = false;
                    }
                }
                let entry = &mut entries[idx];
                if let Some(prev_start) = entry.active_entered_at.take() {
                    let dur = ev.ts_unix.saturating_sub(prev_start);
                    entry.completed_duration_s = entry.completed_duration_s.saturating_add(dur);
                    if entry.warn_after_seconds.is_some_and(|w| dur >= w) {
                        entry.overrun = true;
                    }
                }
                entry.iteration_count = ev
                    .phase_iteration
                    .unwrap_or_else(|| entry.iteration_count.saturating_add(1));
                entry.active = true;
                entry.active_entered_at = Some(ev.ts_unix);
                entry.current_overrun = false;
            }
            "phase.exited" => {
                let entry = &mut entries[idx];
                if let Some(start) = entry.active_entered_at.take() {
                    let dur = ev.ts_unix.saturating_sub(start);
                    entry.completed_duration_s = entry.completed_duration_s.saturating_add(dur);
                    if entry.warn_after_seconds.is_some_and(|w| dur >= w) {
                        entry.overrun = true;
                    }
                }
                entry.active = false;
                entry.current_overrun = false;
            }
            "phase.overrun" => {
                let entry = &mut entries[idx];
                entry.overrun = true;
                if entry.active {
                    entry.current_overrun = true;
                }
            }
            _ => {}
        }
    }

    let mut main_phases = Vec::new();
    let mut active_overlays = Vec::new();
    for entry in &mut entries {
        if let Some(start) = entry.active_entered_at {
            let elapsed = cursor_unix.saturating_sub(start);
            if entry.warn_after_seconds.is_some_and(|w| elapsed >= w) {
                entry.overrun = true;
                entry.current_overrun = true;
            }
            if terminal {
                entry.completed_duration_s = entry.completed_duration_s.saturating_add(elapsed);
                entry.active = false;
                entry.active_entered_at = None;
            }
        }
        if entry.track == DEFAULT_PHASE_TRACK {
            let state = if entry.active && entry.current_overrun {
                LivePhaseStripItemState::Overrun
            } else if entry.active {
                LivePhaseStripItemState::Active
            } else if entry.iteration_count > 0 && entry.overrun {
                LivePhaseStripItemState::CompletedOverrun
            } else if entry.iteration_count > 0 {
                LivePhaseStripItemState::Completed
            } else {
                LivePhaseStripItemState::Pending
            };
            let elapsed_seconds = if entry.active {
                entry
                    .active_entered_at
                    .map(|start| cursor_unix.saturating_sub(start))
            } else if entry.iteration_count > 0 {
                Some(entry.completed_duration_s)
            } else {
                None
            };
            main_phases.push(LivePhaseStripItem {
                name: entry.name.clone(),
                state,
                iteration: entry.iteration_count,
                expected_count: entry.expect_count,
                elapsed_seconds,
                expect_seconds: entry.expect_seconds,
                warn_after_seconds: entry.warn_after_seconds,
            });
        } else if entry.active {
            let elapsed_seconds = entry
                .active_entered_at
                .map(|start| cursor_unix.saturating_sub(start))
                .unwrap_or(0);
            active_overlays.push(LivePhaseOverlayItem {
                track: entry.track.clone(),
                name: entry.name.clone(),
                elapsed_seconds,
                overrun: entry.current_overrun,
            });
        }
    }

    Some(LivePhaseStrip {
        main_phases,
        active_overlays,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_tick(ts: u64, gpu: f64, power: f64) -> TelemetryTickSample {
        TelemetryTickSample {
            at: Some(ts),
            gpu_util_pct: Some(gpu),
            power_w: Some(power),
            ..TelemetryTickSample::default()
        }
    }

    #[test]
    fn replay_state_advances_scrubs_and_cycles_speed_cleanly() {
        let ticks = vec![
            sample_tick(1000, 10.0, 50.0),
            sample_tick(1005, 55.0, 180.0),
            sample_tick(1010, 99.0, 320.0),
            sample_tick(1015, 20.0, 90.0),
        ];
        let mut replay = ArchiveReplayState::new(ticks, Vec::new(), Vec::new(), 1000, 1015, true);
        assert!(replay.is_playing());
        assert_eq!(replay.speed(), 10.0);
        assert_eq!(replay.cursor_unix(), 1000);
        assert_eq!(replay.visible_tick_count(), 1);

        // 0.6s wall-clock at 10x = +6s simulated -> ts 1006 -> 2 ticks visible.
        assert!(replay.advance(Duration::from_millis(600)));
        assert_eq!(replay.cursor_unix(), 1006);
        assert_eq!(replay.visible_tick_count(), 2);

        // Step forward -> pauses at tick 3 (ts 1010).
        assert!(replay.step(1));
        assert!(!replay.is_playing());
        assert_eq!(replay.cursor_unix(), 1010);
        assert_eq!(replay.visible_tick_count(), 3);

        // Adjust speed down & up.
        assert_eq!(replay.adjust_speed(-1), 5.0);
        assert_eq!(replay.adjust_speed(2), 30.0);

        // Toggle play from mid-run advances to end and auto-pauses.
        assert!(replay.toggle_play());
        assert!(replay.advance(Duration::from_secs(1)));
        assert_eq!(replay.cursor_unix(), 1015);
        assert!(!replay.is_playing());
        assert_eq!(replay.visible_tick_count(), 4);

        // Toggling play at the end rewinds to t0 and plays again.
        assert!(replay.toggle_play());
        assert_eq!(replay.cursor_unix(), 1000);
        assert!(replay.is_playing());

        let badge = replay.badge();
        assert_eq!(badge.summary_text("\u{00b7}"), "0s/15s · 30x");
        assert_eq!(badge.summary_text("-"), "0s/15s - 30x");
    }

    #[test]
    fn replay_step_backward_at_zero_visible_ticks_stays_at_t0_and_keyframes_stay_monotonic() {
        let ticks = vec![
            sample_tick(1010, 40.0, 120.0),
            sample_tick(1005, 50.0, 130.0),
            sample_tick(1020, 80.0, 220.0),
        ];
        let mut replay = ArchiveReplayState::new(ticks, Vec::new(), Vec::new(), 1000, 1020, true);
        assert_eq!(replay.visible_tick_count(), 0);
        // Stepping backward from 0 visible ticks must stay at t0 (never jump forward to tick 1).
        assert!(!replay.step(-1));
        assert_eq!(replay.cursor_unix(), 1000);

        let keyframes = replay.keyframe_timestamps(10);
        assert!(
            keyframes.windows(2).all(|w| w[0] < w[1]),
            "keyframes must be strictly monotonic even with out-of-order ticks: {keyframes:?}"
        );

        // Seeking with a custom speed override must be cleared by interactive adjust_speed.
        replay.seek_to_unix(1010, 25.0);
        assert_eq!(replay.speed(), 25.0);
        let next = replay.adjust_speed(1);
        assert_ne!(next, 25.0);
        assert_eq!(replay.speed(), next);
    }

    #[test]
    fn incremental_replay_materialization_avoids_rebuilds_forward_and_matches_backward_seek() {
        let ticks: Vec<TelemetryTickSample> = (0..50u64)
            .map(|i| sample_tick(1_000 + i * 5, (i * 2) as f64, 100.0 + i as f64))
            .collect();
        let mut replay = ArchiveReplayState::new(
            ticks.clone(),
            Vec::new(),
            Vec::new(),
            1_000,
            1_000 + 49 * 5,
            true,
        );
        // Step forward across 10 keyframes: zero rebuilds.
        for step in (0..50u64).step_by(5) {
            replay.seek_to_unix(1_000 + step * 5, 10.0);
            let (hist, recent, _stats, _) = replay.materialize(None);
            assert_eq!(hist.len(), (step + 1) as usize);
            assert_eq!(recent.len(), (step + 1) as usize);
            assert_eq!(hist.last().unwrap().gpu_util_pct, Some((step * 2) as f64));
        }
        assert_eq!(
            replay.cache.borrow().rebuilds,
            0,
            "forward playback must materialize incrementally with zero rebuilds"
        );

        // Backward seek triggers exactly one rebuild and matches a fresh replay at that cursor.
        replay.seek_to_unix(1_000 + 10 * 5, 10.0);
        let (hist_back, recent_back, stats_back, _) = replay.materialize(None);
        assert_eq!(replay.cache.borrow().rebuilds, 1);

        let mut fresh = ArchiveReplayState::new(ticks, Vec::new(), Vec::new(), 1_000, 1_245, true);
        fresh.seek_to_unix(1_000 + 10 * 5, 10.0);
        let (hist_fresh, recent_fresh, stats_fresh, _) = fresh.materialize(None);
        assert_eq!(hist_back, hist_fresh);
        assert_eq!(recent_back, recent_fresh);
        assert_eq!(stats_back, stats_fresh);
    }

    #[test]
    fn replay_step_forward_reaches_t_end_monotonically_and_never_jumps_backward() {
        // Last tick is at 1010, but the job finished at t_end = 1025 (teardown tail).
        let ticks = vec![
            sample_tick(1000, 20.0, 100.0),
            sample_tick(1005, 60.0, 200.0),
            sample_tick(1010, 80.0, 260.0),
        ];
        let mut replay = ArchiveReplayState::new(ticks, Vec::new(), Vec::new(), 1000, 1025, true);
        assert_eq!(replay.cursor_unix(), 1000);
        assert!(replay.step(1));
        assert_eq!(replay.cursor_unix(), 1005);
        assert!(replay.step(1));
        assert_eq!(replay.cursor_unix(), 1010);
        // Stepping forward past the last tick reaches t_end = 1025.
        assert!(replay.step(1));
        assert_eq!(replay.cursor_unix(), 1025);
        // Pressing forward again at t_end stays at 1025 (never jumps backward to 1010).
        assert!(!replay.step(1));
        assert_eq!(replay.cursor_unix(), 1025);
        // Stepping backward from t_end lands on the last tick (1010).
        assert!(replay.step(-1));
        assert_eq!(replay.cursor_unix(), 1010);
    }

    #[test]
    fn replay_materialize_handles_multi_node_per_tick_and_fallback_aggregate() {
        use crate::job::measurements::GpuNodeSummary;

        let make_node = |name: &str, util: f64, mem: u64| GpuNodeSummary {
            node: Some(name.to_string()),
            gpu_count: 1,
            avg_utilization_gpu: Some(util),
            memory_used_mib: Some(mem),
            memory_total_mib: Some(81_920),
            power_draw_w: Some(200.0),
            power_limit_w: Some(400.0),
        };
        let base_tel = WatchTelemetry {
            gpu_nodes: vec![
                make_node("node-01", 99.0, 70_000),
                make_node("node-02", 99.0, 70_000),
            ],
            ..WatchTelemetry::default()
        };

        // 1. Tick without per-node breakdown replaces multi-node list with a
        //    single fleet aggregate so node-02 does not remain frozen at t_end.
        let mut fallback_tick = sample_tick(1000, 25.0, 150.0);
        fallback_tick.vram_used_mib = Some(8_192.0);
        fallback_tick.vram_total_mib = Some(163_840.0);
        let replay = ArchiveReplayState::new(
            vec![fallback_tick],
            Vec::new(),
            Vec::new(),
            1000,
            1020,
            true,
        );
        let (_, _, _, tel) = replay.materialize(Some(&base_tel));
        let tel = tel.expect("telemetry");
        assert_eq!(
            tel.gpu_nodes.len(),
            1,
            "fallback multi-node replay must collapse to one fleet aggregate"
        );
        assert_eq!(tel.gpu_nodes[0].node, None);
        assert_eq!(tel.gpu_nodes[0].gpu_count, 2);
        assert_eq!(tel.gpu_nodes[0].avg_utilization_gpu, Some(25.0));
        assert_eq!(tel.gpu_nodes[0].memory_used_mib, Some(8_192));

        // 2. Tick with per-node breakdown preserves every node's tick values.
        let mut per_node_tick = sample_tick(1000, 40.0, 300.0);
        per_node_tick.gpu_nodes = vec![
            make_node("node-01", 50.0, 10_000),
            make_node("node-02", 30.0, 12_000),
        ];
        let replay_nodes = ArchiveReplayState::new(
            vec![per_node_tick],
            Vec::new(),
            Vec::new(),
            1000,
            1020,
            true,
        );
        let (_, _, _, tel_nodes) = replay_nodes.materialize(Some(&base_tel));
        let tel_nodes = tel_nodes.expect("telemetry");
        assert_eq!(tel_nodes.gpu_nodes.len(), 2);
        assert_eq!(tel_nodes.gpu_nodes[0].avg_utilization_gpu, Some(50.0));
        assert_eq!(tel_nodes.gpu_nodes[1].avg_utilization_gpu, Some(30.0));
        assert_eq!(tel_nodes.gpu_nodes[1].memory_used_mib, Some(12_000));
    }

    #[test]
    fn replay_materialize_snapshot_preserves_running_attempt_on_requeued_and_clears_stale_detail() {
        use crate::job::observations::SchedulerStatus;
        use crate::job::repository::{
            SchedulerSource, SubmissionBackend, SubmissionKind, SubmissionRecord,
        };
        use std::path::PathBuf;

        let base_snapshot = PsSnapshot {
            record: SubmissionRecord {
                schema_version: 3,
                backend: SubmissionBackend::Slurm,
                kind: SubmissionKind::Main,
                job_id: "7701".to_string(),
                submitted_at: 1000,
                compose_file: PathBuf::from("compose.yaml"),
                overlay_files: Vec::new(),
                submit_dir: PathBuf::from("."),
                script_path: PathBuf::from("job.sbatch"),
                cache_dir: PathBuf::from("cache"),
                runtime_root: None,
                batch_log: PathBuf::from("batch.out"),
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
            },
            scheduler: SchedulerStatus {
                state: "COMPLETED".to_string(),
                source: SchedulerSource::LocalOnly,
                terminal: true,
                failed: false,
                detail: None,
            },
            queue_diagnostics: None,
            log_dir: PathBuf::from("logs"),
            services: Vec::new(),
            attempt: Some(1),
            is_resume: Some(true),
            resume_dir: None,
            phase_strip: None,
            job_started_at_unix: Some(1000),
        };

        let make_ev = |seq: u64, ts_unix: u64, attempt: u32, kind: &str| JobEvent {
            seq,
            ts_unix,
            attempt,
            kind: kind.to_string(),
            service: (kind == "service.started").then(|| "app".to_string()),
            log_offset: None,
            exit_code: None,
            signal: None,
            stop_reason: None,
            job_status: None,
            node: None,
            phase: None,
            track: None,
            phase_iteration: None,
            not_before_unix: None,
            trigger_type: None,
            elapsed_seconds: None,
            warn_after_seconds: None,
            min_seconds: None,
            request_id: None,
            restart_count: None,
            failure_restart_count: None,
            backoff_seconds: None,
            backoff_until_unix: None,
            is_resume: (kind == "job.started" && attempt > 0).then_some(true),
        };

        // 1. `bootstrap.bash` emits `job.started` followed by `job.requeued` on attempt > 0:
        //    must stay RUNNING with original job_started_at_unix intact and no stale detail.
        let events_after_start = vec![
            make_ev(1, 1000, 1, "job.started"),
            make_ev(2, 1000, 1, "job.requeued"),
        ];
        let mut replay_a =
            ArchiveReplayState::new(Vec::new(), events_after_start, Vec::new(), 1000, 1020, true);
        replay_a.seek_to_unix(1005, 1.0);
        let snap_a = replay_a.materialize_snapshot(&base_snapshot);
        assert_eq!(snap_a.scheduler.state, "RUNNING");
        assert_eq!(snap_a.job_started_at_unix, Some(1000));
        assert_eq!(snap_a.scheduler.detail, None);
        assert_eq!(snap_a.is_resume, Some(true));

        // 2. When `job.requeued` precedes `service.started` (no `job.started`),
        //    state is PENDING/requeued first, then clears stale detail once RUNNING.
        let events_before_start = vec![
            make_ev(1, 1000, 1, "job.requeued"),
            make_ev(2, 1010, 1, "service.started"),
        ];
        let mut replay_b = ArchiveReplayState::new(
            Vec::new(),
            events_before_start,
            Vec::new(),
            1000,
            1020,
            true,
        );
        replay_b.seek_to_unix(1005, 1.0);
        let snap_pending = replay_b.materialize_snapshot(&base_snapshot);
        assert_eq!(snap_pending.scheduler.state, "PENDING");
        assert_eq!(snap_pending.scheduler.detail.as_deref(), Some("requeued"));

        replay_b.seek_to_unix(1015, 1.0);
        let snap_running = replay_b.materialize_snapshot(&base_snapshot);
        assert_eq!(snap_running.scheduler.state, "RUNNING");
        assert_eq!(snap_running.job_started_at_unix, Some(1010));
        assert_eq!(snap_running.scheduler.detail, None);
    }
}
