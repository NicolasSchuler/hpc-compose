//! DVR-style playback scrubber for offline archive replay in `watch --archive-root --replay`.
//!
//! Pure state machine: takes a completed run's recorded ticks and elapsed
//! bounds, tracks a playback cursor (`cursor_unix`), play/pause state, and
//! playback speed (`1x`–`60x`), and produces sliced tick histories plus a
//! header progress badge without mutating any archive files or spawning
//! background threads.

use super::telemetry::{
    LiveRunStats, TelemetryTickSample, WatchTelemetry, push_recent_sample, push_telemetry_sample,
};
use crate::time_util::format_duration_human;
use std::time::Duration;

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
    /// Formats `00:45 / 01:33 · 10x` for the watch header badge.
    #[must_use]
    pub(super) fn summary_text(&self) -> String {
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
        format!("{elapsed}/{total} · {speed}")
    }
}

/// Interactive DVR playback controller over an archived run's recorded ticks.
#[derive(Debug, Clone)]
pub(super) struct ArchiveReplayState {
    full_ticks: Vec<TelemetryTickSample>,
    t0_unix: u64,
    t_end_unix: u64,
    cursor_unix: f64,
    playing: bool,
    speed_index: usize,
    speed_override: Option<f64>,
}

impl ArchiveReplayState {
    /// Initializes replay state from a run's recorded ticks and bounds.
    /// When `autoplay` is `true` (`--replay`), starts at `t0_unix` playing at `10x`.
    #[must_use]
    pub(super) fn new(
        full_ticks: Vec<TelemetryTickSample>,
        t0_unix: u64,
        t_end_unix: u64,
        autoplay: bool,
    ) -> Self {
        let end = t_end_unix.max(t0_unix);
        let cursor_unix = if autoplay { t0_unix as f64 } else { end as f64 };
        Self {
            full_ticks,
            t0_unix,
            t_end_unix: end,
            cursor_unix,
            playing: autoplay && end > t0_unix,
            speed_index: DEFAULT_SPEED_INDEX,
            speed_override: None,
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
    /// evenly downsampled to at most `max_frames` while always retaining start and end.
    #[must_use]
    pub(super) fn keyframe_timestamps(&self, max_frames: usize) -> Vec<u64> {
        let max_frames = max_frames.max(2);
        let mut raw: Vec<u64> = Vec::with_capacity(self.full_ticks.len() + 2);
        raw.push(self.t0_unix);
        for tick in &self.full_ticks {
            if let Some(ts) = tick.at {
                let clamped = ts.clamp(self.t0_unix, self.t_end_unix);
                if raw.last().is_none_or(|&last| clamped > last) {
                    raw.push(clamped);
                }
            }
        }
        if raw.last().is_none_or(|&last| self.t_end_unix > last) {
            raw.push(self.t_end_unix);
        }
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
    /// steps (or 5s increments when no ticks exist), pausing playback cleanly.
    pub(super) fn step(&mut self, delta: isize) -> bool {
        self.playing = false;
        let prev = self.cursor_unix();
        if self.full_ticks.is_empty() {
            let step_s = (delta * 5) as f64;
            self.cursor_unix =
                (self.cursor_unix + step_s).clamp(self.t0_unix as f64, self.t_end_unix as f64);
            return self.cursor_unix() != prev;
        }
        let cur_count = self.visible_tick_count();
        if cur_count == 0 && delta < 0 {
            self.cursor_unix = self.t0_unix as f64;
            return self.cursor_unix() != prev;
        }
        let target_count =
            (cur_count as isize + delta).clamp(1, self.full_ticks.len() as isize) as usize;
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
        self.full_ticks
            .iter()
            .take_while(|tick| tick.at.unwrap_or(self.t0_unix) <= cutoff)
            .count()
    }

    /// Builds sliced `(history, recent, live_stats, latest_telemetry_override)`
    /// as of the current playback cursor.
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
        let count = self.visible_tick_count();
        let mut history = Vec::new();
        let mut recent = Vec::new();
        let mut stats = LiveRunStats::default();
        let mut latest_tick: Option<&TelemetryTickSample> = None;
        for tick in self.full_ticks.iter().take(count) {
            stats.push(tick);
            push_telemetry_sample(&mut history, tick.clone());
            push_recent_sample(&mut recent, tick.clone());
            latest_tick = Some(tick);
        }
        stats.refresh();
        let telemetry = base_telemetry.cloned().map(|mut tel| {
            if let Some(tick) = latest_tick {
                tel.fleet_gpu_util_pct = tick.gpu_util_pct;
                tel.cpu_util_pct = tick.cpu_util_pct;
                tel.sampled_at = tick.newest_at().or(tick.at);
                tel.terminal_summary = None;
                if !tick.gpu_nodes.is_empty() {
                    tel.gpu_nodes = tick.gpu_nodes.clone();
                } else if let Some(first) = tel.gpu_nodes.first_mut() {
                    first.avg_utilization_gpu = tick.gpu_util_pct;
                    first.memory_used_mib = tick.vram_used_mib.map(|v| v.round() as u64);
                    first.memory_total_mib = tick.vram_total_mib.map(|v| v.round() as u64);
                    first.power_draw_w = tick.power_w;
                    first.power_limit_w = tick.power_limit_w;
                }
            }
            tel
        });
        (history, recent, stats, telemetry)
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
        let mut replay = ArchiveReplayState::new(ticks, 1000, 1015, true);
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
        assert_eq!(badge.summary_text(), "0s/15s · 30x");
    }

    #[test]
    fn replay_step_backward_at_zero_visible_ticks_stays_at_t0_and_keyframes_stay_monotonic() {
        let ticks = vec![
            sample_tick(1010, 40.0, 120.0),
            sample_tick(1005, 50.0, 130.0),
            sample_tick(1020, 80.0, 220.0),
        ];
        let mut replay = ArchiveReplayState::new(ticks, 1000, 1020, true);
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
}
