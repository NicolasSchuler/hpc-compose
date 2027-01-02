//! Incremental byte-offset reader backing the background worker's live-stats refresh.

use super::{
    MAX_SAMPLER_READ_BYTES, SamplerFileCursor, SamplerFileRead, read_sampler_lines_with_limit,
};
use crate::job::measurements::{
    RecordedTelemetry, StatsOptions, StatsSnapshot, live_stats_from_observation,
    metrics_dir_for_record,
};
use crate::job::observations::{JobObservation, SchedulerStatus};
use crate::job::repository::SubmissionRecord;
use crate::tracked_paths::MetricsFile;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

/// Incremental byte-offset reader for the background watch worker's periodic
/// live-stats projection. Keeps one [`SamplerFileCursor`] per
/// sampler file (`gpu.jsonl`, `cpu.jsonl`, `coverage.jsonl`, `slurm.jsonl`) and
/// caches `meta.json` by `(len, mtime)` so steady-state 5 s watch ticks only
/// read newly appended bytes instead of re-reading multi-MB tails.
pub(in crate::watch_ui) struct WatchMetricsTail {
    record: SubmissionRecord,
    dir: Option<PathBuf>,
    meta_stamp: Option<(u64, SystemTime)>,
    gpu: SamplerFileCursor,
    cpu: SamplerFileCursor,
    coverage: SamplerFileCursor,
    slurm: SamplerFileCursor,
    watchdog_window_seconds: u64,
    max_read_bytes: u64,
    telemetry: RecordedTelemetry,
}

impl WatchMetricsTail {
    pub(in crate::watch_ui) fn new(record: SubmissionRecord) -> Self {
        let watchdog_window_seconds = max_configured_watchdog_window_seconds(&record);
        Self {
            record,
            dir: None,
            meta_stamp: None,
            gpu: SamplerFileCursor::default(),
            cpu: SamplerFileCursor::default(),
            coverage: SamplerFileCursor::default(),
            slurm: SamplerFileCursor::default(),
            watchdog_window_seconds,
            max_read_bytes: MAX_SAMPLER_READ_BYTES,
            telemetry: RecordedTelemetry::new_incremental(),
        }
    }

    #[cfg(test)]
    pub(super) fn gpu_offset(&self) -> u64 {
        self.gpu.offset
    }

    #[cfg(test)]
    pub(super) fn gpu_at_end(&self) -> bool {
        self.gpu.at_end
    }

    #[cfg(test)]
    pub(super) fn watchdog_window_seconds(&self) -> u64 {
        self.watchdog_window_seconds
    }

    #[cfg(test)]
    pub(super) fn set_max_read_bytes(&mut self, max_read_bytes: u64) {
        self.max_read_bytes = max_read_bytes;
    }

    #[cfg(test)]
    pub(super) fn retained_gpu_timestamps(&self) -> impl Iterator<Item = &str> {
        self.telemetry
            .gpu_rows
            .iter()
            .map(|row| row.sampled_at.as_str())
    }

    fn reset(&mut self) {
        self.meta_stamp = None;
        self.gpu = SamplerFileCursor::default();
        self.cpu = SamplerFileCursor::default();
        self.coverage = SamplerFileCursor::default();
        self.slurm = SamplerFileCursor::default();
        self.telemetry.reset_incremental();
    }

    /// Reads any newly appended sampler lines (and refreshed `meta.json`) and
    /// projects a live [`StatsSnapshot`] from the incremental telemetry buffer.
    pub(in crate::watch_ui) fn poll_live_stats(
        &mut self,
        now_unix: u64,
        options: &StatsOptions,
        prefetched: SchedulerStatus,
        observation: &JobObservation,
    ) -> anyhow::Result<StatsSnapshot> {
        self.refresh_files(now_unix);
        if !self.telemetry.has_meta() {
            return live_stats_from_observation(&self.record, options, prefetched, observation);
        }
        self.telemetry
            .live_stats_from_observation(&self.record, options, prefetched, observation)
    }

    fn refresh_files(&mut self, now_unix: u64) {
        let dir = metrics_dir_for_record(&self.record);
        if self.dir.as_ref() != Some(&dir) {
            self.reset();
            self.dir = Some(dir.clone());
        }
        self.refresh_meta(&dir);
        if !self.read_appended(&dir, now_unix) {
            self.reset();
            self.refresh_meta(&dir);
            let _ = self.read_appended(&dir, now_unix);
        }
    }

    fn refresh_meta(&mut self, dir: &Path) {
        let path = MetricsFile::Meta.path_in(dir);
        let Ok(meta) = std::fs::metadata(&path) else {
            if self.meta_stamp.is_some() {
                self.meta_stamp = None;
                self.telemetry.clear_meta();
            }
            return;
        };
        if !meta.is_file() {
            return;
        }
        let stamp = meta.modified().ok().map(|mtime| (meta.len(), mtime));
        if stamp.is_some() && stamp == self.meta_stamp {
            return;
        }
        if let Ok(raw) = std::fs::read_to_string(&path) {
            self.telemetry.update_meta_json(&path, &raw);
            self.meta_stamp = stamp;
        }
    }

    fn read_appended(&mut self, dir: &Path, now_unix: u64) -> bool {
        let limit = self.max_read_bytes;
        let read = |file: MetricsFile, cursor: &mut SamplerFileCursor| {
            read_sampler_lines_with_limit(&file.path_in(dir), cursor, limit, true)
        };
        let SamplerFileRead::Lines(gpu_lines) = read(MetricsFile::Gpu, &mut self.gpu) else {
            return false;
        };
        let SamplerFileRead::Lines(cpu_lines) = read(MetricsFile::Cpu, &mut self.cpu) else {
            return false;
        };
        let SamplerFileRead::Lines(coverage_lines) =
            read(MetricsFile::Coverage, &mut self.coverage)
        else {
            return false;
        };
        let SamplerFileRead::Lines(slurm_lines) = read(MetricsFile::Slurm, &mut self.slurm) else {
            return false;
        };
        if gpu_lines.is_empty()
            && cpu_lines.is_empty()
            && coverage_lines.is_empty()
            && slurm_lines.is_empty()
        {
            return true;
        }
        // Retain at least the configured watchdog window (including any phase
        // watchdog overrides), 30 minutes, or 6 sampler intervals while always
        // preserving the latest timestamp group.
        let keep_window = self
            .telemetry
            .interval_seconds_or_default()
            .saturating_mul(6)
            .max(self.watchdog_window_seconds)
            .max(30 * 60);
        let cutoff = now_unix.checked_sub(keep_window);
        self.telemetry.append_incremental_lines(
            &gpu_lines,
            &cpu_lines,
            &coverage_lines,
            &slurm_lines,
            cutoff,
        );
        true
    }
}

/// Largest active watchdog window configured on the job or any declared phase
/// override so live `watch` retains enough history for watchdog windows > 30 min.
fn max_configured_watchdog_window_seconds(record: &SubmissionRecord) -> u64 {
    let base = record
        .config_snapshot_yaml
        .as_deref()
        .and_then(|yaml| crate::spec::EffectiveComposeConfig::snapshot_watchdog_config(yaml).ok())
        .flatten()
        .or_else(|| {
            let paths = record.compose_files();
            crate::spec::ComposeSpec::load_many_with_interpolation_vars(&paths, &BTreeMap::new())
                .ok()
                .and_then(|spec| spec.slurm.effective_watchdog_config())
        })
        .filter(|cfg| cfg.enabled)
        .map_or(0, |cfg| cfg.gpu.window.max(cfg.cpu.window));
    if base == 0 {
        return 0;
    }
    let phase_max = crate::job::measurements::load_declared_phases_for_record(None, record, false)
        .into_iter()
        .filter_map(|phase| phase.watchdog)
        .flat_map(|wd| [wd.gpu, wd.cpu])
        .flatten()
        .filter_map(|res| res.window.map(crate::spec::SpecDuration::as_seconds))
        .max()
        .unwrap_or(0);
    base.max(phase_max)
}
