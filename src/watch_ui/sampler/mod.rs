//! Read new sampler rows and reconcile partial ticks between polls.

mod metrics_tail;
mod tail;

pub(super) use self::metrics_tail::WatchMetricsTail;
pub(super) use self::tail::{SamplerGapState, SamplerTail};

use crate::tracked_paths::MetricsFile;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

/// Bytes one poll reads from one sampler file at most; a long run's files
/// are caught up over several polls.
pub(super) const MAX_SAMPLER_READ_BYTES: u64 = 16 * 1024 * 1024;

/// Default sampler cadence in seconds when neither `meta.json` nor the spec
/// snapshot specifies one.
pub(super) const DEFAULT_SAMPLER_INTERVAL_SECONDS: u64 = 5;

/// Byte cursor into one append-only sampler file.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct SamplerFileCursor {
    /// Bytes consumed so far; always the end of a complete line.
    pub(super) offset: u64,
    /// Identity (device and inode on Unix) of the file the cursor reads, so
    /// a replaced file is read again from its start.
    identity: Option<(u64, u64)>,
    /// Newest tick time read from the file.
    pub(super) newest_ts: Option<u64>,
    /// The last read reached the end of the file.
    pub(super) at_end: bool,
}

/// What one read of a sampler file found.
pub(super) enum SamplerFileRead {
    /// Complete lines appended since the cursor.
    Lines(Vec<String>),
    /// The file was truncated, replaced, or removed: start over.
    Restart,
}

#[cfg(unix)]
fn sampler_file_identity(metadata: &std::fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
fn sampler_file_identity(_metadata: &std::fs::Metadata) -> Option<(u64, u64)> {
    None
}

/// Reads the complete lines appended to `path` since `cursor`, at most
/// [`MAX_SAMPLER_READ_BYTES`] per call. An incomplete last line is left for
/// the next read. Non-regular files (such as FIFOs) are skipped without
/// opening so the reader never hangs.
pub(super) fn read_sampler_lines(path: &Path, cursor: &mut SamplerFileCursor) -> SamplerFileRead {
    read_sampler_lines_with_limit(path, cursor, MAX_SAMPLER_READ_BYTES, false)
}

/// Reads complete appended lines up to `max_bytes`. When `seek_tail_on_attach`
/// is `true` and the cursor is attaching fresh (`offset == 0`, no prior file
/// identity) to a file already larger than `max_bytes`, seeks to the final
/// `max_bytes` window and discards the partial leading line so the first poll
/// catches up to current EOF telemetry immediately instead of reading stale
/// chunks from the beginning of a long-running job.
pub(super) fn read_sampler_lines_with_limit(
    path: &Path,
    cursor: &mut SamplerFileCursor,
    max_bytes: u64,
    seek_tail_on_attach: bool,
) -> SamplerFileRead {
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => {
            cursor.at_end = true;
            return SamplerFileRead::Lines(Vec::new());
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if cursor.offset > 0 || cursor.identity.is_some() {
                return SamplerFileRead::Restart;
            }
            // Not written yet: nothing is missing from it.
            cursor.at_end = true;
            return SamplerFileRead::Lines(Vec::new());
        }
        Err(_) => {
            cursor.at_end = false;
            return SamplerFileRead::Lines(Vec::new());
        }
    }
    let Ok(mut file) = File::open(path) else {
        if cursor.offset > 0 || cursor.identity.is_some() {
            return SamplerFileRead::Restart;
        }
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    };
    let Ok(metadata) = file.metadata() else {
        cursor.at_end = false;
        return SamplerFileRead::Lines(Vec::new());
    };
    if !metadata.is_file() {
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    }
    let identity = sampler_file_identity(&metadata);
    if (cursor.identity.is_some() && identity != cursor.identity) || metadata.len() < cursor.offset
    {
        return SamplerFileRead::Restart;
    }
    let attaching = cursor.identity.is_none() && cursor.offset == 0;
    cursor.identity = identity;
    let file_len = metadata.len();
    let skip_first_partial = if attaching && seek_tail_on_attach && file_len > max_bytes {
        cursor.offset = file_len - max_bytes;
        true
    } else {
        false
    };
    let available = file_len.saturating_sub(cursor.offset);
    if available == 0 {
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    }
    let wanted = available.min(max_bytes);
    let mut buffer = Vec::with_capacity(wanted as usize);
    if file.seek(SeekFrom::Start(cursor.offset)).is_err()
        || Read::by_ref(&mut file)
            .take(wanted)
            .read_to_end(&mut buffer)
            .is_err()
    {
        cursor.at_end = false;
        return SamplerFileRead::Lines(Vec::new());
    }
    let start_idx = if skip_first_partial {
        match buffer.iter().position(|&byte| byte == b'\n') {
            Some(position) => position + 1,
            None => buffer.len(),
        }
    } else {
        0
    };
    let consumed = match buffer[start_idx..].iter().rposition(|byte| *byte == b'\n') {
        Some(rel_pos) => start_idx + rel_pos + 1,
        // A single line longer than a whole read is skipped, not retried.
        None if start_idx == 0 && buffer.len() as u64 >= max_bytes => buffer.len(),
        None => start_idx,
    };
    cursor.offset += consumed as u64;
    cursor.at_end = buffer.len() as u64 == available;
    let lines = buffer[start_idx..consumed]
        .split(|&byte| byte == b'\n')
        .filter_map(|line| std::str::from_utf8(line).ok())
        .filter(|line| !line.trim().is_empty())
        .map(str::to_string)
        .collect();
    SamplerFileRead::Lines(lines)
}

pub(super) fn read_sampler_interval_from_meta(dir: &Path) -> Option<u64> {
    let path = MetricsFile::Meta.path_in(dir);
    if !std::fs::metadata(&path).is_ok_and(|meta| meta.is_file()) {
        return None;
    }
    let raw = std::fs::read_to_string(&path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&raw).ok()?;
    value
        .get("interval_seconds")
        .and_then(serde_json::Value::as_u64)
        .filter(|&seconds| seconds > 0)
}

#[cfg(test)]
mod tests {
    use super::WatchMetricsTail;
    use super::tail::{PendingSamplerTick, SamplerTail};
    use crate::job::measurements::{GpuDeviceSampleRow, StatsOptions, summarize_gpu_rows};
    use crate::job::observations::{JobObservation, SchedulerStatus};
    use crate::job::repository::{
        SchedulerSource, SubmissionBackend, SubmissionKind, SubmissionRecord,
    };
    use crate::tracked_paths::MetricsFile;
    use std::collections::BTreeMap;
    use std::fs::{self, OpenOptions};
    use std::io::Write;

    #[test]
    fn watch_metrics_tail_reads_only_appended_bytes_and_updates_live_stats() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let metrics_dir = root.join(".hpc-compose/88001/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            MetricsFile::Meta.path_in(&metrics_dir),
            r#"{"sampler_protocol":1,"interval_seconds":5,"coverage_summary_complete":true,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .expect("meta");
        let gpu_path = MetricsFile::Gpu.path_in(&metrics_dir);
        let first_line = "{\"sampled_at\":\"2026-06-01T00:00:00Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"1024\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"150\"}\n";
        fs::write(&gpu_path, first_line).expect("gpu 1");

        let record = SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "88001".to_string(),
            submitted_at: 1_780_272_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: None,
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
        let obs = JobObservation::for_polling(&record, 1_780_272_010);
        let sched = SchedulerStatus {
            state: "RUNNING".to_string(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };

        let mut tail = WatchMetricsTail::new(record);
        let snap1 = tail
            .poll_live_stats(1_780_272_010, &StatsOptions::default(), sched.clone(), &obs)
            .expect("poll 1");
        assert_eq!(tail.gpu_offset(), first_line.len() as u64);
        assert_eq!(
            snap1
                .sampler
                .as_ref()
                .and_then(|s| s.gpu.as_ref())
                .map(|g| g.sampled_at.as_str()),
            Some("2026-06-01T00:00:00Z")
        );

        // Append a second tick; offset advances by ONLY the newly appended bytes.
        let second_line = "{\"sampled_at\":\"2026-06-01T00:00:05Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"95\",\"memory_used_mib\":\"2048\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"280\"}\n";
        let mut f = OpenOptions::new().append(true).open(&gpu_path).unwrap();
        f.write_all(second_line.as_bytes()).unwrap();
        let snap2 = tail
            .poll_live_stats(1_780_272_015, &StatsOptions::default(), sched, &obs)
            .expect("poll 2");
        assert_eq!(
            tail.gpu_offset(),
            (first_line.len() + second_line.len()) as u64
        );
        let gpu2 = snap2
            .sampler
            .as_ref()
            .and_then(|s| s.gpu.as_ref())
            .expect("gpu2");
        assert_eq!(gpu2.sampled_at, "2026-06-01T00:00:05Z");
        assert_eq!(gpu2.gpus[0].utilization_gpu.as_deref(), Some("95"));
    }

    #[test]
    fn watch_metrics_tail_retains_long_watchdog_windows_and_catches_up_large_files_on_attach() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let metrics_dir = root.join(".hpc-compose/88002/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            MetricsFile::Meta.path_in(&metrics_dir),
            r#"{"sampler_protocol":1,"interval_seconds":5,"coverage_summary_complete":true,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .expect("meta");
        let gpu_path = MetricsFile::Gpu.path_in(&metrics_dir);
        let mut content = String::new();
        for i in 0..30u64 {
            content.push_str(&format!(
                "{{\"sampled_at\":\"2026-06-01T00:00:{:02}Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"10\",\"memory_used_mib\":\"1024\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"100\"}}\n",
                i % 60
            ));
        }
        content.push_str("{\"sampled_at\":\"2026-06-01T00:15:00Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"55\",\"memory_used_mib\":\"2048\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"210\"}\n");
        content.push_str("{\"sampled_at\":\"2026-06-01T01:00:00Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"310\"}\n");
        fs::write(&gpu_path, &content).expect("gpu large");

        let record = SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "88002".to_string(),
            submitted_at: 1_780_272_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log: root.join("batch.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: Some(
                "version: \"2\"\nslurm:\n  watchdog:\n    enabled: true\n    action: warn\n    grace_period: 600\n    gpu:\n      window: 7200\n      compute_below_pct: 2\n      memory_resident_above_pct: 20\n    cpu:\n      window: 1800\n      compute_below_pct: 5\n      memory_resident_above_pct: 20\nservices:\n  app:\n    image: busybox\n"
                    .to_string(),
            ),
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        let now_unix = 1_780_275_600;
        let obs = JobObservation::for_polling(&record, now_unix);
        let sched = SchedulerStatus {
            state: "RUNNING".to_string(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };

        let mut tail = WatchMetricsTail::new(record);
        assert_eq!(tail.watchdog_window_seconds(), 7_200);
        tail.set_max_read_bytes(700);
        let snap = tail
            .poll_live_stats(now_unix, &StatsOptions::default(), sched, &obs)
            .expect("poll on large file attach");
        let gpu = snap
            .sampler
            .as_ref()
            .and_then(|s| s.gpu.as_ref())
            .expect("gpu snapshot");
        assert_eq!(
            gpu.sampled_at, "2026-06-01T01:00:00Z",
            "initial attach to a large file must catch up to current EOF telemetry"
        );
        assert_eq!(gpu.gpus[0].utilization_gpu.as_deref(), Some("99"));
        assert!(tail.gpu_at_end());
        assert!(
            tail.retained_gpu_timestamps()
                .any(|ts| ts == "2026-06-01T00:15:00Z"),
            "watchdog windows > 30m must keep samples older than 30 minutes"
        );
    }

    #[test]
    fn sampler_tail_aggregate_matches_canonical_mig_dedup_across_fractional_timestamps_and_partial_slices()
     {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let record = SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "88003".to_string(),
            submitted_at: 1_780_272_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: None,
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

        let build_tick = |slice_ts: &str| {
            let gpu_rows = vec![
                GpuDeviceSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-06-01T00:00:00Z","node":"n1","device_kind":"physical","index":"0","uuid":"GPU-P","utilization_gpu":"95","memory_used_mib":"70000","memory_total_mib":"81920","power_draw_w":"260","power_limit_w":"400"}"#,
                )
                .unwrap(),
                GpuDeviceSampleRow::from_json_line(&format!(
                    r#"{{"sampled_at":"{slice_ts}","node":"n1","device_kind":"mig","parent_uuid":"GPU-P","index":"0:0","uuid":"MIG-0","utilization_gpu":"35","power_draw_w":"260","power_limit_w":"400"}}"#
                ))
                .unwrap(),
                GpuDeviceSampleRow::from_json_line(&format!(
                    r#"{{"sampled_at":"{slice_ts}","node":"n1","device_kind":"mig","parent_uuid":"GPU-P","index":"0:1","uuid":"MIG-1","memory_used_mib":"14000","power_draw_w":"260","power_limit_w":"400"}}"#
                ))
                .unwrap(),
                GpuDeviceSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-06-01T00:00:00Z","node":"n1","device_kind":"physical","index":"1","uuid":"","utilization_gpu":"65","memory_used_mib":"2000","memory_total_mib":"40960","power_draw_w":"140","power_limit_w":"300"}"#,
                )
                .unwrap(),
            ];
            PendingSamplerTick {
                gpu_rows,
                ..PendingSamplerTick::default()
            }
        };

        let tick_z = build_tick("2026-06-01T00:00:00Z");
        let tick_ms = build_tick("2026-06-01T00:00:00.000Z");
        let nodes = summarize_gpu_rows(tick_ms.gpu_rows.clone());

        let mut tail_z = SamplerTail::new(record.clone());
        let mut tail_ms = SamplerTail::new(record);
        let sample_z = tail_z.aggregate(1_780_272_000, &tick_z);
        let sample_ms = tail_ms.aggregate(1_780_272_000, &tick_ms);

        assert_eq!(sample_ms, sample_z);
        assert_eq!(sample_ms.gpu_util_pct, Some(50.0));
        assert_eq!(sample_ms.vram_used_mib, Some(16_000.0));
        assert_eq!(sample_ms.vram_total_mib, Some(122_880.0));
        assert_eq!(sample_ms.power_w, Some(400.0));
        assert_eq!(sample_ms.power_limit_w, Some(700.0));
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].avg_utilization_gpu, sample_ms.gpu_util_pct);
        assert_eq!(nodes[0].memory_used_mib, Some(16_000));
        assert_eq!(nodes[0].memory_total_mib, Some(122_880));
        assert_eq!(nodes[0].power_draw_w, sample_ms.power_w);
    }
}
