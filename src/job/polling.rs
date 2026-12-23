//! Per-poll readers for `jobs list --with-status`. One set of bounded
//! tails feeds history, coverage, failure analysis and watchdog evaluation.

use std::fs;
use std::io::Read;
use std::path::Path;

use crate::tracked_paths::MetricsFile;

use super::model::SubmissionRecord;
use super::sampler_protocol::{RecordedTelemetry, SamplerMetaFile};
use super::scheduler::parse_scheduler_timestamp;
use super::telemetry::metrics_dir_for_record;

/// Bytes of the first read from the end of a local metrics file for
/// `--with-status`; [`read_metrics_tail`] extends the read until the history
/// window is covered.
pub(crate) const STATUS_METRICS_TAIL_INITIAL_BYTES: u64 = 64 * 1024;
/// Hard cap on the bytes read from the end of one metrics file. A 5 s sampler
/// writes about 70 KiB per GPU in 15 minutes, so the cap holds the history
/// window of a job with up to about 56 GPUs; a larger fleet gets a shorter
/// history.
pub(crate) const STATUS_METRICS_TAIL_MAX_BYTES: u64 = 4 * 1024 * 1024;
/// Reads one metrics tail may take: the first one plus its extensions.
pub(crate) const STATUS_METRICS_TAIL_MAX_READS: usize = 4;
/// Slots kept in the telemetry utilization histories.
pub(crate) const STATUS_GPU_HISTORY_LEN: usize = 30;
/// Shortest history slot in seconds, so the histories span at least 15
/// minutes at any sampler interval.
pub(crate) const STATUS_HISTORY_MIN_SLOT_SECONDS: u64 = 30;
const DEFAULT_SAMPLER_INTERVAL_SECONDS: u64 = 5;

pub(crate) struct FleetMetrics {
    pub(crate) gpu: MetricsTail,
    pub(crate) cpu: MetricsTail,
    pub(crate) coverage: MetricsTail,
    pub(crate) interval_seconds: Option<u64>,
    pub(crate) data: RecordedTelemetry,
}

impl FleetMetrics {
    pub(super) fn load(record: &SubmissionRecord, terminal: bool, watchdog_seconds: u64) -> Self {
        let dir = metrics_dir_for_record(record);
        let meta = read_metadata(&MetricsFile::Meta.path_in(&dir));
        let interval_seconds = meta.as_ref().map(|m| m.interval_seconds).filter(|s| *s > 0);
        let window = if terminal {
            metrics_latest_tick_window_seconds(interval_seconds)
        } else {
            let watchdog_window = watchdog_seconds
                .saturating_add(metrics_latest_tick_window_seconds(interval_seconds));
            metrics_tail_window_seconds(interval_seconds).max(watchdog_window)
        };
        // A terminal poll stops as soon as the newest tick is complete.
        // Preserve any earlier ticks already in those bytes for the brief.
        let tail = |file: MetricsFile| read_metrics_tail(&file.path_in(&dir), window);
        let gpu = tail(MetricsFile::Gpu);
        let cpu = tail(MetricsFile::Cpu);
        let coverage = tail(MetricsFile::Coverage);
        let data = RecordedTelemetry::from_lines(meta, &gpu.lines, &cpu.lines, &coverage.lines);
        Self {
            gpu,
            cpu,
            coverage,
            interval_seconds,
            data,
        }
    }
}

fn read_metadata(path: &Path) -> Option<SamplerMetaFile> {
    let meta = fs::metadata(path).ok()?;
    if !meta.is_file() || meta.len() > STATUS_METRICS_TAIL_MAX_BYTES {
        return None;
    }
    let file = fs::File::open(path).ok()?;
    let mut bytes = Vec::new();
    file.take(STATUS_METRICS_TAIL_MAX_BYTES)
        .read_to_end(&mut bytes)
        .ok()?;
    #[cfg(test)]
    track_read(path, bytes.len() as u64, true);
    serde_json::from_slice(&bytes).ok()
}

/// Width of one history slot for a sampler interval: the interval itself
/// when it is at least [`STATUS_HISTORY_MIN_SLOT_SECONDS`], else its smallest
/// multiple that is (5, 10, 15 and 30 s samplers get 30 s slots).
pub(crate) fn history_slot_seconds(sampler_interval_seconds: u64) -> u64 {
    let interval = sampler_interval_seconds.max(1);
    interval * STATUS_HISTORY_MIN_SLOT_SECONDS.div_ceil(interval).max(1)
}

/// The complete lines at the end of a metrics file, see
/// [`read_metrics_tail`].
#[derive(Debug, Default)]
pub(crate) struct MetricsTail {
    /// Complete lines, oldest first.
    pub(crate) lines: Vec<String>,
    /// True when `lines` begins with the first line of the file: nothing
    /// older was recorded.
    pub(crate) reaches_file_start: bool,
}

/// Seconds a metrics tail has to span for a sampler interval: the history
/// window (see [`history_slot_seconds`]) plus two sampler ticks, because the
/// oldest tick of a tail is dropped and the files of one sampler tick are
/// stamped up to a tick apart.
pub(crate) fn metrics_tail_window_seconds(interval_seconds: Option<u64>) -> u64 {
    let interval = interval_seconds
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    history_slot_seconds(interval)
        .saturating_mul(STATUS_GPU_HISTORY_LEN as u64)
        .saturating_add(interval.saturating_mul(2))
}

/// Seconds a metrics tail has to span to hold the newest tick complete: two
/// sampler ticks, because the oldest tick of a tail is dropped.
pub(crate) fn metrics_latest_tick_window_seconds(interval_seconds: Option<u64>) -> u64 {
    let interval = interval_seconds
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    interval.saturating_mul(2)
}

/// Unix time of one metrics row: its `ts`, else its `sampled_at`.
pub(crate) fn metrics_line_timestamp(line: &str) -> Option<u64> {
    #[derive(serde::Deserialize)]
    struct Stamp {
        #[serde(default)]
        ts: Option<u64>,
        #[serde(default)]
        sampled_at: Option<String>,
    }
    let stamp: Stamp = serde_json::from_str(line).ok()?;
    stamp.ts.or_else(|| {
        stamp
            .sampled_at
            .as_deref()
            .and_then(parse_scheduler_timestamp)
    })
}

/// Seconds between the first and the last timestamped complete line of
/// `bytes`. `first_line_cut` says the bytes start in the middle of a file,
/// where the first line is usually cut and never read.
fn metrics_tail_span_seconds(bytes: &[u8], first_line_cut: bool) -> Option<u64> {
    let mut lines = bytes.split(|&b| b == b'\n');
    if first_line_cut {
        lines.next();
    }
    let lines = lines.filter_map(|row| std::str::from_utf8(row).ok());
    let first = lines.clone().find_map(metrics_line_timestamp)?;
    let last = lines.rev().find_map(metrics_line_timestamp)?;
    Some(last.saturating_sub(first))
}

/// Reads the complete lines at the end of the metrics file `path` that span
/// at least `window_seconds`.
///
/// The first read takes [`STATUS_METRICS_TAIL_INITIAL_BYTES`]. While the rows
/// held span less than the window, the bytes per second of that span (rows
/// per tick × row size, measured on the tail itself) give the size of the
/// next read, which fetches only the bytes before those already held. Reading
/// stops at the start of the file, at [`STATUS_METRICS_TAIL_MAX_BYTES`], or
/// after [`STATUS_METRICS_TAIL_MAX_READS`] reads; the file is never scanned
/// as a whole.
///
/// A tail that does not begin at the start of the file loses its first line
/// (usually cut) and the rows of its oldest timestamp, a tick the read may
/// have cut: an incomplete tick is never passed on as a complete one. A
/// missing, empty, or unreadable file yields no lines.
pub(crate) fn read_metrics_tail(path: &Path, window_seconds: u64) -> MetricsTail {
    use std::io::{Read, Seek, SeekFrom};

    if !fs::metadata(path).ok().is_some_and(|meta| meta.is_file()) {
        return MetricsTail::default();
    }
    let Ok(mut file) = fs::File::open(path) else {
        return MetricsTail::default();
    };
    let Ok(meta) = file.metadata() else {
        return MetricsTail::default();
    };
    if !meta.is_file() {
        return MetricsTail::default();
    }
    let len = meta.len();
    // Nothing before `floor` is ever read.
    let floor = len.saturating_sub(STATUS_METRICS_TAIL_MAX_BYTES);
    let mut start = len;
    let mut bytes: Vec<u8> = Vec::new();
    let mut wanted = STATUS_METRICS_TAIL_INITIAL_BYTES;
    for _ in 0..STATUS_METRICS_TAIL_MAX_READS {
        let next_start = len.saturating_sub(wanted).max(floor);
        if next_start >= start {
            break;
        }
        let step = start - next_start;
        let mut extended = Vec::with_capacity(step as usize + bytes.len());
        if file.seek(SeekFrom::Start(next_start)).is_err()
            || (&mut file).take(step).read_to_end(&mut extended).is_err()
            || extended.len() as u64 != step
        {
            return MetricsTail::default();
        }
        #[cfg(test)]
        track_read(path, step, start == len);
        extended.extend_from_slice(&bytes);
        bytes = extended;
        start = next_start;
        if start == floor {
            break;
        }
        let held = len - start;
        wanted = match metrics_tail_span_seconds(&bytes, true) {
            Some(span) if span >= window_seconds => break,
            // Bytes per covered second, with a fifth of headroom.
            Some(span) if span > 0 => {
                let estimate =
                    u128::from(held) * u128::from(window_seconds) * 6 / (u128::from(span) * 5);
                u64::try_from(estimate)
                    .unwrap_or(u64::MAX)
                    .max(held + STATUS_METRICS_TAIL_INITIAL_BYTES / 4)
            }
            _ => held.saturating_mul(2),
        };
    }

    let reaches_file_start = start == 0;
    let mut lines: Vec<&str> = bytes
        .split(|&b| b == b'\n')
        .skip(usize::from(!reaches_file_start))
        .filter_map(|row| std::str::from_utf8(row).ok())
        .filter(|line| !line.trim().is_empty())
        .collect();
    if !reaches_file_start
        && let Some(oldest) = lines.iter().find_map(|line| metrics_line_timestamp(line))
    {
        let complete_from = lines
            .iter()
            .position(|line| metrics_line_timestamp(line).is_some_and(|ts| ts != oldest))
            .unwrap_or(lines.len());
        lines.drain(..complete_from);
    }
    MetricsTail {
        lines: lines.into_iter().map(str::to_string).collect(),
        reaches_file_start,
    }
}

#[cfg(test)]
thread_local! {
    static READS: std::cell::RefCell<std::collections::BTreeMap<std::path::PathBuf, (usize, u64)>> = const {
        std::cell::RefCell::new(std::collections::BTreeMap::new())
    };
}

#[cfg(test)]
pub(super) fn take_reads() -> std::collections::BTreeMap<std::path::PathBuf, (usize, u64)> {
    READS.take()
}

#[cfg(test)]
pub(super) fn track_read(path: &Path, bytes: u64, opened: bool) {
    READS.with_borrow_mut(|reads| {
        let counts = reads.entry(path.to_owned()).or_default();
        counts.0 += usize::from(opened);
        counts.1 += bytes;
    });
}

#[cfg(test)]
mod tests {
    use std::io::{Seek, SeekFrom, Write};

    use super::*;
    use crate::job::{
        JobObservation, SchedulerOptions, SchedulerSource, SchedulerStatus,
        build_inventory_snapshot, build_status_snapshot_from_record,
        latest_service_gpu_attribution_from_rows,
    };

    #[test]
    fn fleet_poll_shares_bounded_reads_across_watchdog_coverage_and_attribution() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let job = root.join(".hpc-compose/314");
        let metrics = job.join("metrics");
        fs::create_dir_all(&metrics).unwrap();
        let now = crate::time_util::unix_timestamp_now();
        let start = now.saturating_sub(1800);
        fs::write(
            root.join("compose.yaml"),
            concat!(
                "services:\n  app:\n    image: alpine:3.20\n    command: ['true']\n",
                "slurm:\n  watchdog:\n    enabled: true\n    grace_period: 60\n",
            ),
        )
        .unwrap();
        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 3, "job_id":"314", "submitted_at":start,
            "compose_file":root.join("compose.yaml"), "submit_dir":root,
            "script_path":root.join("job.sh"),"cache_dir":root.join("cache"),
            "batch_log":root.join("batch.log"), "service_logs":{"app":job.join("logs/app.log")}
        }))
        .unwrap();
        fs::write(
            job.join("state.json"),
            serde_json::json!({
                "job_status":"RUNNING","job_started_at":start,"updated_at_unix":now,
                "services":[{"service_name":"app","started_at":start,"step_name":"app"}]
            })
            .to_string(),
        )
        .unwrap();
        fs::write(
            metrics.join("meta.json"),
            serde_json::json!({
                "interval_seconds":5, "collectors":[
                    {"name":"gpu","enabled":true,"available":true},
                    {"name":"cpu","enabled":true,"available":true}
                ]
            })
            .to_string(),
        )
        .unwrap();
        let mut paths = Vec::new();
        for (name, fields) in [
            (
                "gpu",
                serde_json::json!({"node":"n0","uuid":"GPU-0","utilization_gpu":"1","index":"0"}),
            ),
            ("cpu", serde_json::json!({"node":"n0","cpu_util_pct":71.0})),
            (
                "coverage",
                serde_json::json!({"collector":"gpu","scope":"allocation","observed_nodes":1,"expected_nodes":1,"degraded":false}),
            ),
            (
                "slurm",
                serde_json::json!({"step_id":"314.0","ntasks":"1","max_rss":"1G","alloc_tres":"mem=4G"}),
            ),
            (
                "steps",
                serde_json::json!({"step_id":"314.0","step_name":"app"}),
            ),
            (
                "gpu_processes",
                serde_json::json!({"node":"n0","gpu_uuid":"GPU-0","pid":"123","cgroup":"0::/job_314/step_0/task_0"}),
            ),
            (
                "events",
                serde_json::json!({"attempt":0,"kind":"service.ready","service":"app"}),
            ),
        ] {
            let path = if name == "events" {
                job.join("events.jsonl")
            } else {
                metrics.join(format!("{name}.jsonl"))
            };
            let mut rows = Vec::new();
            for offset in (0..=1800).step_by(5) {
                let mut row = fields.clone();
                if name == "events" {
                    row["ts_unix"] = (start + offset).into();
                    row["seq"] = (1 + offset / 5).into();
                } else if name == "coverage" {
                    row["ts"] = (start + offset).into();
                } else {
                    row["sampled_at"] =
                        crate::time_util::format_unix_rfc3339_utc(start + offset).into();
                }
                writeln!(rows, "{row}").unwrap();
            }
            fs::write(&path, &rows).unwrap();
            paths.push((path, rows));
        }
        let scheduler = |terminal| {
            Some((
                SchedulerStatus {
                    source: SchedulerSource::Squeue,
                    terminal,
                    failed: false,
                    detail: None,
                    state: if terminal { "COMPLETED" } else { "RUNNING" }.into(),
                },
                None,
            ))
        };
        let options = SchedulerOptions::default();
        let _ = crate::job::telemetry_io::take();
        let full = build_status_snapshot_from_record(
            record.clone(),
            &options,
            false,
            scheduler(false),
            true,
            false,
        )
        .unwrap();
        let reads = crate::job::telemetry_io::take();
        for name in ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl", "slurm.jsonl"] {
            assert_eq!(
                reads
                    .opened
                    .iter()
                    .filter(|path| path.ends_with(name))
                    .count(),
                1,
                "{name}"
            );
        }
        assert!(
            full.watchdog
                .as_ref()
                .is_some_and(|wd| wd.observations.len() == 2)
        );
        // The same evidence at the end of histories larger than the cap.
        // Sparse prefixes keep the fixture small on disk.
        for (path, rows) in &paths {
            let mut file = fs::File::create(path).unwrap();
            file.seek(SeekFrom::Start(2 * STATUS_METRICS_TAIL_MAX_BYTES))
                .unwrap();
            file.write_all(b"\n").unwrap();
            file.write_all(rows).unwrap();
        }
        for terminal in [false, true] {
            let _ = take_reads();
            let _ = crate::job::telemetry_io::take();
            let observation = JobObservation::for_polling(&record, now);
            let (snapshot, samples) = build_inventory_snapshot(
                record.clone(),
                &options,
                scheduler(terminal),
                &observation,
            )
            .unwrap();
            let attribution = latest_service_gpu_attribution_from_rows(
                &record,
                observation.runtime_state().unwrap(),
                &samples.data.gpu_rows,
            );
            assert_eq!(attribution.get("app").map(|r| r.gpu_count), Some(1));
            let outside = crate::job::telemetry_io::take();
            assert!(
                outside.opened.is_empty(),
                "unexpected full reads {:?}",
                outside.opened
            );
            assert_eq!(snapshot.freshness.cursor, full.freshness.cursor);
            assert_eq!(snapshot.telemetry_coverage, full.telemetry_coverage);
            if terminal {
                assert!(samples.data.gpu_rows.len() > 1);
                assert!(samples.data.cpu_rows.len() > 1);
                assert_ne!(
                    snapshot.watchdog.unwrap().status,
                    crate::job::WatchdogStatus::Pending
                );
            } else {
                assert_eq!(snapshot.watchdog, full.watchdog);
            }
            READS.with_borrow(|reads| {
                for path in paths
                    .iter()
                    .map(|(p, _)| p)
                    .chain([&metrics.join("meta.json")])
                {
                    if terminal && path.ends_with("slurm.jsonl") {
                        assert!(!reads.contains_key(path));
                        continue;
                    }
                    let (opened, bytes) = reads[path];
                    eprintln!(
                        "terminal={terminal} {} opens={opened} bytes={bytes}",
                        path.file_name().unwrap().to_string_lossy()
                    );
                    assert_eq!(opened, 1, "{}", path.display());
                    if terminal
                        && ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl"]
                            .iter()
                            .any(|name| path.ends_with(name))
                    {
                        assert_eq!(bytes, STATUS_METRICS_TAIL_INITIAL_BYTES);
                    }
                    assert!(
                        (1..=STATUS_METRICS_TAIL_MAX_BYTES).contains(&bytes),
                        "{}: {bytes}",
                        path.display()
                    );
                }
            });
        }
    }

    #[test]
    fn fleet_tail_ignores_invalid_utf8_between_valid_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("coverage.jsonl");
        fs::write(&path, b"{\"ts\":1}\n{\xFF}\n{\"ts\":2}\n").unwrap();
        assert_eq!(
            read_metrics_tail(&path, 30).lines,
            [r#"{"ts":1}"#, r#"{"ts":2}"#]
        );
    }
}
