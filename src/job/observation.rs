//! State, events and observation time for one status or statistics request.

use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::spec::MetricsCollector;
use crate::time_util::{parse_rfc3339_utc_unix, unix_timestamp_now};
use crate::tracked_paths::MetricsFile;

use super::events::{
    JobEvent, JobEventsQuery, JobEventsReport, load_job_events_bounded, load_polled_events,
};
use super::metadata_io::read_json;
use super::model::SubmissionRecord;
use super::polling::STATUS_METRICS_TAIL_MAX_BYTES;
use super::record::is_regular_file_within_boundary;
use super::runtime_state::{RuntimeStateRead, ServiceRuntimeStateFile};
use super::sampler_protocol::SamplerMetaFile;
use super::telemetry::metrics_dir_for_record_bounded;

pub(crate) struct JobObservation {
    pub(super) boundary: Option<PathBuf>,
    pub(super) offline: bool,
    pub(super) archive_mode: bool,
    pub(super) state: RuntimeStateRead,
    pub(super) events: Option<JobEventsReport>,
    pub(super) observed_at: u64,
    pub(super) terminal_end: Option<u64>,
}

enum SampleTime {
    ReadTails,
    Measured(Option<u64>),
}

impl JobObservation {
    pub(super) fn for_status(record: &SubmissionRecord, archive_mode: bool) -> Self {
        let boundary = archive_mode.then_some(record.submit_dir.as_path());
        Self::load(
            record,
            boundary,
            archive_mode,
            archive_mode,
            true,
            SampleTime::ReadTails,
        )
    }

    pub(crate) fn for_polling(record: &SubmissionRecord, now: u64) -> Self {
        let state = RuntimeStateRead::load(record, None);
        let events = load_polled_events(record, STATUS_METRICS_TAIL_MAX_BYTES).ok();
        let terminal_end = state
            .state()
            .and_then(|s| s.job_finished_at)
            .or_else(|| {
                events
                    .as_ref()?
                    .events
                    .iter()
                    .rev()
                    .find(|e| e.kind == "job.finished")
                    .map(|e| e.ts_unix)
            })
            .or_else(|| state.state().and_then(|s| s.updated_at_unix));
        Self {
            boundary: None,
            offline: false,
            archive_mode: false,
            state,
            events,
            observed_at: now,
            terminal_end,
        }
    }

    pub(super) fn for_stats(
        record: &SubmissionRecord,
        offline: bool,
        archive_mode: bool,
        boundary: Option<&Path>,
    ) -> Self {
        // Live stats don't need events. Offline stats can run against a local
        // submission as well as a relocated archive with an explicit boundary.
        Self::load(
            record,
            boundary,
            offline,
            archive_mode,
            false,
            SampleTime::ReadTails,
        )
    }

    pub(super) fn for_measurement(
        record: &SubmissionRecord,
        offline: bool,
        archive_mode: bool,
        boundary: Option<&Path>,
        last_sampled_at: Option<u64>,
    ) -> Self {
        Self::load(
            record,
            boundary,
            offline,
            archive_mode,
            true,
            SampleTime::Measured(last_sampled_at),
        )
    }

    pub(crate) fn runtime_state(&self) -> Option<&ServiceRuntimeStateFile> {
        self.state.state()
    }

    pub(crate) fn event_rows(&self) -> &[JobEvent] {
        self.events
            .as_ref()
            .map_or(&[], |report| report.events.as_slice())
    }

    fn load(
        record: &SubmissionRecord,
        boundary: Option<&Path>,
        offline: bool,
        archive_mode: bool,
        include_events: bool,
        sample_time: SampleTime,
    ) -> Self {
        let boundary = boundary.map(|p| fs::canonicalize(p).unwrap_or_else(|_| p.to_owned()));
        let state = RuntimeStateRead::load(record, boundary.as_deref());
        let runtime = state.state();
        let finished = runtime.and_then(|s| s.job_finished_at);
        let events = if include_events || (offline && finished.is_none()) {
            load_job_events_bounded(record, &JobEventsQuery::default(), boundary.as_deref()).ok()
        } else {
            None
        };
        let rows = events.as_ref().map_or(&[][..], |r| r.events.as_slice());
        let end = finished.or_else(|| {
            rows.iter()
                .filter(|e| e.kind == "job.finished")
                .map(|e| e.ts_unix)
                .max()
        });
        let (observed_at, terminal_end) = if offline {
            let now = end.unwrap_or_else(|| {
                latest_observation(record, runtime, rows, boundary.as_deref(), sample_time)
            });
            (now, Some(now))
        } else {
            let fallback = end
                .or_else(|| {
                    runtime.and_then(|s| s.services.iter().filter_map(|svc| svc.finished_at).max())
                })
                .or_else(|| runtime.and_then(|s| s.updated_at_unix))
                .or_else(|| rows.iter().map(|e| e.ts_unix).max());
            (unix_timestamp_now(), fallback)
        };
        Self {
            boundary,
            offline,
            archive_mode,
            state,
            events,
            observed_at,
            terminal_end,
        }
    }
}

/// One service can terminate while others continue. In the absence of an
/// explicit end of the job, use the newest evidence from the selected attempt.
fn latest_observation(
    record: &SubmissionRecord,
    state: Option<&ServiceRuntimeStateFile>,
    events: &[JobEvent],
    boundary: Option<&Path>,
    sample_time: SampleTime,
) -> u64 {
    let service_times = state.into_iter().flat_map(|s| &s.services).flat_map(|s| {
        // A restart is a recorded event. Its backoff deadline is a future
        // target and cannot establish how long the job actually ran.
        [
            s.started_at,
            s.last_started_at,
            s.last_restarted_at,
            s.ready_at,
            s.finished_at,
            s.first_failure_at,
        ]
        .into_iter()
        .flatten()
        .chain(s.restart_failure_timestamps.iter().flatten().copied())
    });
    let last_measurement = match sample_time {
        SampleTime::ReadTails => {
            measurement_timestamp(&metrics_dir_for_record_bounded(record, boundary), boundary)
        }
        SampleTime::Measured(ts) => ts,
    };
    service_times
        .chain(state.and_then(|s| s.updated_at_unix))
        .chain(state.and_then(|s| s.job_started_at))
        .chain(events.iter().map(|e| e.ts_unix))
        .chain(last_measurement)
        .max()
        .unwrap_or(record.submitted_at)
}

fn measurement_timestamp(metrics: &Path, boundary: Option<&Path>) -> Option<u64> {
    let meta = MetricsFile::Meta.path_in(metrics);
    let last_collector = if is_regular_file_within_boundary(&meta, boundary) {
        read_json::<SamplerMetaFile>(&meta).ok().and_then(|meta| {
            meta.collectors
                .iter()
                .filter_map(|c| parse_rfc3339_utc_unix(c.last_sampled_at.as_deref()?))
                .max()
        })
    } else {
        None
    };
    let samples = MetricsCollector::ALL
        .iter()
        .map(|collector| collector.metrics_file())
        .chain(std::iter::once(MetricsFile::Coverage))
        .filter_map(|file| last_sample(&file.path_in(metrics), boundary));
    samples.chain(last_collector).max()
}

/// Only inspect a small suffix for a timestamp. The last line can be torn
/// if the archive was taken while the sampler was still appending.
fn last_sample(path: &Path, boundary: Option<&Path>) -> Option<u64> {
    #[derive(serde::Deserialize)]
    struct Timestamp {
        sampled_at: Option<String>,
        ts: Option<u64>,
    }
    const TAIL_BYTES: u64 = 64 * 1024;
    if !is_regular_file_within_boundary(path, boundary) {
        return None;
    }
    let mut file = File::open(path).ok()?;
    let start = file.metadata().ok()?.len().saturating_sub(TAIL_BYTES);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut bytes = Vec::new();
    file.take(TAIL_BYTES).read_to_end(&mut bytes).ok()?;
    let mut lines = bytes.rsplit(|&b| b == b'\n');
    if start > 0 {
        lines.next_back();
    }
    lines.find_map(|line| {
        let time: Timestamp = serde_json::from_slice(line).ok()?;
        time.ts
            .or_else(|| parse_rfc3339_utc_unix(time.sampled_at.as_deref()?))
    })
}
