//! Append-only supervisor lifecycle event log (`events.jsonl`) reader.
//!
//! Only the supervisor process (`SUPERVISOR_PID`) appends lines to
//! `<job_root>/events.jsonl` (or `<job_root>/attempts/<attempt>/events.jsonl`
//! for resume-enabled jobs). Each line carries a monotonic `seq`, `ts_unix`,
//! `attempt`, `kind`, and (for service events) a `log_offset` byte cursor into
//! the service's log file.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::tracked_paths;

use super::attention::EventCursor;
use super::model::SubmissionRecord;
use super::record::{
    attempt_events_path_for_record_bounded, events_path_for_record_bounded,
    is_regular_file_within_boundary, runtime_job_root_for_record,
};

/// Canonical `events.jsonl` event kinds emitted by the in-allocation
/// supervisor across the `job.*`, `service.*`, and `phase.*` namespaces.
pub const KNOWN_EVENT_KINDS: &[&str] = &[
    "job.started",
    "job.requeued",
    "job.graceful_stop_requested",
    "job.complete_on_triggered",
    "job.signal_forwarded",
    "job.signal_received",
    "job.stage_out_failed",
    "job.finished",
    "service.started",
    "service.ready",
    "service.readiness_failed",
    "service.restart_requested",
    "service.backoff",
    "service.restarted",
    "service.exited",
    "phase.entered",
    "phase.exited",
    "phase.overrun",
    "phase.too_short",
];

/// One append-only supervisor lifecycle event from `events.jsonl`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct JobEvent {
    /// Strictly increasing per-attempt sequence number (`1, 2, ...`).
    pub seq: u64,
    /// Unix timestamp (seconds) when the supervisor emitted the event.
    pub ts_unix: u64,
    /// Attempt index (`SLURM_RESTART_COUNT`, `0` for single-attempt runs).
    #[serde(default)]
    pub attempt: u32,
    /// Structured event kind (e.g. `job.started`, `service.ready`,
    /// `service.exited`, `job.signal_received`, `job.finished`).
    pub kind: String,
    /// Service name for `service.*` events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    /// Byte offset in the service log file at the moment this event was emitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_offset: Option<u64>,
    /// Exit code for `service.exited` or `job.finished`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Signal name for `job.signal_received` or `job.signal_forwarded`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<String>,
    /// Stop reason for `service.exited` (`cleanup`, `graceful_stop`, `completed_trigger`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    /// Terminal job status string for `job.finished`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_status: Option<String>,
    /// Compute node associated with the event (pseudonymized in exported bundles).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Semantic phase name for `phase.*` events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    /// Optional concurrent phase track name for `phase.*` events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track: Option<String>,
    /// 1-based iteration count for `phase.*` events (`1` for single-pass, `1..=k` for repeating phases).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_iteration: Option<u32>,
    /// Lower bound Unix timestamp (seconds) of the detection poll window for log/marker phase triggers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before_unix: Option<u64>,
    /// Trigger source for `phase.*` events (`service`, `marker`, `log`, `implicit`, `job_end`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_type: Option<String>,
    /// Elapsed phase duration in seconds at `phase.exited`, `phase.overrun`, or `phase.too_short`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_seconds: Option<u64>,
    /// Configured overrun warning threshold in seconds on `phase.overrun`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warn_after_seconds: Option<u64>,
    /// Configured minimum duration threshold in seconds on `phase.too_short`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_seconds: Option<u64>,
    /// Control request identifier for `job.graceful_stop_requested` or `service.restart_requested`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// Total restart count for `service.restarted`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_count: Option<u32>,
    /// Failure-triggered restart count for `service.restarted` / `service.backoff`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_restart_count: Option<u32>,
    /// Configured backoff duration in seconds for `service.backoff`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff_seconds: Option<u64>,
    /// Unix timestamp when backoff ends for `service.backoff`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff_until_unix: Option<u64>,
    /// Whether the attempt started as a resume (`job.started`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_resume: Option<bool>,
}

impl JobEvent {
    /// Returns `true` when this event represents an error or failure
    /// (unintentional nonzero service exit, failed job finish, readiness
    /// timeout, watchdog termination, or stage-out failure).
    #[must_use]
    pub fn is_failure(&self) -> bool {
        if self.kind.contains("fail")
            || self.kind.contains("error")
            || self.kind.contains("watchdog")
        {
            return true;
        }
        if self.kind == "service.exited" {
            return self.exit_code.is_some_and(|code| code != 0) && self.stop_reason.is_none();
        }
        if self.kind == "job.finished" {
            let nonzero = self.exit_code.is_some_and(|code| code != 0);
            let bad_status = self
                .job_status
                .as_deref()
                .is_some_and(|status| !status.eq_ignore_ascii_case("COMPLETED"));
            return nonzero || bad_status;
        }
        false
    }

    /// Returns `true` when this event represents a non-fatal warning
    /// (`phase.overrun`, `phase.too_short`, or `service.backoff`).
    #[must_use]
    pub fn is_warning(&self) -> bool {
        matches!(
            self.kind.as_str(),
            "phase.overrun" | "phase.too_short" | "service.backoff"
        )
    }
}

/// Filter options for reading `events.jsonl`.
#[derive(Debug, Clone, Default)]
pub struct JobEventsQuery {
    /// Return only events with `seq > since_seq`.
    pub since_seq: Option<u64>,
    /// Return only events matching this service name.
    pub service: Option<String>,
    /// Return only events whose `kind` starts with this prefix (e.g. `service.`).
    pub kind_prefix: Option<String>,
    /// Explicit attempt index under `attempts/<attempt>/events.jsonl`.
    pub attempt: Option<u32>,
    /// Maximum number of matching events to return (keeping the latest `limit`
    /// events when `since_seq` is unset, or the earliest `limit` after `since_seq`).
    pub limit: Option<usize>,
}

/// Read-only report returned by `hpc-compose events`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct JobEventsReport {
    /// Tracked job identifier.
    pub job_id: String,
    /// Resolved path to the job's `events.jsonl`.
    pub events_path: PathBuf,
    /// `true` when `events.jsonl` exists on disk.
    pub present: bool,
    /// Attempt index observed in the event stream, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    /// Highest `seq` present in `events.jsonl` (`0` when empty or absent).
    pub latest_seq: u64,
    /// Total valid JSONL event lines parsed from the file.
    pub parsed_jsonl_lines: usize,
    /// Count of malformed/corrupt non-empty JSONL lines skipped safely.
    pub skipped_jsonl_lines: usize,
    /// `true` when `events` was truncated by `--limit`.
    pub truncated: bool,
    /// Filtered supervisor lifecycle events in ascending `seq` order.
    pub events: Vec<JobEvent>,
}

/// Reads and filters `events.jsonl` for `record`, enforcing `archive_boundary`
/// when replaying an exported archive.
pub fn load_job_events_bounded(
    record: &SubmissionRecord,
    query: &JobEventsQuery,
    archive_boundary: Option<&Path>,
) -> Result<JobEventsReport> {
    load_events(record, query, archive_boundary, None)
}

/// Poll just the latest section of the event stream. A leading partial
/// record is discarded before reading the cursor or deriving phase activity.
pub(super) fn load_polled_events(record: &SubmissionRecord, bytes: u64) -> Result<JobEventsReport> {
    load_events(record, &JobEventsQuery::default(), None, Some(bytes))
}

fn load_events(
    record: &SubmissionRecord,
    query: &JobEventsQuery,
    archive_boundary: Option<&Path>,
    tail_bytes: Option<u64>,
) -> Result<JobEventsReport> {
    let (events_path, filter_attempt) = if let Some(attempt) = query.attempt {
        if let Some(attempt_path) =
            attempt_events_path_for_record_bounded(record, attempt, archive_boundary)
        {
            (attempt_path, Some(attempt))
        } else {
            let job_root = runtime_job_root_for_record(record);
            let attempts_dir = tracked_paths::attempts_dir(&job_root);
            if attempt == 0 && !attempts_dir.exists() {
                (
                    events_path_for_record_bounded(record, archive_boundary),
                    Some(0),
                )
            } else {
                let expected = tracked_paths::attempt_events_path(&tracked_paths::attempt_root(
                    &job_root, attempt,
                ));
                return Ok(JobEventsReport {
                    job_id: record.job_id.clone(),
                    events_path: expected,
                    present: false,
                    attempt: Some(attempt),
                    latest_seq: 0,
                    parsed_jsonl_lines: 0,
                    skipped_jsonl_lines: 0,
                    truncated: false,
                    events: Vec::new(),
                });
            }
        }
    } else {
        (
            events_path_for_record_bounded(record, archive_boundary),
            None,
        )
    };

    if !is_regular_file_within_boundary(&events_path, archive_boundary) {
        return Ok(JobEventsReport {
            job_id: record.job_id.clone(),
            events_path,
            present: false,
            attempt: query.attempt,
            latest_seq: 0,
            parsed_jsonl_lines: 0,
            skipped_jsonl_lines: 0,
            truncated: false,
            events: Vec::new(),
        });
    }

    let mut file = File::open(&events_path)
        .with_context(|| format!("failed to open {}", events_path.display()))?;
    let start = if let Some(budget) = tail_bytes {
        let start = file.metadata()?.len().saturating_sub(budget);
        file.seek(SeekFrom::Start(start))?;
        start
    } else {
        0
    };
    let mut reader = BufReader::new(file.take(tail_bytes.unwrap_or(u64::MAX)));
    if start > 0 {
        reader.skip_until(b'\n')?;
    }

    let report = parse_job_events_reader(
        &record.job_id,
        events_path.clone(),
        &mut reader,
        query,
        filter_attempt,
        start > 0,
    )?;

    #[cfg(test)]
    if let Some(budget) = tail_bytes {
        super::polling::track_read(&events_path, budget - reader.get_ref().limit(), true);
    }

    Ok(report)
}

/// Parses and filters newline-delimited supervisor events from any buffered
/// reader, shared by file-backed loading and in-memory fuzzing.
pub(super) fn parse_job_events_reader<R: BufRead>(
    job_id: &str,
    events_path: PathBuf,
    reader: &mut R,
    query: &JobEventsQuery,
    filter_attempt: Option<u32>,
    initially_truncated: bool,
) -> Result<JobEventsReport> {
    let mut latest_seq: u64 = 0;
    let mut latest_attempt: Option<u32> = filter_attempt;
    let mut parsed_jsonl_lines: usize = 0;
    let mut skipped_jsonl_lines: usize = 0;
    let mut matched: Vec<JobEvent> = Vec::new();

    for line in reader.by_ref().split(b'\n') {
        let line = line.with_context(|| format!("failed to read {}", events_path.display()))?;
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        match serde_json::from_slice::<JobEvent>(&line) {
            Ok(event) => {
                parsed_jsonl_lines += 1;
                if let Some(target_attempt) = filter_attempt
                    && event.attempt != target_attempt
                {
                    continue;
                }
                match latest_attempt {
                    None => {
                        latest_attempt = Some(event.attempt);
                        latest_seq = event.seq;
                    }
                    Some(cur_att) if event.attempt > cur_att => {
                        latest_attempt = Some(event.attempt);
                        latest_seq = event.seq;
                    }
                    Some(cur_att) if event.attempt == cur_att => {
                        if event.seq > latest_seq {
                            latest_seq = event.seq;
                        }
                    }
                    Some(_) => {}
                }
                if let Some(since) = query.since_seq
                    && event.seq <= since
                {
                    continue;
                }
                if let Some(svc) = query.service.as_deref()
                    && event.service.as_deref() != Some(svc)
                {
                    continue;
                }
                if let Some(prefix) = query.kind_prefix.as_deref()
                    && !event.kind.starts_with(prefix)
                {
                    continue;
                }
                matched.push(event);
            }
            Err(_) => {
                skipped_jsonl_lines += 1;
            }
        }
    }

    let mut truncated = initially_truncated;
    if let Some(limit) = query.limit
        && matched.len() > limit
    {
        truncated = true;
        if query.since_seq.is_some() {
            matched.truncate(limit);
        } else {
            let drain_count = matched.len() - limit;
            matched.drain(..drain_count);
        }
    }

    Ok(JobEventsReport {
        job_id: job_id.to_string(),
        events_path,
        present: true,
        attempt: latest_attempt,
        latest_seq,
        parsed_jsonl_lines,
        skipped_jsonl_lines,
        truncated,
        events: matched,
    })
}

/// Extracts the latest `(attempt, seq)` cursor from an already-loaded
/// [`JobEventsReport`], returning `None` if no valid events have been written.
#[must_use]
pub(super) fn cursor_from_events_report(report: &JobEventsReport) -> Option<EventCursor> {
    if !report.present || report.latest_seq == 0 {
        return None;
    }
    Some(EventCursor {
        attempt: report.attempt.unwrap_or(0),
        seq: report.latest_seq,
    })
}

/// Returns the latest `(attempt, seq)` cursor from `events.jsonl`, or `None` if
/// no valid events have been written yet.
#[cfg(test)]
pub(crate) fn load_latest_event_cursor_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> Option<EventCursor> {
    let report =
        load_job_events_bounded(record, &JobEventsQuery::default(), archive_boundary).ok()?;
    cursor_from_events_report(&report)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;

    use super::*;
    use crate::job::model::{SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind};

    fn test_record(root: &Path) -> SubmissionRecord {
        SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "9001".to_string(),
            submitted_at: 1_700_000_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            archived_script_path: None,
            script_sha256: None,
            cache_dir: root.join("cache"),
            runtime_root: Some(root.join(".hpc-compose")),
            batch_log: root.join("hpc-compose-9001.out"),
            batch_log_managed: false,
            service_name: None,
            command_override: None,
            service_logs: BTreeMap::new(),
            cached_artifacts: Vec::new(),
            artifact_export_dir: None,
            resume_dir: None,
            config_snapshot_yaml: None,
            provenance: None,
            cluster_profile: None,
            requested_walltime: None,
            slurm_array: None,
            lineage: None,
        }
    }

    #[test]
    fn loads_filters_and_counts_skipped_event_lines() {
        let dir = tempfile::tempdir().expect("tempdir");
        let record = test_record(dir.path());
        let job_root = dir.path().join(".hpc-compose").join("9001");
        fs::create_dir_all(&job_root).expect("job root");
        fs::write(
            job_root.join("events.jsonl"),
            concat!(
                "{\"seq\":1,\"ts_unix\":100,\"attempt\":0,\"kind\":\"job.started\",\"is_resume\":false}\n",
                "not-json\n",
                "{\"seq\":2,\"ts_unix\":101,\"attempt\":0,\"kind\":\"service.started\",\"service\":\"api\",\"log_offset\":0}\n",
                "{\"seq\":3,\"ts_unix\":105,\"attempt\":0,\"kind\":\"service.ready\",\"service\":\"api\",\"log_offset\":42}\n",
                "{\"seq\":4,\"ts_unix\":110,\"attempt\":0,\"kind\":\"job.finished\",\"job_status\":\"COMPLETED\",\"exit_code\":0}\n",
            ),
        )
        .expect("write events");

        let report = load_job_events_bounded(
            &record,
            &JobEventsQuery {
                since_seq: Some(1),
                service: Some("api".to_string()),
                ..JobEventsQuery::default()
            },
            None,
        )
        .expect("load events");
        assert!(report.present);
        assert_eq!(report.latest_seq, 4);
        assert_eq!(report.parsed_jsonl_lines, 4);
        assert_eq!(report.skipped_jsonl_lines, 1);
        assert_eq!(report.events.len(), 2);
        assert_eq!(report.events[0].seq, 2);
        assert_eq!(report.events[1].log_offset, Some(42));

        let cursor = load_latest_event_cursor_bounded(&record, None).expect("cursor");
        assert_eq!(cursor, EventCursor { attempt: 0, seq: 4 });

        // Legacy flat events.jsonl supports attempt=0 but never falls back for attempt=1.
        let flat_att0 = load_job_events_bounded(
            &record,
            &JobEventsQuery {
                attempt: Some(0),
                ..JobEventsQuery::default()
            },
            None,
        )
        .expect("attempt 0");
        assert!(flat_att0.present);
        assert_eq!(flat_att0.attempt, Some(0));
        assert_eq!(flat_att0.latest_seq, 4);

        let flat_att1 = load_job_events_bounded(
            &record,
            &JobEventsQuery {
                attempt: Some(1),
                ..JobEventsQuery::default()
            },
            None,
        )
        .expect("missing attempt 1");
        assert!(!flat_att1.present);
        assert_eq!(flat_att1.attempt, Some(1));
        assert!(flat_att1.events.is_empty());
        assert_eq!(flat_att1.latest_seq, 0);
    }

    #[test]
    fn explicit_attempt_never_falls_back_to_another_attempt_and_cursor_is_attempt_scoped() {
        let dir = tempfile::tempdir().expect("tempdir");
        let record = test_record(dir.path());
        let job_root = dir.path().join(".hpc-compose").join("9001");
        let att0 = job_root.join("attempts/0");
        let att1 = job_root.join("attempts/1");
        fs::create_dir_all(&att0).expect("att0");
        fs::create_dir_all(&att1).expect("att1");
        fs::write(
            att0.join("events.jsonl"),
            concat!(
                "{\"seq\":1,\"ts_unix\":100,\"attempt\":0,\"kind\":\"job.started\"}\n",
                "{\"seq\":9,\"ts_unix\":110,\"attempt\":0,\"kind\":\"job.finished\"}\n",
            ),
        )
        .expect("att0 events");
        fs::write(
            att1.join("events.jsonl"),
            concat!(
                "{\"seq\":1,\"ts_unix\":200,\"attempt\":1,\"kind\":\"job.started\"}\n",
                "{\"seq\":2,\"ts_unix\":205,\"attempt\":1,\"kind\":\"service.started\"}\n",
            ),
        )
        .expect("att1 events");

        // Requesting non-existent attempt 2 must return present=false, NOT attempt 1.
        let missing = load_job_events_bounded(
            &record,
            &JobEventsQuery {
                attempt: Some(2),
                ..JobEventsQuery::default()
            },
            None,
        )
        .expect("attempt 2");
        assert!(!missing.present);
        assert_eq!(missing.attempt, Some(2));
        assert!(missing.events.is_empty());

        // Cursor on latest attempt reports attempt 1, seq 2.
        let cursor = load_latest_event_cursor_bounded(&record, None).expect("cursor");
        assert_eq!(cursor, EventCursor { attempt: 1, seq: 2 });

        // Mixed-attempt flat stream scopes cursor to highest attempt.
        let mixed_dir = tempfile::tempdir().expect("mixed");
        let mixed_rec = test_record(mixed_dir.path());
        let mixed_root = mixed_dir.path().join(".hpc-compose").join("9001");
        fs::create_dir_all(&mixed_root).expect("mixed root");
        fs::write(
            mixed_root.join("events.jsonl"),
            concat!(
                "{\"seq\":10,\"ts_unix\":100,\"attempt\":0,\"kind\":\"job.finished\"}\n",
                "{\"seq\":2,\"ts_unix\":200,\"attempt\":1,\"kind\":\"job.started\"}\n",
            ),
        )
        .expect("mixed events");
        assert_eq!(
            load_latest_event_cursor_bounded(&mixed_rec, None),
            Some(EventCursor { attempt: 1, seq: 2 })
        );
    }

    #[test]
    fn known_event_kinds_cover_every_rendered_supervisor_event() {
        let render_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/render");
        let mut discovered = std::collections::BTreeSet::new();
        let mut stack = vec![render_dir];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(&dir).expect("read render dir").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if path.file_name().is_some_and(|n| n == "tests") {
                        continue;
                    }
                    stack.push(path);
                    continue;
                }
                if path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n == "tests.rs")
                {
                    continue;
                }
                let Ok(text) = fs::read_to_string(&path) else {
                    continue;
                };
                for marker in [
                    "append_event \"",
                    "append_phase_event \"",
                    "append_phase_event \\\"",
                ] {
                    let mut rest = text.as_str();
                    while let Some(idx) = rest.find(marker) {
                        rest = &rest[idx + marker.len()..];
                        let end = rest.find(['"', '\\']).unwrap_or(0);
                        let kind = &rest[..end];
                        if kind.contains('.') {
                            discovered.insert(kind.to_string());
                        }
                    }
                }
            }
        }
        let known: std::collections::BTreeSet<&str> = KNOWN_EVENT_KINDS.iter().copied().collect();
        assert_eq!(known.len(), KNOWN_EVENT_KINDS.len(), "duplicate kind");
        for kind in &discovered {
            assert!(
                known.contains(kind.as_str()),
                "rendered supervisor emits unregistered event kind `{kind}`"
            );
        }
        assert!(
            discovered.len() >= 15,
            "expected to discover supervisor event kinds, got {discovered:?}"
        );

        let failed_exit = JobEvent {
            seq: 1,
            ts_unix: 100,
            attempt: 0,
            kind: "service.exited".into(),
            service: Some("eval".into()),
            exit_code: Some(1),
            stop_reason: None,
            ..serde_json::from_str("{\"seq\":1,\"ts_unix\":100,\"kind\":\"service.exited\"}")
                .expect("base event")
        };
        assert!(failed_exit.is_failure());
        let stopped_exit = JobEvent {
            stop_reason: Some("completed_trigger".into()),
            ..failed_exit.clone()
        };
        assert!(!stopped_exit.is_failure());
        let watchdog_ev = JobEvent {
            kind: "service.watchdog_triggered".into(),
            exit_code: None,
            ..stopped_exit
        };
        assert!(watchdog_ev.is_failure());
    }
}
