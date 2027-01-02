use std::fs;
use std::io::Write;
use std::time::{Duration, Instant};

use regex::Regex;

use crate::job::model::{RequestedWalltime, SchedulerSource, SubmissionBackend};
use crate::job::record::{
    build_submission_record_with_backend, state_path_for_record, tracked_record,
    write_submission_record,
};
use crate::job::scheduler::{QueueDiagnostics, SchedulerOptions, SchedulerStatus};
use crate::time_util::unix_timestamp_now;

use super::queue_wait::{
    DEFAULT_POLL_INTERVAL, line_watch_scheduler_poll_interval, queue_reason_changed,
};
use super::tail::{
    MAX_PENDING_LOG_LINE_BYTES, build_cursors, drain_log_cursors,
    emit_grouped_initial_tail_filtered, emit_initial_tail, emit_initial_tail_filtered,
    flush_pending_cursor_line, flush_pending_cursors_filtered, tail_lines_with_end_offset,
    utf8_safe_split_point,
};
use super::*;

#[test]
fn log_helpers_cover_selection_cursors_and_local_watch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    fs::write(
        &compose,
        format!(
            "name: demo\nservices:\n  api:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
            local_image.display(),
            tmpdir.path().join("cache").display()
        ),
    )
    .expect("compose");
    let runtime_plan =
        crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let script_path = tmpdir.path().join("job.local.sh");
    let record = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &script_path,
        &runtime_plan,
        "local-logs-123",
        SubmissionBackend::Local,
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    let api_log = record.service_logs.get("api").expect("api log");
    if let Some(parent) = api_log.parent() {
        fs::create_dir_all(parent).expect("log dir");
    }
    fs::write(api_log, "boot\nready\npartial").expect("api log");

    let selected = selected_service_logs(&record, Some("api")).expect("selected");
    assert_eq!(selected.len(), 1);
    assert!(
        selected_service_logs(&record, Some("missing"))
            .expect_err("missing service")
            .to_string()
            .contains("service 'missing' not found in tracked job")
    );

    let mut rendered = Vec::new();
    emit_initial_tail(&selected, 2, &mut rendered).expect("emit initial");
    let rendered = String::from_utf8(rendered).expect("utf8");
    assert!(rendered.contains("api") && rendered.contains("ready"));

    let mut cursors = build_cursors(&selected);
    fs::write(api_log, "boot\nready\npartial\nnext\n").expect("append api log");
    let mut followed = Vec::new();
    assert!(drain_log_cursors(&mut cursors, &mut followed).expect("drain"));
    let followed = String::from_utf8(followed).expect("utf8");
    assert!(followed.contains("api") && followed.contains("next"));

    let state_path = state_path_for_record(&record);
    if let Some(parent) = state_path.parent() {
        fs::create_dir_all(parent).expect("state dir");
    }
    fs::write(
        &state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": SubmissionBackend::Local,
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "supervisor_pid": serde_json::Value::Null,
            "services": [],
        }))
        .expect("state json"),
    )
    .expect("write state");

    let mut sink = PlainLogSink::new(Vec::new());
    let outcome = watch_submission_with_sink(
        &record,
        Some("api"),
        &SchedulerOptions {
            squeue_bin: "/definitely/missing-squeue".into(),
            sacct_bin: "/definitely/missing-sacct".into(),
        },
        1,
        &mut sink,
    )
    .expect("watch local");
    assert!(matches!(outcome, WatchOutcome::Completed(_)));
    let watch_out = String::from_utf8(sink.into_inner()).expect("utf8");
    assert!(watch_out.contains("watching job"), "{watch_out}");
}

#[test]
fn tail_lines_handles_missing_zero_and_short_logs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = tmpdir.path().join("missing.log");
    assert!(tail_lines(&missing, 10).expect("missing log").is_empty());

    let log = tmpdir.path().join("app.log");
    fs::write(&log, "one\ntwo\n").expect("log");
    assert!(tail_lines(&log, 0).expect("zero lines").is_empty());
    assert_eq!(
        tail_lines(&log, 10).expect("short log"),
        vec!["one".to_string(), "two".to_string()]
    );
    assert_eq!(
        tail_lines(&log, 1).expect("last line"),
        vec!["two".to_string()]
    );
}

#[test]
fn tail_lines_reads_only_needed_suffix_and_decodes_lossily() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("large.log");
    let mut bytes = Vec::new();
    for index in 0..5_000 {
        bytes.extend_from_slice(format!("line-{index}\n").as_bytes());
    }
    bytes.extend_from_slice(b"bad-\xff\nlast\n");
    fs::write(&log, bytes).expect("large log");

    let tailed = tail_lines(&log, 2).expect("tail large log");

    assert_eq!(tailed, vec!["bad-\u{fffd}".to_string(), "last".to_string()]);
}

#[test]
fn tail_lines_preserves_shared_edge_matrix() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("edge.log");

    fs::write(&log, []).expect("empty log");
    assert_eq!(
        tail_lines(&log, 3).expect("empty tail"),
        Vec::<String>::new()
    );

    fs::write(&log, "alpha\nβeta\n終").expect("log without trailing newline");
    assert_eq!(
        tail_lines(&log, 4).expect("fewer lines than limit"),
        vec!["alpha", "βeta", "終"]
    );
    assert_eq!(
        tail_lines(&log, 3).expect("exact line limit"),
        vec!["alpha", "βeta", "終"]
    );
    assert_eq!(
        tail_lines(&log, 2).expect("more lines than limit"),
        vec!["βeta", "終"]
    );
    assert_eq!(
        tail_lines(&log, 0).expect("zero limit"),
        Vec::<String>::new()
    );

    fs::write(&log, "alpha\nβeta\n終\n").expect("log with trailing newline");
    assert_eq!(
        tail_lines(&log, 3).expect("trailing newline"),
        vec!["alpha", "βeta", "終"]
    );
}

#[test]
fn parse_log_since_duration_accepts_compact_units() {
    assert_eq!(parse_log_since_duration("30s").expect("30s"), 30);
    assert_eq!(parse_log_since_duration("15m").expect("15m"), 900);
    assert_eq!(parse_log_since_duration("2h").expect("2h"), 7_200);
    assert_eq!(parse_log_since_duration("1d").expect("1d"), 86_400);
    assert_eq!(parse_log_since_duration("1h30m").expect("compound"), 5_400);
    assert_eq!(parse_log_since_duration("42").expect("seconds"), 42);
    assert!(parse_log_since_duration("").is_err());
    assert!(parse_log_since_duration("0").is_err());
    assert!(parse_log_since_duration("7q").is_err());
    assert!(parse_log_since_duration("7m30").is_err());
}

#[test]
fn parse_queue_warn_after_duration_accepts_compact_units_and_zero() {
    assert_eq!(
        parse_queue_warn_after_duration("30s").expect("30s"),
        Some(30)
    );
    assert_eq!(
        parse_queue_warn_after_duration("15m").expect("15m"),
        Some(900)
    );
    assert_eq!(
        parse_queue_warn_after_duration("1h30m").expect("compound"),
        Some(5_400)
    );
    assert_eq!(parse_queue_warn_after_duration("0").expect("0"), None);
    assert_eq!(parse_queue_warn_after_duration("0s").expect("0s"), None);
    assert!(parse_queue_warn_after_duration("").is_err());
    assert!(parse_queue_warn_after_duration("7q").is_err());
    assert!(parse_queue_warn_after_duration("7m30").is_err());
}

#[test]
fn read_new_lines_buffers_partials_crlf_and_truncation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("api.log");
    fs::write(&log, "one\r\ntwo").expect("initial log");
    let mut cursor = LogCursor {
        service_name: "api".into(),
        path: log.clone(),
        offset: 0,
        pending: Vec::new(),
    };

    assert_eq!(
        read_new_lines(&mut cursor).expect("first read"),
        vec!["one".to_string()]
    );
    assert_eq!(cursor.pending, b"two");

    std::fs::OpenOptions::new()
        .append(true)
        .open(&log)
        .expect("open append")
        .write_all(b"\r\nthree\n")
        .expect("append");
    assert_eq!(
        read_new_lines(&mut cursor).expect("second read"),
        vec!["two".to_string(), "three".to_string()]
    );
    assert!(cursor.pending.is_empty());

    fs::write(&log, "reset\n").expect("truncate log");
    assert_eq!(
        read_new_lines(&mut cursor).expect("truncated read"),
        vec!["reset".to_string()]
    );

    let mut missing = LogCursor {
        service_name: "api".into(),
        path: tmpdir.path().join("gone.log"),
        offset: 42,
        pending: b"partial".to_vec(),
    };
    assert!(
        read_new_lines(&mut missing)
            .expect("missing read")
            .is_empty()
    );
    assert_eq!(missing.pending, b"partial");
}

#[test]
fn emit_initial_tail_interleaves_multiple_services_with_unequal_lengths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let api = tmpdir.path().join("api.log");
    let worker = tmpdir.path().join("worker.log");
    fs::write(&api, "api-one\napi-two\n").expect("api log");
    fs::write(&worker, "worker-only\n").expect("worker log");
    let selected = vec![("api".to_string(), api), ("worker".to_string(), worker)];

    let mut rendered = Vec::new();
    emit_initial_tail(&selected, 2, &mut rendered).expect("emit");
    let rendered = String::from_utf8(rendered).expect("utf8");

    assert!(rendered.contains("api-one"));
    assert!(rendered.contains("api-two"));
    assert!(rendered.contains("worker-only"));
    assert!(rendered.find("api-one") < rendered.find("api-two"));
}

#[test]
fn translate_pending_reason_explains_common_slurm_codes() {
    let cases = [
        ("Priority", Some("queued behind higher-priority jobs")),
        (
            "Resources",
            Some("waiting for enough nodes or resources to free up"),
        ),
        (
            "ReqNodeNotAvail, UnavailableNodes:gpu[01-04]",
            Some("requested nodes are unavailable (down, drained, or reserved)"),
        ),
        (
            "PartitionTimeLimit",
            Some(
                "requested walltime exceeds the partition limit; lower slurm.time or pick another partition",
            ),
        ),
        (
            "PartitionDown",
            Some("the partition is down or inactive; the job starts once it is back"),
        ),
        (
            "PartitionInactive",
            Some("the partition is down or inactive; the job starts once it is back"),
        ),
        (
            "DependencyNeverSatisfied",
            Some("a job dependency can never be satisfied; cancel and resubmit"),
        ),
        ("Dependency", Some("waiting for a job dependency to finish")),
        ("BeginTime", Some("waiting for its requested begin time")),
        (
            "JobHeldUser",
            Some("held by the user; release it with `scontrol release <job-id>`"),
        ),
        ("JobHeldAdmin", Some("held by an administrator")),
        (
            "Reservation",
            Some("waiting for its advance reservation to start"),
        ),
        (
            "BadConstraints",
            Some("no node can satisfy the requested constraints"),
        ),
        (
            "QOSMaxGRESPerUser",
            Some("a QOS limit is reached; the job starts when usage drops below it"),
        ),
        (
            "QOSGrpCpuLimit",
            Some("a QOS limit is reached; the job starts when usage drops below it"),
        ),
        (
            "AssocGrpGRES",
            Some("an account limit is reached; the job starts when usage drops below it"),
        ),
        (
            "AssocMaxJobsLimit",
            Some("an account limit is reached; the job starts when usage drops below it"),
        ),
        ("  Priority  ", Some("queued behind higher-priority jobs")),
        ("None", None),
        ("SomethingNew", None),
        ("", None),
    ];
    for (reason, expected) in cases {
        assert_eq!(translate_pending_reason(reason), expected, "{reason:?}");
    }
}

#[test]
fn queue_backoff_interval_polls_fast_first_then_backs_off() {
    let schedule = [
        (0, 1),
        (9, 1),
        (10, 5),
        (119, 5),
        (120, 15),
        (599, 15),
        (600, 30),
        (86_400, 30),
    ];
    for (waited, expected) in schedule {
        assert_eq!(
            queue_backoff_interval(Duration::from_secs(waited)),
            Duration::from_secs(expected),
            "after {waited}s"
        );
    }
}

#[test]
fn queue_diagnostic_lines_translate_reason_and_mark_estimates() {
    assert!(queue_diagnostic_lines(None).is_empty());
    let diagnostics = QueueDiagnostics {
        pending_reason: Some("Priority".into()),
        eligible_time: Some("2026-12-06T10:00:00".into()),
        start_time: Some("2026-12-06T12:30:00".into()),
    };
    assert_eq!(
        queue_diagnostic_lines(Some(&diagnostics)),
        vec![
            "  pending reason: Priority (queued behind higher-priority jobs)".to_string(),
            "  eligible time: 2026-12-06T10:00:00".to_string(),
            "  start time: 2026-12-06T12:30:00 (estimated)".to_string(),
        ]
    );
    let unknown = QueueDiagnostics {
        pending_reason: Some("Unlisted".into()),
        eligible_time: None,
        start_time: None,
    };
    assert_eq!(
        queue_diagnostic_lines(Some(&unknown)),
        vec!["  pending reason: Unlisted".to_string()]
    );
}

#[test]
fn line_watch_detaches_with_the_previous_status_once_interrupted() {
    let running = SchedulerStatus {
        state: "RUNNING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let mut last_status = Some(running.clone());
    assert_eq!(detach_before_next_poll(&mut last_status), None);
    assert_eq!(last_status.as_ref(), Some(&running), "kept while running");

    let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
    assert_eq!(
        detach_before_next_poll(&mut last_status),
        Some(WatchOutcome::Interrupted(running))
    );
    // Before the first poll there is no status to report: the caller
    // probes once and applies its post-probe interrupt check.
    assert_eq!(detach_before_next_poll(&mut None), None);
}

#[test]
fn poll_interval_validates_and_clamps_internal_override() {
    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let previous = std::env::var_os("HPC_COMPOSE_INTERNAL_POLL_MS");
    let set_var = |value: Option<&str>| unsafe {
        match value {
            Some(v) => std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", v),
            None => std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS"),
        }
    };

    for bad in [None, Some(""), Some("0"), Some("abc"), Some("-5")] {
        set_var(bad);
        assert_eq!(poll_interval(), DEFAULT_POLL_INTERVAL, "case {bad:?}");
    }
    set_var(Some("1"));
    assert_eq!(poll_interval(), Duration::from_millis(10));
    set_var(Some("40"));
    assert_eq!(poll_interval(), Duration::from_millis(40));
    set_var(Some("120000"));
    assert_eq!(poll_interval(), Duration::from_millis(60_000));

    unsafe {
        match previous {
            Some(v) => std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", v),
            None => std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS"),
        }
    }
}

#[test]
fn watch_running_backoff_and_line_watch_scheduler_interval_schedules() {
    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let prev_internal = std::env::var_os("HPC_COMPOSE_INTERNAL_POLL_MS");
    let prev_refresh = std::env::var_os("HPC_COMPOSE_WATCH_REFRESH_MS");
    unsafe {
        std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS");
        std::env::remove_var("HPC_COMPOSE_WATCH_REFRESH_MS");
    }

    for (secs, expected) in [
        (0, 5),
        (599, 5),
        (600, 15),
        (1_799, 15),
        (1_800, 30),
        (86_400, 30),
    ] {
        assert_eq!(
            watch_running_backoff_interval(Duration::from_secs(secs)),
            Duration::from_secs(expected),
            "running for {secs}s"
        );
    }

    let running = SchedulerStatus {
        state: "RUNNING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let pending = SchedulerStatus {
        state: "PENDING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    assert_eq!(
        line_watch_scheduler_poll_interval(None, Duration::from_secs(0)),
        Duration::from_secs(1)
    );
    assert_eq!(
        line_watch_scheduler_poll_interval(Some(&pending), Duration::from_secs(5)),
        Duration::from_secs(1)
    );
    assert_eq!(
        line_watch_scheduler_poll_interval(Some(&pending), Duration::from_secs(15)),
        Duration::from_secs(5)
    );
    assert_eq!(
        line_watch_scheduler_poll_interval(Some(&running), Duration::from_secs(30)),
        Duration::from_secs(5)
    );
    assert_eq!(
        line_watch_scheduler_poll_interval(Some(&running), Duration::from_secs(700)),
        Duration::from_secs(15)
    );
    assert_eq!(
        line_watch_scheduler_poll_interval(Some(&running), Duration::from_secs(2_000)),
        Duration::from_secs(30)
    );

    unsafe {
        std::env::set_var("HPC_COMPOSE_WATCH_REFRESH_MS", "250");
    }
    assert_eq!(
        line_watch_scheduler_poll_interval(Some(&running), Duration::from_secs(2_000)),
        Duration::from_millis(250)
    );

    unsafe {
        match prev_internal {
            Some(v) => std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", v),
            None => std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS"),
        }
        match prev_refresh {
            Some(v) => std::env::set_var("HPC_COMPOSE_WATCH_REFRESH_MS", v),
            None => std::env::remove_var("HPC_COMPOSE_WATCH_REFRESH_MS"),
        }
    }
}

#[cfg(unix)]
#[test]
fn watch_submission_decouples_log_tailing_from_scheduler_polling_and_avoids_per_tick_sacct() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let prev_internal = std::env::var_os("HPC_COMPOSE_INTERNAL_POLL_MS");
    let prev_refresh = std::env::var_os("HPC_COMPOSE_WATCH_REFRESH_MS");
    unsafe {
        std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", "25");
        std::env::set_var("HPC_COMPOSE_WATCH_REFRESH_MS", "200");
    }

    let tmp = tempfile::tempdir().expect("tmp");
    let compose = tmp.path().join("compose.yaml");
    let local_image = tmp.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    fs::write(
        &compose,
        format!(
            "name: demo\nservices:\n  api:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
            local_image.display(),
            tmp.path().join("cache").display()
        ),
    )
    .expect("write compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = build_submission_record_with_backend(
        &compose,
        tmp.path(),
        &tmp.path().join("job.sbatch"),
        &plan,
        "99901",
        SubmissionBackend::Slurm,
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let log_path = record.service_logs.get("api").expect("api log").clone();
    fs::create_dir_all(log_path.parent().expect("log parent")).expect("log dir");
    fs::write(&log_path, "boot\n").expect("seed log");

    let squeue_calls = tmp.path().join("squeue.calls");
    let sacct_calls = tmp.path().join("sacct.calls");
    let squeue = tmp.path().join("squeue");
    let sacct = tmp.path().join("sacct");

    // Report RUNNING for the first 3 squeue calls, then exit queue on call 4.
    fs::write(
        &squeue,
        format!(
            "#!/bin/sh\necho call >> '{}'\ncount=$(wc -l < '{}')\nif [ \"$count\" -le 3 ]; then\n  echo 'RUNNING|None|2026-12-06T10:01:00'\nfi\n",
            squeue_calls.display(),
            squeue_calls.display()
        ),
    )
    .expect("write squeue");
    fs::write(
        &sacct,
        format!(
            "#!/bin/sh\necho call >> '{}'\ncount=$(wc -l < '{}')\nif [ \"$count\" -le 3 ]; then\n  echo 'RUNNING|2026-12-06T10:00:00|2026-12-06T10:01:00|None'\nelse\n  echo 'COMPLETED|2026-12-06T10:00:00|2026-12-06T10:01:00|None'\nfi\n",
            sacct_calls.display(),
            squeue_calls.display()
        ),
    )
    .expect("write sacct");
    for bin in [&squeue, &sacct] {
        fs::set_permissions(bin, fs::Permissions::from_mode(0o755)).expect("chmod");
    }

    let options = SchedulerOptions {
        squeue_bin: squeue.display().to_string(),
        sacct_bin: sacct.display().to_string(),
    };

    let started = Instant::now();
    let mut sink = PlainLogSink::new(Vec::new());
    let outcome = watch_submission_with_sink(&record, None, &options, 10, &mut sink);

    unsafe {
        match prev_internal {
            Some(v) => std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", v),
            None => std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS"),
        }
        match prev_refresh {
            Some(v) => std::env::set_var("HPC_COMPOSE_WATCH_REFRESH_MS", v),
            None => std::env::remove_var("HPC_COMPOSE_WATCH_REFRESH_MS"),
        }
    }

    let outcome = outcome.expect("watch completed");
    assert!(
        matches!(outcome, WatchOutcome::Completed(ref s) if s.state == "COMPLETED"),
        "unexpected outcome: {outcome:?}"
    );
    let squeue_count = fs::read_to_string(&squeue_calls)
        .expect("squeue calls")
        .lines()
        .count();
    let sacct_count = fs::read_to_string(&sacct_calls)
        .expect("sacct calls")
        .lines()
        .count();
    assert_eq!(squeue_count, 4, "expected 3 RUNNING polls + 1 exit poll");
    assert_eq!(
        sacct_count, 2,
        "sacct must run only once while RUNNING and once on terminal transition (not every tick)"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(450),
        "scheduler probes must honor the 200ms refresh cadence independently of the 25ms log poll interval (elapsed: {:?})",
        started.elapsed()
    );
}

#[test]
fn emit_grouped_initial_tail_groups_each_service_into_its_own_section() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let server = tmpdir.path().join("server.log");
    let client = tmpdir.path().join("client.log");
    fs::write(&server, "booting\nready\nstopping\n").expect("server log");
    fs::write(&client, "connecting\ndone\n").expect("client log");
    let selected = vec![
        ("server".to_string(), server),
        ("client".to_string(), client),
    ];
    let mut sink = PlainLogSink::new(Vec::new());
    emit_grouped_initial_tail_filtered(&selected, 10, None, None, &mut sink).expect("grouped tail");
    let text = String::from_utf8(sink.into_inner()).expect("utf8");
    assert!(text.contains("server (3 lines)"), "{text}");
    assert!(text.contains("client (2 lines)"), "{text}");
    // All server lines appear together before the client section starts.
    assert!(
        text.find("stopping").unwrap() < text.find("client (2 lines)").unwrap(),
        "services must not be interleaved line-by-line:\n{text}"
    );
    assert!(
        text.find("client (2 lines)").unwrap() < text.find("connecting").unwrap(),
        "{text}"
    );
}

#[test]
fn read_new_lines_preserves_split_utf8_handles_cr_progress_bounds_pending_and_flushes_terminal() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("utf8.log");
    // Write first half of 4-byte UTF-8 emoji '🚀' (F0 9F 9A 80) across polls.
    let part1 = [b'o', b'k', b' ', 0xF0, 0x9F];
    let part2 = [0x9A, 0x80, b'\n'];
    fs::write(&log, part1).expect("part1");
    let mut cursor = LogCursor {
        service_name: "train".into(),
        path: log.clone(),
        offset: 0,
        pending: Vec::new(),
    };
    assert!(read_new_lines(&mut cursor).expect("poll1").is_empty());
    assert_eq!(cursor.offset, part1.len() as u64);

    fs::OpenOptions::new()
        .append(true)
        .open(&log)
        .expect("open")
        .write_all(&part2)
        .expect("part2");
    assert_eq!(
        read_new_lines(&mut cursor).expect("poll2"),
        vec!["ok 🚀".to_string()]
    );
    assert_eq!(cursor.offset, (part1.len() + part2.len()) as u64);

    // CR-only progress bar lines split cleanly and trailing partial flushes on terminal.
    fs::OpenOptions::new()
        .append(true)
        .open(&log)
        .expect("open")
        .write_all(b"10%\r20%\r30%")
        .expect("progress");
    assert_eq!(
        read_new_lines(&mut cursor).expect("poll progress"),
        vec!["10%".to_string(), "20%".to_string()]
    );
    assert_eq!(
        flush_pending_cursor_line(&mut cursor),
        Some("30%".to_string())
    );
    assert!(cursor.pending.is_empty());

    // Overlong line without newline stays bounded in `cursor.pending`.
    let huge = vec![b'x'; MAX_PENDING_LOG_LINE_BYTES + 128];
    fs::OpenOptions::new()
        .append(true)
        .open(&log)
        .expect("open")
        .write_all(&huge)
        .expect("huge");
    let emitted = read_new_lines(&mut cursor).expect("poll huge");
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].len(), MAX_PENDING_LOG_LINE_BYTES);
    assert_eq!(cursor.pending.len(), 128);
}

#[test]
fn initial_tail_returns_exact_read_offset_cursor_without_re_stating() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("api.log");
    fs::write(&log, "line1\nline2\n").expect("write");
    let selected = vec![("api".to_string(), log.clone())];
    let mut sink = PlainLogSink::new(Vec::new());
    let mut cursors =
        emit_initial_tail_filtered(&selected, 1, None, None, &mut sink).expect("tail");
    assert_eq!(cursors.len(), 1);
    assert_eq!(cursors[0].offset, 12);

    fs::OpenOptions::new()
        .append(true)
        .open(&log)
        .expect("open")
        .write_all(b"line3\n")
        .expect("append");
    assert_eq!(
        read_new_lines(&mut cursors[0]).expect("follow"),
        vec!["line3".to_string()]
    );
}

#[test]
fn runtime_state_notify_signals_ignores_historical_failure_after_recovery() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let record = tracked_record(&compose, "4441", 100, "main");
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().unwrap()).expect("dir");
    let completed_sched = SchedulerStatus {
        state: "COMPLETED".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: false,
        detail: None,
    };
    let running_sched = SchedulerStatus {
        state: "RUNNING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };

    // Service had a historical failure, restarted, and recovered cleanly with exit 0.
    fs::write(
        &state_path,
        serde_json::json!({
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "services": [{
                "service_name": "worker",
                "completed_successfully": true,
                "last_exit_code": 0,
                "first_failure_at": 110,
                "first_failure_exit_code": 1
            }]
        })
        .to_string(),
    )
    .expect("write state");
    let (_, alert) = runtime_state_notify_signals(&record, &completed_sched);
    assert_eq!(
        alert, None,
        "recovered service with historical first_failure_exit_code must not alert"
    );

    // Service currently in restart backoff after a transient failure must not alert as failed.
    fs::write(
        &state_path,
        serde_json::json!({
            "job_status": "RUNNING",
            "services": [{
                "service_name": "worker",
                "completed_successfully": false,
                "last_exit_code": 1,
                "backoff_until_unix": 200,
                "first_failure_at": 110,
                "first_failure_exit_code": 1
            }]
        })
        .to_string(),
    )
    .expect("write retrying state");
    let (_, alert) = runtime_state_notify_signals(&record, &running_sched);
    assert_eq!(
        alert, None,
        "service actively restarting in backoff must not trigger failed alert"
    );

    // Currently failed service (exited non-zero, no active launcher or backoff) still triggers alert.
    fs::write(
        &state_path,
        serde_json::json!({
            "job_status": "FAILED",
            "job_exit_code": 1,
            "services": [{
                "service_name": "worker",
                "completed_successfully": false,
                "last_exit_code": 1,
                "first_failure_at": 110,
                "first_failure_exit_code": 1
            }]
        })
        .to_string(),
    )
    .expect("write failed state");
    let (_, alert) = runtime_state_notify_signals(&record, &running_sched);
    assert_eq!(alert.as_deref(), Some("service worker failed"));
}

#[test]
fn queue_wait_helpers_noop_reporter_and_duration_parser_cover_all_branches() {
    let diag = QueueDiagnostics {
        pending_reason: Some("Priority".into()),
        eligible_time: Some("2026-01-01T00:01:00".into()),
        start_time: Some("2026-01-01T00:05:00".into()),
    };
    let msg = pending_queue_warning_message("99", 120, Some(&diag));
    assert!(msg.contains("pending reason: Priority"));
    assert!(msg.contains("eligible time: 2026-01-01T00:01:00"));
    assert!(msg.contains("start time: 2026-01-01T00:05:00"));
    assert!(!pending_queue_warning_message("99", 120, None).contains("pending reason"));

    let status = SchedulerStatus {
        state: "PENDING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let update = QueueWaitUpdate {
        job_id: "99",
        status: &status,
        diagnostics: Some(&diag),
        waited: Duration::from_secs(5),
    };
    let noop = NoopQueueWaitReporter;
    noop.on_waiting("99");
    noop.on_state_change(&update);
    noop.on_reason_change(&update);
    noop.on_tick(&update);
    noop.on_pending_warning(&msg);
    noop.on_done(&status);

    assert!(!queue_reason_changed(Some(&diag), Some(&diag)));
    assert!(queue_reason_changed(None, Some(&diag)));

    // Compact duration parser: valid forms + every rejection branch.
    assert_eq!(parse_log_since_duration("1d2h3m4s").unwrap(), 93_784);
    assert_eq!(parse_queue_warn_after_duration("0").unwrap(), None);
    assert_eq!(parse_queue_warn_after_duration("30").unwrap(), Some(30));
    assert!(parse_log_since_duration("").is_err());
    assert!(parse_log_since_duration("0").is_err());
    assert!(parse_log_since_duration("m").is_err());
    assert!(parse_log_since_duration("0m").is_err());
    assert!(parse_log_since_duration("5w").is_err());
    assert!(parse_log_since_duration("5m10").is_err());
    assert!(parse_queue_warn_after_duration("5m10").is_err());
}

#[test]
fn cursor_flushing_utf8_splitting_and_tail_edge_cases() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = tmpdir.path().join("missing.log");
    let mut cursor = LogCursor {
        service_name: "api".into(),
        path: missing.clone(),
        offset: 0,
        pending: b"partial-match\r\r".to_vec(),
    };
    assert!(read_new_lines(&mut cursor).unwrap().is_empty());

    let re_miss = Regex::new("nope").unwrap();
    let mut sink = PlainLogSink::new(Vec::new());
    assert!(
        !flush_pending_cursors_filtered(
            std::slice::from_mut(&mut cursor),
            Some(&re_miss),
            &mut sink,
        )
        .unwrap()
    );
    assert!(sink.writer.is_empty());

    cursor.pending = b"final-line\r".to_vec();
    let re_hit = Regex::new("final").unwrap();
    assert!(
        flush_pending_cursors_filtered(
            std::slice::from_mut(&mut cursor),
            Some(&re_hit),
            &mut sink,
        )
        .unwrap()
    );
    let rendered = String::from_utf8(sink.into_inner()).unwrap();
    assert!(rendered.contains("final-line"));

    // utf8_safe_split_point: zero limit, multi-byte boundary walkback, invalid utf-8 fallback.
    assert_eq!(utf8_safe_split_point(b"abc", 0), 0);
    let multibyte = "aé".as_bytes(); // [b'a', 0xc3, 0xa9]
    assert_eq!(utf8_safe_split_point(multibyte, 2), 1);
    assert_eq!(utf8_safe_split_point(&[0xff, 0xfe, 0xfd, 0xfc], 4), 4);

    // read_new_lines: standalone '\r' progress update, trailing '\r', and file truncation reset.
    let log_path = tmpdir.path().join("prog.log");
    fs::write(&log_path, b"step 1\rstep 2\r\nend\r").unwrap();
    let mut c2 = LogCursor {
        service_name: "api".into(),
        path: log_path.clone(),
        offset: 0,
        pending: Vec::new(),
    };
    let lines = read_new_lines(&mut c2).unwrap();
    assert_eq!(lines, vec!["step 1", "step 2"]);
    assert_eq!(c2.pending, b"end\r");
    // Truncate file to smaller size -> resets offset and clears pending.
    fs::write(&log_path, b"fresh\n").unwrap();
    let lines2 = read_new_lines(&mut c2).unwrap();
    assert_eq!(lines2, vec!["fresh"]);

    // tail_lines_with_end_offset: missing file, empty file, lines == 0, and directory error.
    assert_eq!(
        tail_lines_with_end_offset(&missing, 10).unwrap(),
        (vec![], 0)
    );
    let empty = tmpdir.path().join("empty.log");
    fs::write(&empty, b"").unwrap();
    assert_eq!(tail_lines_with_end_offset(&empty, 10).unwrap(), (vec![], 0));
    assert_eq!(
        tail_lines_with_end_offset(&log_path, 0).unwrap().0,
        Vec::<String>::new()
    );
    assert!(tail_lines_with_end_offset(tmpdir.path(), 5).is_err());
}

#[test]
fn print_logs_archive_mode_and_watch_local_failed_with_walltime_and_notify_signals() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "").unwrap();
    let mut record = tracked_record(&compose, "local-901", 1_700_000_000, "main");
    record.backend = SubmissionBackend::Local;
    record.requested_walltime = Some(RequestedWalltime {
        original: "01:00:00".into(),
        seconds: 3_600,
    });
    let log_dir = tmpdir.path().join("logs");
    fs::create_dir_all(&log_dir).unwrap();
    let api_log = log_dir.join("api.log");
    let worker_log = log_dir.join("worker.log");
    record.service_logs.clear();
    record.service_logs.insert("api".into(), api_log.clone());
    record
        .service_logs
        .insert("worker".into(), worker_log.clone());
    write_submission_record(&record).unwrap();

    // 1. Archive mode with no log files present prints the archive omission notice cleanly.
    let base_opts = LogPrintOptions {
        service: None,
        lines: 10,
        follow: false,
        grep: None,
        since_seconds: Some(60),
    };
    let mut archive_missing_sink = PlainLogSink::new(Vec::new());
    stream_logs_with_archive_mode(&record, &base_opts, true, &mut archive_missing_sink)
        .expect("archive missing logs ok");
    let missing_text = String::from_utf8(archive_missing_sink.into_inner()).expect("utf8");
    assert!(
        missing_text.contains("This archive has no service logs"),
        "{missing_text}"
    );

    // 2. Invalid --grep pattern fails cleanly.
    let bad_grep = LogPrintOptions {
        grep: Some("[unclosed".into()),
        ..base_opts.clone()
    };
    assert!(
        stream_logs_with_archive_mode(
            &record,
            &bad_grep,
            false,
            &mut PlainLogSink::new(Vec::new()),
        )
        .is_err()
    );

    // 3. Archive mode rejects symlinked log file outside/inside archive.
    #[cfg(unix)]
    {
        let outside_dir = tempfile::tempdir().expect("outside_dir");
        let target = outside_dir.path().join("outside.log");
        fs::write(&target, "secret\n").unwrap();
        std::os::unix::fs::symlink(&target, &api_log).unwrap();
        assert!(
            stream_logs_with_archive_mode(
                &record,
                &base_opts,
                true,
                &mut PlainLogSink::new(Vec::new()),
            )
            .unwrap_err()
            .to_string()
            .contains("expected a regular log file within the archive")
        );
        fs::remove_file(&api_log).unwrap();
    }

    // 4. Multi-service logs with regular files hit grouped tail & archive canonicalization.
    fs::write(&api_log, "api line 1\npartial-no-nl").unwrap();
    fs::write(&worker_log, "worker line 1\n").unwrap();
    stream_logs_with_archive_mode(
        &record,
        &base_opts,
        true,
        &mut PlainLogSink::new(Vec::new()),
    )
    .expect("archive multi-service");
    stream_logs_with_archive_mode(
        &record,
        &base_opts,
        false,
        &mut PlainLogSink::new(Vec::new()),
    )
    .expect("non-archive multi-service");

    // 5. runtime_state_notify_signals with all_ready and assertion-failed service.
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().unwrap()).unwrap();
    let now = unix_timestamp_now();
    fs::write(
        &state_path,
        serde_json::json!({
            "backend": SubmissionBackend::Local,
            "job_status": "FAILED",
            "job_exit_code": 1,
            "job_started_at": now.saturating_sub(120),
            "supervisor_pid": serde_json::Value::Null,
            "services": [{
                "service_name": "api",
                "readiness_configured": true,
                "healthy": true,
                "completed_successfully": false,
                "last_exit_code": 1,
                "assertions": {
                    "configured": true,
                    "status": "failed",
                    "failures": ["exit code mismatch"]
                }
            }]
        })
        .to_string(),
    )
    .unwrap();
    let failed_sched = SchedulerStatus {
        state: "FAILED".into(),
        source: SchedulerSource::LocalOnly,
        terminal: true,
        failed: true,
        detail: None,
    };
    let (all_ready, alert) = runtime_state_notify_signals(&record, &failed_sched);
    assert!(all_ready);
    assert_eq!(alert.as_deref(), Some("service api failed"));

    // 6. watch_submission_with_sink on terminal FAILED local job hits walltime progress,
    //    flush_pending_cursors_filtered, and WatchOutcome::Failed.
    let mut watch_sink = PlainLogSink::new(Vec::new());
    let outcome = watch_submission_with_sink(
        &record,
        Some("api"),
        &SchedulerOptions::default(),
        5,
        &mut watch_sink,
    )
    .expect("watch failed local");
    assert!(matches!(outcome, WatchOutcome::Failed(_)));
    let watch_text = String::from_utf8(watch_sink.into_inner()).expect("utf8");
    assert!(
        watch_text.contains("scheduler state: FAILED"),
        "{watch_text}"
    );
}

struct ScopedEnvVar {
    key: &'static str,
    prev: Option<std::ffi::OsString>,
}

impl ScopedEnvVar {
    fn set(key: &'static str, value: &str) -> Self {
        let prev = std::env::var_os(key);
        unsafe {
            std::env::set_var(key, value);
        }
        Self { key, prev }
    }
}

impl Drop for ScopedEnvVar {
    fn drop(&mut self) {
        unsafe {
            match &self.prev {
                Some(v) => std::env::set_var(self.key, v),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

#[test]
fn stream_logs_follow_and_service_failure_signal_edge_cases() {
    let _guard = crate::test_support::env_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _poll = ScopedEnvVar::set("HPC_COMPOSE_INTERNAL_POLL_MS", "15");

    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let mut record = tracked_record(&compose, "follow-1", 1_700_000_000, "main");
    let log_dir = tmp.path().join("logs");
    fs::create_dir_all(&log_dir).expect("mkdir");
    let api_log = log_dir.join("api.log");
    fs::write(&api_log, "initial line\n").expect("seed log");
    record.service_logs.insert("api".into(), api_log.clone());

    let running_sched = SchedulerStatus {
        state: "RUNNING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let completed_sched = SchedulerStatus {
        state: "COMPLETED".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: false,
        detail: None,
    };
    assert_eq!(
        runtime_state_notify_signals(&record, &running_sched),
        (false, None)
    );

    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir state");
    fs::write(
        &state_path,
        r#"{"job_status":"COMPLETED","services":[{"service_name":"stopped_svc","stop_reason":"stopped_by_user","completed_successfully":false,"last_exit_code":143},{"service_name":"incomplete_svc","completed_successfully":false}]}"#,
    )
    .expect("write state");
    let (_, alert) = runtime_state_notify_signals(&record, &completed_sched);
    assert_eq!(alert.as_deref(), Some("service incomplete_svc failed"));

    struct FollowInterruptSink {
        log_path: std::path::PathBuf,
        flushes: usize,
        lines: Vec<String>,
        interrupt: Option<crate::interrupt::test_support::SimulatedInterrupt>,
    }
    impl LogStreamSink for FollowInterruptSink {
        fn write_notice_line(&mut self, _: &str) -> Result<()> {
            Ok(())
        }
        fn write_service_section_header(&mut self, _: &str, _: usize, _: bool) -> Result<()> {
            Ok(())
        }
        fn write_section_line(&mut self, l: &str) -> Result<()> {
            self.lines.push(l.to_string());
            Ok(())
        }
        fn write_prefixed_line(&mut self, s: &str, l: &str) -> Result<()> {
            self.lines.push(format!("{s}:{l}"));
            Ok(())
        }
        fn flush(&mut self) -> Result<()> {
            self.flushes += 1;
            if self.flushes == 1 {
                let mut f = fs::OpenOptions::new().append(true).open(&self.log_path)?;
                writeln!(f, "appended line")?;
            } else if self.flushes >= 3 && self.interrupt.is_none() {
                self.interrupt = Some(crate::interrupt::test_support::SimulatedInterrupt::start());
            }
            Ok(())
        }
    }

    let follow_opts = LogPrintOptions {
        service: Some("api".into()),
        lines: 10,
        follow: true,
        grep: None,
        since_seconds: None,
    };
    let mut sink = FollowInterruptSink {
        log_path: api_log,
        flushes: 0,
        lines: Vec::new(),
        interrupt: None,
    };
    stream_logs_with_archive_mode(&record, &follow_opts, false, &mut sink)
        .expect("follow stream exited cleanly on interrupt");
    drop(sink.interrupt);
    assert!(sink.flushes >= 3);
    assert!(sink.lines.iter().any(|l| l.contains("initial line")));
    assert!(sink.lines.iter().any(|l| l.contains("appended line")));
}

#[cfg(unix)]
#[test]
fn watch_submission_covers_accounting_grace_diagnostics_walltime_signals_failed_unknown_and_interrupt()
 {
    use std::os::unix::fs::PermissionsExt;

    #[derive(Default)]
    struct RecordingWatchSink {
        states: Vec<String>,
        diagnostics: Vec<String>,
        walltime_summaries: Vec<String>,
        signals: Vec<(String, bool, bool, bool, Option<String>)>,
        lines: Vec<String>,
    }
    impl LogStreamSink for RecordingWatchSink {
        fn write_notice_line(&mut self, _: &str) -> Result<()> {
            Ok(())
        }
        fn write_service_section_header(&mut self, _: &str, _: usize, _: bool) -> Result<()> {
            Ok(())
        }
        fn write_section_line(&mut self, l: &str) -> Result<()> {
            self.lines.push(l.to_string());
            Ok(())
        }
        fn write_prefixed_line(&mut self, s: &str, l: &str) -> Result<()> {
            self.lines.push(format!("{s}:{l}"));
            Ok(())
        }
        fn flush(&mut self) -> Result<()> {
            Ok(())
        }
    }
    impl WatchStreamSink for RecordingWatchSink {
        fn on_watch_start(&mut self, _: &str) {}
        fn on_scheduler_state(&mut self, s: &str, _: SchedulerSource, _: Option<&str>) {
            self.states.push(s.to_string());
        }
        fn on_queue_diagnostics(&mut self, lines: &[String]) -> Result<()> {
            self.diagnostics.extend(lines.iter().cloned());
            Ok(())
        }
        fn on_walltime_progress(&mut self, _: u64, summary: &str) {
            self.walltime_summaries.push(summary.to_string());
        }
        fn wants_transition_signals(&self) -> bool {
            true
        }
        fn on_transition_signal(&mut self, s: &str, t: bool, f: bool, r: bool, a: Option<&str>) {
            self.signals
                .push((s.into(), t, f, r, a.map(str::to_string)));
        }
    }

    let _guard = crate::test_support::env_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _poll = ScopedEnvVar::set("HPC_COMPOSE_INTERNAL_POLL_MS", "15");
    let _refresh = ScopedEnvVar::set("HPC_COMPOSE_WATCH_REFRESH_MS", "20");

    let tmp = tempfile::tempdir().expect("tmp");
    let compose = tmp.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let now = unix_timestamp_now();
    let mut record = tracked_record(&compose, "88401", now, "main");
    record.requested_walltime = Some(RequestedWalltime {
        original: "01:00:00".into(),
        seconds: 3_600,
    });
    let log_dir = tmp.path().join("logs");
    fs::create_dir_all(&log_dir).expect("mkdir");
    let api_log = log_dir.join("api.log");
    fs::write(&api_log, "boot\npartial-before-fail").expect("seed log");
    record.service_logs.insert("api".into(), api_log);
    write_submission_record(&record).expect("write record");

    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir state");
    fs::write(
        &state_path,
        serde_json::json!({
            "job_status": "RUNNING",
            "job_started_at": now.saturating_sub(90),
            "services": [{
                "service_name": "api",
                "readiness_configured": true,
                "healthy": true
            }]
        })
        .to_string(),
    )
    .expect("write state");

    // 1. Slurm watch: call 1 PENDING (queue diagnostics) -> call 2 RUNNING (walltime + transition signals)
    //    -> call 3 empty (accounting gap grace LocalOnly) -> call 4 FAILED (WatchOutcome::Failed).
    let calls = tmp.path().join("sq.calls");
    let squeue = tmp.path().join("squeue");
    let sacct = tmp.path().join("sacct");
    fs::write(
        &squeue,
        format!(
            "#!/bin/sh\necho x >> '{}'\nc=$(wc -l < '{}')\nif [ \"$c\" -eq 1 ]; then\n  echo 'PENDING|Priority|2026-12-06T10:01:00'\nelif [ \"$c\" -eq 2 ]; then\n  echo 'RUNNING|None|N/A'\nfi\n",
            calls.display(),
            calls.display()
        ),
    )
    .expect("write squeue");
    fs::write(
        &sacct,
        format!(
            "#!/bin/sh\nc=$(wc -l < '{}')\nif [ \"$c\" -eq 1 ]; then\n  echo 'PENDING|2026-12-06T10:00:00|2026-12-06T10:01:00|Priority'\nelif [ \"$c\" -eq 2 ]; then\n  echo 'RUNNING|2026-12-06T10:00:00|N/A|None'\nelif [ \"$c\" -ge 4 ]; then\n  echo 'FAILED|2026-12-06T10:00:00|2026-12-06T10:01:00|None'\nfi\n",
            calls.display()
        ),
    )
    .expect("write sacct");
    for bin in [&squeue, &sacct] {
        fs::set_permissions(bin, fs::Permissions::from_mode(0o755)).expect("chmod");
    }
    let opts = SchedulerOptions {
        squeue_bin: squeue.display().to_string(),
        sacct_bin: sacct.display().to_string(),
    };

    let mut sink = RecordingWatchSink::default();
    let outcome = watch_submission_with_sink(&record, None, &opts, 10, &mut sink);

    // 2. Non-transitional LocalOnly (old submitted_at + missing scheduler binaries) -> WatchOutcome::Unknown.
    let mut old_rec = tracked_record(&compose, "88402", 1_000, "main");
    old_rec.service_logs = record.service_logs.clone();
    let missing_opts = SchedulerOptions {
        squeue_bin: "/definitely/missing-squeue".into(),
        sacct_bin: "/definitely/missing-sacct".into(),
    };
    let unknown_outcome = watch_submission_with_sink(
        &old_rec,
        None,
        &missing_opts,
        5,
        &mut PlainLogSink::new(vec![]),
    );

    // 3. Interrupt during Slurm watch -> WatchOutcome::Interrupted.
    let squeue_run = tmp.path().join("squeue_run");
    fs::write(&squeue_run, "#!/bin/sh\necho 'RUNNING|None|N/A'\n").expect("write squeue_run");
    fs::set_permissions(&squeue_run, fs::Permissions::from_mode(0o755)).expect("chmod");
    let run_opts = SchedulerOptions {
        squeue_bin: squeue_run.display().to_string(),
        sacct_bin: "/definitely/missing-sacct".into(),
    };
    let slurm_interrupt = {
        let _sim = crate::interrupt::test_support::SimulatedInterrupt::start();
        watch_submission_with_sink(&record, None, &run_opts, 5, &mut PlainLogSink::new(vec![]))
    };

    // 4. Local watch: polls across RUNNING state, then transitions to COMPLETED; and separate interrupt case.
    let mut local_rec = tracked_record(&compose, "local-watch-88", now, "main");
    local_rec.backend = SubmissionBackend::Local;
    local_rec.requested_walltime = Some(RequestedWalltime {
        original: "00:10:00".into(),
        seconds: 600,
    });
    local_rec.service_logs = record.service_logs.clone();
    write_submission_record(&local_rec).expect("write local rec");
    let local_state = state_path_for_record(&local_rec);
    fs::create_dir_all(local_state.parent().expect("state dir")).expect("mkdir");
    fs::write(
        &local_state,
        format!(
            r#"{{"backend":"local","job_status":"RUNNING","job_started_at":{},"supervisor_pid":{},"services":[]}}"#,
            now.saturating_sub(30),
            std::process::id()
        ),
    )
    .expect("write local running");

    let local_interrupt = {
        let _sim = crate::interrupt::test_support::SimulatedInterrupt::start();
        watch_submission_with_sink(
            &local_rec,
            None,
            &missing_opts,
            5,
            &mut PlainLogSink::new(vec![]),
        )
    };

    let state_for_flip = local_state.clone();
    let flipper = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(45));
        fs::write(
            &state_for_flip,
            r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[]}"#,
        )
        .expect("flip local completed");
    });
    let local_completed = watch_submission_with_sink(
        &local_rec,
        None,
        &missing_opts,
        5,
        &mut PlainLogSink::new(vec![]),
    );
    flipper.join().expect("flipper");

    assert!(matches!(
        outcome.expect("failed watch"),
        WatchOutcome::Failed(_)
    ));
    assert!(
        sink.states.iter().any(|s| s == "PENDING")
            && sink.states.iter().any(|s| s == "RUNNING")
            && sink.states.iter().any(|s| s == "FAILED")
    );
    assert!(sink.diagnostics.iter().any(|d| d.contains("Priority")));
    assert!(!sink.walltime_summaries.is_empty());
    assert!(
        sink.signals
            .iter()
            .any(|(_, _, _, all_ready, _)| *all_ready)
    );
    assert!(matches!(
        unknown_outcome.expect("unknown"),
        WatchOutcome::Unknown(_)
    ));
    assert!(matches!(
        slurm_interrupt.expect("slurm interrupt"),
        WatchOutcome::Interrupted(_)
    ));
    assert!(matches!(
        local_interrupt.expect("local interrupt"),
        WatchOutcome::Interrupted(_)
    ));
    assert!(matches!(
        local_completed.expect("local completed"),
        WatchOutcome::Completed(_)
    ));
}
