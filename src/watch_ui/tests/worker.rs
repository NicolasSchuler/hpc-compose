//! Background worker cadence, liveness, and error-handling tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Worker, cadence, and liveness
// ---------------------------------------------------------------------------

#[test]
fn scheduler_cadence_adapts_to_job_state() {
    let adaptive = RefreshCadence::from_prefs(&WatchPrefs::default());
    let running = status("RUNNING", SchedulerSource::Squeue);
    let pending = status("PENDING", SchedulerSource::Squeue);
    assert_eq!(adaptive.local_state, Duration::from_secs(1));
    assert_eq!(
        adaptive.scheduler_interval(&running, None),
        Duration::from_secs(5)
    );
    assert_eq!(
        adaptive.scheduler_interval(&pending, Some(Duration::from_secs(10))),
        Duration::from_secs(15)
    );
    assert_eq!(
        adaptive.scheduler_interval(&pending, Some(Duration::from_secs(600))),
        Duration::from_secs(30)
    );

    let explicit = RefreshCadence::from_prefs(&WatchPrefs {
        data_refresh: Some(Duration::from_millis(2500)),
        ..WatchPrefs::default()
    });
    assert_eq!(explicit.local_state, Duration::from_millis(2500));
    assert_eq!(
        explicit.scheduler_interval(&pending, Some(Duration::from_secs(600))),
        Duration::from_millis(2500)
    );
}

#[test]
fn sstat_attempts_are_never_repeated_within_thirty_seconds() {
    let t0 = Instant::now();
    let at = |seconds| t0 + Duration::from_secs(seconds);
    let every_5s = Duration::from_secs(5);

    // The first refresh is due immediately.
    assert!(metrics_refresh_due(t0, false, None, every_5s, None));

    // After an `sstat` attempt (successful or failed), neither the metrics
    // cadence nor a forced `R` refresh may run it again within 30 s.
    let last = Some(t0);
    assert!(!metrics_refresh_due(at(5), false, last, every_5s, last));
    assert!(!metrics_refresh_due(at(5), true, last, every_5s, last));
    assert!(!metrics_refresh_due(at(29), true, last, every_5s, last));
    assert!(metrics_refresh_due(at(30), false, last, every_5s, last));
    // A slower configured cadence still wins over the floor.
    let every_60s = Duration::from_secs(60);
    assert!(!metrics_refresh_due(at(30), false, last, every_60s, last));
    assert!(metrics_refresh_due(at(60), false, last, every_60s, last));

    // Sampler-only refreshes follow the metrics cadence and forced refreshes.
    let old_sstat = Some(t0);
    assert!(!metrics_refresh_due(
        at(32),
        false,
        Some(at(31)),
        every_5s,
        old_sstat
    ));
    assert!(metrics_refresh_due(
        at(32),
        true,
        Some(at(31)),
        every_5s,
        old_sstat
    ));
    assert!(metrics_refresh_due(
        at(36),
        false,
        Some(at(31)),
        every_5s,
        old_sstat
    ));
    assert!(metrics_refresh_due(at(2), true, Some(t0), every_5s, None));

    // Which builds count as `sstat` attempts.
    let no_steps = stats_snapshot_with_cpu(None, true);
    let mut sampler_steps = stats_snapshot_with_cpu(None, true);
    sampler_steps.sampler.as_mut().expect("sampler").slurm = Some(SlurmSamplerSnapshot {
        sampled_at: "2026-04-05T10:00:10Z".into(),
        steps: vec![step_with_max_rss("1G")],
    });
    let failed: Result<StatsSnapshot> = Err(anyhow::anyhow!("sstat exited with status 1"));
    assert!(stats_may_have_run_sstat(true, &Ok(no_steps.clone())));
    assert!(stats_may_have_run_sstat(true, &failed));
    assert!(!stats_may_have_run_sstat(true, &Ok(sampler_steps)));
    assert!(!stats_may_have_run_sstat(false, &Ok(no_steps)));
    assert!(!stats_may_have_run_sstat(false, &failed));
}

#[test]
fn failed_scheduler_probes_keep_the_last_good_state_and_pending_reason() {
    let t0 = Instant::now();
    let queue = |reason: &str| {
        Some(QueueDiagnostics {
            pending_reason: Some(reason.into()),
            eligible_time: None,
            start_time: None,
        })
    };
    let mut timed_out = status("unknown", SchedulerSource::LocalOnly);
    timed_out.detail = Some("scheduler state is not available: squeue timed out after 10s".into());

    let mut scheduler = WorkerScheduler::new(
        status("PENDING", SchedulerSource::Squeue),
        queue("Priority"),
        1_000,
        t0,
    );
    assert_eq!(scheduler.pending_since, Some(t0));
    assert_eq!(scheduler.last_visible_at, Some(1_000));

    // A timeout keeps PENDING, its reason, and the pending clock.
    let error = scheduler.apply_probe(
        timed_out.clone(),
        None,
        0,
        1_005,
        t0 + Duration::from_secs(5),
    );
    assert!(error.is_some_and(|error| error.contains("timed out")));
    assert_eq!(scheduler.status.state, "PENDING");
    assert_eq!(scheduler.queue, queue("Priority"));
    assert_eq!(scheduler.pending_since, Some(t0));
    assert_eq!(scheduler.last_visible_at, Some(1_000));

    // A good probe replaces everything.
    let error = scheduler.apply_probe(
        status("RUNNING", SchedulerSource::Squeue),
        queue("None"),
        0,
        1_010,
        t0 + Duration::from_secs(10),
    );
    assert_eq!(error, None);
    assert_eq!(scheduler.status.state, "RUNNING");
    assert_eq!(scheduler.queue, queue("None"));
    assert_eq!(scheduler.pending_since, None);
    assert_eq!(scheduler.last_visible_at, Some(1_010));

    // A later failure never turns RUNNING into unknown.
    let error = scheduler.apply_probe(timed_out, None, 0, 1_015, t0 + Duration::from_secs(15));
    assert!(error.is_some());
    assert_eq!(scheduler.status.state, "RUNNING");
    assert_eq!(scheduler.status.source, SchedulerSource::Squeue);
    assert_eq!(scheduler.queue, queue("None"));
}

#[test]
fn paused_worker_sends_nothing_until_the_pager_returns() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let (tx, rx) = mpsc::channel();
    let shutdown = Arc::new(AtomicBool::new(false));
    let paused = Arc::new(AtomicBool::new(true));
    let config = WorkerConfig {
        record: snapshot.record.clone(),
        stats_options: StatsOptions {
            scheduler: missing_scheduler_options(),
            sstat_bin: "/definitely/missing-sstat".into(),
            accounting: false,
            summary: false,
            by_phase: false,
            window: None,
        },
        cadence: RefreshCadence::from_prefs(&WatchPrefs {
            data_refresh: Some(Duration::from_millis(100)),
            ..WatchPrefs::default()
        }),
        metrics_refresh: Duration::from_millis(100),
        initial_scheduler: snapshot.scheduler.clone(),
        initial_queue: None,
    };
    let signals = WorkerSignals {
        shutdown: Arc::clone(&shutdown),
        // Even a pending forced refresh waits for the pager to close.
        refresh: Arc::new(AtomicBool::new(true)),
        paused: Arc::clone(&paused),
    };
    let worker = std::thread::spawn(move || run_watch_worker(config, tx, signals));

    std::thread::sleep(Duration::from_millis(400));
    assert!(
        matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "a paused worker queues nothing"
    );
    paused.store(false, Ordering::SeqCst);
    assert!(
        rx.recv_timeout(Duration::from_secs(10)).is_ok(),
        "the worker resumes once the pager returns"
    );
    shutdown.store(true, Ordering::SeqCst);
    drop(rx);
    worker.join().expect("worker exits");
}

#[test]
fn probe_failures_are_detected_and_summarized() {
    let mut failed = status("unknown", SchedulerSource::LocalOnly);
    failed.detail = Some("scheduler state is not available: squeue timed out after 10s".into());
    assert!(probe_failure(&failed).is_some());
    assert_eq!(short_probe_reason("squeue timed out after 10s"), "timeout");
    assert_eq!(
        short_probe_reason("squeue: No such file or directory"),
        "not found"
    );
    assert_eq!(short_probe_reason("exit status 1"), "unavailable");

    let mut gap = status("unknown", SchedulerSource::LocalOnly);
    gap.detail = Some("job is not visible in squeue or sacct yet".into());
    assert_eq!(probe_failure(&gap), None);
    assert_eq!(
        probe_failure(&status("RUNNING", SchedulerSource::Squeue)),
        None
    );
}

#[test]
fn liveness_badge_tracks_success_slow_probes_and_failures() {
    let t0 = Instant::now();
    let at = |seconds| t0 + Duration::from_secs(seconds);
    let mut live = SourceLiveness::default();
    assert_eq!(live.badge("squeue", t0).state, LivenessState::Waiting);

    live.record(ProbeEvent::Started, t0);
    live.record(ProbeEvent::Finished { error: None }, at(1));
    assert_eq!(
        live.badge("squeue", at(3)).state,
        LivenessState::Ok { age_seconds: 2 }
    );

    // A probe in flight briefly keeps showing the last good age.
    live.record(ProbeEvent::Started, at(5));
    assert_eq!(
        live.badge("squeue", at(6)).state,
        LivenessState::Ok { age_seconds: 5 }
    );
    assert_eq!(
        live.badge("squeue", at(13)).state,
        LivenessState::Busy { seconds: 8 }
    );
    live.record(
        ProbeEvent::Finished {
            error: Some("scheduler state is not available: squeue timed out".into()),
        },
        at(15),
    );
    assert_eq!(
        live.badge("squeue", at(16)).state,
        LivenessState::Failed {
            reason: "timeout".into()
        }
    );
}

#[test]
fn liveness_text_renders_with_unicode_and_ascii_glyphs() {
    let render = |state: LivenessState, style: StyleContext| {
        liveness_text(
            &LivenessBadge {
                label: "squeue",
                state,
                data_age_seconds: None,
            },
            &Glyphs::for_style(&style),
        )
    };
    let unicode = plain_style();
    let ascii = StyleContext::plain();
    let failed = || LivenessState::Failed {
        reason: "timeout".into(),
    };
    assert_eq!(
        render(LivenessState::Ok { age_seconds: 2 }, unicode),
        "squeue \u{2713} 2s"
    );
    assert_eq!(
        render(LivenessState::Busy { seconds: 8 }, unicode),
        "squeue \u{2026} 8s"
    );
    assert_eq!(render(failed(), unicode), "squeue \u{2717} timeout");
    assert_eq!(
        render(LivenessState::Ok { age_seconds: 2 }, ascii),
        "squeue ok 2s"
    );
    assert_eq!(
        render(LivenessState::Busy { seconds: 8 }, ascii),
        "squeue .. 8s"
    );
    assert_eq!(render(failed(), ascii), "squeue x timeout");
}

#[test]
fn data_state_badge_distinguishes_live_delayed_final_and_archive() {
    let badge = |model: &WatchModel| {
        data_state_badge(
            &WatchFrameModel::from(model),
            &Glyphs::for_style(&model.style),
        )
    };
    let with_state = |state: LivenessState, age: Option<u64>| {
        let mut model = sample_watch_model();
        model.status.liveness = Some(LivenessBadge {
            label: "squeue",
            state,
            data_age_seconds: age,
        });
        model
    };

    let live = sample_watch_model();
    assert_eq!(badge(&live), "\u{25cf} LIVE \u{00b7} updated 2s ago");
    // A probe in flight stays LIVE while the last good refresh is recent...
    assert_eq!(
        badge(&with_state(LivenessState::Busy { seconds: 8 }, Some(10))),
        "\u{25cf} LIVE \u{00b7} updated 10s ago"
    );
    // ...and turns DELAYED (hollow) once it is old.
    assert_eq!(
        badge(&with_state(LivenessState::Busy { seconds: 95 }, Some(120))),
        "\u{25cb} DELAYED \u{00b7} 2m00"
    );
    assert_eq!(
        badge(&with_state(
            LivenessState::Failed {
                reason: "timeout".into()
            },
            Some(30)
        )),
        "\u{25cb} DELAYED \u{00b7} 30s \u{00b7} squeue \u{2717} timeout"
    );
    assert_eq!(
        badge(&with_state(LivenessState::Waiting, None)),
        "\u{25cb} DELAYED \u{00b7} waiting for squeue"
    );

    let mut stale_metrics = sample_watch_model();
    stale_metrics.telemetry.current = Some(WatchTelemetry {
        sample_age_seconds: Some(75),
        ..WatchTelemetry::default()
    });
    assert_eq!(
        badge(&stale_metrics),
        "\u{25cb} DELAYED \u{00b7} metrics 1m15"
    );

    let mut finished = sample_watch_model();
    finished.snapshot = completed(finished.snapshot);
    assert_eq!(badge(&finished), "\u{25a0} FINAL \u{00b7} completed");
    finished.snapshot.scheduler.failed = true;
    assert_eq!(badge(&finished), "\u{25a0} FINAL \u{00b7} failed");

    let mut archive = sample_watch_model();
    archive.archive_mode = true;
    assert_eq!(badge(&archive), "\u{25b6} ARCHIVE \u{00b7} offline replay");

    let mut ascii = sample_watch_model();
    ascii.style = StyleContext::plain();
    assert_eq!(badge(&ascii), "* LIVE - updated 2s ago");

    // Colors: green live, yellow delayed, dim final, cyan archive.
    let colored = |mut model: WatchModel| {
        model.style = StyleContext::for_test(true, true);
        badge(&model)
    };
    assert!(colored(sample_watch_model()).contains("\x1b[32m"));
    assert!(colored(with_state(LivenessState::Waiting, None)).contains("\x1b[33m"));
    assert!(colored(finished).contains("\x1b[2m"));
    assert!(colored(archive).contains("\x1b[36m"));
}

fn snapshot_with_job(job_id: &str) -> Box<PsSnapshot> {
    let mut snapshot = sample_snapshot();
    snapshot.record.job_id = job_id.into();
    Box::new(snapshot)
}

#[test]
fn drain_worker_messages_keeps_the_freshest_data_and_every_probe_event() {
    let telemetry = WatchTelemetry {
        cpu_util_pct: Some(10.0),
        ..WatchTelemetry::default()
    };
    let drained = drain_worker_messages([
        WatchWorkerMsg::Snapshot(Ok(snapshot_with_job("old"))),
        WatchWorkerMsg::Probe(ProbeEvent::Started),
        WatchWorkerMsg::Telemetry(None),
        WatchWorkerMsg::Snapshot(Ok(snapshot_with_job("new"))),
        WatchWorkerMsg::Probe(ProbeEvent::Finished { error: None }),
        WatchWorkerMsg::Telemetry(Some(Box::new(telemetry.clone()))),
    ]);
    let snapshot = drained.snapshot.expect("snapshot").expect("ok snapshot");
    assert_eq!(snapshot.record.job_id, "new");
    assert_eq!(drained.telemetry, Some(Some(Box::new(telemetry))));
    assert_eq!(drained.probes.len(), 2);

    let empty = drain_worker_messages(std::iter::empty());
    assert!(empty.snapshot.is_none() && empty.telemetry.is_none() && empty.probes.is_empty());
}

#[test]
fn worker_errors_keep_the_last_state_and_raise_a_banner() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot.clone());
    let now = Instant::now();

    let changed = session.apply_worker(
        DrainedWorker {
            snapshot: Some(Err("state.json is unreadable".into())),
            ..DrainedWorker::default()
        },
        now,
    );
    assert!(changed);
    assert_eq!(session.snapshot.services.len(), 2, "last good state kept");
    assert!(matches!(
        session.badge(now).state,
        LivenessState::Failed { .. }
    ));
    let badge = session.badge(now);
    let frame = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    let lines = canonical_frame_lines(&frame.text);
    assert!(
        lines[28].contains(
            "status refresh failed: state.json is unreadable · showing state from 0s ago · Ctrl-L retry"
        ),
        "{lines:#?}"
    );
    assert!(lines[0].ends_with("state \u{2717} unavailable"));

    session.apply_worker(
        DrainedWorker {
            snapshot: Some(Ok(Box::new(snapshot))),
            ..DrainedWorker::default()
        },
        now,
    );
    assert_eq!(session.notices.status_error, None);
    assert!(matches!(session.badge(now).state, LivenessState::Ok { .. }));

    let telemetry = WatchTelemetry {
        cpu_util_pct: Some(50.0),
        ..WatchTelemetry::default()
    };
    let drained = || DrainedWorker {
        telemetry: Some(Some(Box::new(telemetry.clone()))),
        ..DrainedWorker::default()
    };
    assert!(session.apply_worker(drained(), now));
    assert!(
        !session.apply_worker(drained(), now),
        "unchanged telemetry does not repaint"
    );
}
