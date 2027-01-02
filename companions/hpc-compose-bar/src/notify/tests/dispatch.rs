use std::fs;

use crate::config::{BarConfig, NotificationSinksConfig};
use crate::fetch_guard::PollOutcome;
use crate::keys::{job_card_key, session_key};
use crate::snapshot::{
    AlertTransition, BannerAlert, BarSnapshot, MAX_TRANSITIONS, SessionTransition,
    SessionTransitionKind, TRANSITION_RETENTION_SECONDS, TransitionKind, demo_snapshot,
    load_seen_state, read_snapshot,
};

use super::super::ledger::{LEDGER_FILE, coalesce};
use super::super::types::{CONFIRMING_ALERT_KINDS, released_alert};
use super::super::*;
use super::{
    DAYTIME, Fixture, MORNING, NIGHT, dispatch_at, holding, job_event, named_job_event, polled,
    read_lines, session_event, snapshot_json, write_recorder, write_stdin_recorder,
};

#[test]
fn released_alerts_list_each_dispatched_alert_with_its_key_and_the_text_the_sinks_got() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    // No sink is configured: what the ledger releases does not depend
    // on where it is sent.
    let sinks = NotificationSinksConfig::default();
    let bins = SinkBinaries::default();
    let failed = AlertEvent {
        title: "evil\x1b[31m\nname failed".to_string(),
        body: "OUT_OF_MEMORY\t· exit 137 · job 4242140".to_string(),
        ..job_event("job.failed", true, 1_000)
    };
    let local = alert_event_from_transition(&AlertTransition {
        job_id: "9".to_string(),
        display_name: "notebook".to_string(),
        profile: None,
        remote: None,
        kind: TransitionKind::Completed,
        summary: "COMPLETED cleanly".to_string(),
        at_unix: 1_000,
        urgent: false,
    });
    let sign_in = session_event(SessionTransitionKind::SignInRequired, 1_000);
    let events = [failed.clone(), local.clone(), sign_in.clone()];

    let report = dispatch_at(&state, &sinks, DAYTIME, 1_000, &events, &bins);
    assert_eq!((report.dispatched_events, report.sink_invocations), (3, 0));
    assert_eq!(
        report.released_alerts,
        vec![
            BannerAlert {
                id: compute_dedup_key(&failed),
                kind: "job.failed".to_string(),
                title: "evil[31m name failed".to_string(),
                body: "OUT_OF_MEMORY · exit 137 · job 4242140".to_string(),
                urgent: true,
                job_card_key: Some("haicore/4242140".to_string()),
                session_key: None,
                released_at_unix: 1_000,
                ..Default::default()
            },
            BannerAlert {
                id: compute_dedup_key(&local),
                kind: "job.completed".to_string(),
                title: "notebook completed".to_string(),
                body: "COMPLETED cleanly · job 9".to_string(),
                urgent: false,
                job_card_key: Some("|/9".to_string()),
                session_key: None,
                released_at_unix: 1_000,
                ..Default::default()
            },
            BannerAlert {
                id: compute_dedup_key(&sign_in),
                kind: "session.sign_in_required".to_string(),
                title: "haicore: sign-in needed".to_string(),
                body: "2 jobs not updating · researcher@haicore.example".to_string(),
                urgent: false,
                job_card_key: None,
                session_key: Some("haicore|researcher@haicore.example".to_string()),
                released_at_unix: 1_000,
                ..Default::default()
            },
        ]
    );

    // A replay releases nothing, so nothing is bannered twice.
    let replay = dispatch_at(&state, &sinks, DAYTIME, 1_010, &events, &bins);
    assert_eq!(replay.deduplicated_events, 3);
    assert!(replay.released_alerts.is_empty());
}

#[test]
fn dispatch_in_quiet_hours_releases_no_alert_and_a_burst_is_released_as_one() {
    let fx = Fixture::new();
    let completed = named_job_event("4242120", "tokenize", "job.completed", 1_000);
    let ready = named_job_event("4242155", "finetune", "job.ready", 1_000);
    let night = fx.send(NIGHT, 1_000, &[completed.clone(), ready.clone()]);
    assert_eq!(night.quiet_suppressed_events, 2);
    assert!(
        night.released_alerts.is_empty(),
        "nothing to banner during quiet hours"
    );

    // The morning dispatch delivers both held-back alerts as one. It
    // leads with the completion although the "ready" alert is newer: a
    // confirmation never stands for an alert that says more, so the
    // macOS app, which posts no banner for "ready", still shows this one.
    let morning = fx.poll(MORNING, 30_000, &holding(&[&completed, &ready]));
    assert_eq!(
        (morning.deferred_delivered_events, morning.dispatched_events),
        (2, 1)
    );
    assert_eq!(
        morning.released_alerts,
        vec![BannerAlert {
            id: compute_dedup_key(&completed),
            kind: "job.completed".to_string(),
            title: "tokenize job.completed".to_string(),
            body: "tokenize · job 4242120 (+1 more)".to_string(),
            urgent: false,
            job_card_key: Some("haicore/4242120".to_string()),
            session_key: None,
            released_at_unix: 30_000,
            ..Default::default()
        }]
    );

    // A burst of confirmations only leads with its newest one, and the
    // app's list of kinds without a banner is this list.
    let confirmations = [
        named_job_event("4242156", "serve", "job.ready", 31_000),
        AlertEvent {
            at_unix: 31_000,
            ..session_event(SessionTransitionKind::Reconnected, 31_000)
        },
    ];
    let picked = coalesce(
        confirmations
            .iter()
            .map(|ev| (compute_dedup_key(ev), ev.clone()))
            .collect(),
    );
    assert_eq!(picked.len(), 1);
    assert_eq!(picked[0].1.kind, "session.reconnected");
    assert!(
        picked[0].1.body.ends_with("(+1 more)"),
        "{}",
        picked[0].1.body
    );
    let swift_alerts = include_str!("../../../macos/Sources/HpcComposeBarCore/AlertModels.swift");
    assert!(
        swift_alerts
            .contains(r#"kindsWithoutBanner: Set<String> = ["job.ready", "session.reconnected"]"#),
        "the macOS app's kinds without a banner must equal CONFIRMING_ALERT_KINDS"
    );
    assert_eq!(CONFIRMING_ALERT_KINDS, ["job.ready", "session.reconnected"]);

    // A burst after a wake-up is one alert as well, the newest urgent one.
    let urgent = |job_id: &str, name: &str, kind: &str| AlertEvent {
        urgent: true,
        ..named_job_event(job_id, name, kind, 40_000)
    };
    let burst = [
        urgent("1", "first", "job.failed"),
        urgent("2", "second", "job.needs_action"),
        named_job_event("3", "third", "job.completed", 40_000),
    ];
    let observed = holding(&burst.iter().collect::<Vec<_>>());
    let woke = fx.dispatch(DAYTIME, 40_000, true, &burst, &observed);
    assert_eq!(woke.dispatched_events, 1);
    assert_eq!(woke.released_alerts.len(), 1);
    let lead = &woke.released_alerts[0];
    assert_eq!(lead.id, compute_dedup_key(&burst[1]));
    assert_eq!(
        (lead.kind.as_str(), lead.urgent, lead.body.as_str()),
        ("job.needs_action", true, "second · job 2 (+2 more)")
    );
    assert_eq!(lead.job_card_key.as_deref(), Some("haicore/2"));
}

#[test]
fn released_alert_names_the_job_card_or_the_session_row_it_is_about() {
    let mut snapshot = demo_snapshot(1_000);
    // One local job without a profile and one remote-only job without a profile.
    snapshot.jobs[1].profile = None;
    snapshot.jobs[1].remote = None;
    for job in &snapshot.jobs {
        let ev = alert_event_from_transition(&AlertTransition {
            job_id: job.job_id.clone(),
            display_name: job.display_name.clone(),
            profile: job.profile.clone(),
            remote: job.remote.clone(),
            kind: TransitionKind::Failed,
            summary: job.headline.clone(),
            at_unix: 1_000,
            urgent: true,
        });
        let alert = released_alert("key", &ev, &ev.title, &ev.body, 1_000, Vec::new());
        assert_eq!(
            alert.job_card_key,
            Some(job.card_key()),
            "the key the app computes for the card of {}",
            job.job_id
        );
        assert_eq!(alert.session_key, None);
    }
    assert_eq!(job_card_key(None, &snapshot.jobs[1].job_id), "|/4242155");
    for session in &snapshot.sessions {
        let ev = alert_event_from_session_transition(&SessionTransition {
            profile: session.profile.clone(),
            login_host: session.login_host.clone(),
            kind: SessionTransitionKind::SignInRequired,
            summary: "sign-in needed · no running jobs affected".to_string(),
            at_unix: 1_000,
            affected_jobs: 0,
        });
        let alert = released_alert("key", &ev, &ev.title, &ev.body, 1_000, Vec::new());
        assert_eq!(
            alert.session_key,
            Some(session_key(&session.profile, &session.login_host))
        );
        assert_eq!(alert.job_card_key, None);
    }
}

/// What `poll_all_projects` leaves behind for a poll of the demo fleet
/// at `now` that newly detected `jobs` and `sessions`: `snapshot.json`
/// written once, with the released alerts of the snapshot before it
/// carried over.

#[test]
fn poll_records_the_alerts_it_released_in_the_snapshot_and_none_during_quiet_hours() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    // Default quiet hours (22:00 to 07:00) and no sink at all.
    let config = BarConfig::default();
    let bins = SinkBinaries::default();
    let night = 1_700_000_000;
    let degraded = AlertTransition {
        job_id: "4242140".to_string(),
        display_name: "triton-resnet50-2node".to_string(),
        profile: Some("haicore".to_string()),
        remote: Some("researcher@haicore.example".to_string()),
        kind: TransitionKind::Degraded,
        summary: "1 of 2 nodes reporting telemetry".to_string(),
        at_unix: night,
        urgent: false,
    };
    let sign_in = SessionTransition {
        profile: "horeka".to_string(),
        login_host: "researcher@horeka.example".to_string(),
        kind: SessionTransitionKind::SignInRequired,
        summary: "sign-in needed · 1 job not updating".to_string(),
        at_unix: night,
        affected_jobs: 1,
    };

    // Quiet hours: both alerts are held back, so the snapshot lists none.
    let mut held = polled(&state, night, vec![degraded], vec![sign_in.clone()]);
    let report = dispatch_and_record_poll_alerts(
        &PollAlertContext {
            config: &config,
            state_dir: &state,
            local_minute: Some(NIGHT),
            desktop: false,
            bins: &bins,
        },
        &mut held,
    )
    .unwrap();
    assert_eq!(report.quiet_suppressed_events, 2);
    assert!(report.released_alerts.is_empty() && held.snapshot.banner_alerts.is_empty());
    assert_eq!(
        snapshot_json(&state)["banner_alerts"],
        serde_json::json!([]),
        "written even when empty, so the app never falls back to the transitions"
    );

    // The morning poll detects nothing new and releases both as one alert.
    let morning_at = night + 9 * 3_600;
    let mut morning = polled(&state, morning_at, Vec::new(), Vec::new());
    let report = dispatch_and_record_poll_alerts(
        &PollAlertContext {
            config: &config,
            state_dir: &state,
            local_minute: Some(8 * 60),
            desktop: false,
            bins: &bins,
        },
        &mut morning,
    )
    .unwrap();
    assert_eq!(
        (
            report.deferred_delivered_events,
            report.dispatched_events,
            report.sink_invocations
        ),
        (2, 1, 0)
    );
    let sign_in_alert = BannerAlert {
        id: compute_dedup_key(&alert_event_from_session_transition(&sign_in)),
        kind: "session.sign_in_required".to_string(),
        title: "horeka: sign-in needed".to_string(),
        body: "1 job not updating · researcher@horeka.example (+1 more)".to_string(),
        urgent: false,
        job_card_key: None,
        session_key: Some("horeka|researcher@horeka.example".to_string()),
        released_at_unix: morning_at,
        ..Default::default()
    };
    assert_eq!(morning.snapshot.banner_alerts, vec![sign_in_alert.clone()]);
    assert_eq!(
        read_snapshot(&state).unwrap(),
        morning.snapshot,
        "snapshot.json was written again with the released alert"
    );

    // Half a minute later a poll with the desktop sinks enabled (one
    // typed in a terminal) detects a failure. It is recorded too, and
    // the earlier alert stays listed behind it.
    let failed = AlertTransition {
        job_id: "4242137".to_string(),
        display_name: "vllm-qwen25-72b-tp4".to_string(),
        profile: Some("haicore".to_string()),
        remote: Some("researcher@haicore.example".to_string()),
        kind: TransitionKind::Failed,
        summary: "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01".to_string(),
        at_unix: morning_at + 30,
        urgent: true,
    };
    let mut later = polled(&state, morning_at + 30, vec![failed], Vec::new());
    assert_eq!(
        later.snapshot.banner_alerts,
        vec![sign_in_alert],
        "carried over by the poll itself"
    );
    dispatch_and_record_poll_alerts(
        &PollAlertContext {
            config: &config,
            state_dir: &state,
            local_minute: Some(8 * 60),
            desktop: true,
            bins: &bins,
        },
        &mut later,
    )
    .unwrap();
    let listed = |snapshot: &BarSnapshot| -> Vec<(String, Option<String>)> {
        snapshot
            .banner_alerts
            .iter()
            .map(|alert| (alert.kind.clone(), alert.job_card_key.clone()))
            .collect()
    };
    assert_eq!(
        listed(&later.snapshot),
        [
            (
                "job.failed".to_string(),
                Some("haicore|researcher@haicore.example/4242137".to_string())
            ),
            ("session.sign_in_required".to_string(), None),
        ],
        "newest first"
    );
    assert_eq!(read_snapshot(&state).unwrap(), later.snapshot);

    // Ten minutes after the morning poll its alert has left the
    // snapshot; a poll that releases nothing does not write it again.
    let mut expired = polled(
        &state,
        morning_at + TRANSITION_RETENTION_SECONDS,
        Vec::new(),
        Vec::new(),
    );
    let written_by_the_poll = fs::read(state.join("snapshot.json")).unwrap();
    let report = dispatch_and_record_poll_alerts(
        &PollAlertContext {
            config: &config,
            state_dir: &state,
            local_minute: Some(8 * 60 + 10),
            desktop: false,
            bins: &bins,
        },
        &mut expired,
    )
    .unwrap();
    assert_eq!(report, DispatchReport::default());
    assert_eq!(
        listed(&expired.snapshot),
        [(
            "job.failed".to_string(),
            Some("haicore|researcher@haicore.example/4242137".to_string())
        )]
    );
    assert_eq!(
        fs::read(state.join("snapshot.json")).unwrap(),
        written_by_the_poll
    );
}

#[test]
fn failed_dispatch_leaves_the_snapshot_the_poll_wrote_in_place() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    // A ledger that cannot be read: a directory sits in its place.
    fs::create_dir_all(state.join(LEDGER_FILE)).unwrap();
    let failed = AlertTransition {
        job_id: "4242137".to_string(),
        display_name: "vllm-qwen25-72b-tp4".to_string(),
        profile: Some("haicore".to_string()),
        remote: None,
        kind: TransitionKind::Failed,
        summary: "OUT_OF_MEMORY".to_string(),
        at_unix: 1_700_000_000,
        urgent: true,
    };
    let mut outcome = polled(&state, 1_700_000_000, vec![failed], Vec::new());
    let written_by_the_poll = fs::read(state.join("snapshot.json")).unwrap();

    let cfg = BarConfig::default();
    let bins = SinkBinaries::default();
    let result = dispatch_and_record_poll_alerts(
        &PollAlertContext {
            config: &cfg,
            state_dir: &state,
            local_minute: Some(DAYTIME),
            desktop: false,
            bins: &bins,
        },
        &mut outcome,
    );
    assert!(result.is_err(), "the dispatch reports its failure");
    assert!(outcome.snapshot.banner_alerts.is_empty());
    assert_eq!(
        fs::read(state.join("snapshot.json")).unwrap(),
        written_by_the_poll
    );
}

#[test]
fn alert_body_leaves_out_a_leading_clause_that_only_repeats_the_label_of_the_title() {
    let session = |kind, summary: &str| {
        alert_event_from_session_transition(&SessionTransition {
            profile: "haicore".to_string(),
            login_host: "login.haicore.example".to_string(),
            kind,
            summary: summary.to_string(),
            at_unix: 1_000,
            affected_jobs: 3,
        })
    };
    let sign_in = session(
        SessionTransitionKind::SignInRequired,
        "sign-in needed · 3 jobs not updating · Slurm mail still active",
    );
    assert_eq!(sign_in.title, "haicore: sign-in needed");
    assert_eq!(
        sign_in.body,
        "3 jobs not updating · Slurm mail still active · login.haicore.example"
    );
    let reconnected = session(
        SessionTransitionKind::Reconnected,
        "signed in · updates resumed",
    );
    assert_eq!(reconnected.title, "haicore: signed in");
    assert_eq!(reconnected.body, "updates resumed · login.haicore.example");
    // A summary that is nothing but the label leaves the login host.
    assert_eq!(
        session(SessionTransitionKind::SignInRequired, "sign-in needed").body,
        "login.haicore.example"
    );
    // Only a whole leading clause equal to this kind's label is left out.
    assert_eq!(
        session(
            SessionTransitionKind::SignInRequired,
            "sign-in needed again · 1 job not updating"
        )
        .body,
        "sign-in needed again · 1 job not updating · login.haicore.example"
    );
    assert_eq!(
        session(
            SessionTransitionKind::Reconnected,
            "sign-in needed · 1 job not updating"
        )
        .body,
        "sign-in needed · 1 job not updating · login.haicore.example"
    );

    let job = |kind, urgent, summary: &str| {
        alert_event_from_transition(&AlertTransition {
            job_id: "4242140".to_string(),
            display_name: "triton-resnet50-2node".to_string(),
            profile: Some("haicore".to_string()),
            remote: None,
            kind,
            summary: summary.to_string(),
            at_unix: 1_000,
            urgent,
        })
    };
    // hpc-compose's fallback headline of a degraded job is the label.
    let degraded = job(TransitionKind::Degraded, false, "degraded");
    assert_eq!(degraded.title, "triton-resnet50-2node degraded");
    // The body names the cluster, so the same job ID on two clusters
    // reads as two jobs.
    assert_eq!(degraded.body, "job 4242140 · haicore");
    assert_eq!(
        job(
            TransitionKind::Degraded,
            false,
            "degraded · walltime: 5m left"
        )
        .body,
        "walltime: 5m left · job 4242140 · haicore"
    );
    // A clause that merely contains the label's word, or a scheduler
    // state in capitals, is information and stays.
    for (kind, urgent, summary) in [
        (
            TransitionKind::Degraded,
            false,
            "gpu telemetry degraded (1/2 nodes reporting)",
        ),
        (
            TransitionKind::Failed,
            true,
            "FAILED · exit 1 · vllm-server",
        ),
        (TransitionKind::Failed, true, "service 'vllm-server' failed"),
        (TransitionKind::Completed, false, "COMPLETED cleanly"),
        (TransitionKind::Degraded, true, "action required"),
        (TransitionKind::Ready, false, "all 3 services ready"),
        (
            TransitionKind::Recovered,
            false,
            "back to normal · all 3 services healthy",
        ),
    ] {
        assert_eq!(
            job(kind, urgent, summary).body,
            format!("{summary} · job 4242140 · haicore")
        );
    }
}

#[test]
fn poll_alerts_are_dispatched_after_every_poll_so_held_back_ones_arrive() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("sinks.log");
    let (hook, hook_log) = write_stdin_recorder(tmp.path(), "hook");
    let bins = SinkBinaries {
        terminal_notifier: write_recorder(tmp.path(), "terminal-notifier", &log),
        ..SinkBinaries::default()
    };
    let config = BarConfig {
        notifications: NotificationSinksConfig {
            macos: true,
            shell_hook: Some(vec![hook]),
            ..NotificationSinksConfig::default()
        },
        ..BarConfig::default()
    };
    let night = 1_700_000_000;
    let detected = |snapshot: BarSnapshot| PollOutcome {
        new_transitions: vec![AlertTransition {
            job_id: "4242140".to_string(),
            display_name: "triton-resnet50-2node".to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("researcher@haicore.example".to_string()),
            kind: TransitionKind::Degraded,
            summary: "1 of 2 nodes reporting telemetry".to_string(),
            at_unix: snapshot.generated_at_unix,
            urgent: false,
        }],
        new_session_transitions: vec![SessionTransition {
            profile: "horeka".to_string(),
            login_host: "researcher@horeka.example".to_string(),
            kind: SessionTransitionKind::SignInRequired,
            summary: "sign-in needed · 1 job not updating".to_string(),
            at_unix: snapshot.generated_at_unix,
            affected_jobs: 1,
        }],
        snapshot,
    };
    let nothing_new = |snapshot: BarSnapshot| PollOutcome {
        snapshot,
        new_transitions: Vec::new(),
        new_session_transitions: Vec::new(),
    };

    // At night both alerts are held back. The poll is the app's
    // (`desktop = false`: it posts the released alerts as banners
    // itself), so only the shell hook is a sink.
    let state = tmp.path().join("state");
    let held = dispatch_poll_alerts(
        &PollAlertContext {
            config: &config,
            state_dir: &state,
            local_minute: Some(NIGHT),
            desktop: false,
            bins: &bins,
        },
        &detected(demo_snapshot(night)),
    )
    .unwrap();
    assert_eq!(
        (held.dispatched_events, held.quiet_suppressed_events),
        (0, 2)
    );
    assert!(read_lines(&hook_log).is_empty());

    // The morning poll detects nothing new, and still delivers them.
    let morning = dispatch_poll_alerts(
        &PollAlertContext {
            config: &config,
            state_dir: &state,
            local_minute: Some(8 * 60),
            desktop: false,
            bins: &bins,
        },
        &nothing_new(demo_snapshot(night + 9 * 3_600)),
    )
    .unwrap();
    assert_eq!(
        (
            morning.deferred_delivered_events,
            morning.dispatched_events,
            morning.sink_invocations
        ),
        (2, 1, 1)
    );
    let payloads = read_lines(&hook_log);
    assert_eq!(payloads.len(), 1, "{payloads:?}");
    let payload: AlertEvent = serde_json::from_str(&payloads[0]).unwrap();
    assert_eq!(payload.kind, "session.sign_in_required");
    assert!(payload.body.ends_with("(+1 more)"), "{}", payload.body);
    assert!(
        !log.exists(),
        "terminal-notifier is skipped when the app posts banners"
    );

    // Without a clock reading quiet hours cannot be evaluated: the
    // alerts go out at once, here through the desktop sink as well.
    let no_clock_state = tmp.path().join("no-clock");
    let at_once = dispatch_poll_alerts(
        &PollAlertContext {
            config: &config,
            state_dir: &no_clock_state,
            local_minute: None,
            desktop: true,
            bins: &bins,
        },
        &detected(demo_snapshot(night)),
    )
    .unwrap();
    assert_eq!(
        (
            at_once.dispatched_events,
            at_once.quiet_suppressed_events,
            at_once.sink_invocations
        ),
        (2, 0, 4)
    );
    assert_eq!(read_lines(&log).len(), 2, "two terminal-notifier calls");
}

/// The four program sinks as argument recorders (no `osascript`, so a
/// failing `terminal-notifier` could not hide behind the fallback).

#[test]
fn transient_ledger_failure_retains_transitions_and_replays_on_recovery() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    fs::create_dir_all(state.join(LEDGER_FILE)).unwrap();

    let failed = AlertTransition {
        job_id: "4242137".to_string(),
        display_name: "vllm-qwen25-72b-tp4".to_string(),
        profile: Some("haicore".to_string()),
        remote: None,
        kind: TransitionKind::Failed,
        summary: "OUT_OF_MEMORY".to_string(),
        at_unix: 1_700_000_000,
        urgent: true,
    };
    let mut first = polled(&state, 1_700_000_000, vec![failed], Vec::new());
    let default_cfg = BarConfig::default();
    let default_bins = SinkBinaries::default();
    let err = dispatch_and_record_poll_alerts(
        &PollAlertContext {
            config: &default_cfg,
            state_dir: &state,
            local_minute: Some(DAYTIME),
            desktop: false,
            bins: &default_bins,
        },
        &mut first,
    );
    assert!(err.is_err());
    assert_eq!(load_seen_state(&state).pending_transitions.len(), 1);

    // Ledger recovers: next poll has no NEW transitions, yet replays the
    // retained failure cleanly and clears `pending_transitions`.
    fs::remove_dir_all(state.join(LEDGER_FILE)).unwrap();
    let mut recovered = polled(&state, 1_700_000_030, Vec::new(), Vec::new());
    let report = dispatch_and_record_poll_alerts(
        &PollAlertContext {
            config: &default_cfg,
            state_dir: &state,
            local_minute: Some(DAYTIME),
            desktop: false,
            bins: &default_bins,
        },
        &mut recovered,
    )
    .unwrap();
    assert_eq!(report.dispatched_events, 1);
    assert_eq!(recovered.snapshot.banner_alerts.len(), 1);
    assert_eq!(recovered.snapshot.banner_alerts[0].kind, "job.failed");
    assert!(load_seen_state(&state).pending_transitions.is_empty());
}

#[test]
fn desktop_delivery_ownership_prevents_duplicate_banners_and_large_bursts_coalesce() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let log = tmp.path().join("sinks.log");
    let ok_tn = write_recorder(tmp.path(), "terminal-notifier", &log);
    let sinks = NotificationSinksConfig {
        macos: true,
        ..NotificationSinksConfig::default()
    };
    let bins_ok = SinkBinaries {
        terminal_notifier: ok_tn,
        osascript: "/nonexistent/osascript".to_string(),
        ..SinkBinaries::default()
    };
    // Direct macOS delivery succeeded -> omitted from `released_alerts`.
    let r_direct = dispatch_at(
        &state,
        &sinks,
        DAYTIME,
        1_000,
        &[named_job_event("101", "a", "job.completed", 1_000)],
        &bins_ok,
    );
    assert_eq!(r_direct.dispatched_events, 1);
    assert!(
        r_direct.released_alerts.is_empty(),
        "macOS app must not duplicate a banner already posted by terminal-notifier"
    );

    // Direct macOS delivery failed -> kept in `released_alerts` for the app.
    let bins_fail = SinkBinaries {
        terminal_notifier: "/nonexistent/terminal-notifier".to_string(),
        osascript: "/nonexistent/osascript".to_string(),
        ..SinkBinaries::default()
    };
    let r_fallback = dispatch_at(
        &state,
        &sinks,
        DAYTIME,
        1_010,
        &[named_job_event("102", "b", "job.completed", 1_010)],
        &bins_fail,
    );
    assert_eq!(r_fallback.dispatched_events, 1);
    assert_eq!(r_fallback.released_alerts.len(), 1);

    // Simultaneous burst > MAX_TRANSITIONS coalesces instead of truncating.
    let fx = Fixture::new();
    let burst: Vec<AlertEvent> = (0..MAX_TRANSITIONS + 3)
        .map(|n| named_job_event(&format!("20{n}"), &format!("j{n}"), "job.completed", 2_000))
        .collect();
    let r_burst = fx.send(DAYTIME, 2_000, &burst);
    assert_eq!(r_burst.dispatched_events, 1);
    assert_eq!(r_burst.released_alerts.len(), 1);
    assert!(
        r_burst.released_alerts[0]
            .body
            .ends_with(&format!("(+{} more)", MAX_TRANSITIONS + 2)),
        "{:?}",
        r_burst.released_alerts[0]
    );
}
