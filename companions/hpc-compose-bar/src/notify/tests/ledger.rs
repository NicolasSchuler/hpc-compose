use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::mpsc;
use std::time::Duration;

use crate::config::{BarConfig, NotificationSinksConfig, QuietHoursConfig};
use crate::keys::job_cluster_key;
use crate::snapshot::{
    AlertTransition, BannerAlert, Freshness, JobCardSnapshot, SessionTransition,
    SessionTransitionKind, TransitionKind, VisualAttention, demo_snapshot,
    detect_session_transitions, detect_transitions, load_seen_state, read_snapshot,
    save_seen_state,
};

use super::super::dispatch::dispatch_alerts_inner;
use super::super::ledger::{LEDGER_FILE, acquire_ledger_lock};
use super::super::types::is_deferrable;
use super::super::*;
use super::{
    DAYTIME, EVENING, Fixture, LATE_EVENING, MORNING, NIGHT, dispatch_at, holding, job_event,
    ledger_values, named_job_event, polled, recovery_held_back_at_night, session_event,
    suppression_reasons, waiting_entries, waiting_kinds, write_recorder,
};

#[test]
fn degradation_recovery_and_a_later_degradation_each_alert_once() {
    let fx = Fixture::new();
    let degraded = |at| job_event("job.degraded", false, at);

    let first = fx.send(DAYTIME, 1_000, &[degraded(1_000)]);
    let second = fx.send(DAYTIME, 1_700, &[job_event("job.recovered", false, 1_700)]);
    // A new episode more than FLAP_COOLDOWN_SECONDS after the first one.
    let third = fx.send(DAYTIME, 2_400, &[degraded(2_400)]);
    assert_eq!(
        [
            first.dispatched_events,
            second.dispatched_events,
            third.dispatched_events
        ],
        [1, 1, 1]
    );
    let shown = fx.delivered();
    assert_eq!(shown.len(), 3);
    assert!(shown[1].contains("triton-resnet50-2node job.recovered"));

    let replay = fx.send(DAYTIME, 2_460, &[degraded(2_400)]);
    assert_eq!(
        (replay.dispatched_events, replay.deduplicated_events),
        (0, 1),
        "replaying the same episode stays deduplicated"
    );
    assert_eq!(suppression_reasons(&fx.state), vec![None, None, None]);
}

#[test]
fn flap_guard_suppresses_quick_non_urgent_repeats_but_never_urgent_alerts() {
    let fx = Fixture::new();
    let send = |now: u64, ev: AlertEvent| fx.send(DAYTIME, now, &[ev]);

    assert_eq!(
        send(1_000, job_event("job.degraded", false, 1_000)).dispatched_events,
        1
    );
    assert_eq!(
        send(1_200, job_event("job.recovered", false, 1_200)).dispatched_events,
        1
    );
    let again = send(1_400, job_event("job.degraded", false, 1_400));
    assert_eq!(
        (again.dispatched_events, again.flap_suppressed_events),
        (0, 1)
    );
    // The recovery of a degradation nobody was told about is quiet for
    // good, which is checked before the flap guard: an alert the flap
    // guard holds back may still be delivered later.
    let recovered_again = send(1_500, job_event("job.recovered", false, 1_500));
    assert_eq!(
        (
            recovered_again.flap_suppressed_events,
            recovered_again.quiet_recovery_events
        ),
        (0, 1)
    );
    // Urgent alerts inside the cooldown window still fire, every episode.
    assert_eq!(
        send(1_550, job_event("job.needs_action", true, 1_550)).dispatched_events,
        1
    );
    assert_eq!(
        send(1_560, job_event("job.needs_action", true, 1_560)).dispatched_events,
        1
    );
    // The cooldown runs from the last degradation alert that was
    // delivered (at 1 000); the one held back at 1 400 does not extend it.
    let after_cooldown = send(1_700, job_event("job.degraded", false, 1_700));
    assert_eq!(
        (
            after_cooldown.dispatched_events,
            after_cooldown.flap_suppressed_events
        ),
        (1, 0)
    );

    assert_eq!(
        suppression_reasons(&fx.state),
        vec![
            None,
            None,
            Some("flap_guard".to_string()),
            Some("quiet_recovery".to_string()),
            None,
            None,
            None,
        ]
    );
    assert_eq!(fx.delivered().len(), 5);
    let subjects: BTreeSet<String> = ledger_values(&fx.state)
        .iter()
        .map(|v| v["subject"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        subjects,
        BTreeSet::from(["job:haicore/4242140".to_string()])
    );
}

#[test]
fn degradation_held_back_by_the_flap_guard_is_delivered_once_the_cooldown_lapsed() {
    let fx = Fixture::new();
    let again = AlertEvent {
        title: "triton-resnet50-2node degraded again".to_string(),
        ..job_event("job.degraded", false, 1_400)
    };
    fx.send(DAYTIME, 1_000, &[job_event("job.degraded", false, 1_000)]);
    fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
    let held = fx.send(DAYTIME, 1_400, std::slice::from_ref(&again));
    assert_eq!(
        (held.dispatched_events, held.flap_suppressed_events),
        (0, 1)
    );
    assert_eq!(fx.delivered().len(), 2);
    let waiting = &ledger_values(&fx.state)[2];
    assert_eq!(waiting["suppressed"], "flap_guard");
    assert_eq!(waiting["deferred"]["title"], again.title.as_str());

    // The job stays degraded. One second before the cooldown of the
    // degradation alert delivered at 1 000 ends, nothing happens.
    let still_degraded = holding(&[&again]);
    assert_eq!(
        fx.poll(DAYTIME, 1_599, &still_degraded),
        DispatchReport::default()
    );
    let due = fx.poll(DAYTIME, 1_600, &still_degraded);
    assert_eq!(
        (
            due.dispatched_events,
            due.deferred_delivered_events,
            due.sink_invocations
        ),
        (1, 1, 1)
    );
    let shown = fx.delivered();
    assert_eq!(shown.len(), 3);
    assert!(shown[2].contains("degraded again"), "{shown:?}");

    // Delivered at most once, however long the job stays degraded.
    for now in [1_630, 1_660, 2_300, 90_000] {
        assert_eq!(
            fx.poll(DAYTIME, now, &still_degraded),
            DispatchReport::default()
        );
    }
    assert_eq!(fx.delivered().len(), 3);
    let ledger = ledger_values(&fx.state);
    assert_eq!(suppression_reasons(&fx.state), vec![None, None, None]);
    assert_eq!(ledger[2]["ts_unix"], 1_600, "recorded as delivered then");
    assert_eq!(waiting_entries(&fx.state), 0);

    // The degradation was announced after all, so its recovery is too.
    let recovery = fx.send(
        DAYTIME,
        90_100,
        &[job_event("job.recovered", false, 90_100)],
    );
    assert_eq!(recovery.dispatched_events, 1);
}

#[test]
fn sign_in_alert_held_back_by_quiet_hours_is_delivered_in_the_morning() {
    let fx = Fixture::new();
    let sign_in = session_event(SessionTransitionKind::SignInRequired, 1_000);
    let night = fx.send(NIGHT, 1_000, std::slice::from_ref(&sign_in));
    assert_eq!(
        (night.dispatched_events, night.quiet_suppressed_events),
        (0, 1)
    );

    let needs_sign_in = holding(&[&sign_in]);
    assert_eq!(
        fx.poll(NIGHT, 1_030, &needs_sign_in),
        DispatchReport::default()
    );
    assert_eq!(
        fx.poll(6 * 60 + 59, 29_740, &needs_sign_in),
        DispatchReport::default(),
        "06:59 is still quiet"
    );
    assert!(fx.delivered().is_empty());

    let morning = fx.poll(7 * 60, 29_800, &needs_sign_in);
    assert_eq!(
        (morning.dispatched_events, morning.deferred_delivered_events),
        (1, 1)
    );
    assert_eq!(
        fx.poll(7 * 60 + 1, 29_860, &needs_sign_in),
        DispatchReport::default(),
        "delivered at most once"
    );
    let shown = fx.delivered();
    assert_eq!(shown.len(), 1);
    assert!(shown[0].contains("haicore: sign-in needed"), "{shown:?}");

    // The sign-in alert was delivered, so signing in is announced too.
    let reconnected = session_event(SessionTransitionKind::Reconnected, 30_000);
    assert_eq!(
        fx.send(DAYTIME, 30_000, &[reconnected]).dispatched_events,
        1
    );
    assert_eq!(suppression_reasons(&fx.state), vec![None, None]);
}

#[test]
fn completed_and_ready_alerts_of_the_night_arrive_in_the_morning_as_one_alert() {
    let fx = Fixture::new();
    let completed = named_job_event("4242120", "tokenize", "job.completed", 1_000);
    let acknowledged = named_job_event("4242121", "acknowledged", "job.completed", 1_000);
    let ready = named_job_event("4242155", "finetune", "job.ready", 1_060);
    let all = holding(&[&completed, &acknowledged, &ready]);

    let first = fx.dispatch(
        NIGHT,
        1_000,
        false,
        &[completed.clone(), acknowledged.clone()],
        &all,
    );
    let second = fx.dispatch(NIGHT, 1_060, false, std::slice::from_ref(&ready), &all);
    assert_eq!(
        (
            first.quiet_suppressed_events,
            second.quiet_suppressed_events
        ),
        (2, 1)
    );
    assert!(fx.delivered().is_empty());
    assert_eq!(waiting_entries(&fx.state), 3);

    // By morning one completed job was acknowledged in the popover.
    let morning = fx.poll(DAYTIME, 30_000, &holding(&[&completed, &ready]));
    assert_eq!(
        (
            morning.deferred_delivered_events,
            morning.dispatched_events,
            morning.sink_invocations
        ),
        (2, 1, 1),
        "two alerts, coalesced into one"
    );
    let shown = fx.delivered();
    assert_eq!(shown.len(), 1);
    // The completion leads although "ready" is newer: a confirmation
    // never stands for an alert that says more.
    assert!(shown[0].contains("tokenize job.completed"), "{shown:?}");
    assert!(shown[0].ends_with("(+1 more)"), "{shown:?}");

    // Nothing is delivered twice, and the dropped alert stays dropped
    // even if its state were observed again.
    let replay = fx.dispatch(
        DAYTIME,
        30_030,
        false,
        &[completed, acknowledged, ready],
        &all,
    );
    assert_eq!(
        (replay.dispatched_events, replay.deduplicated_events),
        (0, 3)
    );
    assert_eq!(fx.poll(DAYTIME, 30_060, &all), DispatchReport::default());
    assert_eq!(fx.delivered().len(), 1);
    assert_eq!(
        suppression_reasons(&fx.state),
        vec![None, Some("quiet_hours".to_string()), None]
    );
    assert_eq!(waiting_entries(&fx.state), 0);
}

#[test]
fn held_back_alert_is_dropped_when_its_state_ended_before_the_suppression_lapsed() {
    let healthy = ObservedStates::default();

    // Quiet hours: degraded and recovered again during the night.
    let fx = Fixture::new();
    let first = job_event("job.degraded", false, 1_000);
    fx.send(NIGHT, 1_000, std::slice::from_ref(&first));
    let recovered = fx.dispatch(
        NIGHT,
        1_300,
        false,
        &[job_event("job.recovered", false, 1_300)],
        &healthy,
    );
    assert_eq!(
        (recovered.dispatched_events, recovered.quiet_recovery_events),
        (0, 1),
        "the recovery of an unannounced degradation stays quiet"
    );
    assert_eq!(waiting_entries(&fx.state), 0, "dropped for good");
    assert_eq!(
        fx.poll(DAYTIME, 30_000, &healthy),
        DispatchReport::default()
    );
    // Even a poll that saw the job degraded would not bring it back: a
    // new degradation comes with its own alert.
    assert_eq!(
        fx.poll(DAYTIME, 30_030, &holding(&[&first])),
        DispatchReport::default()
    );
    assert!(fx.delivered().is_empty());
    let second = AlertEvent {
        title: "second episode".to_string(),
        ..job_event("job.degraded", false, 40_000)
    };
    assert_eq!(fx.send(DAYTIME, 40_000, &[second]).dispatched_events, 1);
    let shown = fx.delivered();
    assert_eq!(shown.len(), 1);
    assert!(shown[0].contains("second episode"), "{shown:?}");
    assert_eq!(
        suppression_reasons(&fx.state),
        vec![
            Some("quiet_hours".to_string()),
            Some("quiet_recovery".to_string()),
            None
        ]
    );

    // Flap guard: the repeated degradation ends inside the cooldown.
    let fx = Fixture::new();
    fx.send(DAYTIME, 1_000, &[job_event("job.degraded", false, 1_000)]);
    fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
    let again = job_event("job.degraded", false, 1_400);
    fx.send(DAYTIME, 1_400, std::slice::from_ref(&again));
    assert_eq!(waiting_entries(&fx.state), 1);
    fx.dispatch(
        DAYTIME,
        1_500,
        false,
        &[job_event("job.recovered", false, 1_500)],
        &healthy,
    );
    assert_eq!(waiting_entries(&fx.state), 0);
    for now in [1_600, 1_630, 2_500] {
        assert_eq!(fx.poll(DAYTIME, now, &healthy), DispatchReport::default());
    }
    assert_eq!(fx.delivered().len(), 2, "only the first episode was shown");
}

#[test]
fn urgent_alert_is_delivered_at_once_at_night_and_never_held_back() {
    let fx = Fixture::new();
    let needs_action = job_event("job.needs_action", true, 1_000);
    let first = fx.send(NIGHT, 1_000, std::slice::from_ref(&needs_action));
    assert_eq!(
        (first.dispatched_events, first.quiet_suppressed_events),
        (1, 0)
    );
    // A second episode right away, inside the flap cooldown, and a failure.
    let again = job_event("job.needs_action", true, 1_100);
    assert_eq!(fx.send(NIGHT, 1_100, &[again]).dispatched_events, 1);
    let failed = named_job_event("4242137", "vllm", "job.failed", 1_200);
    let failed = AlertEvent {
        urgent: true,
        ..failed
    };
    assert_eq!(fx.send(NIGHT, 1_200, &[failed]).dispatched_events, 1);

    assert_eq!(fx.delivered().len(), 3);
    assert_eq!(suppression_reasons(&fx.state), vec![None, None, None]);
    assert_eq!(waiting_entries(&fx.state), 0);
    // Nothing is left for the morning, whatever it observes.
    assert_eq!(
        fx.poll(DAYTIME, 30_000, &holding(&[&needs_action])),
        DispatchReport::default()
    );
    assert_eq!(fx.delivered().len(), 3);
}

#[test]
fn held_back_alert_waits_while_its_job_cannot_be_observed() {
    let fx = Fixture::new();
    let degraded = job_event("job.degraded", false, 1_000);
    fx.send(NIGHT, 1_000, std::slice::from_ref(&degraded));

    // Morning, but the cluster needs a sign-in: nobody knows whether the
    // job is still degraded, so the alert is neither sent nor dropped.
    let unknown = ObservedStates {
        holding: BTreeSet::new(),
        unobserved: BTreeSet::from([degraded.subject()]),
        snoozed_until: BTreeMap::new(),
    };
    assert_eq!(
        fx.poll(DAYTIME, 30_000, &unknown),
        DispatchReport::default()
    );
    assert_eq!(waiting_entries(&fx.state), 1);

    let seen_again = fx.poll(DAYTIME, 30_060, &holding(&[&degraded]));
    assert_eq!(seen_again.deferred_delivered_events, 1);
    assert_eq!(fx.delivered().len(), 1);
}

#[test]
fn observed_states_are_read_off_the_snapshot_with_the_subjects_and_kinds_alerts_use() {
    let now = 1_700_000_000;
    let after = demo_snapshot(now);
    // The poll before: every job running normally with its services
    // still starting, and every cluster signed in.
    let mut before = demo_snapshot(now - 30);
    for job in &mut before.jobs {
        job.attention = VisualAttention::Healthy;
        job.terminal = false;
        for service in &mut job.services {
            service.ready = false;
            service.status = "starting".to_string();
        }
    }
    for session in &mut before.sessions {
        session.freshness = Freshness::Live;
    }
    let projects: BTreeSet<String> = after
        .jobs
        .iter()
        .map(JobCardSnapshot::project_key)
        .collect();
    let events: Vec<AlertEvent> = detect_transitions(Some(&before), &after.jobs, &projects, now)
        .iter()
        .map(alert_event_from_transition)
        .chain(
            detect_session_transitions(Some(&before), &after.sessions, &after.jobs, now)
                .iter()
                .map(alert_event_from_session_transition),
        )
        .collect();

    // Every alert that can be held back is found again in the states of
    // the snapshot it was detected in.
    let observed = ObservedStates::from_snapshot(&after);
    let mut confirmed = BTreeSet::new();
    for ev in events.iter().filter(|ev| is_deferrable(&ev.kind)) {
        let subject = ev.subject();
        if observed.is_unobserved(&subject) {
            continue;
        }
        assert!(observed.holds(&subject, &ev.kind), "{ev:?}");
        confirmed.insert(ev.kind.as_str());
    }
    assert_eq!(
        confirmed,
        BTreeSet::from([
            "job.completed",
            "job.degraded",
            "job.ready",
            "session.sign_in_required"
        ])
    );
    assert!(observed.holds(
        "job:haicore|researcher@haicore.example/4242140",
        "job.degraded"
    ));
    assert!(observed.holds(
        "job:devcluster|researcher@devcluster.local/4242120",
        "job.completed"
    ));
    assert!(observed.holds(
        "session:horeka/researcher@horeka.example",
        "session.sign_in_required"
    ));
    assert!(!observed.holds(
        "session:haicore/researcher@haicore.example",
        "session.sign_in_required"
    ));
    assert!(
        !observed.holds(
            "job:haicore|researcher@haicore.example/4242137",
            "job.completed"
        ),
        "a failed job is not completed"
    );

    // A running job the poll carried forward is unobserved; a finished
    // one keeps its last known state. A job that needs action by now is
    // not reported as merely degraded, and a job without a profile is
    // filed under `local`.
    let mut later = demo_snapshot(now);
    later.generated_at_unix = now + 30;
    for job in &mut later.jobs {
        job.observed_at_unix = Some(now);
    }
    let carried = ObservedStates::from_snapshot(&later);
    assert!(carried.is_unobserved("job:haicore|researcher@haicore.example/4242140"));
    assert!(!carried.holds(
        "job:haicore|researcher@haicore.example/4242140",
        "job.degraded"
    ));
    assert!(!carried.is_unobserved("job:devcluster|researcher@devcluster.local/4242120"));
    assert!(carried.holds(
        "job:devcluster|researcher@devcluster.local/4242120",
        "job.completed"
    ));

    let mut escalated = demo_snapshot(now);
    for job in &mut escalated.jobs {
        if job.job_id == "4242140" {
            job.attention = VisualAttention::ActionRequired;
            job.profile = None;
            job.remote = None;
        }
        if job.job_id == "4242120" {
            // Acknowledged in the popover.
            job.attention = VisualAttention::None;
        }
    }
    let escalated = ObservedStates::from_snapshot(&escalated);
    assert!(!escalated.holds("job:|/4242140", "job.degraded"));
    assert!(!escalated.holds(
        "job:haicore|researcher@haicore.example/4242140",
        "job.degraded"
    ));
    assert!(!escalated.holds(
        "job:devcluster|researcher@devcluster.local/4242120",
        "job.completed"
    ));
    assert!(escalated.holds("job:|/4242140", "job.ready"));
}

#[test]
fn array_rate_limit_drops_alerts_beyond_three_per_minute_including_held_back_ones() {
    let fx = Fixture::new();
    let task = |n: u32, kind: &str, urgent: bool, at: u64| AlertEvent {
        job_id: format!("900_{n}"),
        array_master_id: Some("900".to_string()),
        title: format!("task {n} {kind}"),
        ..job_event(kind, urgent, at)
    };

    // Five tasks of one array fail in the same poll.
    let failures: Vec<AlertEvent> = (1..=5)
        .map(|n| task(n, "job.failed", true, 1_000))
        .collect();
    let burst = fx.send(DAYTIME, 1_000, &failures);
    assert_eq!((burst.dispatched_events, burst.rate_limited_events), (3, 2));
    // Inside the same minute the array stays limited; afterwards not.
    let sixth = fx.send(DAYTIME, 1_059, &[task(6, "job.failed", true, 1_059)]);
    assert_eq!(sixth.rate_limited_events, 1);
    let seventh = fx.send(DAYTIME, 1_060, &[task(7, "job.failed", true, 1_060)]);
    assert_eq!(seventh.dispatched_events, 1);
    // Another array is not affected.
    let other = AlertEvent {
        job_id: "901_1".to_string(),
        array_master_id: Some("901".to_string()),
        ..task(1, "job.failed", true, 1_000)
    };
    assert_eq!(fx.send(DAYTIME, 1_061, &[other]).dispatched_events, 1);
    assert_eq!(fx.delivered().len(), 5);

    // Five tasks complete at night. In the morning the limit still
    // applies: three are delivered (as one alert), two are dropped.
    let done: Vec<AlertEvent> = (11..=15)
        .map(|n| task(n, "job.completed", false, 50_000))
        .collect();
    let night = fx.send(NIGHT, 50_000, &done);
    assert_eq!(night.quiet_suppressed_events, 5);
    let all_done = holding(&done.iter().collect::<Vec<_>>());
    let morning = fx.poll(DAYTIME, 80_000, &all_done);
    assert_eq!(
        (
            morning.deferred_delivered_events,
            morning.rate_limited_events,
            morning.dispatched_events
        ),
        (3, 2, 1)
    );
    let shown = fx.delivered();
    assert_eq!(shown.len(), 6);
    assert!(shown[5].contains("task 13 job.completed"), "{shown:?}");
    assert!(shown[5].ends_with("(+2 more)"), "{shown:?}");
    // The two dropped alerts are not retried once the minute is over.
    assert_eq!(
        fx.poll(DAYTIME, 80_120, &all_done),
        DispatchReport::default()
    );
    assert_eq!(waiting_entries(&fx.state), 0);
    let rate_limited = suppression_reasons(&fx.state)
        .iter()
        .filter(|reason| reason.as_deref() == Some("array_rate_limit"))
        .count();
    assert_eq!(rate_limited, 5);
}

#[test]
fn burst_after_a_wake_up_is_summarised_by_its_newest_urgent_alert() {
    let fx = Fixture::new();
    let urgent = |job_id: &str, name: &str, kind: &str| AlertEvent {
        urgent: true,
        ..named_job_event(job_id, name, kind, 1_000)
    };
    let events = [
        urgent("1", "first", "job.failed"),
        urgent("2", "second", "job.needs_action"),
        named_job_event("3", "third", "job.completed", 1_000),
    ];
    let observed = holding(&events.iter().collect::<Vec<_>>());
    let report = fx.dispatch(DAYTIME, 1_000, true, &events, &observed);
    assert_eq!((report.dispatched_events, report.sink_invocations), (1, 1));
    let shown = fx.delivered();
    assert_eq!(shown.len(), 1);
    assert!(
        shown[0].contains("second job.needs_action"),
        "an urgent alert is not hidden behind a later routine one: {shown:?}"
    );
    assert!(shown[0].ends_with("(+2 more)"), "{shown:?}");

    // A single alert is sent as it is.
    let single = named_job_event("4", "fourth", "job.completed", 2_000);
    let observed = holding(&[&single]);
    fx.dispatch(
        DAYTIME,
        2_000,
        true,
        std::slice::from_ref(&single),
        &observed,
    );
    let shown = fx.delivered();
    assert_eq!(shown.len(), 2);
    assert!(shown[1].ends_with("fourth · job 4"), "{shown:?}");
}

#[test]
fn recovery_stays_in_the_ledger_when_its_degradation_was_not_delivered() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let log = tmp.path().join("sinks.log");
    let bins = SinkBinaries {
        terminal_notifier: write_recorder(tmp.path(), "terminal-notifier", &log),
        osascript: write_recorder(tmp.path(), "osascript", &log),
        tmux: write_recorder(tmp.path(), "tmux", &log),
        notify_send: write_recorder(tmp.path(), "notify-send", &log),
        curl: write_recorder(tmp.path(), "curl", &log),
    };
    let sinks = NotificationSinksConfig {
        macos: true,
        terminal: true,
        linux_notify: true,
        ntfy_url: Some("https://ntfy.example/hpc".to_string()),
        shell_hook: Some(vec![write_recorder(tmp.path(), "hook", &log)]),
    };

    // The degradation lands in quiet hours, so nobody was told about it.
    let night = dispatch_at(
        &state,
        &sinks,
        NIGHT,
        1_000,
        &[job_event("job.degraded", false, 1_000)],
        &bins,
    );
    assert_eq!(
        (night.dispatched_events, night.quiet_suppressed_events),
        (0, 1)
    );
    let recovered = dispatch_at(
        &state,
        &sinks,
        DAYTIME,
        9_000,
        &[job_event("job.recovered", false, 9_000)],
        &bins,
    );
    assert_eq!(
        (recovered.dispatched_events, recovered.quiet_recovery_events),
        (0, 1)
    );
    // No degradation in the ledger at all: just as quiet.
    let unknown = AlertEvent {
        job_id: "77".to_string(),
        ..job_event("job.recovered", false, 9_100)
    };
    let unknown = dispatch_at(&state, &sinks, DAYTIME, 9_100, &[unknown], &bins);
    assert_eq!(unknown.quiet_recovery_events, 1);

    assert!(!log.exists(), "no sink fired");
    assert_eq!(
        suppression_reasons(&state),
        vec![
            Some("quiet_hours".to_string()),
            Some("quiet_recovery".to_string()),
            Some("quiet_recovery".to_string()),
        ],
        "every decision is recorded"
    );
}

/// 21:50, ten minutes before the default quiet hours begin.

#[test]
fn recovery_held_back_by_quiet_hours_is_delivered_in_the_morning_while_the_job_runs_normally() {
    let (fx, recovered) = recovery_held_back_at_night();
    let runs_normally = holding(&[&recovered]);
    assert_eq!(
        fx.poll(NIGHT, 5_000, &runs_normally),
        DispatchReport::default()
    );
    assert_eq!(
        fx.poll(MORNING - 1, 33_940, &runs_normally),
        DispatchReport::default(),
        "06:59 is still quiet"
    );
    assert_eq!(fx.delivered().len(), 1, "only the degradation so far");

    let morning = fx.poll(MORNING, 34_000, &runs_normally);
    assert_eq!(
        (
            morning.dispatched_events,
            morning.deferred_delivered_events,
            morning.sink_invocations
        ),
        (1, 1, 1)
    );
    assert_eq!(
        morning.released_alerts,
        vec![BannerAlert {
            id: compute_dedup_key(&recovered),
            kind: "job.recovered".to_string(),
            title: recovered.title.clone(),
            body: recovered.body.clone(),
            urgent: false,
            job_card_key: Some("haicore/4242140".to_string()),
            session_key: None,
            released_at_unix: 34_000,
            ..Default::default()
        }],
        "the banner alerts carry the recovery too"
    );

    // Delivered once, however long the job keeps running normally.
    for now in [34_060, 40_000, 120_000] {
        assert_eq!(
            fx.poll(DAYTIME, now, &runs_normally),
            DispatchReport::default()
        );
    }
    let shown = fx.delivered();
    assert_eq!(shown.len(), 2);
    assert!(
        shown[1].contains("triton-resnet50-2node job.recovered"),
        "{shown:?}"
    );
    assert_eq!(suppression_reasons(&fx.state), vec![None, None]);
    assert_eq!(ledger_values(&fx.state)[1]["ts_unix"], 34_000);
    assert_eq!(waiting_entries(&fx.state), 0);
}

#[test]
fn recovery_held_back_by_quiet_hours_is_dropped_when_the_job_degrades_again_before_the_morning() {
    let (fx, recovered) = recovery_held_back_at_night();
    let again = AlertEvent {
        title: "triton-resnet50-2node degraded again".to_string(),
        ..job_event("job.degraded", false, 5_000)
    };
    let night = fx.send(NIGHT, 5_000, std::slice::from_ref(&again));
    assert_eq!(
        (night.dispatched_events, night.quiet_suppressed_events),
        (0, 1)
    );
    assert_eq!(
        waiting_kinds(&fx.state),
        ["job.degraded"],
        "the recovery is dropped; only the new degradation waits"
    );

    // The new degradation follows its own rules: the job is still
    // degraded when quiet hours end, so it is delivered then.
    let morning = fx.poll(MORNING, 34_000, &holding(&[&again]));
    assert_eq!(
        (morning.deferred_delivered_events, morning.dispatched_events),
        (1, 1)
    );
    assert_eq!(morning.released_alerts.len(), 1);
    assert_eq!(morning.released_alerts[0].kind, "job.degraded");

    // The dropped recovery stays dropped, even for a poll that sees the
    // job running normally: a new recovery comes with its own alert.
    assert_eq!(
        fx.poll(DAYTIME, 40_000, &holding(&[&recovered])),
        DispatchReport::default()
    );
    let shown = fx.delivered();
    assert_eq!(shown.len(), 2);
    assert!(shown[1].contains("degraded again"), "{shown:?}");
    assert!(!shown.iter().any(|line| line.contains("job.recovered")));
    assert_eq!(
        suppression_reasons(&fx.state),
        vec![None, Some("quiet_hours".to_string()), None]
    );
}

#[test]
fn recovery_after_a_second_degradation_nobody_heard_is_announced_in_the_morning() {
    // 21:50 degraded (delivered), 22:10 recovered (held back). During the
    // night the job degrades and recovers a second time; neither alert
    // is heard. The last thing anybody heard is "degraded", so the
    // morning has to say that the job runs normally again.
    let (fx, _first_recovery) = recovery_held_back_at_night();
    let again = job_event("job.degraded", false, 5_000);
    let degraded_again = fx.send(NIGHT, 5_000, std::slice::from_ref(&again));
    assert_eq!(
        (
            degraded_again.dispatched_events,
            degraded_again.quiet_suppressed_events
        ),
        (0, 1)
    );
    let second_recovery = AlertEvent {
        title: "triton-resnet50-2node recovered again".to_string(),
        ..job_event("job.recovered", false, 6_000)
    };
    let recovered_again = fx.send(NIGHT, 6_000, std::slice::from_ref(&second_recovery));
    assert_eq!(
        (
            recovered_again.dispatched_events,
            recovered_again.quiet_suppressed_events,
            recovered_again.quiet_recovery_events
        ),
        (0, 1, 0),
        "held back by quiet hours, not ended as the recovery of an unannounced problem"
    );
    assert_eq!(
        waiting_kinds(&fx.state),
        ["job.recovered"],
        "the first recovery and the second degradation are dropped; the second recovery waits"
    );

    let morning = fx.poll(MORNING, 34_000, &holding(&[&second_recovery]));
    assert_eq!(
        (morning.deferred_delivered_events, morning.dispatched_events),
        (1, 1)
    );
    assert_eq!(morning.released_alerts.len(), 1);
    assert_eq!(morning.released_alerts[0].kind, "job.recovered");
    let shown = fx.delivered();
    assert_eq!(shown.len(), 2, "the evening degradation and one recovery");
    assert!(shown[1].contains("recovered again"), "{shown:?}");

    // Had the second degradation still held in the morning, it would
    // have been the alert of the morning instead (the test above); and a
    // third recovery after this delivered one is quiet again unless a
    // problem is announced first.
    let third_recovery = job_event("job.recovered", false, 50_000);
    let later = fx.send(DAYTIME, 50_000, std::slice::from_ref(&third_recovery));
    assert_eq!(
        (later.dispatched_events, later.quiet_recovery_events),
        (0, 1)
    );
}

#[test]
fn recovery_held_back_by_quiet_hours_is_dropped_when_the_job_ended_before_the_morning() {
    // The job completes during the night: its completion is the alert
    // of the morning, the recovery is not.
    let (fx, _recovered) = recovery_held_back_at_night();
    let completed = job_event("job.completed", false, 5_000);
    let night = fx.send(NIGHT, 5_000, std::slice::from_ref(&completed));
    assert_eq!(night.quiet_suppressed_events, 1);
    assert_eq!(waiting_kinds(&fx.state), ["job.completed"]);
    let morning = fx.poll(MORNING, 34_000, &holding(&[&completed]));
    assert_eq!(
        (morning.deferred_delivered_events, morning.dispatched_events),
        (1, 1)
    );
    assert_eq!(morning.released_alerts[0].kind, "job.completed");
    let shown = fx.delivered();
    assert_eq!(shown.len(), 2);
    assert!(shown[1].contains("job.completed"), "{shown:?}");

    // The job fails during the night: the failure is urgent and goes
    // out at once, and nothing is left for the morning.
    let (fx, _recovered) = recovery_held_back_at_night();
    let failed = job_event("job.failed", true, 5_000);
    assert_eq!(fx.send(NIGHT, 5_000, &[failed]).dispatched_events, 1);
    assert_eq!(waiting_entries(&fx.state), 0);
    assert_eq!(
        fx.poll(MORNING, 34_000, &ObservedStates::default()),
        DispatchReport::default()
    );
    let shown = fx.delivered();
    assert_eq!(shown.len(), 2);
    assert!(!shown.iter().any(|line| line.contains("job.recovered")));
}

#[test]
fn recovery_of_a_degradation_the_flap_guard_held_back_and_dropped_stays_quiet_for_good() {
    let fx = Fixture::new();
    fx.send(DAYTIME, 1_000, &[job_event("job.degraded", false, 1_000)]);
    fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
    let held = fx.send(DAYTIME, 1_400, &[job_event("job.degraded", false, 1_400)]);
    assert_eq!(held.flap_suppressed_events, 1);
    assert_eq!(waiting_kinds(&fx.state), ["job.degraded"]);

    // The job recovers inside both cooldowns. Its second degradation was
    // never announced, so the second recovery is not either: it is not
    // an alert the flap guard merely holds back.
    let second_recovery = job_event("job.recovered", false, 1_500);
    let runs_normally = holding(&[&second_recovery]);
    let quiet = fx.dispatch(
        DAYTIME,
        1_500,
        false,
        std::slice::from_ref(&second_recovery),
        &runs_normally,
    );
    assert_eq!(
        (
            quiet.dispatched_events,
            quiet.quiet_recovery_events,
            quiet.flap_suppressed_events
        ),
        (0, 1, 0)
    );
    assert_eq!(
        waiting_entries(&fx.state),
        0,
        "neither the degradation nor its recovery is kept"
    );

    // Nothing follows: not when the cooldown of the degradation (1 600)
    // or of the recovery (1 800) is over, and not the next day.
    for now in [1_600, 1_800, 2_500, 90_000] {
        assert_eq!(
            fx.poll(DAYTIME, now, &runs_normally),
            DispatchReport::default()
        );
    }
    assert_eq!(fx.delivered().len(), 2, "only the first episode was shown");
    assert_eq!(
        suppression_reasons(&fx.state),
        vec![
            None,
            None,
            Some("flap_guard".to_string()),
            Some("quiet_recovery".to_string()),
        ]
    );
}

#[test]
fn recovery_of_a_degradation_that_was_never_delivered_is_not_kept_for_the_morning() {
    let fx = Fixture::new();
    // The degradation and its recovery both land in quiet hours.
    fx.send(NIGHT, 1_000, &[job_event("job.degraded", false, 1_000)]);
    let recovered = job_event("job.recovered", false, 1_300);
    // A recovery of a job the ledger knows no degradation of.
    let unknown = AlertEvent {
        job_id: "77".to_string(),
        ..job_event("job.recovered", false, 1_300)
    };
    let both_run_normally = holding(&[&recovered, &unknown]);
    let night = fx.dispatch(
        NIGHT,
        1_300,
        false,
        &[recovered, unknown],
        &both_run_normally,
    );
    assert_eq!(
        (night.quiet_recovery_events, night.quiet_suppressed_events),
        (2, 0),
        "quiet for good, not held back by quiet hours"
    );
    assert_eq!(waiting_entries(&fx.state), 0);

    assert_eq!(
        fx.poll(MORNING, 30_000, &both_run_normally),
        DispatchReport::default()
    );
    assert!(fx.delivered().is_empty());
    assert_eq!(
        suppression_reasons(&fx.state),
        vec![
            Some("quiet_hours".to_string()),
            Some("quiet_recovery".to_string()),
            Some("quiet_recovery".to_string()),
        ]
    );
}

#[test]
fn recovery_held_back_by_the_flap_guard_is_delivered_after_the_cooldown_when_its_problem_was_announced()
 {
    let fx = Fixture::new();
    fx.send(DAYTIME, 1_000, &[job_event("job.degraded", false, 1_000)]);
    fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
    // Urgent, so it is delivered inside the cooldown: the user was told
    // that the job needs action.
    let needs_action = fx.send(
        DAYTIME,
        1_300,
        &[job_event("job.needs_action", true, 1_300)],
    );
    assert_eq!(needs_action.dispatched_events, 1);

    let recovered = AlertEvent {
        title: "triton-resnet50-2node recovered again".to_string(),
        ..job_event("job.recovered", false, 1_400)
    };
    let runs_normally = holding(&[&recovered]);
    let held = fx.dispatch(
        DAYTIME,
        1_400,
        false,
        std::slice::from_ref(&recovered),
        &runs_normally,
    );
    assert_eq!(
        (
            held.dispatched_events,
            held.flap_suppressed_events,
            held.quiet_recovery_events
        ),
        (0, 1, 0)
    );
    assert_eq!(waiting_kinds(&fx.state), ["job.recovered"]);

    // The cooldown runs from the recovery delivered at 1 200.
    assert_eq!(
        fx.poll(DAYTIME, 1_799, &runs_normally),
        DispatchReport::default()
    );
    let due = fx.poll(DAYTIME, 1_800, &runs_normally);
    assert_eq!(
        (due.dispatched_events, due.deferred_delivered_events),
        (1, 1)
    );
    let shown = fx.delivered();
    assert_eq!(shown.len(), 4);
    assert!(shown[3].contains("recovered again"), "{shown:?}");
    assert_eq!(waiting_entries(&fx.state), 0);
}

#[test]
fn reconnection_held_back_by_quiet_hours_is_not_kept_for_the_morning() {
    let fx = Fixture::new();
    let sign_in = session_event(SessionTransitionKind::SignInRequired, 1_000);
    assert_eq!(fx.send(EVENING, 1_000, &[sign_in]).dispatched_events, 1);
    // The user signed in themselves; nothing needs to be said about it
    // in the morning.
    let reconnected = session_event(SessionTransitionKind::Reconnected, 2_200);
    let night = fx.send(LATE_EVENING, 2_200, &[reconnected]);
    assert_eq!(
        (night.dispatched_events, night.quiet_suppressed_events),
        (0, 1)
    );
    assert_eq!(waiting_entries(&fx.state), 0);
    assert_eq!(
        fx.poll(MORNING, 34_000, &ObservedStates::default()),
        DispatchReport::default()
    );
    assert_eq!(fx.delivered().len(), 1);
}

#[test]
fn ledger_rewrite_prunes_week_old_entries_and_keeps_older_format_lines() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    let now = 30 * 24 * 3600;
    let failed = job_event("job.failed", true, now - 3_600);
    // Written before `subject`/`suppressed` existed, plus a field from
    // some other version: still read, and kept verbatim.
    let day_old = format!(
        r#"{{"dedup_key":"{}","ts_unix":{},"array_master_id":null,"kind":"job.failed","written_by":"another-version"}}"#,
        compute_dedup_key(&failed),
        now - 24 * 3600
    );
    let week_old = format!(
        r#"{{"dedup_key":"week-old","ts_unix":{},"array_master_id":null,"kind":"job.completed"}}"#,
        now - LEDGER_RETENTION_SECONDS - 1
    );
    fs::write(
        state.join(LEDGER_FILE),
        format!("{week_old}\n{day_old}\nnot json\n"),
    )
    .unwrap();

    let completed = job_event("job.completed", false, now);
    let report = dispatch_at(
        &state,
        &NotificationSinksConfig::default(),
        DAYTIME,
        now,
        &[failed, completed],
        &SinkBinaries::default(),
    );
    assert_eq!(
        (report.deduplicated_events, report.dispatched_events),
        (1, 1)
    );

    let raw = fs::read_to_string(state.join(LEDGER_FILE)).unwrap();
    let lines: Vec<&str> = raw.lines().collect();
    assert_eq!(lines.len(), 2, "{raw}");
    assert_eq!(lines[0], day_old);
    assert!(!raw.contains("week-old") && !raw.contains("not json"));
    let added: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(added["kind"], "job.completed");
    assert_eq!(added["subject"], "job:haicore/4242140");
    assert!(added.get("suppressed").is_none(), "delivered");
}

#[test]
fn ledger_entry_changed_by_a_late_delivery_keeps_fields_this_version_does_not_know() {
    let fx = Fixture::new();
    let degraded = job_event("job.degraded", false, 1_000);
    fx.send(NIGHT, 1_000, std::slice::from_ref(&degraded));

    // Another version added fields to the waiting entry and to a
    // delivered one that this dispatch will not change.
    let path = fx.state.join(LEDGER_FILE);
    let mut waiting = ledger_values(&fx.state).remove(0);
    waiting["written_by"] = serde_json::json!("another-version");
    waiting["extra"] = serde_json::json!({ "nested": [1, 2] });
    let untouched = r#"{"kind":"job.failed","ts_unix":900,"dedup_key":"other","array_master_id":null,"extra":true}"#;
    fs::write(&path, format!("{untouched}\n{waiting}\n")).unwrap();

    let morning = fx.poll(DAYTIME, 30_000, &holding(&[&degraded]));
    assert_eq!(morning.deferred_delivered_events, 1);

    let raw = fs::read_to_string(&path).unwrap();
    assert_eq!(raw.lines().next(), Some(untouched), "copied verbatim");
    let delivered = &ledger_values(&fx.state)[1];
    assert_eq!(delivered["written_by"], "another-version");
    assert_eq!(delivered["extra"]["nested"][1], 2);
    assert_eq!(delivered["ts_unix"], 30_000);
    assert_eq!(
        delivered["dedup_key"],
        compute_dedup_key(&degraded).as_str()
    );
    assert!(delivered.get("deferred").is_none() && delivered.get("suppressed").is_none());
}

#[test]
fn concurrent_dispatchers_never_lose_ledger_entries() {
    const DISPATCHERS: usize = 4;
    const ALERTS_EACH: usize = 20;
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let sinks = NotificationSinksConfig::default();
    let bins = SinkBinaries::default();
    std::thread::scope(|scope| {
        for dispatcher in 0..DISPATCHERS {
            let (state, sinks, bins) = (&state, &sinks, &bins);
            scope.spawn(move || {
                for alert in 0..ALERTS_EACH {
                    let job_id = format!("{dispatcher}{alert:03}");
                    let ev = named_job_event(&job_id, "job", "job.completed", 1_000);
                    dispatch_at(state, sinks, DAYTIME, 1_000, &[ev], bins);
                }
            });
        }
    });
    let keys: BTreeSet<String> = ledger_values(&state)
        .iter()
        .map(|v| v["dedup_key"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(keys.len(), DISPATCHERS * ALERTS_EACH);
}

#[test]
fn ledger_lock_excludes_a_second_holder_until_it_is_released() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let first = acquire_ledger_lock(dir).unwrap();
    let (acquired, second_holds_lock) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let _second = acquire_ledger_lock(dir).unwrap();
            acquired.send(()).unwrap();
        });
        assert!(
            second_holds_lock
                .recv_timeout(Duration::from_millis(300))
                .is_err(),
            "a second holder got the lock while the first still held it"
        );
        drop(first);
        second_holds_lock
            .recv_timeout(Duration::from_secs(30))
            .expect("the released lock is acquired by the waiting holder");
    });
}

#[test]
fn session_alerts_fire_per_episode_and_reconnect_quietly_unless_sign_in_was_delivered() {
    let transition = |kind, at_unix| SessionTransition {
        profile: "haicore".to_string(),
        login_host: "researcher@haicore.example".to_string(),
        kind,
        summary: "sign-in needed · 2 jobs not updating".to_string(),
        at_unix,
        affected_jobs: 2,
    };
    let sign_in = |at| session_event(SessionTransitionKind::SignInRequired, at);
    let reconnected = |at| session_event(SessionTransitionKind::Reconnected, at);
    let first = sign_in(1_000);
    assert_eq!(first.kind, "session.sign_in_required");
    assert_eq!(first.title, "haicore: sign-in needed");
    assert_eq!(
        first.body, "2 jobs not updating · researcher@haicore.example",
        "the body does not repeat the title's label"
    );
    assert!(!first.urgent && first.job_id.is_empty());
    assert_eq!(reconnected(1_200).title, "haicore: signed in");
    assert_eq!(reconnected(1_200).kind, "session.reconnected");
    let other_host = alert_event_from_session_transition(&SessionTransition {
        login_host: "researcher@login2.haicore.example".to_string(),
        ..transition(SessionTransitionKind::SignInRequired, 1_000)
    });
    assert_ne!(compute_dedup_key(&first), compute_dedup_key(&other_host));

    let fx = Fixture::new();
    let send = |minute, now, ev| fx.send(minute, now, &[ev]);

    assert_eq!(send(DAYTIME, 1_000, first).dispatched_events, 1);
    // A second episode right away still alerts: no flap guard for sign-in.
    assert_eq!(send(DAYTIME, 1_100, sign_in(1_100)).dispatched_events, 1);
    assert_eq!(
        send(DAYTIME, 1_200, reconnected(1_200)).dispatched_events,
        1
    );
    let night = send(NIGHT, 50_000, sign_in(50_000));
    assert_eq!(night.quiet_suppressed_events, 1);
    // Signed in again before the morning: both stay in the ledger only.
    let quiet = send(DAYTIME, 60_000, reconnected(60_000));
    assert_eq!(
        (quiet.dispatched_events, quiet.quiet_recovery_events),
        (0, 1)
    );
    assert_eq!(fx.delivered().len(), 3);
    assert_eq!(
        suppression_reasons(&fx.state),
        vec![
            None,
            None,
            None,
            Some("quiet_hours".to_string()),
            Some("quiet_recovery".to_string()),
        ]
    );
}

#[test]
fn array_rate_limit_is_scoped_per_cluster() {
    let fx = Fixture::new();
    let task = |cluster: &str, n: u32| AlertEvent {
        profile: cluster.to_string(),
        job_id: format!("900_{n}"),
        array_master_id: Some("900".to_string()),
        title: format!("{cluster} task {n} failed"),
        ..job_event("job.failed", true, 1_000)
    };
    let haicore: Vec<AlertEvent> = (1..=4).map(|n| task("haicore", n)).collect();
    let r1 = fx.send(DAYTIME, 1_000, &haicore);
    assert_eq!((r1.dispatched_events, r1.rate_limited_events), (3, 1));

    // Same numeric array master ID on another cluster (profile or remote host)
    // must NOT be throttled by `haicore`'s burst.
    let r2 = fx.send(DAYTIME, 1_005, &[task("horeka", 1), task("u@cluster-b", 1)]);
    assert_eq!((r2.dispatched_events, r2.rate_limited_events), (2, 0));
}

#[test]
fn snooze_suppresses_non_urgent_alerts_but_never_urgent_alerts() {
    let fx = Fixture::new();
    let mut seen = load_seen_state(&fx.state);
    seen.set_job_snooze(
        crate::snapshot::JobCardKey::new(Some("haicore"), None, "4242140"),
        2_000,
    );
    save_seen_state(&fx.state, &seen).unwrap();

    let scoped_alert = |kind, urgent, at| AlertEvent {
        job_cluster: Some(job_cluster_key(Some("haicore"), None)),
        ..job_event(kind, urgent, at)
    };
    let non_urgent = scoped_alert("job.degraded", false, 1_500);
    let r1 = fx.send(DAYTIME, 1_500, &[non_urgent]);
    assert_eq!((r1.dispatched_events, r1.snoozed_suppressed_events), (0, 1));
    assert_eq!(
        suppression_reasons(&fx.state),
        vec![Some("snoozed".to_string())]
    );

    // Urgent failure on the same snoozed job still alerts immediately.
    let urgent = scoped_alert("job.failed", true, 1_600);
    let r2 = fx.send(DAYTIME, 1_600, &[urgent]);
    assert_eq!((r2.dispatched_events, r2.snoozed_suppressed_events), (1, 0));

    // Same job ID on a different cluster is not affected by haicore's snooze.
    let other_cluster = AlertEvent {
        job_cluster: Some(job_cluster_key(Some("haicore"), Some("another.example"))),
        ..job_event("job.degraded", false, 1_700)
    };
    let r3 = fx.send(DAYTIME, 1_700, &[other_cluster]);
    assert_eq!((r3.dispatched_events, r3.snoozed_suppressed_events), (1, 0));

    // Once snooze expires, a new non-urgent alert on haicore/4242140 fires.
    let after_expiry = scoped_alert("job.degraded", false, 2_000);
    let r4 = fx.send(DAYTIME, 2_000, &[after_expiry]);
    assert_eq!((r4.dispatched_events, r4.snoozed_suppressed_events), (1, 0));
}

#[test]
fn next_deferred_release_unix_tracks_quiet_hours_and_flap_guard_and_clears_on_release() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let config = BarConfig::default();
    let bins = SinkBinaries::default();

    // Quiet hours at 23:00 (default ends 07:00 = +8h = +28_800s).
    let night = 1_700_000_040;
    let degraded = AlertTransition {
        job_id: "4242140".to_string(),
        display_name: "triton-resnet50-2node".to_string(),
        profile: Some("haicore".to_string()),
        remote: Some("researcher@haicore.example".to_string()),
        kind: TransitionKind::Degraded,
        summary: "1 of 2 nodes reporting".to_string(),
        at_unix: night,
        urgent: false,
    };
    let mut held = polled(&state, night, vec![degraded], Vec::new());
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
    assert_eq!(report.quiet_suppressed_events, 1);
    let wake = held
        .snapshot
        .next_deferred_release_unix
        .expect("quiet-hours deferral must set next_deferred_release_unix");
    assert!(
        wake > night && wake <= night + 8 * 3_600 + 60,
        "wake={wake}"
    );
    assert_eq!(
        read_snapshot(&state).unwrap().next_deferred_release_unix,
        Some(wake)
    );

    // Morning release clears `next_deferred_release_unix`.
    let morning_at = night + 9 * 3_600;
    let mut morning = polled(&state, morning_at, Vec::new(), Vec::new());
    morning.snapshot.next_deferred_release_unix = Some(wake);
    let r2 = dispatch_and_record_poll_alerts(
        &PollAlertContext {
            config: &config,
            state_dir: &state,
            local_minute: Some(MORNING),
            desktop: false,
            bins: &bins,
        },
        &mut morning,
    )
    .unwrap();
    assert_eq!(r2.deferred_delivered_events, 1);
    assert_eq!(morning.snapshot.next_deferred_release_unix, None);
    assert_eq!(
        read_snapshot(&state).unwrap().next_deferred_release_unix,
        None
    );

    // Flap guard sets exact `ts + FLAP_COOLDOWN_SECONDS` wake-up timestamp.
    let fx = Fixture::new();
    let quiet = QuietHoursConfig::default();
    let (_, s1) = dispatch_alerts_inner(
        &DispatchContext {
            state_dir: &fx.state,
            sinks: &fx.sinks,
            quiet: &quiet,
            minute_of_day: DAYTIME,
            now_unix: 1_000,
            wake_coalesce: false,
            bins: &fx.bins,
        },
        &[job_event("job.degraded", false, 1_000)],
        &holding(&[&job_event("job.degraded", false, 1_000)]),
        SinkTimeouts::default(),
    )
    .unwrap();
    assert_eq!(s1, None);
    fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
    let again = job_event("job.degraded", false, 1_400);
    let (_, s2) = dispatch_alerts_inner(
        &DispatchContext {
            state_dir: &fx.state,
            sinks: &fx.sinks,
            quiet: &quiet,
            minute_of_day: DAYTIME,
            now_unix: 1_400,
            wake_coalesce: false,
            bins: &fx.bins,
        },
        std::slice::from_ref(&again),
        &holding(&[&again]),
        SinkTimeouts::default(),
    )
    .unwrap();
    assert_eq!(s2, Some(1_000 + FLAP_COOLDOWN_SECONDS));
    let (r3, s3) = dispatch_alerts_inner(
        &DispatchContext {
            state_dir: &fx.state,
            sinks: &fx.sinks,
            quiet: &quiet,
            minute_of_day: DAYTIME,
            now_unix: 1_000 + FLAP_COOLDOWN_SECONDS,
            wake_coalesce: false,
            bins: &fx.bins,
        },
        &[],
        &holding(&[&again]),
        SinkTimeouts::default(),
    )
    .unwrap();
    assert_eq!(r3.deferred_delivered_events, 1);
    assert_eq!(s3, None);
}
