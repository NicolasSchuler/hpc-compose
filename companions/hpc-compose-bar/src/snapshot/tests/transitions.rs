use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use super::super::*;
use super::{card, haicore_session, kinds, proj_baseline, released, snapshot_with};

#[test]
fn transitions_detect_failure_degradation_completion_readiness_and_fast_failures() {
    use VisualAttention::{ActionRequired, Completed, Degraded, Healthy};
    let mut starting = card("4", Healthy, false);
    starting.services[2].status = "starting".to_string();
    starting.services[2].ready = false;
    let prev = snapshot_with(
        vec![
            card("1", Healthy, false),
            card("2", Healthy, false),
            card("3", Healthy, false),
            starting,
            card("5", Degraded, false),
            card("7", Healthy, false),
        ],
        Vec::new(),
    );
    let next = vec![
        card("1", ActionRequired, true),
        card("2", Degraded, false),
        card("3", Completed, true),
        card("4", Healthy, false),
        card("5", Degraded, false),
        // Absent from `prev` but in a baselined project: a fast failure.
        card("6", ActionRequired, true),
        // Live action (e.g. walltime imminent) is urgent but not "failed".
        card("7", ActionRequired, false),
    ];
    let baselined = proj_baseline();
    let found = detect_transitions(Some(&prev), &next, &baselined, 2_000);
    assert_eq!(
        kinds(&found),
        vec![
            ("1", TransitionKind::Failed, true),
            ("2", TransitionKind::Degraded, false),
            ("3", TransitionKind::Completed, false),
            ("4", TransitionKind::Ready, false),
            ("6", TransitionKind::Failed, true),
            ("7", TransitionKind::Degraded, true),
        ]
    );
    assert!(found.iter().all(|t| t.at_unix == 2_000));
}

#[test]
fn recovery_alerts_for_live_jobs_only_and_a_later_degradation_alerts_again() {
    use VisualAttention::{ActionRequired, Completed, Degraded, Healthy, Progressing};
    let baselined = proj_baseline();
    let prev = snapshot_with(
        vec![
            card("1", Degraded, false),
            card("2", Degraded, false),
            card("3", ActionRequired, false),
            card("4", Degraded, false),
            card("5", Degraded, false),
        ],
        Vec::new(),
    );
    let next = vec![
        card("1", Healthy, false),
        card("2", ActionRequired, true),
        card("3", Progressing, false),
        // Terminal jobs never recover: they complete, fail, or go quiet.
        card("4", Completed, true),
        card("5", Healthy, true),
    ];
    let found = detect_transitions(Some(&prev), &next, &baselined, 2_000);
    assert_eq!(
        kinds(&found),
        vec![
            ("1", TransitionKind::Recovered, false),
            ("2", TransitionKind::Failed, true),
            ("3", TransitionKind::Recovered, false),
            ("4", TransitionKind::Completed, false),
        ]
    );
    assert_eq!(found[0].summary, "back to normal · all 3 services healthy");

    let recovered = snapshot_with(next, found);
    let again = detect_transitions(
        Some(&recovered),
        &[card("1", Degraded, false)],
        &baselined,
        3_000,
    );
    assert_eq!(kinds(&again), vec![("1", TransitionKind::Degraded, false)]);
}

#[test]
fn recovered_transitions_are_retained_only_while_the_job_runs_normally() {
    use VisualAttention::{Completed, Degraded, Healthy};
    let recovered = |job_id: &str| AlertTransition {
        job_id: job_id.to_string(),
        display_name: job_id.to_string(),
        profile: Some("haicore".to_string()),
        remote: Some("researcher@haicore.example".to_string()),
        kind: TransitionKind::Recovered,
        summary: String::new(),
        at_unix: 1_000,
        urgent: false,
    };
    let prev = snapshot_with(
        Vec::new(),
        vec![recovered("1"), recovered("2"), recovered("3")],
    );
    let jobs = vec![
        card("1", Healthy, false),
        card("2", Degraded, false),
        card("3", Completed, true),
    ];
    let kept = retain_transitions(&[], Some(&prev), &jobs, 1_100);
    assert_eq!(kinds(&kept), vec![("1", TransitionKind::Recovered, false)]);
}

#[test]
fn session_sign_in_changes_alert_after_a_baseline_and_retire_once_resolved() {
    use VisualAttention::{Completed, Healthy};
    let mut elsewhere = card("9", Healthy, false);
    elsewhere.remote = Some("researcher@other.example".to_string());
    // Two live jobs on the cluster, a finished one, and one on another host.
    let jobs = vec![
        card("1", Healthy, false),
        card("2", Healthy, false),
        card("3", Completed, true),
        elsewhere,
    ];
    let with_sessions = |sessions: Vec<ClusterSessionSnapshot>,
                         session_transitions: Vec<SessionTransition>| {
        let mut snap = snapshot_with(jobs.clone(), Vec::new());
        snap.sessions = sessions;
        snap.session_transitions = session_transitions;
        snap
    };
    let live = vec![haicore_session(Freshness::Live, true)];
    let auth = vec![haicore_session(Freshness::AuthRequired, true)];

    assert!(
        detect_session_transitions(None, &auth, &jobs, 2_000).is_empty(),
        "the first observation is a baseline"
    );

    let signed_out = detect_session_transitions(
        Some(&with_sessions(live.clone(), Vec::new())),
        &auth,
        &jobs,
        2_000,
    );
    assert_eq!(signed_out.len(), 1);
    let alert = &signed_out[0];
    assert_eq!(alert.kind, SessionTransitionKind::SignInRequired);
    assert_eq!(
        alert.summary,
        "sign-in needed · 2 jobs not updating · Slurm mail configured"
    );
    assert_eq!((alert.affected_jobs, alert.at_unix), (2, 2_000));
    // Mail configured by a sibling project does not cover a job whose
    // own project has none.
    let mut mixed_mail = jobs.clone();
    let running_on_haicore = mixed_mail
        .iter_mut()
        .find(|j| !j.terminal && j.profile.as_deref() == Some("haicore"))
        .unwrap();
    running_on_haicore.notify_email_configured = false;
    let partly = detect_session_transitions(
        Some(&with_sessions(live.clone(), Vec::new())),
        &auth,
        &mixed_mail,
        2_000,
    );
    assert_eq!(
        partly[0].summary,
        "sign-in needed · 2 jobs not updating · Slurm mail configured for 1"
    );
    assert_eq!(
        (alert.profile.as_str(), alert.login_host.as_str()),
        ("haicore", "researcher@haicore.example")
    );

    let waiting = with_sessions(auth.clone(), signed_out.clone());
    assert!(detect_session_transitions(Some(&waiting), &auth, &jobs, 2_100).is_empty());
    assert_eq!(
        retain_session_transitions(&[], Some(&waiting), &auth, 2_100),
        signed_out,
        "kept while sign-in is still needed"
    );
    assert!(
        retain_session_transitions(&[], Some(&waiting), &live, 2_100).is_empty(),
        "dropped once the session is live again"
    );
    assert!(
        retain_session_transitions(
            &[],
            Some(&waiting),
            &auth,
            2_000 + TRANSITION_RETENTION_SECONDS
        )
        .is_empty(),
        "expires after the retention window"
    );

    let back = detect_session_transitions(Some(&waiting), &live, &jobs, 2_100);
    assert_eq!(back.len(), 1);
    assert_eq!(back[0].kind, SessionTransitionKind::Reconnected);
    assert_eq!(back[0].summary, "signed in · updates resumed");
    assert_eq!(
        retain_session_transitions(&back, Some(&waiting), &live, 2_100),
        back,
        "the reconnection supersedes the sign-in alert"
    );

    let without_mail = detect_session_transitions(
        Some(&with_sessions(
            vec![haicore_session(Freshness::Live, false)],
            Vec::new(),
        )),
        &[haicore_session(Freshness::AuthRequired, false)],
        &jobs,
        2_000,
    );
    assert_eq!(
        without_mail[0].summary,
        "sign-in needed · 2 jobs not updating"
    );
    let idle = detect_session_transitions(
        Some(&with_sessions(live.clone(), Vec::new())),
        &auth,
        &[card("3", Completed, true)],
        2_000,
    );
    assert_eq!(
        (idle[0].affected_jobs, idle[0].summary.as_str()),
        (0, "sign-in needed · no running jobs affected"),
        "no job is left to stop updating or to send mail"
    );
    assert!(
        detect_session_transitions(
            Some(&with_sessions(
                vec![haicore_session(Freshness::Stale, true)],
                Vec::new()
            )),
            &auth,
            &jobs,
            2_000,
        )
        .is_empty(),
        "only a live session going away asks for sign-in"
    );
}

#[test]
fn first_poll_and_unbaselined_projects_never_alert() {
    let next = vec![card("1", VisualAttention::ActionRequired, true)];
    let baselined = proj_baseline();
    assert!(detect_transitions(None, &next, &baselined, 2_000).is_empty());
    let prev = snapshot_with(Vec::new(), Vec::new());
    assert!(detect_transitions(Some(&prev), &next, &BTreeSet::new(), 2_000).is_empty());
}

#[test]
fn retained_transitions_expire_drop_when_resolved_and_yield_to_newer_ones() {
    use VisualAttention::{ActionRequired, Degraded, None as Acked};
    let earlier = |job_id: &str, kind| AlertTransition {
        job_id: job_id.to_string(),
        display_name: job_id.to_string(),
        profile: Some("haicore".to_string()),
        remote: Some("researcher@haicore.example".to_string()),
        kind,
        summary: String::new(),
        at_unix: 1_000,
        urgent: false,
    };
    let prev = snapshot_with(
        Vec::new(),
        vec![
            earlier("1", TransitionKind::Failed),
            earlier("2", TransitionKind::Failed),
            earlier("3", TransitionKind::Degraded),
            earlier("gone", TransitionKind::Completed),
        ],
    );
    let jobs = vec![
        card("1", ActionRequired, true),
        // Acknowledged (seen) failure maps to `None` attention.
        card("2", Acked, true),
        card("3", Degraded, false),
    ];
    let newer = vec![AlertTransition {
        at_unix: 1_100,
        ..earlier("3", TransitionKind::Failed)
    }];

    let kept = retain_transitions(&newer, Some(&prev), &jobs, 1_100);
    let ids: Vec<_> = kept.iter().map(|t| (t.job_id.as_str(), t.kind)).collect();
    assert_eq!(
        ids,
        vec![
            ("3", TransitionKind::Failed),
            ("1", TransitionKind::Failed),
            ("gone", TransitionKind::Completed),
        ]
    );

    let expired = retain_transitions(
        &[],
        Some(&prev),
        &jobs,
        1_000 + TRANSITION_RETENTION_SECONDS,
    );
    assert!(expired.is_empty());
}

/// An alert about job `id` that the ledger released at `released_at_unix`.

#[test]
fn released_alerts_stay_listed_for_ten_minutes_newest_first_and_capped() {
    let ids = |alerts: &[BannerAlert]| -> Vec<String> {
        alerts.iter().map(|alert| alert.id.clone()).collect()
    };
    let earlier = [released("b", 1_500), released("a", 1_000)];

    // Carried over while younger than the retention.
    let last_second = 1_000 + TRANSITION_RETENTION_SECONDS - 1;
    assert_eq!(
        ids(&retain_banner_alerts(&[], &earlier, last_second)),
        ["b", "a"]
    );
    assert_eq!(
        ids(&retain_banner_alerts(&[], &earlier, last_second + 1)),
        ["b"]
    );
    assert!(retain_banner_alerts(&[], &earlier, 1_500 + TRANSITION_RETENTION_SECONDS).is_empty());

    // A dispatch at 1 560 sent "c" and then "d": the alert sent last
    // leads, and both come before the earlier ones.
    let new = [released("c", 1_560), released("d", 1_560)];
    assert_eq!(
        ids(&retain_banner_alerts(&new, &earlier, 1_560)),
        ["d", "c", "b", "a"]
    );

    // An alert released again under the same id is listed once, as
    // released last.
    let merged = retain_banner_alerts(&[released("a", 1_560)], &earlier, 1_560);
    assert_eq!(ids(&merged), ["a", "b"]);
    assert_eq!(merged[0].released_at_unix, 1_560);

    // At most MAX_TRANSITIONS: simultaneous overflow is coalesced into the
    // last retained slot (`(+N more)`) rather than silently dropped.
    let many: Vec<BannerAlert> = (0..MAX_TRANSITIONS + 3)
        .map(|n| released(&format!("n{n}"), 2_000))
        .collect();
    let capped = retain_banner_alerts(&many, &earlier, 2_000);
    assert_eq!(capped.len(), MAX_TRANSITIONS);
    assert_eq!(capped[0].id, format!("n{}", MAX_TRANSITIONS + 2));
    assert_eq!(capped[MAX_TRANSITIONS - 1].id, "n3");
    assert_eq!(capped[MAX_TRANSITIONS - 1].body, "job n3 (+3 more)");

    // An urgent alert released with routine ones leads them, so it is
    // never the one that overflows (urgent news is never buried).
    let mut mixed: Vec<BannerAlert> = (0..MAX_TRANSITIONS + 2)
        .map(|n| BannerAlert {
            urgent: n == 0,
            ..released(&format!("m{n}"), 3_000)
        })
        .collect();
    mixed[0].kind = "job.failed".to_string();
    let kept = retain_banner_alerts(&mixed, &[], 3_000);
    assert_eq!(kept.len(), MAX_TRANSITIONS);
    assert_eq!(kept[0].id, "m0");
    assert!(kept[0].urgent);
    let tail = kept.last().unwrap();
    assert_eq!(tail.id, "m3");
    assert_eq!(tail.body, "job m3 (+2 more)");
}

#[test]
fn snapshot_without_banner_alerts_loads_and_the_field_is_written_even_when_empty() {
    let tmp = tempfile::tempdir().unwrap();
    let mut snap = demo_snapshot(1_765_100_000);
    assert!(
        snap.banner_alerts.is_empty(),
        "a demo snapshot never has banner alerts"
    );
    assert!(empty_offline_snapshot(1_000).banner_alerts.is_empty());
    let written = serde_json::to_value(&snap).unwrap();
    assert_eq!(
        written["banner_alerts"],
        serde_json::json!([]),
        "the app falls back to transitions only when the field is absent"
    );

    // A snapshot.json written before the field existed.
    let mut older = written;
    older.as_object_mut().unwrap().remove("banner_alerts");
    fs::write(tmp.path().join("snapshot.json"), older.to_string()).unwrap();
    assert_eq!(read_snapshot(tmp.path()).unwrap(), snap);

    // With alerts the snapshot round-trips through the file; a key that
    // does not apply to an alert is absent, not null.
    snap.banner_alerts = vec![
        BannerAlert {
            id: "s1".to_string(),
            kind: "session.sign_in_required".to_string(),
            title: "horeka: sign-in needed".to_string(),
            body: "2 jobs not updating · researcher@horeka.example".to_string(),
            urgent: false,
            job_card_key: None,
            session_key: Some(session_key("horeka", "researcher@horeka.example")),
            released_at_unix: 1_765_100_000,
            ..Default::default()
        },
        released("4242137", 1_765_099_990),
    ];
    write_snapshot_atomic(tmp.path(), &snap).unwrap();
    assert_eq!(read_snapshot(tmp.path()).unwrap(), snap);
    let raw: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(tmp.path().join("snapshot.json")).unwrap())
            .unwrap();
    assert_eq!(
        raw["banner_alerts"],
        serde_json::json!([
            {
                "id": "s1",
                "kind": "session.sign_in_required",
                "title": "horeka: sign-in needed",
                "body": "2 jobs not updating · researcher@horeka.example",
                "urgent": false,
                "session_key": "horeka|researcher@horeka.example",
                "released_at_unix": 1_765_100_000_u64
            },
            {
                "id": "4242137",
                "kind": "job.failed",
                "title": "4242137 failed",
                "body": "job 4242137",
                "urgent": true,
                "job_card_key": "haicore|/4242137",
                "released_at_unix": 1_765_099_990_u64
            }
        ])
    );

    // A field added to an alert by a later version is ignored.
    let mut from_a_later_writer = raw;
    from_a_later_writer["banner_alerts"][0]["a_later_field"] = serde_json::json!([1, 2]);
    assert_eq!(
        serde_json::from_value::<BarSnapshot>(from_a_later_writer).unwrap(),
        snap
    );
}

#[test]
fn detect_transitions_with_known_terminals_suppresses_dropped_history_without_hiding_new_failures()
{
    let prev = BarSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix: 1_000,
        jobs: vec![JobCardSnapshot {
            job_id: "active-1".into(),
            display_name: "active".into(),
            project_root: "/work/proj".into(),
            scheduler_state: "RUNNING".into(),
            terminal: false,
            attention: VisualAttention::Healthy,
            freshness: Freshness::Live,
            ..Default::default()
        }],
        ..Default::default()
    };
    let dropped_historical = JobCardSnapshot {
        job_id: "hist-5".into(),
        display_name: "hist".into(),
        project_root: "/work/proj".into(),
        scheduler_state: "COMPLETED".into(),
        terminal: true,
        attention: VisualAttention::Completed,
        freshness: Freshness::Live,
        ..Default::default()
    };
    let newly_failed = JobCardSnapshot {
        job_id: "active-1".into(),
        display_name: "active".into(),
        project_root: "/work/proj".into(),
        scheduler_state: "FAILED".into(),
        terminal: true,
        attention: VisualAttention::ActionRequired,
        freshness: Freshness::Live,
        ..Default::default()
    };
    let baselined = BTreeSet::from([dropped_historical.project_key()]);
    let known = BTreeSet::from([dropped_historical.card_key()]);

    let transitions = detect_transitions_with_known_terminals(
        Some(&prev),
        &[dropped_historical, newly_failed],
        &baselined,
        &known,
        1_030,
    );
    assert_eq!(transitions.len(), 1, "{transitions:?}");
    assert_eq!(transitions[0].job_id, "active-1");
    assert_eq!(transitions[0].kind, TransitionKind::Failed);
}

#[test]
fn detect_session_transitions_with_history_tracks_live_through_stale_and_offline_to_auth_required()
{
    let running = JobCardSnapshot {
        job_id: "501".into(),
        display_name: "train".into(),
        project_root: "/work/proj".into(),
        profile: Some("haicore".into()),
        remote: Some("u@haicore.example".into()),
        scheduler_state: "RUNNING".into(),
        terminal: false,
        attention: VisualAttention::Healthy,
        freshness: Freshness::Stale,
        ..Default::default()
    };
    let mk_session = |freshness: Freshness| ClusterSessionSnapshot {
        profile: "haicore".into(),
        settings_profile: Some("haicore".into()),
        login_host: "u@haicore.example".into(),
        freshness,
        ..Default::default()
    };

    let mut history = BTreeMap::new();
    history.insert(session_key("haicore", "u@haicore.example"), Freshness::Live);

    // Live -> Stale -> AuthRequired still raises SignInRequired.
    for intermediate in [Freshness::Stale, Freshness::Offline] {
        let prev = BarSnapshot {
            schema_version: SNAPSHOT_SCHEMA_VERSION,
            generated_at_unix: 1_000,
            sessions: vec![mk_session(intermediate)],
            ..Default::default()
        };
        let found = detect_session_transitions_with_history(
            Some(&prev),
            &[mk_session(Freshness::AuthRequired)],
            std::slice::from_ref(&running),
            &history,
            1_030,
        );
        assert_eq!(found.len(), 1, "intermediate={intermediate:?}");
        assert_eq!(found[0].kind, SessionTransitionKind::SignInRequired);
        assert_eq!(found[0].affected_jobs, 1);
    }

    // AuthRequired -> Stale -> AuthRequired does NOT re-alert.
    history.insert(
        session_key("haicore", "u@haicore.example"),
        Freshness::AuthRequired,
    );
    let prev_stale = BarSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix: 1_030,
        sessions: vec![mk_session(Freshness::Stale)],
        ..Default::default()
    };
    assert!(
        detect_session_transitions_with_history(
            Some(&prev_stale),
            &[mk_session(Freshness::AuthRequired)],
            std::slice::from_ref(&running),
            &history,
            1_060,
        )
        .is_empty()
    );

    // AuthRequired -> Stale -> Live raises Reconnected.
    let back = detect_session_transitions_with_history(
        Some(&prev_stale),
        &[mk_session(Freshness::Live)],
        std::slice::from_ref(&running),
        &history,
        1_090,
    );
    assert_eq!(back.len(), 1);
    assert_eq!(back[0].kind, SessionTransitionKind::Reconnected);
}

#[test]
fn retain_banner_alerts_merges_existing_more_count_and_promotes_simultaneous_urgent() {
    const NOW: u64 = 2_000;
    let mk = |id: &str, ts: u64, urgent: bool, body: &str| BannerAlert {
        id: id.into(),
        kind: "job.failed".into(),
        job_card_key: None,
        session_key: None,
        title: "Alert".into(),
        body: body.into(),
        urgent,
        released_at_unix: ts,
        failed_sinks: Vec::new(),
    };

    // Create MAX_TRANSITIONS non-urgent alerts at NOW + 1 urgent alert at NOW (which sits
    // in overflow after stable sort? Wait: urgent sorts ahead of non-urgent at same ts,
    // so put an urgent alert at NOW with earlier timestamp alerts filling slots, OR put
    // MAX_TRANSITIONS+2 alerts at NOW where slot already ends with ` (+2 more)`).
    let mut earlier: Vec<BannerAlert> = (0..MAX_TRANSITIONS)
        .map(|i| {
            let body = if i + 1 == MAX_TRANSITIONS {
                "last alert (+2 more)"
            } else {
                "older alert"
            };
            mk(&format!("e{i}"), NOW + 10, false, body)
        })
        .collect();
    // Put 2 simultaneous alerts at NOW (one urgent) into `new`: because earlier alerts have
    // timestamp NOW+10 they sort first and fill `out`, placing both `NOW` alerts in overflow!
    let new = vec![
        mk("n1", NOW, false, "info one"),
        mk("n2", NOW, true, "urgent boom (+1 more)"),
    ];
    // Make sure `earlier` timestamps are within retention window (saturating_sub = 0).
    let retained = retain_banner_alerts(&new, &earlier, NOW);
    assert_eq!(retained.len(), MAX_TRANSITIONS);
    let last = retained.last().unwrap();
    assert!(
        last.urgent,
        "simultaneous urgent overflow must promote slot"
    );
    assert!(last.body.contains("(+3 more)"), "{}", last.body);

    // Also exercise the non-urgent slot merging an existing `(+2 more)` body without replacement.
    earlier.pop();
    earlier.push(mk("e_last", NOW + 10, false, "summary (+2 more)"));
    let retained2 = retain_banner_alerts(&[mk("n3", NOW, false, "extra")], &earlier, NOW);
    assert!(
        retained2.last().unwrap().body.contains("(+3 more)"),
        "{}",
        retained2.last().unwrap().body
    );
}
