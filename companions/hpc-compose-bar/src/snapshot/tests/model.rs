use std::collections::BTreeSet;
use std::fs;

use super::super::pet::{
    job_is_alert, job_is_idle_watchdog_warning, job_is_loading, job_is_sprinting, job_is_sweating,
};
use super::super::presentation::active_jobs_on;
use super::super::transitions::{is_failed, needs_live_action, same_session};
use super::super::*;
use super::{card, demo_job, lifecycle_card, snapshot_with};

#[test]
fn urgency_ordering_ranks_running_above_completed_and_respects_seen() {
    assert!(
        VisualAttention::ActionRequired.urgency_rank() > VisualAttention::Degraded.urgency_rank()
    );
    assert!(
        VisualAttention::Progressing.urgency_rank() > VisualAttention::Completed.urgency_rank()
    );
    assert_eq!(
        map_wire_attention("failed", true, false),
        VisualAttention::ActionRequired
    );
    assert_eq!(
        map_wire_attention("failed", true, true),
        VisualAttention::None
    );
    assert_eq!(
        map_wire_attention("completed", true, false),
        VisualAttention::Completed
    );
    assert_eq!(
        map_wire_attention("completed", true, true),
        VisualAttention::None
    );
}

#[test]
fn dead_poller_clamp_marks_old_snapshot_stale_without_hiding_auth() {
    let mut snap = demo_snapshot(1_000);
    assert_eq!(effective_freshness(&snap, 1_500), Freshness::AuthRequired);
    snap.fleet_freshness = Freshness::Live;
    assert_eq!(effective_freshness(&snap, 1_020), Freshness::Live);
    assert_eq!(effective_freshness(&snap, 1_100), Freshness::Stale);
    snap.fleet_freshness = Freshness::Offline;
    assert_eq!(effective_freshness(&snap, 1_100), Freshness::Offline);
}

#[test]
fn exit_status_decodes_linux_signal_convention() {
    assert_eq!(format_exit_status(137), "exit 137 (SIGKILL)");
    assert_eq!(format_exit_status(143), "exit 143 (SIGTERM)");
    assert_eq!(format_exit_status(139), "exit 139 (SIGSEGV)");
    assert_eq!(format_exit_status(1), "exit 1");
    assert_eq!(exit_code_with_signal(137), "137 (SIGKILL)");
    assert_eq!(exit_code_with_signal(2), "2");
}

#[test]
fn live_failure_headline_names_the_failed_service_not_the_scheduler_state() {
    let mut job = demo_snapshot(1_000).jobs[0].clone();
    job.terminal = false;
    job.scheduler_state = "RUNNING".to_string();
    assert_eq!(
        failure_headline(&job),
        "vllm-server exited 137 (SIGKILL) on node-01 · job still running"
    );
    let pm = job.post_mortem.as_mut().unwrap();
    pm.exit_code = Some(1);
    pm.timeline[0].exit_code = Some(1);
    pm.timeline[0].node = None;
    assert_eq!(
        failure_headline(&job),
        "vllm-server exited 1 · job still running"
    );
    job.terminal = true;
    job.scheduler_state = "FAILED".to_string();
    assert_eq!(
        failure_headline(&job),
        "FAILED · exit 1 · vllm-server",
        "finished jobs keep the scheduler outcome"
    );
}

#[test]
fn demo_snapshot_is_factual_multi_service_and_round_trips_json() {
    let snap = demo_snapshot(1_765_100_000);
    assert_eq!(snap.jobs.len(), 9);
    let raw = serde_json::to_string(&snap).unwrap();
    assert!(
        !raw.contains("gpu-memory-utilization"),
        "no invented tuning advice"
    );
    assert_eq!(serde_json::from_str::<BarSnapshot>(&raw).unwrap(), snap);

    let failed = &snap.jobs[0];
    assert_eq!(failed.services.len(), 3);
    let pm = failed.post_mortem.as_ref().unwrap();
    assert!(pm.fix.as_deref().unwrap().starts_with("hpc-compose "));
    assert_eq!(pm.timeline.len(), 3);
    assert_eq!(
        failure_headline(failed),
        "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01"
    );

    let running = snap.jobs.iter().find(|j| j.job_id == "4242155").unwrap();
    let telemetry = running.telemetry.as_ref().unwrap();
    assert_eq!(telemetry.gpu_util_history.len(), GPU_UTIL_HISTORY_MAX);
    assert!(telemetry.gpu_util_history.iter().all(Option::is_some));

    let degraded = snap.jobs.iter().find(|j| j.job_id == "4242140").unwrap();
    assert_eq!((degraded.observed_nodes, degraded.expected_nodes), (1, 2));
    let history = &degraded.telemetry.as_ref().unwrap().gpu_util_history;
    assert!(history.contains(&None), "telemetry gap must stay a gap");
    let history_json = serde_json::to_string(history).unwrap();
    assert!(history_json.contains(",null,"), "gaps serialize as null");
    assert!(!history_json.contains(",0,"), "gaps never serialize as 0");

    assert_eq!(snap.transitions[0].kind, TransitionKind::Failed);
    assert!(snap.transitions[0].urgent);
    assert!(
        snap.transitions
            .windows(2)
            .all(|pair| pair[0].at_unix >= pair[1].at_unix),
        "newest first"
    );
    assert_eq!(snap.counts.action_required, 3);
    assert_eq!(snap.counts.degraded, 1);

    for job in &snap.jobs {
        assert_eq!(job.reason_kinds.len(), job.reasons.len(), "parallel arrays");
    }
    assert_eq!(failed.reason_kinds, vec!["service_failed".to_string()]);
    assert_eq!(
        failed.reasons,
        vec!["vllm-server exit 137 on node-01".to_string()]
    );

    // Snapshots written before these fields existed still parse.
    let mut older = serde_json::to_value(&snap).unwrap();
    older.as_object_mut().unwrap().remove("session_transitions");
    for job in older["jobs"].as_array_mut().unwrap() {
        let job = job.as_object_mut().unwrap();
        job.remove("reason_kinds");
        job.remove("observed_at_unix");
    }
    let older: BarSnapshot = serde_json::from_value(older).unwrap();
    assert!(
        older
            .jobs
            .iter()
            .all(|j| j.reason_kinds.is_empty() && j.observed_at_unix.is_none())
    );
    assert!(older.session_transitions.is_empty());
}

#[test]
fn demo_snapshot_covers_every_state_the_popover_draws() {
    let now = 1_765_100_000;
    let snap = demo_snapshot(now);
    let find = |what: &str, pred: &dyn Fn(&JobCardSnapshot) -> bool| {
        snap.jobs
            .iter()
            .find(|job| pred(job))
            .unwrap_or_else(|| panic!("no demo job for: {what}"))
    };

    find("a finished failure", &is_failed);
    let live_failure = find("a running job with a crashed service", &|job| {
        needs_live_action(job) && job.post_mortem.is_some()
    });
    assert_eq!(
        failure_headline(live_failure),
        "embedder exited 139 (SIGSEGV) on node-02 · job still running"
    );
    assert!(live_failure.services.iter().any(|s| s.status == "failed"));

    let walltime = find("a job at 90 % of its walltime or more", &|job| {
        needs_live_action(job) && job.post_mortem.is_none()
    });
    let used = walltime.wall_elapsed_seconds.unwrap() * 10;
    assert!(used >= walltime.wall_limit_seconds.unwrap() * 9);
    assert_eq!(walltime.reason_kinds, ["walltime_imminent"]);
    assert_eq!(failure_headline(walltime), walltime.headline);

    let degraded = find("a degraded job", &|job| {
        job.attention == VisualAttention::Degraded
    });
    assert_eq!(degraded.reasons.len(), 2);
    assert_eq!(degraded.reasons[0], degraded.headline);
    assert_eq!(
        degraded.reason_kinds,
        ["coverage_degraded", "phase_overrun"]
    );

    let recovered = snap
        .transitions
        .iter()
        .find(|t| t.kind == TransitionKind::Recovered)
        .expect("a recovered transition");
    let recovered_job = find("the recovered job", &|job| job.job_id == recovered.job_id);
    assert!(transition_still_applies(
        TransitionKind::Recovered,
        recovered_job
    ));
    assert!(!recovered.urgent);
    assert!(recovered.summary.starts_with("back to normal · "));

    find("a job without a GPU", &|job| {
        !job.terminal
            && job
                .telemetry
                .as_ref()
                .is_some_and(|t| t.gpu_util_pct.is_none() && t.cpu_util_pct.is_some())
    });
    find("a service of unknown status", &|job| {
        job.services.iter().any(|s| s.status == "unknown")
    });

    // One cluster needs a sign-in. Its jobs are carried forward from the
    // last poll that reached it; every other job was observed just now.
    let session = snap
        .sessions
        .iter()
        .find(|s| s.freshness == Freshness::AuthRequired)
        .expect("a cluster that needs a sign-in");
    assert_eq!(snap.fleet_freshness, Freshness::AuthRequired);
    let sign_in = &snap.session_transitions[0];
    assert_eq!(sign_in.kind, SessionTransitionKind::SignInRequired);
    assert_eq!(
        (&sign_in.profile, &sign_in.login_host),
        (&session.profile, &session.login_host)
    );
    assert_eq!(sign_in.affected_jobs, active_jobs_on(session, &snap.jobs));
    assert_eq!(sign_in.affected_jobs, 2);
    for job in &snap.jobs {
        let on_that_cluster = job.profile.as_deref() == Some(session.profile.as_str());
        assert_eq!(
            job.freshness == Freshness::AuthRequired,
            on_that_cluster,
            "{}",
            job.job_id
        );
        let observed = job.observed_at_unix.unwrap();
        if on_that_cluster {
            assert!(observed < sign_in.at_unix && sign_in.at_unix < now);
        } else {
            assert_eq!(observed, now);
        }
    }
}

/// Keys added to the telemetry brief and to each service brief together
/// with the pattern findings.
const NEWER_TELEMETRY_KEYS: [&str; 6] = [
    "gpu_count",
    "history_interval_seconds",
    "history_end_unix",
    "cpu_util_history",
    "pattern_findings",
    "pattern_window_seconds",
];
const NEWER_SERVICE_KEYS: [&str; 3] = ["gpu_util_pct", "gpu_count", "waiting_on"];

#[test]
fn demo_snapshot_carries_every_insight_element_the_popover_draws() {
    let snap = demo_snapshot(1_765_100_000);
    let finding_ids = |job: &JobCardSnapshot| -> Vec<(String, String)> {
        job.telemetry
            .iter()
            .flat_map(|t| &t.pattern_findings)
            .map(|f| (f.id.clone(), f.severity.clone()))
            .collect()
    };
    let pair = |id: &str, severity: &str| (id.to_string(), severity.to_string());

    // A healthy training job: two findings, a GPU count, 30 s slots, and
    // GPU shares per service.
    let healthy = demo_job(&snap, "4242155");
    assert_eq!(healthy.attention, VisualAttention::Healthy);
    assert_eq!(
        finding_ids(&healthy),
        [pair("periodic_dips", "warn"), pair("gpu_imbalance", "info")]
    );
    let telemetry = healthy.telemetry.as_ref().unwrap();
    assert_eq!(
        (telemetry.gpu_count, telemetry.history_interval_seconds),
        (Some(4), Some(30))
    );
    assert_eq!(telemetry.history_end_unix, Some(1_765_100_000));
    assert_eq!(telemetry.pattern_window_seconds, Some(900));
    assert_eq!(telemetry.gpu_util_history.iter().flatten().min(), Some(&45));
    let shares: Vec<(Option<f64>, Option<u32>)> = healthy
        .services
        .iter()
        .map(|s| (s.gpu_util_pct, s.gpu_count))
        .collect();
    assert_eq!(
        shares,
        [(None, None), (Some(98.0), Some(2)), (Some(86.0), Some(2))]
    );

    // The degraded job: its gaps are stated by the degraded reason and
    // drawn in the history, so it carries no finding repeating them.
    let degraded = demo_job(&snap, "4242140");
    assert_eq!(degraded.attention, VisualAttention::Degraded);
    assert!(finding_ids(&degraded).is_empty());
    let gaps = &degraded.telemetry.as_ref().unwrap().gpu_util_history;
    assert_eq!(gaps.len(), GPU_UTIL_HISTORY_MAX);
    assert_eq!(gaps.iter().filter(|sample| sample.is_none()).count(), 4);

    // The CPU-only job: a CPU history with a time scale and no GPU reading.
    let cpu_only = demo_job(&snap, "4242158");
    let telemetry = cpu_only.telemetry.as_ref().unwrap();
    assert!(telemetry.gpu_util_history.is_empty() && telemetry.gpu_count.is_none());
    assert_eq!(telemetry.cpu_util_history.len(), GPU_UTIL_HISTORY_MAX);
    assert_eq!(telemetry.history_interval_seconds, Some(30));

    // The warming-up job: a service waits for its dependency.
    let warming_up = demo_job(&snap, "3187219");
    let waiting: Vec<&ServiceBrief> = warming_up
        .services
        .iter()
        .filter(|s| !s.waiting_on.is_empty())
        .collect();
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0].waiting_on, ["asr-server"]);
    assert!(waiting[0].depends_on.contains(&"asr-server".to_string()));
    assert!(!waiting[0].is_settled());

    // Carried-forward jobs keep the findings of their last observation.
    for job in snap.jobs.iter().filter(|j| j.freshness.is_hollow()) {
        assert_eq!(finding_ids(job).len(), 1, "{}", job.job_id);
        let telemetry = job.telemetry.as_ref().unwrap();
        assert_eq!(telemetry.history_end_unix, job.observed_at_unix);
    }

    // One job is reported as by an hpc-compose without the newer fields.
    let older = serde_json::to_value(demo_job(&snap, "4242161")).unwrap();
    for key in NEWER_TELEMETRY_KEYS {
        assert!(older["telemetry"].get(key).is_none(), "{key}");
    }
    for service in older["services"].as_array().unwrap() {
        for key in NEWER_SERVICE_KEYS {
            assert!(service.get(key).is_none(), "{key}");
        }
    }

    for job in &snap.jobs {
        for finding in job.telemetry.iter().flat_map(|t| &t.pattern_findings) {
            assert!(!job.terminal, "findings belong to running jobs");
            assert!(
                finding.short_summary.chars().count() <= 40,
                "{}",
                finding.id
            );
            assert!(!finding.title.is_empty() && !finding.summary.is_empty());
        }
    }
}

#[test]
fn insights_never_change_attention_counts_or_alert_transitions() {
    let with_findings = demo_snapshot(1_000);
    let mut without = with_findings.clone();
    for job in &mut without.jobs {
        if let Some(telemetry) = job.telemetry.as_mut() {
            telemetry.pattern_findings.clear();
            telemetry.pattern_window_seconds = None;
        }
    }
    assert_ne!(
        with_findings.jobs, without.jobs,
        "the demo carries findings"
    );
    assert_eq!(
        reduce_fleet(&with_findings.jobs, &with_findings.sessions),
        reduce_fleet(&without.jobs, &without.sessions)
    );
    let attention = |snap: &BarSnapshot| -> Vec<VisualAttention> {
        snap.jobs.iter().map(|job| job.attention).collect()
    };
    assert_eq!(attention(&with_findings), attention(&without));

    // Findings that appear, change, or disappear between two polls raise
    // no job or session transition.
    let baselined: BTreeSet<String> = with_findings
        .jobs
        .iter()
        .map(JobCardSnapshot::project_key)
        .collect();
    for (previous, next) in [(&without, &with_findings), (&with_findings, &without)] {
        assert!(detect_transitions(Some(previous), &next.jobs, &baselined, 1_030).is_empty());
        assert!(
            detect_session_transitions(Some(previous), &next.sessions, &next.jobs, 1_030)
                .is_empty()
        );
    }
}

#[test]
fn leading_insight_is_the_most_severe_finding_of_a_running_job() {
    let snap = demo_snapshot(1_000);
    let mut job = demo_job(&snap, "4242155");
    assert_eq!(leading_insight(&job).unwrap().id, "periodic_dips");

    let telemetry = job.telemetry.as_mut().unwrap();
    telemetry.pattern_findings.reverse();
    assert_eq!(telemetry.pattern_findings[0].id, "gpu_imbalance");
    assert_eq!(
        leading_insight(&job).unwrap().id,
        "periodic_dips",
        "`warn` leads `info` whatever the order in the snapshot"
    );

    let telemetry = job.telemetry.as_mut().unwrap();
    let mut critical = telemetry.pattern_findings[1].clone();
    critical.id = "telemetry_gaps".to_string();
    critical.severity = "critical".to_string();
    let mut unknown = critical.clone();
    unknown.id = "from_a_newer_version".to_string();
    unknown.severity = "fatal".to_string();
    telemetry.pattern_findings.insert(0, unknown.clone());
    telemetry.pattern_findings.push(critical);
    assert_eq!(leading_insight(&job).unwrap().id, "telemetry_gaps");
    assert_eq!(
        unknown.severity_rank(),
        2,
        "an unknown severity ranks like info"
    );

    // Equal severities keep the snapshot order.
    let telemetry = job.telemetry.as_mut().unwrap();
    telemetry
        .pattern_findings
        .retain(|f| f.severity_rank() == 2);
    assert_eq!(leading_insight(&job).unwrap().id, "from_a_newer_version");

    job.terminal = true;
    assert!(leading_insight(&job).is_none(), "a finished job shows none");
    assert!(leading_insight(&demo_job(&snap, "4242161")).is_none());
    assert!(leading_insight(&demo_job(&snap, "4242137")).is_none());

    let mut finding = unknown;
    assert_eq!(finding.headline(), "dips to 45% about every 6m");
    finding.short_summary.clear();
    assert_eq!(finding.headline(), "Periodic GPU utilization dips");
    finding.title.clear();
    assert!(finding.headline().starts_with("GPU utilization swings"));
}

#[test]
fn insight_window_is_rounded_to_whole_minutes() {
    assert_eq!(format_insight_window(900), "15 min");
    assert_eq!(format_insight_window(180), "3 min");
    assert_eq!(format_insight_window(929), "15 min");
    assert_eq!(format_insight_window(930), "16 min");
    assert_eq!(format_insight_window(20), "1 min", "never 0 min");
    assert_eq!(format_insight_window(3_570), "1h");
    assert_eq!(format_insight_window(3_600), "1h");
    assert_eq!(format_insight_window(3_660), "1h 01m");
    assert_eq!(format_insight_window(5_400), "1h 30m");
    assert!(
        format_insight_window(u64::MAX).ends_with('h'),
        "no overflow"
    );
}

#[test]
fn snapshot_round_trips_with_and_without_the_newer_fields() {
    let snap = demo_snapshot(1_765_100_000);
    let with_fields = serde_json::to_value(&snap).unwrap();
    let demo_jobs = with_fields["jobs"].as_array().unwrap();
    for key in NEWER_TELEMETRY_KEYS {
        assert!(
            demo_jobs
                .iter()
                .any(|job| job["telemetry"].get(key).is_some()),
            "the demo writes telemetry.{key}"
        );
    }
    for key in NEWER_SERVICE_KEYS {
        let written = demo_jobs
            .iter()
            .filter_map(|job| job["services"].as_array())
            .flatten()
            .any(|service| service.get(key).is_some());
        assert!(written, "the demo writes services[].{key}");
    }
    assert_eq!(
        serde_json::from_value::<BarSnapshot>(with_fields.clone()).unwrap(),
        snap
    );

    // A snapshot.json written before the fields existed: every key gone.
    let mut without_fields = with_fields.clone();
    for job in without_fields["jobs"].as_array_mut().unwrap() {
        if let Some(telemetry) = job.get_mut("telemetry").and_then(|t| t.as_object_mut()) {
            for key in NEWER_TELEMETRY_KEYS {
                telemetry.remove(key);
            }
        }
        if let Some(services) = job.get_mut("services").and_then(|s| s.as_array_mut()) {
            for service in services {
                for key in NEWER_SERVICE_KEYS {
                    service.as_object_mut().unwrap().remove(key);
                }
            }
        }
    }
    let older: BarSnapshot = serde_json::from_value(without_fields.clone()).unwrap();
    for job in &older.jobs {
        if let Some(telemetry) = &job.telemetry {
            assert_eq!(
                (
                    telemetry.gpu_count,
                    telemetry.history_interval_seconds,
                    telemetry.history_end_unix,
                    telemetry.pattern_window_seconds
                ),
                (None, None, None, None)
            );
            assert!(telemetry.cpu_util_history.is_empty());
            assert!(telemetry.pattern_findings.is_empty());
        }
        for service in &job.services {
            assert_eq!((service.gpu_util_pct, service.gpu_count), (None, None));
            assert!(service.waiting_on.is_empty());
        }
    }
    assert_eq!(
        serde_json::to_value(&older).unwrap(),
        without_fields,
        "absent fields are written back as absent, never as null, 0 or []"
    );
    assert_eq!(
        (older.worst_attention, &older.counts),
        (snap.worst_attention, &snap.counts)
    );

    // Keys this version does not know are ignored the same way, which is
    // what lets the previous app read a snapshot written by this one.
    let mut from_a_later_writer = with_fields;
    let job = &mut from_a_later_writer["jobs"][1];
    job["telemetry"]["a_later_field"] = serde_json::json!({ "nested": [1, 2] });
    job["telemetry"]["pattern_findings"][0]["a_later_field"] = serde_json::json!(true);
    job["services"][1]["a_later_field"] = serde_json::json!("x");
    assert_eq!(
        serde_json::from_value::<BarSnapshot>(from_a_later_writer).unwrap(),
        snap
    );
}

#[test]
fn job_card_and_session_keys_are_the_ones_the_macos_app_computes() {
    // The Swift self-test (`macos/Sources/HpcComposeBarSelfTest`) checks
    // `JobCardSnapshot.id` and `ClusterSessionSnapshot.id` against the
    // same literals for the same profiles, job ids, and login host.
    assert_eq!(job_card_key(Some("haicore"), "4242137"), "haicore|/4242137");
    assert_eq!(job_card_key(None, "79"), "|/79");
    assert_eq!(
        job_card_key(Some("haicore"), "4242137_3"),
        "haicore|/4242137_3"
    );
    assert_eq!(
        job_card_key_for(Some("haicore"), Some("login2.haicore.example"), "79"),
        "haicore|login2.haicore.example/79"
    );
    assert_eq!(
        session_key("haicore", "login2.haicore.example"),
        "haicore|login2.haicore.example"
    );
}

#[test]
fn fleet_freshness_follows_a_paused_session_only_while_a_running_job_is_polled_through_it() {
    let session = |profile: &str, login_host: &str, freshness| ClusterSessionSnapshot {
        profile: profile.to_string(),
        settings_profile: None,
        login_host: login_host.to_string(),
        freshness,
        deadline_unix: None,
        deadline_basis: None,
        notify_email_configured: false,
        note: None,
        ..Default::default()
    };
    // A job observed live, of project `train`.
    let job = |profile: Option<&str>, remote: Option<&str>, terminal: bool| {
        let mut job = card("1", VisualAttention::Healthy, terminal);
        job.profile = profile.map(str::to_string);
        job.project_alias = "train".to_string();
        job.remote = remote.map(str::to_string);
        job.freshness = Freshness::Live;
        job
    };
    let freshness = |job: JobCardSnapshot, sessions: &[ClusterSessionSnapshot]| {
        reduce_fleet(&[job], sessions).1
    };
    let paused = [session("haicore", "login1", Freshness::Stale)];

    // A running job polled through the paused session: its data is delayed.
    assert_eq!(
        freshness(job(Some("haicore"), Some("login1"), false), &paused),
        Freshness::Stale
    );
    // A job of the same profile that runs locally, or is polled through
    // another login host, is not polled through the paused session.
    assert_eq!(
        freshness(job(Some("haicore"), None, false), &paused),
        Freshness::Live
    );
    assert_eq!(
        freshness(job(Some("haicore"), Some("login2"), false), &paused),
        Freshness::Live
    );
    // A finished job does not make the session count either.
    assert_eq!(
        freshness(job(Some("haicore"), Some("login1"), true), &paused),
        Freshness::Live
    );
    // The session row of a project without a profile is keyed by the
    // project alias; its running job is found under that key.
    assert_eq!(
        freshness(
            job(None, Some("login1"), false),
            &[session("train", "login1", Freshness::Stale)]
        ),
        Freshness::Stale
    );
    // A needed sign-in always shows, whatever runs.
    assert_eq!(
        freshness(
            job(Some("haicore"), None, false),
            &[session("haicore", "login1", Freshness::AuthRequired)]
        ),
        Freshness::AuthRequired
    );
}

#[test]
fn map_wire_attention_and_live_failure_headline_handle_edge_cases() {
    // `terminal && seen` always clears attention; non-terminal jobs stay active.
    assert_eq!(
        map_wire_attention("action_required", true, true),
        VisualAttention::None
    );
    assert_eq!(
        map_wire_attention("degraded", true, true),
        VisualAttention::None
    );
    assert_eq!(
        map_wire_attention("failed", false, true),
        VisualAttention::ActionRequired
    );
    assert_eq!(
        map_wire_attention("action_required", false, true),
        VisualAttention::ActionRequired
    );

    // Live job with a post_mortem lacking a non-collateral exit row must
    // fall back to `headline` (then `pm.outcome`), never `RUNNING`.
    let mut job = demo_snapshot(1_000).jobs[0].clone();
    job.terminal = false;
    job.scheduler_state = "RUNNING".to_string();
    job.headline = "service 'worker' crashed".to_string();
    let pm = job.post_mortem.as_mut().unwrap();
    pm.timeline.clear();
    pm.outcome = "service failed · job still running".to_string();
    assert_eq!(failure_headline(&job), "service 'worker' crashed");
    job.headline.clear();
    assert_eq!(failure_headline(&job), "service failed · job still running");
}

#[test]
fn remote_only_jobs_on_distinct_hosts_never_collapse_transitions_or_acks() {
    let mut a_prev = card("100", VisualAttention::Healthy, false);
    a_prev.profile = None;
    a_prev.remote = Some("u@cluster-a".to_string());
    let mut b_prev = card("100", VisualAttention::Healthy, false);
    b_prev.profile = None;
    b_prev.remote = Some("u@cluster-b".to_string());

    assert_eq!(a_prev.card_key(), "|u@cluster-a/100");
    assert_eq!(b_prev.card_key(), "|u@cluster-b/100");
    assert_ne!(a_prev.card_key(), b_prev.card_key());

    let prev = snapshot_with(vec![a_prev.clone(), b_prev.clone()], Vec::new());
    let mut a_next = a_prev;
    a_next.attention = VisualAttention::ActionRequired;
    a_next.terminal = true;
    let baselined = BTreeSet::from([a_next.project_key(), b_prev.project_key()]);
    let found = detect_transitions(Some(&prev), &[a_next, b_prev], &baselined, 2_000);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].remote.as_deref(), Some("u@cluster-a"));
    assert_eq!(found[0].card_key(), "|u@cluster-a/100");

    let mut seen = SeenState::default();
    let key_a = JobCardKey::new(None, Some("u@cluster-a"), "100");
    let key_b = JobCardKey::new(None, Some("u@cluster-b"), "100");
    let key_local = JobCardKey::new(None, None, "100");
    seen.mark_job_seen(key_a);
    assert!(seen.is_job_seen(key_a));
    assert!(!seen.is_job_seen(key_b));
    assert!(!seen.is_job_seen(key_local));

    seen.set_job_snooze(key_a, 5_000);
    assert_eq!(seen.snooze_until(key_a, 4_000), Some(5_000));
    assert_eq!(seen.snooze_until(key_b, 4_000), None);
    assert_eq!(seen.snooze_until(key_a, 5_000), None);
    seen.prune_expired_snoozes(5_000);
    assert!(seen.snoozed_jobs_until_unix.is_empty());
}

#[test]
fn truncated_cancelled_state_ends_like_a_cancel_and_not_like_a_failure() {
    // `sacct` truncates `CANCELLED by 1234` to `CANCELLED+`; the macOS app
    // reads both as a cancel, so the poller must too.
    for state in ["CANCELLED", "CANCELLED by 1234", "CANCELLED+"] {
        assert!(
            !lifecycle_card("501", state, true).ended_in_failure(),
            "{state} is a cancel"
        );
    }
    for state in ["FAILED", "OUT_OF_MEMORY", "TIMEOUT+", "NODE_FAIL"] {
        assert!(
            lifecycle_card("501", state, true).ended_in_failure(),
            "{state} is a failure"
        );
    }
    for queued_state in [
        "PENDING",
        "PENDING (Resources)",
        "PENDING+",
        "CONFIGURING",
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        "RESV_DEL_HOLD",
        "SPECIAL_EXIT",
    ] {
        assert!(
            is_queued_scheduler_state(queued_state),
            "{queued_state} should be queued"
        );
        let card = lifecycle_card("502", queued_state, false);
        assert!(card.is_queued(), "{queued_state} card should be queued");
        assert_eq!(
            job_actions(&card),
            ["watch", "status", "cancel-queued"],
            "{queued_state} should only offer queued actions (no shell or restart)"
        );
    }
    assert!(!is_queued_scheduler_state("RUNNING"));
    assert!(!is_queued_scheduler_state("SUSPENDED"));
    assert!(!is_queued_scheduler_state("COMPLETING"));
}

#[test]
fn actions_follow_lifecycle_backend_freshness_and_target() {
    let actions = |job: &JobCardSnapshot| job_actions(job);
    let running = lifecycle_card("501", "RUNNING", false);
    assert_eq!(
        actions(&running),
        [
            "watch",
            "logs",
            "status",
            "shell",
            "restart",
            "cancel-graceful"
        ]
    );
    // The local backend has no `srun` to open a shell with.
    let local = lifecycle_card("local-1765100000-4242", "RUNNING", false);
    assert_eq!(
        actions(&local),
        ["watch", "logs", "status", "restart", "cancel-graceful"]
    );
    // Nothing that acts on the live job without a current observation or
    // with an ambiguous target.
    let stale = JobCardSnapshot {
        freshness: Freshness::Stale,
        ..running.clone()
    };
    assert_eq!(actions(&stale), ["watch", "logs", "status"]);
    let ambiguous = JobCardSnapshot {
        target_ambiguous: true,
        ..running.clone()
    };
    assert_eq!(actions(&ambiguous), ["watch", "logs", "status"]);
    // A queued job is withdrawn, not stopped gracefully.
    let queued = lifecycle_card("502", "PENDING", false);
    assert_eq!(actions(&queued), ["watch", "status", "cancel-queued"]);
    let signed_out = JobCardSnapshot {
        freshness: Freshness::AuthRequired,
        ..queued
    };
    assert_eq!(actions(&signed_out), ["watch", "status"]);
    // A failure leads with Debug, also once acknowledged.
    let failed = JobCardSnapshot {
        attention: VisualAttention::ActionRequired,
        rerun_file: Some("train.yaml".to_string()),
        ..lifecycle_card("503", "OUT_OF_MEMORY", true)
    };
    assert_eq!(actions(&failed), ["debug", "logs", "status", "rerun"]);
    let acknowledged = JobCardSnapshot {
        attention: VisualAttention::None,
        freshness: Freshness::Stale,
        ..failed.clone()
    };
    assert_eq!(actions(&acknowledged), ["debug", "logs", "status", "rerun"]);
    let completed = JobCardSnapshot {
        rerun_file: Some("train.yaml".to_string()),
        target_ambiguous: true,
        ..lifecycle_card("504", "COMPLETED", true)
    };
    assert_eq!(actions(&completed), ["status", "logs"]);
}

#[test]
fn each_collector_reading_ages_on_its_own_sample_time() {
    let telemetry = TelemetryBrief {
        gpu_util_pct: Some(90.0),
        cpu_util_pct: Some(40.0),
        history_end_unix: Some(1_000),
        gpu_sampled_at_unix: Some(600),
        cpu_sampled_at_unix: Some(1_000),
        ..TelemetryBrief::default()
    };
    assert!(telemetry.is_reading_stale(Collector::Gpu, 1_000));
    assert!(!telemetry.is_reading_stale(Collector::Cpu, 1_000));
    // A slow sampler allows five of its slots.
    let slow = TelemetryBrief {
        history_interval_seconds: Some(120),
        ..telemetry.clone()
    };
    assert_eq!(slow.stale_after_seconds(), 600);
    assert!(!slow.is_reading_stale(Collector::Gpu, 1_000));
    // An older `hpc-compose` without sample times: the history end bounds
    // both readings.
    let older = TelemetryBrief {
        gpu_sampled_at_unix: None,
        cpu_sampled_at_unix: None,
        ..telemetry
    };
    assert_eq!(older.sampled_at_unix(Collector::Gpu), Some(1_000));
    assert!(!older.is_reading_stale(Collector::Gpu, 1_300));
    assert!(older.is_reading_stale(Collector::Gpu, 1_301));
    // No reading, nothing to call stale.
    let gpu_only = TelemetryBrief {
        cpu_util_pct: None,
        ..older
    };
    assert!(!gpu_only.is_reading_stale(Collector::Cpu, 10_000));
}

#[test]
fn a_burst_of_completions_never_pushes_a_failure_out_of_the_retained_alerts() {
    let transition =
        |job_id: &str, kind: TransitionKind, urgent: bool, at_unix: u64| AlertTransition {
            job_id: job_id.to_string(),
            display_name: "sweep".to_string(),
            profile: Some("gpu".to_string()),
            remote: None,
            kind,
            summary: String::new(),
            at_unix,
            urgent,
        };
    // The failure is the oldest of ten.
    let mut new = vec![transition("501_9", TransitionKind::Failed, true, 990)];
    new.extend(
        (0..9).map(|n| transition(&format!("501_{n}"), TransitionKind::Completed, false, 1_000)),
    );
    let kept = retain_transitions(&new, None, &[], 1_000);
    assert_eq!(kept.len(), MAX_TRANSITIONS);
    assert!(
        kept.iter().any(|t| t.job_id == "501_9" && t.urgent),
        "{kept:?}"
    );
    // Newest first: the failure, older, comes last.
    assert_eq!(kept.last().unwrap().job_id, "501_9");
}

#[test]
fn array_tasks_tell_how_their_siblings_ended_failures_first() {
    let mut jobs: Vec<JobCardSnapshot> = (0..9)
        .map(|n| lifecycle_card(&format!("501_{n}"), "COMPLETED", true))
        .collect();
    jobs.push(JobCardSnapshot {
        attention: VisualAttention::ActionRequired,
        ..lifecycle_card("501_9", "OUT_OF_MEMORY", true)
    });
    jobs.push(lifecycle_card("777", "RUNNING", false));
    // Array 501 on another cluster is another array.
    jobs.push(JobCardSnapshot {
        remote: Some("u@other.example".to_string()),
        ..lifecycle_card("501_0", "RUNNING", false)
    });
    summarize_arrays(&mut jobs);
    for task in &jobs[..10] {
        assert_eq!(
            task.array_summary.as_deref(),
            Some("array 501 · 10 tasks: 1 failed, 9 completed")
        );
    }
    assert_eq!(jobs[10].array_summary, None);
    assert_eq!(jobs[11].array_summary, None, "one task is no summary");
}

#[test]
fn state_files_use_owner_only_permissions_and_next_deferred_release_round_trips() {
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("private-state");
    let _lock = StateLock::acquire(&state_dir).unwrap();
    let mut snap = demo_snapshot(1_765_100_000);
    snap.next_deferred_release_unix = Some(1_765_128_800);
    write_snapshot_atomic(&state_dir, &snap).unwrap();
    save_seen_state(&state_dir, &SeenState::default()).unwrap();

    let reloaded = read_snapshot(&state_dir).unwrap();
    assert_eq!(reloaded.next_deferred_release_unix, Some(1_765_128_800));

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir_mode = fs::metadata(&state_dir).unwrap().permissions().mode() & 0o777;
        let snap_mode = fs::metadata(state_dir.join("snapshot.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        let brain_mode = fs::metadata(state_dir.join("brain-state.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert_eq!(snap_mode, 0o600);
        assert_eq!(brain_mode, 0o600);
    }
}

#[test]
fn freshness_worst_has_strict_distinct_ranks_and_is_commutative() {
    let ordered = [
        Freshness::Live,
        Freshness::Stale,
        Freshness::Offline,
        Freshness::AuthRequired,
    ];
    for pair in ordered.windows(2) {
        assert!(
            pair[0].worst_rank() < pair[1].worst_rank(),
            "{:?} should rank below {:?}",
            pair[0],
            pair[1]
        );
    }
    assert_eq!(
        Freshness::Stale.worst(Freshness::Offline),
        Freshness::Offline
    );
    assert_eq!(
        Freshness::Offline.worst(Freshness::Stale),
        Freshness::Offline
    );
    for &a in &ordered {
        for &b in &ordered {
            assert_eq!(a.worst(b), b.worst(a), "worst({a:?}, {b:?})");
        }
    }
}

#[test]
fn effective_item_freshness_propagates_offline_and_dead_poller_without_clobbering_live_peer() {
    let mut snap = demo_snapshot(1_000);
    snap.poll_interval_seconds = 30;
    snap.fleet_freshness = Freshness::AuthRequired;
    assert_eq!(
        effective_item_freshness(&snap, Freshness::Live, 1_010),
        Freshness::Live
    );
    assert_eq!(
        effective_item_freshness(&snap, Freshness::Live, 1_100),
        Freshness::Stale
    );
    assert_eq!(
        effective_item_freshness(&snap, Freshness::AuthRequired, 1_100),
        Freshness::AuthRequired
    );
    snap.fleet_freshness = Freshness::Offline;
    assert_eq!(
        effective_item_freshness(&snap, Freshness::Live, 1_010),
        Freshness::Offline
    );
}

#[test]
fn derive_pet_state_covers_all_eight_states_with_strict_priority() {
    let now = 1_765_100_000;
    let base_snap = |jobs: Vec<JobCardSnapshot>, worst: VisualAttention| {
        let mut snap = empty_offline_snapshot(now);
        snap.fleet_freshness = Freshness::Live;
        snap.worst_attention = worst;
        snap.jobs = jobs;
        snap
    };
    let running_job = |id: &str| JobCardSnapshot {
        job_id: id.to_string(),
        display_name: format!("job-{id}"),
        scheduler_state: "RUNNING".to_string(),
        terminal: false,
        attention: VisualAttention::Healthy,
        freshness: Freshness::Live,
        observed_at_unix: Some(now),
        ..JobCardSnapshot::default()
    };

    // 1. Sleeping (idle / no active jobs)
    assert_eq!(
        derive_pet_state(&base_snap(vec![], VisualAttention::None), now),
        PetState::Sleeping
    );

    // 2. Celebrating (unseen completed job, no active jobs)
    let mut done = running_job("100");
    done.terminal = true;
    done.scheduler_state = "COMPLETED".to_string();
    done.attention = VisualAttention::Completed;
    assert_eq!(
        derive_pet_state(&base_snap(vec![done], VisualAttention::Completed), now),
        PetState::Celebrating
    );

    // 3. Working (running nominal with moderate GPU util)
    let mut nominal = running_job("101");
    nominal.gpu_util_pct = Some(45.0);
    assert_eq!(
        derive_pet_state(
            &base_snap(vec![nominal.clone()], VisualAttention::Healthy),
            now
        ),
        PetState::Working
    );

    // 4. Sprinting (high GPU compute >= 75%)
    let mut sprint = running_job("102");
    sprint.telemetry = Some(TelemetryBrief {
        gpu_util_pct: Some(92.0),
        gpu_sampled_at_unix: Some(now),
        ..TelemetryBrief::default()
    });
    assert_eq!(
        derive_pet_state(
            &base_snap(
                vec![nominal.clone(), sprint.clone()],
                VisualAttention::Healthy
            ),
            now
        ),
        PetState::Sprinting
    );

    // 5. Loading (model_load phase beats sprinting)
    let mut loading = running_job("103");
    loading.active_phase = Some("model_load".to_string());
    loading.attention = VisualAttention::Progressing;
    assert_eq!(
        derive_pet_state(
            &base_snap(
                vec![sprint.clone(), loading.clone()],
                VisualAttention::Progressing
            ),
            now
        ),
        PetState::Loading
    );

    // 6. Sweating (power >= 90% limit beats loading)
    let mut sweating = running_job("104");
    sweating.telemetry = Some(TelemetryBrief {
        gpu_util_pct: Some(88.0),
        power_w: Some(650.0),
        power_limit_w: Some(700.0),
        gpu_sampled_at_unix: Some(now),
        ..TelemetryBrief::default()
    });
    assert_eq!(
        derive_pet_state(
            &base_snap(
                vec![loading.clone(), sweating.clone()],
                VisualAttention::Healthy
            ),
            now
        ),
        PetState::Sweating
    );

    // 7. Dozing (undeclared_idle watchdog warning beats sweating)
    let mut dozing = running_job("105");
    dozing.attention = VisualAttention::Degraded;
    dozing.reason_kinds = vec!["undeclared_idle".to_string()];
    assert_eq!(
        derive_pet_state(
            &base_snap(
                vec![sweating.clone(), dozing.clone()],
                VisualAttention::Degraded
            ),
            now
        ),
        PetState::Dozing
    );

    // 8. Alert (failed / degraded telemetry coverage beats dozing)
    let mut alert_cov = running_job("106");
    alert_cov.telemetry = Some(TelemetryBrief {
        telemetry_uptime_pct: Some(32.0),
        ..TelemetryBrief::default()
    });
    assert_eq!(
        derive_pet_state(
            &base_snap(vec![dozing, alert_cov], VisualAttention::Degraded),
            now
        ),
        PetState::Alert
    );
}

#[test]
fn enum_str_and_summary_helpers_cover_all_variants_and_signals() {
    for (kind, expected) in [
        (TransitionKind::Failed, "failed"),
        (TransitionKind::Degraded, "degraded"),
        (TransitionKind::Completed, "completed"),
        (TransitionKind::Ready, "ready"),
        (TransitionKind::Recovered, "recovered"),
    ] {
        assert_eq!(kind.as_str(), expected);
    }

    assert_eq!(cluster_label(None, None), LOCAL_PROFILE);

    for state in [
        PetState::Sleeping,
        PetState::Loading,
        PetState::Working,
        PetState::Sprinting,
        PetState::Sweating,
        PetState::Dozing,
        PetState::Celebrating,
        PetState::Alert,
    ] {
        assert!(!state.as_str().is_empty());
        assert!(state.status_note().contains(state.as_str()));
    }

    for (ps, expected) in [
        (ProjectPollState::Live, "live"),
        (ProjectPollState::Paused, "paused"),
        (ProjectPollState::AuthRequired, "auth_required"),
        (ProjectPollState::Unreachable, "unreachable"),
        (ProjectPollState::Unreadable, "unreadable"),
        (ProjectPollState::Misconfigured, "misconfigured"),
    ] {
        assert_eq!(ps.as_str(), expected);
    }

    for (ms, expected) in [
        (MonitoringState::FirstSync, "first_sync"),
        (MonitoringState::NoProjects, "no_projects"),
        (MonitoringState::Active, "active"),
        (MonitoringState::ConnectedIdle, "connected_idle"),
        (MonitoringState::Partial, "partial"),
        (MonitoringState::Paused, "paused"),
        (MonitoringState::AuthRequired, "auth_required"),
        (MonitoringState::Unreachable, "unreachable"),
        (MonitoringState::Unreadable, "unreadable"),
        (MonitoringState::Misconfigured, "misconfigured"),
    ] {
        assert_eq!(ms.as_str(), expected);
        assert!(!ms.summary().is_empty());
    }

    assert_eq!(map_wire_freshness("live"), Freshness::Live);
    assert_eq!(map_wire_freshness("auth_required"), Freshness::AuthRequired);
    assert_eq!(map_wire_freshness("offline"), Freshness::Offline);
    assert_eq!(map_wire_freshness("unknown"), Freshness::Stale);

    for (code, sig) in [
        (129, "SIGHUP"),
        (130, "SIGINT"),
        (131, "SIGQUIT"),
        (134, "SIGABRT"),
        (135, "SIGBUS"),
        (136, "SIGFPE"),
        (141, "SIGPIPE"),
    ] {
        assert!(exit_code_with_signal(code).contains(sig));
    }
}

#[test]
fn pet_predicates_failure_headline_and_session_helpers_cover_all_branches() {
    const T: u64 = 1_765_100_000;

    // Terminal cards return false for active-only pet predicates.
    let mut term = card("10", VisualAttention::Completed, true);
    term.seen = true;
    assert!(!job_is_idle_watchdog_warning(&term));
    assert!(!job_is_sweating(&term, T));
    assert!(!job_is_loading(&term));
    assert!(!job_is_sprinting(&term, T));

    // Idle watchdog via pattern finding and via reason prose.
    let mut idle_by_finding = card("11", VisualAttention::Degraded, false);
    idle_by_finding.telemetry = Some(TelemetryBrief {
        pattern_findings: vec![PatternFindingBrief {
            id: "undeclared_idle".into(),
            severity: "warning".into(),
            title: "GPU idle".into(),
            short_summary: "0%".into(),
            summary: "0%".into(),
        }],
        ..Default::default()
    });
    assert!(job_is_idle_watchdog_warning(&idle_by_finding));

    let mut idle_by_reason = card("12", VisualAttention::Degraded, false);
    idle_by_reason.telemetry = None;
    idle_by_reason.reasons = vec!["idle watchdog fired".into()];
    assert!(job_is_idle_watchdog_warning(&idle_by_reason));

    // `job_needs_alert_pose`: unseen ActionRequired, unseen terminal failure, active non-idle Degraded.
    let unseen_ar = card("13", VisualAttention::ActionRequired, false);
    assert!(job_is_alert(&unseen_ar));
    let mut unseen_fail = card("14", VisualAttention::None, true);
    unseen_fail.scheduler_state = "FAILED".into();
    unseen_fail.seen = false;
    assert!(job_is_alert(&unseen_fail));
    let mut active_deg = card("15", VisualAttention::Degraded, false);
    active_deg.telemetry = None;
    active_deg.reasons.clear();
    active_deg.reason_kinds.clear();
    assert!(job_is_alert(&active_deg));

    // `job_is_sweating` & `job_is_sprinting`: stale GPU reading returns false; high VRAM or
    // thermal/vram_pressure pattern finding triggers sweating.
    let mut stale_gpu = card("16", VisualAttention::Healthy, false);
    stale_gpu.gpu_util_pct = None;
    stale_gpu.telemetry = Some(TelemetryBrief {
        gpu_util_pct: Some(98.0),
        gpu_sampled_at_unix: Some(T - 10_000),
        vram_used_gib: Some(79.0),
        vram_total_gib: Some(80.0),
        ..Default::default()
    });
    assert!(!job_is_sweating(&stale_gpu, T));
    assert!(!job_is_sprinting(&stale_gpu, T));

    let mut vram_hot = card("17", VisualAttention::Healthy, false);
    vram_hot.telemetry = Some(TelemetryBrief {
        gpu_sampled_at_unix: Some(T - 5),
        vram_used_gib: Some(74.0),
        vram_total_gib: Some(80.0),
        ..Default::default()
    });
    assert!(job_is_sweating(&vram_hot, T));

    let mut finding_hot = card("18", VisualAttention::Healthy, false);
    finding_hot.telemetry = Some(TelemetryBrief {
        gpu_sampled_at_unix: Some(T - 5),
        pattern_findings: vec![PatternFindingBrief {
            id: "vram_pressure_high".into(),
            severity: "warning".into(),
            title: "VRAM".into(),
            short_summary: "95%".into(),
            summary: "95%".into(),
        }],
        ..Default::default()
    });
    assert!(job_is_sweating(&finding_hot, T));

    // `job_is_loading`: queued job, loading active_phase, and `expect_idle` reason_kind.
    let mut queued = card("19", VisualAttention::Progressing, false);
    queued.scheduler_state = "PENDING".into();
    assert!(job_is_loading(&queued));

    let mut phase_load = card("20", VisualAttention::Healthy, false);
    phase_load.active_phase = Some("loading_checkpoint".into());
    assert!(job_is_loading(&phase_load));

    let mut reason_load = card("21", VisualAttention::Healthy, false);
    reason_load.active_phase = None;
    reason_load.reason_kinds = vec!["expect_idle".into()];
    assert!(job_is_loading(&reason_load));

    // `failure_headline` with exit_code and first_failure without node.
    let mut failed_with_pm = card("22", VisualAttention::ActionRequired, true);
    failed_with_pm.scheduler_state = "FAILED".into();
    failed_with_pm.post_mortem = Some(PostMortemSnapshot {
        outcome: "failed".into(),
        exit_code: Some(137),
        timeline: vec![PostMortemEventRow {
            seq: 1,
            ts_unix: T,
            service: "trainer".into(),
            exit_code: Some(137),
            stop_reason: None,
            node: None,
            collateral: false,
        }],
        ..Default::default()
    });
    let hl = failure_headline(&failed_with_pm);
    assert!(hl.contains("FAILED") && hl.contains("trainer"), "{hl}");

    // `same_session` for remote-only profileless sessions + `reduce_fleet` matching active job.
    let s1 = ClusterSessionSnapshot {
        profile: "u@login.example".into(),
        settings_profile: None,
        login_host: "u@login.example".into(),
        freshness: Freshness::Live,
        ..Default::default()
    };
    let s2 = s1.clone();
    assert!(same_session(&s1, &s2));

    let mut remote_job = card("23", VisualAttention::Healthy, false);
    remote_job.remote = Some("u@login.example".into());
    remote_job.profile = None;
    let mut paused_s = s1.clone();
    paused_s.freshness = Freshness::Stale;
    let (_, fleet_fresh, _) = reduce_fleet(&[remote_job], &[paused_s]);
    assert_eq!(fleet_fresh, Freshness::Stale);
}

#[test]
fn snapshot_json_conforms_to_checked_in_schema_and_populates_presentation_fields() {
    use serde_json::Value;

    fn resolve_schema<'a>(root: &'a Value, schema: &'a Value) -> &'a Value {
        if let Some(ref_str) = schema.get("$ref").and_then(Value::as_str) {
            let target = ref_str
                .strip_prefix("#/$defs/")
                .unwrap_or_else(|| panic!("unsupported $ref: {ref_str}"));
            return &root["$defs"][target];
        }
        schema
    }

    fn validate(root: &Value, schema: &Value, value: &Value, path: &str) {
        let schema = resolve_schema(root, schema);
        if let Some(variants) = schema.get("anyOf").and_then(Value::as_array) {
            let matched = variants.iter().any(|variant| {
                let v = resolve_schema(root, variant);
                if v.get("type").and_then(Value::as_str) == Some("null") {
                    value.is_null()
                } else if let Some(enums) = v.get("enum").and_then(Value::as_array) {
                    enums.contains(value)
                } else if v.get("type").and_then(Value::as_str) == Some("object") {
                    value.is_object()
                } else {
                    false
                }
            });
            assert!(matched, "anyOf mismatch at {path}: {value}");
            if !value.is_null()
                && let Some(obj_variant) = variants
                    .iter()
                    .map(|v| resolve_schema(root, v))
                    .find(|v| v.get("type").and_then(Value::as_str) == Some("object"))
            {
                validate(root, obj_variant, value, path);
            }
            return;
        }
        if let Some(const_val) = schema.get("const") {
            assert_eq!(value, const_val, "const mismatch at {path}");
        }
        if let Some(enums) = schema.get("enum").and_then(Value::as_array) {
            assert!(
                enums.contains(value),
                "enum mismatch at {path}: {value} not in {enums:?}"
            );
        }
        if let Some(ty) = schema.get("type") {
            let types: Vec<&str> = match ty {
                Value::String(s) => vec![s.as_str()],
                Value::Array(arr) => arr.iter().filter_map(Value::as_str).collect(),
                _ => Vec::new(),
            };
            let ok = types.iter().any(|t| match *t {
                "object" => value.is_object(),
                "array" => value.is_array(),
                "string" => value.is_string(),
                "boolean" => value.is_boolean(),
                "null" => value.is_null(),
                "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
                "number" => value.is_number(),
                _ => false,
            });
            assert!(
                ok,
                "type mismatch at {path}: expected {types:?}, got {value}"
            );
        }
        if let Some(min) = schema.get("minimum").and_then(Value::as_f64)
            && let Some(n) = value.as_f64()
        {
            assert!(n >= min, "minimum violation at {path}: {n} < {min}");
        }
        if let Some(obj) = value.as_object() {
            if let Some(required) = schema.get("required").and_then(Value::as_array) {
                for req in required.iter().filter_map(Value::as_str) {
                    assert!(
                        obj.contains_key(req),
                        "missing required field '{req}' at {path}"
                    );
                }
            }
            if let Some(props) = schema.get("properties").and_then(Value::as_object) {
                for (k, v) in obj {
                    let prop_schema = props.get(k).unwrap_or_else(|| {
                        panic!(
                            "serialized field '{k}' at {path} missing from bar-snapshot.schema.json"
                        )
                    });
                    validate(root, prop_schema, v, &format!("{path}.{k}"));
                }
            }
        }
        if let Some(arr) = value.as_array()
            && let Some(item_schema) = schema.get("items")
        {
            for (idx, item) in arr.iter().enumerate() {
                validate(root, item_schema, item, &format!("{path}[{idx}]"));
            }
        }
    }

    let schema: Value = serde_json::from_str(include_str!(
        "../../../../../schema/bar-snapshot.schema.json"
    ))
    .expect("parse bar-snapshot.schema.json");
    assert_eq!(schema["x-schema-version"], serde_json::json!(1));

    // Pin every Rust enum variant set 1:1 against schema $defs.
    let enum_defs: [(&str, Vec<&str>); 7] = [
        (
            "VisualAttention",
            [
                VisualAttention::None,
                VisualAttention::Completed,
                VisualAttention::Healthy,
                VisualAttention::Progressing,
                VisualAttention::Degraded,
                VisualAttention::ActionRequired,
            ]
            .iter()
            .map(|v| v.as_str())
            .collect(),
        ),
        (
            "Freshness",
            [
                Freshness::Live,
                Freshness::Stale,
                Freshness::Offline,
                Freshness::AuthRequired,
            ]
            .iter()
            .map(|v| v.as_str())
            .collect(),
        ),
        (
            "PetState",
            PetState::ALL.iter().map(|v| v.as_str()).collect(),
        ),
        (
            "TransitionKind",
            [
                TransitionKind::Failed,
                TransitionKind::Degraded,
                TransitionKind::Completed,
                TransitionKind::Ready,
                TransitionKind::Recovered,
            ]
            .iter()
            .map(|v| v.as_str())
            .collect(),
        ),
        (
            "SessionTransitionKind",
            [
                SessionTransitionKind::SignInRequired,
                SessionTransitionKind::Reconnected,
            ]
            .iter()
            .map(|v| v.as_str())
            .collect(),
        ),
        (
            "MonitoringState",
            [
                MonitoringState::FirstSync,
                MonitoringState::NoProjects,
                MonitoringState::Active,
                MonitoringState::ConnectedIdle,
                MonitoringState::Partial,
                MonitoringState::Paused,
                MonitoringState::AuthRequired,
                MonitoringState::Unreachable,
                MonitoringState::Unreadable,
                MonitoringState::Misconfigured,
            ]
            .iter()
            .map(|v| v.as_str())
            .collect(),
        ),
        (
            "ProjectPollState",
            [
                ProjectPollState::Live,
                ProjectPollState::Paused,
                ProjectPollState::AuthRequired,
                ProjectPollState::Unreachable,
                ProjectPollState::Unreadable,
                ProjectPollState::Misconfigured,
            ]
            .iter()
            .map(|v| v.as_str())
            .collect(),
        ),
    ];
    for (def_name, expected) in enum_defs {
        let actual: Vec<&str> = schema["$defs"][def_name]["enum"]
            .as_array()
            .unwrap_or_else(|| panic!("missing enum $defs.{def_name}"))
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!(actual, expected, "enum drift for $defs.{def_name}");
    }

    let now = 1_765_100_000;
    let demo = demo_snapshot(now);
    assert_eq!(demo.pet_state, Some(PetState::Alert));
    assert_eq!(
        demo.jobs[0].cluster_label.as_deref(),
        Some("haicore on haicore.example")
    );
    assert_eq!(
        demo.jobs[0].failure_headline.as_deref(),
        Some("Out of memory: vllm-server was killed on node-01 (exit 137)")
    );
    assert_eq!(
        demo.jobs[0]
            .post_mortem
            .as_ref()
            .and_then(|pm| pm.next_command.as_deref()),
        Some(
            "cd /workspace/vllm-eval && hpc-compose stats --job-id 4242137 --accounting --profile haicore --remote=researcher@haicore.example"
        )
    );
    assert_eq!(
        demo.sessions[2].sign_in_detail.as_deref(),
        Some("2 jobs not updating · Slurm mail configured")
    );
    assert_eq!(demo.sessions[0].sign_in_detail, None);

    // Validate demo, offline, and maximally populated snapshots against schema.
    let mut rich = demo.clone();
    rich.demo = false;
    rich.coalesced_wake_events = 2;
    rich.snoozed_until_unix = Some(now + 3_600);
    rich.next_deferred_release_unix = Some(now + 1_800);
    rich.banner_alerts.push(BannerAlert {
        id: "deadbeef0123456789abcdef".to_string(),
        kind: "job.failed".to_string(),
        title: "vllm-eval failed".to_string(),
        body: "OUT_OF_MEMORY · job 4242137".to_string(),
        urgent: true,
        job_card_key: Some("haicore|researcher@haicore.example/4242137".to_string()),
        session_key: None,
        released_at_unix: now,
        failed_sinks: vec!["ntfy".to_string()],
    });
    rich.jobs[0].submitted_at_unix = Some(now - 600);
    rich.jobs[0].finished_at_unix = Some(now - 60);
    rich.jobs[0].target_ambiguous = true;
    rich.jobs[0].array_summary = Some("array 4242137 · 2 tasks: 1 failed, 1 completed".into());
    if let Some(pm) = rich.jobs[0].post_mortem.as_mut() {
        pm.recommendation = Some("Increase slurm.mem".into());
        pm.event_chain = vec!["17: vllm-server exit 137".into()];
    }
    rich.projects[0].watch_paths = vec![
        "/workspace/vllm-eval/.hpc-compose".to_string(),
        "/workspace/vllm-eval/.hpc-compose/jobs".to_string(),
    ];

    for (label, snap) in [
        ("demo", demo),
        ("offline", empty_offline_snapshot(now)),
        ("rich", rich),
    ] {
        let val = serde_json::to_value(&snap).expect("serialize snapshot");
        validate(&schema, &schema, &val, label);
    }
}
