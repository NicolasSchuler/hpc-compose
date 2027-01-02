use super::*;

fn base_input<'a>() -> AttentionInput<'a> {
    AttentionInput {
        job_id: "12345",
        scheduler_state: "RUNNING",
        scheduler_terminal: false,
        scheduler_failed: false,
        queue_reason: None,
        requested_walltime_seconds: Some(3600),
        job_started_at: Some(1_700_000_000),
        state_updated_at_unix: Some(1_700_000_100),
        archive_mode: false,
        observed_at_unix: 1_700_000_120,
        cursor: Some(EventCursor { attempt: 0, seq: 5 }),
        first_failure: None,
        services: vec![AttentionServiceInput {
            name: "server",
            status: "ready",
            readiness_configured: true,
            last_exit_code: None,
            assertion_failed: false,
            first_failure_exit_code: None,
            backoff_until_unix: None,
        }],
        coverage: Vec::new(),
        watchdog: None,
        phase_overruns: Vec::new(),
        phase_too_short: Vec::new(),
    }
}

#[test]
fn healthy_live_job_is_ok_and_live() {
    let (attention, freshness) = derive_attention_and_freshness(&base_input());
    assert_eq!(attention.level, AttentionLevel::Ok);
    assert!(attention.reasons.is_empty());
    assert_eq!(freshness.state, FreshnessLevel::Live);
    assert_eq!(freshness.state_age_seconds, Some(20));
    assert_eq!(freshness.cursor, Some(EventCursor { attempt: 0, seq: 5 }));
}

#[test]
fn stale_live_state_never_upgrades_attention_to_failed_or_action_required() {
    let mut input = base_input();
    input.observed_at_unix = 1_700_001_000;
    let (attention, freshness) = derive_attention_and_freshness(&input);
    assert_eq!(freshness.state, FreshnessLevel::Stale);
    assert_eq!(attention.level, AttentionLevel::Ok);
}

#[test]
fn terminal_jobs_never_go_stale() {
    let mut input = base_input();
    input.scheduler_state = "COMPLETED";
    input.scheduler_terminal = true;
    input.observed_at_unix = 1_700_099_999;
    let (attention, freshness) = derive_attention_and_freshness(&input);
    assert_eq!(attention.level, AttentionLevel::Completed);
    assert_eq!(freshness.state, FreshnessLevel::Live);
}

#[test]
fn walltime_over_90_percent_triggers_action_required_with_deadline() {
    let mut input = base_input();
    input.observed_at_unix = 1_700_003_300; // 3300/3600 = 91.6%
    input.state_updated_at_unix = Some(1_700_003_290);
    let (attention, freshness) = derive_attention_and_freshness(&input);
    assert_eq!(attention.level, AttentionLevel::ActionRequired);
    assert_eq!(freshness.state, FreshnessLevel::Live);
    assert!(
        attention.reasons.iter().any(
            |r| r.kind == "walltime_imminent" && r.actionable_until_unix == Some(1_700_003_600)
        )
    );
    let walltime = attention
        .reasons
        .iter()
        .find(|r| r.kind == "walltime_imminent")
        .expect("walltime reason");
    assert_eq!(walltime.summary, "walltime 92% elapsed (5m remaining)");
    assert_eq!(
        walltime.evidence.as_deref(),
        Some("elapsed_s=3300,limit_s=3600")
    );
    assert_eq!(attention.headline, walltime.summary);
}

/// Walltime reason of a running job with a two-hour limit, observed
/// `elapsed` seconds after it started.
fn walltime_reason_after(elapsed: u64) -> (AttentionSummary, AttentionReason) {
    let mut input = base_input();
    input.requested_walltime_seconds = Some(7_200);
    input.observed_at_unix = 1_700_000_000 + elapsed;
    input.state_updated_at_unix = Some(input.observed_at_unix - 10);
    let (attention, _) = derive_attention_and_freshness(&input);
    let walltime = attention
        .reasons
        .iter()
        .find(|r| r.kind == "walltime_imminent")
        .expect("walltime reason")
        .clone();
    (attention, walltime)
}

#[test]
fn walltime_just_below_the_limit_states_the_share_and_what_remains() {
    let (attention, walltime) = walltime_reason_after(7_128); // 99.0%
    assert_eq!(walltime.summary, "walltime 99% elapsed (1m 12s remaining)");
    assert_eq!(
        walltime.evidence.as_deref(),
        Some("elapsed_s=7128,limit_s=7200")
    );
    assert_eq!(walltime.actionable_until_unix, Some(1_700_007_200));
    assert_eq!(attention.level, AttentionLevel::ActionRequired);

    // Five seconds before the limit is 99.93%: it must not read 100%
    // while time remains.
    let (_, walltime) = walltime_reason_after(7_195);
    assert_eq!(walltime.summary, "walltime 99% elapsed (5s remaining)");
}

#[test]
fn walltime_exactly_at_the_limit_says_the_limit_is_reached() {
    let (attention, walltime) = walltime_reason_after(7_200);
    assert_eq!(walltime.summary, "walltime limit of 2h reached");
    assert_eq!(
        walltime.evidence.as_deref(),
        Some("elapsed_s=7200,limit_s=7200")
    );
    assert_eq!(walltime.actionable_until_unix, Some(1_700_007_200));
    assert_eq!(attention.level, AttentionLevel::ActionRequired);
    assert_eq!(attention.headline, walltime.summary);
}

#[test]
fn walltime_past_the_limit_says_how_long_ago_it_was_reached() {
    // A job in a scheduler grace period keeps running past its limit.
    for (elapsed, expected) in [
        (7_201, "walltime limit of 2h reached 1s ago"),
        (7_265, "walltime limit of 2h reached 1m 05s ago"),
        (7_320, "walltime limit of 2h reached 2m ago"),
        (11_100, "walltime limit of 2h reached 1h 05m ago"),
    ] {
        let (attention, walltime) = walltime_reason_after(elapsed);
        assert_eq!(walltime.summary, expected, "elapsed {elapsed}s");
        assert!(
            !walltime.summary.contains('%') && !walltime.summary.contains("remaining"),
            "{}",
            walltime.summary
        );
        // Kind, evidence, deadline and level are those of the limit
        // being close.
        assert_eq!(
            walltime.evidence.as_deref(),
            Some(format!("elapsed_s={elapsed},limit_s=7200").as_str())
        );
        assert_eq!(walltime.actionable_until_unix, Some(1_700_007_200));
        assert_eq!(attention.level, AttentionLevel::ActionRequired);
        assert_eq!(attention.headline, walltime.summary);
    }

    // The limit itself reads through the same formatter.
    let mut input = base_input();
    input.requested_walltime_seconds = Some(5_400);
    input.observed_at_unix = 1_700_000_000 + 5_400 + 45;
    input.state_updated_at_unix = Some(input.observed_at_unix - 10);
    let (attention, _) = derive_attention_and_freshness(&input);
    assert_eq!(
        attention.headline,
        "walltime limit of 1h 30m reached 45s ago"
    );
}

#[test]
fn phase_warnings_use_readable_durations_and_keep_raw_evidence() {
    let mut input = base_input();
    input.phase_overruns = vec![
        ("train".into(), "main".into(), 5_916, Some(3_600)),
        ("warmup".into(), "loader".into(), 372, None),
    ];
    input.phase_too_short = vec![("eval".into(), 45, 120)];
    let (attention, _) = derive_attention_and_freshness(&input);
    let rendered = attention
        .reasons
        .iter()
        .map(|r| {
            (
                r.summary.as_str(),
                r.evidence.as_deref().unwrap_or_default(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        rendered,
        vec![
            (
                "phase 'train' over its 1h warning threshold (1h 38m)",
                "phase=train,track=main,elapsed_s=5916,warn_after_s=3600"
            ),
            (
                "[loader] phase 'warmup' ran longer than expected (6m 12s)",
                "phase=warmup,track=loader,elapsed_s=372,warn_after_s=none"
            ),
            (
                "phase 'eval' exited after 45s (minimum 2m)",
                "phase=eval,elapsed_s=45,min_s=120"
            ),
        ]
    );
}

fn gpu_coverage(
    degraded: bool,
    currently_degraded: bool,
    observed_nodes: usize,
) -> AttentionCoverageInput<'static> {
    AttentionCoverageInput {
        collector: "gpu",
        degraded,
        currently_degraded,
        expected_nodes: 2,
        observed_nodes,
        coverage_ratio: observed_nodes as f64 / 2.0,
    }
}

#[test]
fn finished_job_with_a_past_coverage_gap_completes_cleanly() {
    for currently_degraded in [false, true] {
        let mut input = base_input();
        input.scheduler_state = "COMPLETED";
        input.scheduler_terminal = true;
        input
            .coverage
            .push(gpu_coverage(true, currently_degraded, 2));
        let (attention, _) = derive_attention_and_freshness(&input);
        assert_eq!(attention.level, AttentionLevel::Completed);
        assert_eq!(attention.headline, "COMPLETED cleanly");
        assert_eq!(attention.reasons.len(), 1);
        assert_eq!(attention.reasons[0].kind, "coverage_interrupted_earlier");
        assert_eq!(
            attention.reasons[0].summary,
            "gpu telemetry was interrupted earlier (2/2 nodes reporting)"
        );
    }
}

#[test]
fn running_job_with_recovered_coverage_stays_ok_with_an_informational_reason() {
    let mut input = base_input();
    input.coverage.push(gpu_coverage(true, false, 2));
    let (attention, _) = derive_attention_and_freshness(&input);
    assert_eq!(attention.level, AttentionLevel::Ok);
    assert_eq!(attention.headline, "RUNNING (1 service active)");
    assert_eq!(attention.reasons.len(), 1);
    let reason = &attention.reasons[0];
    assert_eq!(reason.kind, "coverage_interrupted_earlier");
    assert_eq!(
        reason.evidence.as_deref(),
        Some("collector=gpu,observed_nodes=2,expected_nodes=2,coverage_ratio=1.000")
    );
    assert_eq!(
        reason.next_command.as_deref(),
        Some("hpc-compose stats --job-id 12345")
    );
    assert_eq!(
        reason.authorization_tier.as_deref(),
        Some("automatic-read-only")
    );

    let mut starting = base_input();
    starting.services[0].status = "starting";
    starting.coverage.push(gpu_coverage(true, false, 2));
    let (attention, _) = derive_attention_and_freshness(&starting);
    assert_eq!(attention.level, AttentionLevel::Running);
    assert_eq!(attention.headline, "RUNNING (starting services)");
}

#[test]
fn running_job_with_incomplete_latest_coverage_is_degraded() {
    let mut input = base_input();
    input.coverage.push(gpu_coverage(true, true, 1));
    let (attention, _) = derive_attention_and_freshness(&input);
    assert_eq!(attention.level, AttentionLevel::Degraded);
    assert_eq!(
        attention.headline,
        "gpu telemetry degraded (1/2 nodes reporting)"
    );
    assert_eq!(attention.reasons.len(), 1);
    assert_eq!(attention.reasons[0].kind, "coverage_degraded");
    assert_eq!(
        attention.reasons[0].evidence.as_deref(),
        Some("collector=gpu,observed_nodes=1,expected_nodes=2,coverage_ratio=0.500")
    );
}

#[test]
fn informational_coverage_reason_is_listed_last_and_never_the_headline() {
    let mut input = base_input();
    input.coverage.push(gpu_coverage(true, false, 2));
    input.watchdog = Some(AttentionWatchdogInput {
        status: "warning",
        reason: Some("GPU utilization below threshold"),
    });
    let (attention, _) = derive_attention_and_freshness(&input);
    assert_eq!(attention.level, AttentionLevel::Degraded);
    assert_eq!(attention.headline, "GPU utilization below threshold");
    let kinds = attention
        .reasons
        .iter()
        .map(|r| r.kind.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        vec!["watchdog_warning", "coverage_interrupted_earlier"]
    );
}

#[test]
fn degraded_coverage_and_watchdog_set_degraded_without_failed() {
    let mut input = base_input();
    input.coverage.push(AttentionCoverageInput {
        collector: "gpu",
        degraded: true,
        currently_degraded: true,
        expected_nodes: 2,
        observed_nodes: 1,
        coverage_ratio: 0.5,
    });
    input.watchdog = Some(AttentionWatchdogInput {
        status: "warning",
        reason: Some("GPU utilization below threshold"),
    });
    let (attention, _) = derive_attention_and_freshness(&input);
    assert_eq!(attention.level, AttentionLevel::Degraded);
    assert_eq!(attention.reasons.len(), 2);
}

#[test]
fn terminal_failure_preserves_diagnosis() {
    let mut input = base_input();
    input.scheduler_state = "FAILED";
    input.scheduler_terminal = true;
    input.scheduler_failed = true;
    input.first_failure = Some(AttentionFirstFailure {
        service: "server".into(),
        exit_code: Some(1),
        at_unix: Some(1_700_000_150),
        node: Some("node01".into()),
        rank: Some("0".into()),
    });
    input.services = vec![
        AttentionServiceInput {
            name: "client",
            status: "failed",
            readiness_configured: false,
            last_exit_code: Some(137),
            assertion_failed: false,
            first_failure_exit_code: Some(137),
            backoff_until_unix: None,
        },
        AttentionServiceInput {
            name: "server",
            status: "failed",
            readiness_configured: true,
            last_exit_code: Some(1),
            assertion_failed: false,
            first_failure_exit_code: Some(1),
            backoff_until_unix: None,
        },
    ];
    let (attention, freshness) = derive_attention_and_freshness(&input);
    assert_eq!(attention.level, AttentionLevel::Failed);
    assert_eq!(freshness.state, FreshnessLevel::Live);
    let ff = attention.first_failure.expect("first failure");
    assert_eq!(ff.service, "server");
    assert_eq!(ff.exit_code, Some(1));
    assert_eq!(ff.node.as_deref(), Some("node01"));
}

#[test]
fn walltime_imminent_requires_running_state_and_priority_headline_beats_restarting() {
    // RUNNING variants normalized by JobState::parse trigger walltime_imminent.
    for state in ["RUNNING", "running", "RUNNING+", "RUNNING by 0"] {
        let mut input = base_input();
        input.scheduler_state = state;
        input.scheduler_terminal = false;
        input.observed_at_unix = 1_700_003_500; // >97% elapsed
        let (attention, _) = derive_attention_and_freshness(&input);
        assert!(
            attention
                .reasons
                .iter()
                .any(|r| r.kind == "walltime_imminent"),
            "{state:?} should emit walltime_imminent"
        );
        assert_eq!(attention.level, AttentionLevel::ActionRequired);
    }

    // PENDING variants normalized by JobState::parse trigger queue_blocked and pending headline.
    for state in ["PENDING", "pending", "PENDING+"] {
        let mut held = base_input();
        held.scheduler_state = state;
        held.scheduler_terminal = false;
        held.queue_reason = Some("JobHeldUser");
        held.services.clear();
        let (held_att, _) = derive_attention_and_freshness(&held);
        assert_eq!(held_att.level, AttentionLevel::Degraded);
        assert!(held_att.reasons.iter().any(|r| r.kind == "queue_blocked"));

        let mut waiting = base_input();
        waiting.scheduler_state = state;
        waiting.scheduler_terminal = false;
        waiting.queue_reason = Some("Priority");
        waiting.services.clear();
        let (wait_att, _) = derive_attention_and_freshness(&waiting);
        assert_eq!(wait_att.level, AttentionLevel::Running);
        assert_eq!(wait_att.headline, "PENDING (Priority)");
    }

    // Non-RUNNING states (COMPLETING, PENDING, WAITING_FOR_SCHEDULER) must NOT trigger walltime_imminent.
    for state in [
        "COMPLETING",
        "PENDING",
        "CONFIGURING",
        "WAITING_FOR_SCHEDULER",
    ] {
        let mut input = base_input();
        input.scheduler_state = state;
        input.scheduler_terminal = false;
        input.observed_at_unix = 1_700_003_500; // >97% elapsed
        let (attention, _) = derive_attention_and_freshness(&input);
        assert!(
            !attention
                .reasons
                .iter()
                .any(|r| r.kind == "walltime_imminent"),
            "{state} must not emit walltime_imminent"
        );
        assert_ne!(attention.level, AttentionLevel::ActionRequired);
    }

    // Prelaunch cancellation/failure projecting status="failed" with no recorded service failure
    // evidence must NOT fabricate an alphabetically first failing service.
    let mut prelaunch = base_input();
    prelaunch.scheduler_state = "CANCELLED";
    prelaunch.scheduler_terminal = true;
    prelaunch.scheduler_failed = true;
    prelaunch.services = vec![
        AttentionServiceInput {
            name: "alpha",
            status: "failed",
            readiness_configured: false,
            last_exit_code: None,
            assertion_failed: false,
            first_failure_exit_code: None,
            backoff_until_unix: None,
        },
        AttentionServiceInput {
            name: "zeta",
            status: "failed",
            readiness_configured: false,
            last_exit_code: None,
            assertion_failed: false,
            first_failure_exit_code: None,
            backoff_until_unix: None,
        },
    ];
    let (pre_att, _) = derive_attention_and_freshness(&prelaunch);
    assert_eq!(pre_att.first_failure, None);

    // Highest-priority reason drives headline: walltime_imminent and scheduler_failed beat restarting.
    let mut restart_plus_wall = base_input();
    restart_plus_wall.observed_at_unix = 1_700_003_300;
    restart_plus_wall.services[0].status = "restarting";
    restart_plus_wall.services[0].backoff_until_unix = Some(1_700_003_330);
    let (rw_att, _) = derive_attention_and_freshness(&restart_plus_wall);
    assert_eq!(rw_att.level, AttentionLevel::ActionRequired);
    assert_eq!(rw_att.reasons[0].kind, "walltime_imminent");
    assert!(rw_att.headline.contains("walltime"));

    let mut restart_plus_sched = base_input();
    restart_plus_sched.scheduler_state = "TIMEOUT";
    restart_plus_sched.scheduler_terminal = true;
    restart_plus_sched.scheduler_failed = true;
    restart_plus_sched.services[0].status = "restarting";
    let (rs_att, _) = derive_attention_and_freshness(&restart_plus_sched);
    assert_eq!(rs_att.level, AttentionLevel::Failed);
    assert_eq!(rs_att.reasons[0].kind, "scheduler_failed");
    assert!(rs_att.headline.contains("TIMEOUT"));
}
