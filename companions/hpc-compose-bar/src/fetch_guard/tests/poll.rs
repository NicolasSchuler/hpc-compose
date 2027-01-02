use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::config::{BarConfig, KeepalivePolicy, ProjectsRegistry, TrackedProject};
use crate::fs_lock::{StateLock, now_unix};
use crate::keys::JobCardKey;
use crate::snapshot::{
    BarSnapshot, Freshness, JobCardSnapshot, ProjectPollState, SeenState, VisualAttention,
    load_seen_state, read_snapshot, save_seen_state,
};

use super::super::parse::{PolledJobCard, ProjectMatchRank};
use super::super::poll::{
    PollBudget, carry_forward_jobs, deduplicate_job_cards, poll_all_projects_with_lock_and_budget,
    push_session_row,
};
use super::super::*;
use super::{local_project, project_of, session_row};

#[test]
fn carried_forward_jobs_keep_their_last_findings() {
    let previous = crate::snapshot::demo_snapshot(1_000);
    let mut out = Vec::new();
    carry_forward_jobs(
        Some(&previous),
        &project_of(&previous, "finetune"),
        Freshness::AuthRequired,
        &SeenState::default(),
        1_030,
        &mut out,
    );
    assert_eq!(out.len(), 1);
    assert!(out[0].carried_forward);
    assert_eq!(out[0].card.freshness, Freshness::AuthRequired);
    let before = previous
        .jobs
        .iter()
        .find(|j| j.job_id == out[0].card.job_id)
        .unwrap();
    assert_eq!(out[0].card.telemetry, before.telemetry);
    assert_eq!(out[0].card.services, before.services);
    assert_eq!(out[0].card.attention, before.attention);
    assert_eq!(
        crate::snapshot::leading_insight(&out[0].card).map(|f| f.id.as_str()),
        Some("periodic_dips")
    );
}

#[test]
fn skipped_projects_carry_forward_previous_jobs_as_hollow() {
    let previous = crate::snapshot::demo_snapshot(1_000);
    let mut seen = SeenState::default();
    // Bare job_id must NOT mark a cluster-qualified job as seen.
    seen.seen_terminal_jobs.insert("4242137".to_string());
    let mut out = Vec::new();
    carry_forward_jobs(
        Some(&previous),
        &project_of(&previous, "vllm-eval"),
        Freshness::AuthRequired,
        &seen,
        1_030,
        &mut out,
    );
    assert!(
        !out[0].card.seen,
        "bare job ID must not match cluster-qualified job"
    );

    // Cluster-qualified ack marks only the matching cluster's job seen, and
    // a terminal job never carries snoozed_until_unix even if snoozed earlier.
    let key = JobCardKey::new(
        Some("haicore"),
        Some("researcher@haicore.example"),
        "4242137",
    );
    seen.mark_job_seen(key);
    seen.set_job_snooze(key, 9_999);
    out.clear();
    carry_forward_jobs(
        Some(&previous),
        &project_of(&previous, "vllm-eval"),
        Freshness::AuthRequired,
        &seen,
        1_030,
        &mut out,
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].card.freshness, Freshness::AuthRequired);
    assert!(out[0].card.seen);
    assert_eq!(out[0].card.attention, VisualAttention::None);
    assert_eq!(
        out[0].card.snoozed_until_unix, None,
        "terminal carried-forward job must not carry snoozed_until_unix"
    );
    assert_eq!(
        out[0].card.observed_at_unix,
        Some(1_000),
        "a carried-forward job keeps the time it was last observed"
    );
    let vllm_eval = project_of(&previous, "vllm-eval");
    carry_forward_jobs(None, &vllm_eval, Freshness::Stale, &seen, 1_030, &mut out);
    assert_eq!(out.len(), 1);
}

#[test]
fn projects_on_one_cluster_share_a_single_session_row_with_the_worst_state() {
    let mut sessions = Vec::new();
    push_session_row(
        &mut sessions,
        session_row("login1", Freshness::Live, Some(900), None, false),
    );
    push_session_row(
        &mut sessions,
        session_row("login1", Freshness::Stale, Some(600), Some("paused"), true),
    );
    push_session_row(
        &mut sessions,
        session_row("login1", Freshness::Live, Some(700), None, false),
    );
    push_session_row(
        &mut sessions,
        session_row("login2", Freshness::Live, None, None, false),
    );
    assert_eq!(sessions.len(), 2, "one row per profile and login host");
    let merged = &sessions[0];
    assert_eq!(merged.freshness, Freshness::Stale, "worst freshness wins");
    assert_eq!(merged.note.as_deref(), Some("paused"));
    assert_eq!(merged.deadline_unix, Some(600), "earliest deadline");
    assert_eq!(merged.deadline_basis.as_deref(), Some("basis-600"));
    assert!(merged.notify_email_configured, "mail counts from either");
    assert_eq!(sessions[1].login_host, "login2");

    push_session_row(
        &mut sessions,
        session_row(
            "login2",
            Freshness::AuthRequired,
            None,
            Some("absent"),
            false,
        ),
    );
    assert_eq!(sessions[1].freshness, Freshness::AuthRequired);
    assert_eq!(sessions[1].note.as_deref(), Some("absent"));
    assert_eq!(sessions[1].deadline_unix, None);
}

#[test]
fn projects_sharing_a_cluster_check_its_ssh_master_once_and_alert_on_sign_in_changes() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let calls_log = tmp.path().join("ssh-calls.log");
    let exit_file = tmp.path().join("ssh-exit");
    let fake_ssh = tmp.path().join("ssh");
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\nexit \"$(cat '{}')\"\n",
            calls_log.display(),
            exit_file.display()
        ),
    )
    .unwrap();
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(&fake_bin, "#!/bin/sh\ncat payload.json\n").unwrap();
    for script in [&fake_ssh, &fake_bin] {
        fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        ..BarConfig::default()
    };
    let remote_project = |alias: &str, job: serde_json::Value, email: bool| {
        let root = tmp.path().join(alias);
        fs::create_dir_all(&root).unwrap();
        let payload = serde_json::json!({ "schema_version": 1, "jobs": [job] });
        fs::write(root.join("payload.json"), payload.to_string()).unwrap();
        TrackedProject {
            alias: alias.to_string(),
            project_root: root,
            compose_file: None,
            profile: Some("haicore".to_string()),
            remote: Some("login.haicore.example".to_string()),
            notify_email_configured: email,
        }
    };
    let registry = ProjectsRegistry {
        projects: vec![
            remote_project(
                "trainer",
                serde_json::json!({
                    "job_id": "601", "scheduler_state": "RUNNING",
                    "scheduler_terminal": false,
                    "attention": { "level": "running", "headline": "training" }
                }),
                false,
            ),
            remote_project(
                "evaluator",
                serde_json::json!({
                    "job_id": "602", "scheduler_state": "COMPLETED",
                    "scheduler_terminal": true,
                    "attention": { "level": "completed", "headline": "done" }
                }),
                true,
            ),
        ],
    };
    let ssh_calls = || {
        fs::read_to_string(&calls_log)
            .unwrap_or_default()
            .lines()
            .count()
    };
    let poll = |ssh_exit: &str| {
        fs::write(&exit_file, ssh_exit).unwrap();
        poll_all_projects(&config, &registry, &state_dir, false).unwrap()
    };

    let signed_out = poll("255");
    assert_eq!(ssh_calls(), 1, "one ssh -O check per cluster per poll");
    assert_eq!(signed_out.snapshot.sessions.len(), 1);
    let session = &signed_out.snapshot.sessions[0];
    assert_eq!(session.freshness, Freshness::AuthRequired);
    assert!(session.notify_email_configured);
    assert_eq!(signed_out.snapshot.counts.auth_required_clusters, 1);
    assert!(
        signed_out.new_session_transitions.is_empty(),
        "the first poll is a baseline"
    );

    let signed_in = poll("0");
    assert_eq!(ssh_calls(), 2);
    assert_eq!(signed_in.snapshot.sessions.len(), 1);
    assert_eq!(signed_in.snapshot.sessions[0].freshness, Freshness::Live);
    assert_eq!(signed_in.snapshot.jobs.len(), 2);
    assert!(
        signed_in
            .snapshot
            .jobs
            .iter()
            .all(|j| j.observed_at_unix == Some(signed_in.snapshot.generated_at_unix))
    );
    assert_eq!(signed_in.new_session_transitions.len(), 1);
    let reconnected = &signed_in.new_session_transitions[0];
    assert_eq!(
        reconnected.kind,
        crate::snapshot::SessionTransitionKind::Reconnected
    );
    assert_eq!(reconnected.summary, "signed in · updates resumed");

    let expired = poll("255");
    assert_eq!(ssh_calls(), 3);
    assert_eq!(expired.snapshot.counts.auth_required_clusters, 1);
    assert_eq!(expired.new_session_transitions.len(), 1);
    let sign_in = &expired.new_session_transitions[0];
    assert_eq!(
        sign_in.kind,
        crate::snapshot::SessionTransitionKind::SignInRequired
    );
    assert_eq!(
        (sign_in.profile.as_str(), sign_in.login_host.as_str()),
        ("haicore", "login.haicore.example")
    );
    // The running job is the trainer's, whose project has no Slurm mail;
    // the evaluator's mail does not cover it.
    assert_eq!(sign_in.summary, "sign-in needed · 1 job not updating");
    assert_eq!(sign_in.affected_jobs, 1, "only the running job is stuck");
    assert_eq!(
        expired.snapshot.session_transitions,
        vec![sign_in.clone()],
        "the sign-in alert supersedes the earlier reconnect"
    );
    assert_eq!(expired.snapshot.jobs.len(), 2, "jobs are carried forward");
    assert_eq!(read_snapshot(&state_dir).unwrap(), expired.snapshot);
}

#[test]
fn poll_detects_new_failure_after_baseline_and_carries_it_forward() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let project_root = tmp.path().join("project");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&project_root).unwrap();
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(&fake_bin, "#!/bin/sh\ncat payload.json\n").unwrap();
    fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ..BarConfig::default()
    };
    let registry = ProjectsRegistry {
        projects: vec![local_project(&project_root)],
    };
    let write_payload = |level: &str, state: &str, terminal: bool| {
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "501",
                "scheduler_state": state,
                "scheduler_terminal": terminal,
                "attention": { "level": level, "headline": format!("job {level}") },
                "freshness": { "state": "live" }
            }]
        });
        fs::write(project_root.join("payload.json"), payload.to_string()).unwrap();
    };

    write_payload("running", "RUNNING", false);
    let first = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert!(first.new_transitions.is_empty(), "first poll is a baseline");

    write_payload("failed", "FAILED", true);
    let second = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(second.new_transitions.len(), 1);
    assert_eq!(
        second.new_transitions[0].kind,
        crate::snapshot::TransitionKind::Failed
    );

    let third = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert!(third.new_transitions.is_empty(), "no repeat alert");
    assert_eq!(
        third.snapshot.transitions.len(),
        1,
        "carried for late readers"
    );
    assert_eq!(read_snapshot(&state_dir).unwrap(), third.snapshot);
}

#[test]
fn paused_cluster_without_running_jobs_does_not_delay_a_fleet_whose_running_job_is_local() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    // The SSH master is alive; the cluster is paused by the keepalive
    // policy alone.
    let fake_ssh = tmp.path().join("ssh");
    fs::write(&fake_ssh, "#!/bin/sh\nexit 0\n").unwrap();
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(&fake_bin, "#!/bin/sh\ncat payload.json\n").unwrap();
    for script in [&fake_ssh, &fake_bin] {
        fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        keepalive_policy: KeepalivePolicy::Manual,
        ..BarConfig::default()
    };
    // Two projects of one profile: one runs on this machine, the other
    // on the cluster.
    let project = |alias: &str, remote: Option<&str>, job: serde_json::Value| {
        let root = tmp.path().join(alias);
        fs::create_dir_all(&root).unwrap();
        let payload = serde_json::json!({ "schema_version": 1, "jobs": [job] });
        fs::write(root.join("payload.json"), payload.to_string()).unwrap();
        TrackedProject {
            alias: alias.to_string(),
            project_root: root,
            compose_file: None,
            profile: Some("haicore".to_string()),
            remote: remote.map(str::to_string),
            notify_email_configured: false,
        }
    };
    let registry = ProjectsRegistry {
        projects: vec![
            project(
                "notebook",
                None,
                serde_json::json!({
                    "job_id": "701", "scheduler_state": "RUNNING",
                    "scheduler_terminal": false,
                    "attention": { "level": "running", "headline": "training" }
                }),
            ),
            project(
                "evaluator",
                Some("login.haicore.example"),
                serde_json::json!({
                    "job_id": "702", "scheduler_state": "COMPLETED",
                    "scheduler_terminal": true,
                    "attention": { "level": "completed", "headline": "done" }
                }),
            ),
        ],
    };

    // A manual poll reaches the cluster and learns its finished job.
    let manual = poll_all_projects(&config, &registry, &state_dir, true).unwrap();
    assert_eq!(manual.snapshot.jobs.len(), 2);
    assert_eq!(manual.snapshot.fleet_freshness, Freshness::Live);

    // The automatic poll leaves the cluster alone. Its only job is
    // finished, and the one running job is local and observed live, so
    // the fleet is live although the cluster's session is paused.
    let automatic = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(automatic.snapshot.sessions.len(), 1);
    assert_eq!(automatic.snapshot.sessions[0].freshness, Freshness::Stale);
    let running: Vec<&JobCardSnapshot> = automatic
        .snapshot
        .jobs
        .iter()
        .filter(|job| !job.terminal)
        .collect();
    assert_eq!(running.len(), 1);
    assert_eq!(
        (running[0].job_id.as_str(), running[0].freshness),
        ("701", Freshness::Live)
    );
    assert_eq!(automatic.snapshot.fleet_freshness, Freshness::Live);
}

#[test]
fn poll_forwards_remote_equals_and_compose_file_isolates_errors_and_dedups_profileless_sessions() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let fake_ssh = tmp.path().join("ssh");
    fs::write(&fake_ssh, "#!/bin/sh\nexit 0\n").unwrap();
    let args_log = tmp.path().join("compose.args");
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(
        &fake_bin,
        format!(
            "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done >> '{}'\nif [ -f fail ]; then echo 'boom\x1b[31m' >&2; exit 2; fi\ncat payload.json\n",
            args_log.display()
        ),
    )
    .unwrap();
    for script in [&fake_ssh, &fake_bin] {
        fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let mk_proj = |alias: &str, fail: bool, compose_file: Option<&str>, job_id: &str| {
        let root = tmp.path().join(alias);
        fs::create_dir_all(&root).unwrap();
        if fail {
            fs::write(root.join("fail"), "1").unwrap();
        }
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": job_id,
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": { "level": "ok", "headline": "ok" },
                "freshness": { "state": "live" }
            }]
        });
        fs::write(root.join("payload.json"), payload.to_string()).unwrap();
        TrackedProject {
            alias: alias.to_string(),
            project_root: root,
            compose_file: compose_file.map(str::to_string),
            profile: None,
            remote: Some("u@shared.example".to_string()),
            notify_email_configured: false,
        }
    };
    let registry = ProjectsRegistry {
        projects: vec![
            mk_proj("broken", true, Some("broken.yaml"), "101"),
            mk_proj("alpha", false, Some("custom.yaml"), "102"),
            mk_proj("beta", false, None, "103"),
        ],
    };
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        ..BarConfig::default()
    };

    let res = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    // Error in `broken` did NOT stop `alpha` and `beta` from succeeding.
    let ids: Vec<&str> = res
        .snapshot
        .jobs
        .iter()
        .map(|j| j.job_id.as_str())
        .collect();
    assert_eq!(ids, vec!["102", "103"]);
    // All three profile-less projects share one login_host -> ONE deduplicated session row.
    assert_eq!(res.snapshot.sessions.len(), 1);
    assert_eq!(res.snapshot.sessions[0].settings_profile, None);
    assert_eq!(res.snapshot.sessions[0].login_host, "u@shared.example");
    assert_eq!(res.snapshot.sessions[0].freshness, Freshness::Offline);
    let note = res.snapshot.sessions[0].note.as_deref().unwrap();
    assert!(!note.contains('\x1b'), "error note sanitized: {note:?}");

    // `--remote=<host>` passed as ONE arg and `-f custom.yaml` forwarded.
    let argv: Vec<String> = fs::read_to_string(&args_log)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    assert!(
        argv.contains(&"--remote=u@shared.example".to_string()),
        "{argv:?}"
    );
    assert!(
        !argv.contains(&"--remote".to_string()),
        "must not split --remote: {argv:?}"
    );
    assert!(
        argv.windows(2).any(|w| w == ["-f", "custom.yaml"]),
        "{argv:?}"
    );
}

/// One repository tracked on two clusters under the same alias: each
/// cluster's job stays one card through failed fetches, a sign-in gap,
/// and a keepalive pause, and a failure on one cluster is still alerted.
#[test]
fn same_alias_on_two_hosts_keeps_one_card_per_job_through_failed_fetches_sign_in_gaps_and_pauses() {
    use crate::snapshot::{MonitoringState, TransitionKind};
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let root = tmp.path().join("train");
    fs::create_dir_all(&root).unwrap();
    let signed_out_b = tmp.path().join("signed-out-b");
    let fail = tmp.path().join("fail");
    let fake_ssh = tmp.path().join("ssh");
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *b.example*) [ -f '{}' ] && exit 255;; esac; done\nexit 0\n",
            signed_out_b.display()
        ),
    )
    .unwrap();
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(
        &fake_bin,
        format!(
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in --remote=*) host=\"${{a#--remote=}}\";; esac; done\nif [ -f '{}' ]; then echo 'connection reset' >&2; exit 2; fi\ncat \"payload-$host.json\"\n",
            fail.display()
        ),
    )
    .unwrap();
    for script in [&fake_ssh, &fake_bin] {
        fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    // The same job ID on both clusters: two different jobs.
    let write_payload = |host: &str, state: &str, terminal: bool, level: &str| {
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "501",
                "scheduler_state": state,
                "scheduler_terminal": terminal,
                "attention": { "level": level, "headline": format!("trainer {level}") },
                "freshness": { "state": "live" }
            }]
        });
        fs::write(
            root.join(format!("payload-{host}.json")),
            payload.to_string(),
        )
        .unwrap();
    };
    write_payload("u@a.example", "RUNNING", false, "running");
    write_payload("u@b.example", "RUNNING", false, "running");
    let tracked = |remote: &str| TrackedProject {
        alias: "train".to_string(),
        project_root: root.clone(),
        compose_file: None,
        profile: Some("gpu".to_string()),
        remote: Some(remote.to_string()),
        notify_email_configured: false,
    };
    let registry = ProjectsRegistry {
        projects: vec![tracked("u@a.example"), tracked("u@b.example")],
    };
    assert_eq!(
        registry.duplicate_aliases(),
        BTreeSet::from(["train".to_string()])
    );
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        ..BarConfig::default()
    };
    let paused = BarConfig {
        keepalive_policy: KeepalivePolicy::Manual,
        ..config.clone()
    };
    let cards = |snap: &BarSnapshot| -> Vec<(String, Freshness)> {
        snap.jobs
            .iter()
            .map(|j| {
                (
                    format!("{}/{}", j.remote.as_deref().unwrap(), j.job_id),
                    j.freshness,
                )
            })
            .collect()
    };

    let live = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(live.snapshot.jobs.len(), 2, "{:?}", cards(&live.snapshot));
    let running = |snap: &BarSnapshot| snap.jobs.iter().filter(|j| !j.terminal).count();
    assert_eq!(running(&live.snapshot), 2);
    assert!(live.snapshot.projects.iter().all(|p| p.duplicate_alias));

    // Three failed fetches in a row: both projects carry their own card.
    fs::write(&fail, "1").unwrap();
    for _ in 0..3 {
        let failed = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        assert_eq!(
            cards(&failed.snapshot),
            [
                ("u@a.example/501".to_string(), Freshness::Stale),
                ("u@b.example/501".to_string(), Freshness::Stale),
            ]
        );
        assert_eq!(running(&failed.snapshot), 2);
        assert_eq!(
            failed.snapshot.monitoring_state,
            Some(MonitoringState::Unreachable)
        );
    }

    // Cluster B needs a new sign-in while A still fails.
    fs::write(&signed_out_b, "1").unwrap();
    let gap = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(
        cards(&gap.snapshot),
        [
            ("u@a.example/501".to_string(), Freshness::Stale),
            ("u@b.example/501".to_string(), Freshness::AuthRequired),
        ]
    );

    // A keepalive pause on A (B still signed out) keeps both.
    fs::remove_file(&fail).unwrap();
    let pause = poll_all_projects(&paused, &registry, &state_dir, false).unwrap();
    assert_eq!(pause.snapshot.jobs.len(), 2, "{:?}", cards(&pause.snapshot));
    let a_status = &pause.snapshot.projects[0];
    assert_eq!(a_status.state, ProjectPollState::Paused);
    assert!(!a_status.automatic_polling);
    assert_eq!(
        pause.snapshot.projects[1].state,
        ProjectPollState::AuthRequired
    );

    // A answers again: its job ran out of memory. B stays as it was.
    write_payload("u@a.example", "OUT_OF_MEMORY", true, "failed");
    let back = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(
        cards(&back.snapshot),
        [
            ("u@a.example/501".to_string(), Freshness::Live),
            ("u@b.example/501".to_string(), Freshness::AuthRequired),
        ]
    );
    assert_eq!(running(&back.snapshot), 1);
    assert_eq!(back.new_transitions.len(), 1, "{:?}", back.new_transitions);
    assert_eq!(back.new_transitions[0].kind, TransitionKind::Failed);
    assert_eq!(
        back.new_transitions[0].remote.as_deref(),
        Some("u@a.example")
    );
    assert_eq!(
        back.snapshot.monitoring_state,
        Some(MonitoringState::Partial)
    );
    assert_eq!(
        back.snapshot.projects[1].state,
        ProjectPollState::AuthRequired
    );
    assert_eq!(read_snapshot(&state_dir).unwrap(), back.snapshot);
}

/// Two benchmark Compose files in one repository: `jobs list` reports
/// every job of the repository to both projects. Each job is listed once,
/// under the project of its own Compose file; a job neither file owns is
/// marked ambiguous and offers no job-changing action; a job submitted
/// from outside the repository is not listed.
#[test]
fn two_compose_files_in_one_repository_list_each_job_once_under_its_own_project() {
    use crate::snapshot::JOB_CHANGING_ACTIONS;
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("sub")).unwrap();
    let elsewhere = tmp.path().join("elsewhere");
    let entry = |id: &str, file: &Path, submit_dir: &Path| {
        serde_json::json!({
            "job_id": id,
            "scheduler_state": "RUNNING",
            "scheduler_terminal": false,
            "attention": { "level": "running", "headline": "running" },
            "freshness": { "state": "live" },
            "compose_file": file.display().to_string(),
            "submit_dir": submit_dir.display().to_string(),
        })
    };
    let payload = serde_json::json!({
        "schema_version": 1,
        "jobs": [
            entry("601", &repo.join("benchmark-a.yaml"), &repo),
            entry("602", &repo.join("benchmark-b.yaml"), &repo),
            entry("603", &repo.join("sub/other.yaml"), &repo.join("sub")),
            entry("604", &elsewhere.join("compose.yaml"), &elsewhere),
        ]
    });
    let payload_path = tmp.path().join("payload.json");
    fs::write(&payload_path, payload.to_string()).unwrap();
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(
        &fake_bin,
        format!("#!/bin/sh\ncat '{}'\n", payload_path.display()),
    )
    .unwrap();
    fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
    let project = |alias: &str, file: &str| TrackedProject {
        alias: alias.to_string(),
        project_root: repo.clone(),
        compose_file: Some(file.to_string()),
        profile: None,
        remote: None,
        notify_email_configured: false,
    };
    let registry = ProjectsRegistry {
        projects: vec![
            project("bench-a", "benchmark-a.yaml"),
            project("bench-b", "benchmark-b.yaml"),
        ],
    };
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ..BarConfig::default()
    };

    for _ in 0..2 {
        let res = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
        let listed: Vec<(&str, &str, bool)> = res
            .snapshot
            .jobs
            .iter()
            .map(|j| {
                (
                    j.job_id.as_str(),
                    j.project_alias.as_str(),
                    j.target_ambiguous,
                )
            })
            .collect();
        assert_eq!(
            listed,
            [
                ("601", "bench-a", false),
                ("602", "bench-b", false),
                ("603", "bench-a", true),
            ]
        );
        let actions = |id: &str| {
            res.snapshot
                .jobs
                .iter()
                .find(|j| j.job_id == id)
                .unwrap()
                .actions
                .clone()
        };
        assert!(actions("601").contains(&"restart".to_string()));
        assert!(actions("602").contains(&"cancel-graceful".to_string()));
        let ambiguous = actions("603");
        assert!(ambiguous.contains(&"watch".to_string()), "{ambiguous:?}");
        assert!(
            !ambiguous
                .iter()
                .any(|a| JOB_CHANGING_ACTIONS.contains(&a.as_str())),
            "{ambiguous:?}"
        );
        assert_eq!(
            res.snapshot.jobs[1].project_compose_file.as_deref(),
            Some("benchmark-b.yaml")
        );
    }
}

/// The bar tells apart: no project tracked, a first poll that failed,
/// output it cannot read, a configuration it refuses, a connected fleet
/// with nothing running, and one with a running job.
#[test]
fn monitoring_states_tell_no_projects_first_failure_idle_and_unreadable_apart() {
    use crate::snapshot::MonitoringState;
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let root = tmp.path().join("project");
    fs::create_dir_all(&root).unwrap();
    let mode = tmp.path().join("mode");
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(
        &fake_bin,
        format!(
            "#!/bin/sh\ncase \"$(cat '{}')\" in\nfail) echo 'no such file' >&2; exit 2;;\ngarbage) echo 'not json';;\n*) cat payload.json;;\nesac\n",
            mode.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ..BarConfig::default()
    };
    let write_payload = |state: &str, terminal: bool| {
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "701",
                "scheduler_state": state,
                "scheduler_terminal": terminal,
                "attention": { "level": "running", "headline": "job" },
                "freshness": { "state": "live" }
            }]
        });
        fs::write(root.join("payload.json"), payload.to_string()).unwrap();
    };
    let registry = ProjectsRegistry {
        projects: vec![local_project(&root)],
    };
    let poll = |registry: &ProjectsRegistry, mode_text: &str| {
        fs::write(&mode, mode_text).unwrap();
        poll_all_projects(&config, registry, &state_dir, false)
            .unwrap()
            .snapshot
    };

    let none = poll(&ProjectsRegistry::default(), "ok");
    assert_eq!(none.monitoring_state, Some(MonitoringState::NoProjects));

    let first = poll(&registry, "fail");
    assert_eq!(first.monitoring_state, Some(MonitoringState::Unreachable));
    assert_eq!(first.fleet_freshness, Freshness::Offline);
    assert_eq!(first.last_success_unix, None);
    assert_eq!(first.projects[0].state, ProjectPollState::Unreachable);
    assert!(
        first.projects[0]
            .note
            .as_deref()
            .unwrap()
            .contains("no such file")
    );

    let unreadable = poll(&registry, "garbage");
    assert_eq!(
        unreadable.monitoring_state,
        Some(MonitoringState::Unreadable)
    );

    write_payload("COMPLETED", true);
    let idle = poll(&registry, "ok");
    assert_eq!(idle.monitoring_state, Some(MonitoringState::ConnectedIdle));
    assert_eq!(idle.fleet_freshness, Freshness::Live);
    let polled_at = idle.last_success_unix.expect("a poll succeeded");
    assert_eq!(idle.projects[0].last_success_unix, Some(polled_at));

    write_payload("RUNNING", false);
    let active = poll(&registry, "ok");
    assert_eq!(active.monitoring_state, Some(MonitoringState::Active));

    // A later failure keeps the time of the last success.
    let failed = poll(&registry, "fail");
    assert_eq!(failed.monitoring_state, Some(MonitoringState::Unreachable));
    assert_eq!(failed.fleet_freshness, Freshness::Stale);
    assert!(failed.projects[0].last_success_unix.is_some());

    let misconfigured = ProjectsRegistry {
        projects: vec![TrackedProject {
            profile: Some("gpu;rm".to_string()),
            remote: Some("u@login.example".to_string()),
            ..local_project(&root)
        }],
    };
    let refused = poll(&misconfigured, "ok");
    assert_eq!(
        refused.monitoring_state,
        Some(MonitoringState::Misconfigured)
    );
    assert!(refused.sessions.is_empty(), "nothing was contacted");
}

#[test]
fn while_jobs_active_pauses_when_idle_and_cap_hours_resets_after_mux_expiry() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let ssh_exit = tmp.path().join("ssh-exit");
    let fake_ssh = tmp.path().join("ssh");
    fs::write(
        &fake_ssh,
        format!("#!/bin/sh\nexit \"$(cat '{}')\"\n", ssh_exit.display()),
    )
    .unwrap();
    let compose_calls = tmp.path().join("compose-calls.log");
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(
        &fake_bin,
        format!(
            "#!/bin/sh\nif [ \"$1\" = \"remote\" ]; then exit 2; fi\necho call >> '{}'\ncat payload.json\n",
            compose_calls.display()
        ),
    )
    .unwrap();
    for script in [&fake_ssh, &fake_bin] {
        fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let root = tmp.path().join("proj");
    fs::create_dir_all(&root).unwrap();
    let payload = serde_json::json!({
        "schema_version": 1,
        "jobs": [{
            "job_id": "801",
            "scheduler_state": "COMPLETED",
            "scheduler_terminal": true,
            "attention": { "level": "completed", "headline": "done" },
            "freshness": { "state": "live" }
        }]
    });
    fs::write(root.join("payload.json"), payload.to_string()).unwrap();
    let registry = ProjectsRegistry {
        projects: vec![TrackedProject {
            alias: "proj".to_string(),
            project_root: root.clone(),
            compose_file: None,
            profile: Some("haicore".to_string()),
            remote: Some("u@haicore.example".to_string()),
            notify_email_configured: false,
        }],
    };
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        keepalive_policy: KeepalivePolicy::WhileJobsActive,
        ..BarConfig::default()
    };

    // Poll 1: project not yet baselined -> runs once to establish baseline.
    // Because the job is terminal and the project is now baselined, the
    // next automatic poll will pause under WhileJobsActive.
    fs::write(&ssh_exit, "0").unwrap();
    let first = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(first.snapshot.sessions[0].freshness, Freshness::Live);
    assert!(
        !first.snapshot.projects[0].automatic_polling,
        "WhileJobsActive with only terminal jobs stops automatic polling immediately after baseline"
    );
    assert_eq!(
        fs::read_to_string(&compose_calls).unwrap().lines().count(),
        1
    );

    // Poll 2: project is now baselined with ONLY terminal jobs -> paused!
    let second = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(second.snapshot.sessions[0].freshness, Freshness::Stale);
    assert!(!second.snapshot.projects[0].automatic_polling);
    assert_eq!(
        fs::read_to_string(&compose_calls).unwrap().lines().count(),
        1,
        "WhileJobsActive must not renew ControlPersist when idle"
    );

    // CapHours: seed an old session_opened_seen_unix (10h ago), expire mux,
    // and verify `!mux_live` clears it so signing back in gets a fresh cap.
    let cap_config = BarConfig {
        keepalive_policy: KeepalivePolicy::CapHours { cap_hours: 2 },
        ..config
    };
    let mut seen = load_seen_state(&state_dir);
    seen.session_opened_seen_unix.insert(
        crate::snapshot::session_key("haicore", "u@haicore.example"),
        1_000,
    );
    save_seen_state(&state_dir, &seen).unwrap();
    fs::write(&ssh_exit, "255").unwrap();
    let expired = poll_all_projects(&cap_config, &registry, &state_dir, false).unwrap();
    assert_eq!(
        expired.snapshot.sessions[0].freshness,
        Freshness::AuthRequired
    );
    assert!(
        !load_seen_state(&state_dir)
            .session_opened_seen_unix
            .contains_key(&crate::snapshot::session_key(
                "haicore",
                "u@haicore.example"
            )),
        "!mux_live must clear session_opened_seen_unix"
    );

    // User signs back in -> fresh CapHours window allows polling immediately!
    fs::write(&ssh_exit, "0").unwrap();
    let resigned = poll_all_projects(&cap_config, &registry, &state_dir, false).unwrap();
    assert_eq!(resigned.snapshot.sessions[0].freshness, Freshness::Live);
    assert_eq!(
        fs::read_to_string(&compose_calls).unwrap().lines().count(),
        2
    );
}

#[test]
fn deduplicate_job_cards_is_order_independent_and_never_poisons_higher_rank_owner() {
    let mk_card = |root: &str,
                   compose: Option<&str>,
                   match_rank: ProjectMatchRank,
                   carried_forward: bool,
                   observed_at: u64,
                   target_ambiguous: bool| {
        PolledJobCard {
            card: JobCardSnapshot {
                job_id: "501".to_string(),
                project_alias: root.to_string(),
                project_root: format!("/work/{root}"),
                project_compose_file: compose.map(str::to_string),
                observed_at_unix: Some(observed_at),
                target_ambiguous,
                ..JobCardSnapshot::default()
            },
            match_rank,
            carried_forward,
        }
    };

    // [ROOT, ROOT, FILE] in every permutation must pick FILE with target_ambiguous == false.
    let root_a = mk_card("a", None, ProjectMatchRank::Root, false, 1_000, false);
    let root_b = mk_card("b", None, ProjectMatchRank::Root, false, 1_000, false);
    let file_c = mk_card(
        "c",
        Some("c.yaml"),
        ProjectMatchRank::File,
        false,
        1_000,
        false,
    );
    for order in [
        vec![root_a.clone(), root_b.clone(), file_c.clone()],
        vec![root_a.clone(), file_c.clone(), root_b.clone()],
        vec![file_c.clone(), root_a.clone(), root_b.clone()],
        vec![root_b.clone(), root_a.clone(), file_c.clone()],
    ] {
        let deduped = deduplicate_job_cards(order);
        assert_eq!(deduped.len(), 1);
        assert_eq!(deduped[0].project_alias, "c");
        assert!(
            !deduped[0].target_ambiguous,
            "lower-ranked tie must not poison exact file owner"
        );
    }

    // Equal-rank distinct projects mark the job ambiguous.
    let tied = deduplicate_job_cards(vec![root_a.clone(), root_b.clone()]);
    assert_eq!(tied.len(), 1);
    assert!(tied[0].target_ambiguous);

    // Carried-forward ambiguous + fresh exact owner in both orders: fresh wins cleanly.
    let carried_ambig = mk_card("old", None, ProjectMatchRank::Unverified, true, 900, true);
    for order in [
        vec![carried_ambig.clone(), file_c.clone()],
        vec![file_c.clone(), carried_ambig.clone()],
    ] {
        let deduped = deduplicate_job_cards(order);
        assert_eq!(deduped.len(), 1);
        assert_eq!(deduped[0].project_alias, "c");
        assert!(
            !deduped[0].target_ambiguous,
            "carried-forward ambiguity must not poison fresh exact owner"
        );
    }

    // Among carried-forward cards, strictly newer observation beats older ambiguous one.
    let carried_newer = mk_card("new", None, ProjectMatchRank::Unverified, true, 950, false);
    for order in [
        vec![carried_ambig.clone(), carried_newer.clone()],
        vec![carried_newer.clone(), carried_ambig.clone()],
    ] {
        let deduped = deduplicate_job_cards(order);
        assert_eq!(deduped.len(), 1);
        assert_eq!(deduped[0].project_alias, "new");
        assert!(!deduped[0].target_ambiguous);
    }
}

#[test]
fn automatic_polling_reflects_keepalive_policy_after_polling_and_on_failures() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let fake_ssh = tmp.path().join("ssh");
    fs::write(&fake_ssh, "#!/bin/sh\nexit 0\n").unwrap();
    let fail_flag = tmp.path().join("fail");
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(
        &fake_bin,
        format!(
            "#!/bin/sh\nif [ -f '{}' ]; then echo 'err' >&2; exit 2; fi\ncat payload.json\n",
            fail_flag.display()
        ),
    )
    .unwrap();
    for script in [&fake_ssh, &fake_bin] {
        fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let root = tmp.path().join("proj");
    fs::create_dir_all(&root).unwrap();
    let write_job = |terminal: bool| {
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "901",
                "scheduler_state": if terminal { "COMPLETED" } else { "RUNNING" },
                "scheduler_terminal": terminal,
                "attention": { "level": if terminal { "completed" } else { "running" }, "headline": "job" },
                "freshness": { "state": "live" }
            }]
        });
        fs::write(root.join("payload.json"), payload.to_string()).unwrap();
    };
    let registry = ProjectsRegistry {
        projects: vec![TrackedProject {
            alias: "proj".to_string(),
            project_root: root.clone(),
            compose_file: None,
            profile: Some("haicore".to_string()),
            remote: Some("u@haicore.example".to_string()),
            notify_email_configured: false,
        }],
    };

    // Under Manual policy, even a manual poll (state == Live) or a failure
    // must report automatic_polling == false.
    write_job(false);
    let manual_cfg = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        keepalive_policy: KeepalivePolicy::Manual,
        ..BarConfig::default()
    };
    let manual_live = poll_all_projects(&manual_cfg, &registry, &state_dir, true).unwrap();
    assert_eq!(
        manual_live.snapshot.projects[0].state,
        ProjectPollState::Live
    );
    assert!(!manual_live.snapshot.projects[0].automatic_polling);

    fs::write(&fail_flag, "1").unwrap();
    let manual_fail = poll_all_projects(&manual_cfg, &registry, &state_dir, true).unwrap();
    assert_eq!(
        manual_fail.snapshot.projects[0].state,
        ProjectPollState::Unreachable
    );
    assert!(!manual_fail.snapshot.projects[0].automatic_polling);
    fs::remove_file(&fail_flag).unwrap();

    // Under WhileJobsActive: active job -> automatic_polling == true; once
    // the job turns terminal, automatic_polling immediately flips to false.
    let active_cfg = BarConfig {
        keepalive_policy: KeepalivePolicy::WhileJobsActive,
        ..manual_cfg
    };
    write_job(false);
    let running = poll_all_projects(&active_cfg, &registry, &state_dir, false).unwrap();
    assert!(running.snapshot.projects[0].automatic_polling);

    write_job(true);
    let ended = poll_all_projects(&active_cfg, &registry, &state_dir, false).unwrap();
    assert_eq!(ended.snapshot.projects[0].state, ProjectPollState::Live);
    assert!(!ended.snapshot.projects[0].automatic_polling);
}

#[test]
fn missing_project_root_is_misconfigured_and_missing_binary_reports_path_and_config_hint() {
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let missing_dir = tmp.path().join("does-not-exist");

    let cfg = BarConfig {
        hpc_compose_bin: "definitely-missing-hpc-compose-binary-xyz".to_string(),
        ..BarConfig::default()
    };

    // Missing project_root classifies as Misconfigured, not Unreachable.
    let missing_root_reg = ProjectsRegistry {
        projects: vec![local_project(&missing_dir)],
    };
    let mis = poll_all_projects(&cfg, &missing_root_reg, &state_dir, false).unwrap();
    assert_eq!(
        mis.snapshot.projects[0].state,
        ProjectPollState::Misconfigured
    );
    assert_eq!(
        mis.snapshot.monitoring_state,
        Some(crate::snapshot::MonitoringState::Misconfigured)
    );
    let note = mis.snapshot.projects[0].note.as_deref().unwrap_or("");
    assert!(note.contains("project folder not found:"), "{note}");

    // Existing project_root with ENOENT binary reports PATH + hpc_compose_bin hint.
    let existing_dir = tmp.path().join("real-proj");
    fs::create_dir_all(&existing_dir).unwrap();
    let missing_bin_reg = ProjectsRegistry {
        projects: vec![local_project(&existing_dir)],
    };
    let missing_bin = poll_all_projects(&cfg, &missing_bin_reg, &state_dir, false).unwrap();
    assert_eq!(
        missing_bin.snapshot.projects[0].state,
        ProjectPollState::Unreachable
    );
    let note = missing_bin.snapshot.projects[0]
        .note
        .as_deref()
        .unwrap_or("");
    assert!(note.contains("not found in PATH"), "{note}");
    assert!(note.contains("hpc_compose_bin"), "{note}");
    assert!(note.contains("config.toml"), "{note}");
}

#[cfg(unix)]
#[test]
fn poll_budget_prevents_two_slow_projects_from_starving_a_healthy_project_and_carries_forward_unpolled()
 {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let slow1 = tmp.path().join("slow1");
    let slow2 = tmp.path().join("slow2");
    let fast = tmp.path().join("fast");
    for dir in [&slow1, &slow2, &fast] {
        fs::create_dir_all(dir).unwrap();
    }

    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(
        &fake_bin,
        "#!/bin/sh\nif [ -f slow ]; then sleep 10; fi\ncat payload.json\n",
    )
    .unwrap();
    fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();

    let write_job = |dir: &Path, id: &str| {
        let payload = serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": id,
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": { "level": "ok", "headline": "running" },
                "freshness": { "state": "live" }
            }]
        });
        fs::write(dir.join("payload.json"), payload.to_string()).unwrap();
    };
    write_job(&slow1, "101");
    write_job(&slow2, "102");
    write_job(&fast, "103");

    let mk_proj = |alias: &str, root: &Path| TrackedProject {
        alias: alias.to_string(),
        project_root: root.to_path_buf(),
        compose_file: None,
        profile: None,
        remote: None,
        notify_email_configured: false,
    };
    let registry = ProjectsRegistry {
        projects: vec![
            mk_proj("slow1", &slow1),
            mk_proj("slow2", &slow2),
            mk_proj("fast", &fast),
        ],
    };
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ..BarConfig::default()
    };

    // Baseline all three while fast so slow1/slow2 have jobs to carry forward.
    let baseline = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(baseline.snapshot.jobs.len(), 3);

    // Now slow1 and slow2 hang; fast must STILL be polled within the bounded budget!
    fs::write(slow1.join("slow"), "1").unwrap();
    fs::write(slow2.join("slow"), "1").unwrap();
    let lock = StateLock::acquire(&state_dir).unwrap();
    let t0 = Instant::now();
    let outcome = poll_all_projects_with_lock_and_budget(
        &config,
        &registry,
        &state_dir,
        false,
        &lock,
        PollBudget {
            overall: Duration::from_millis(450),
            per_project: Duration::from_secs(30),
        },
    )
    .unwrap();
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(3),
        "overall poll budget was exceeded: {elapsed:?}"
    );
    assert_eq!(
        outcome.snapshot.projects[0].state,
        ProjectPollState::Unreachable
    );
    assert_eq!(
        outcome.snapshot.projects[1].state,
        ProjectPollState::Unreachable
    );
    assert_eq!(
        outcome.snapshot.projects[2].state,
        ProjectPollState::Live,
        "healthy third project must not be starved by two slow projects"
    );
    // Slow projects' previous jobs are carried forward as Stale while fast stays Live.
    let card = |id: &str| {
        outcome
            .snapshot
            .jobs
            .iter()
            .find(|j| j.job_id == id)
            .unwrap()
    };
    assert_eq!(card("101").freshness, Freshness::Stale);
    assert_eq!(card("102").freshness, Freshness::Stale);
    assert_eq!(card("103").freshness, Freshness::Live);
}

#[cfg(unix)]
#[test]
fn poll_summarizes_full_arrays_before_bounding_and_avoids_phantom_alerts_for_dropped_history() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let root = tmp.path().join("proj");
    fs::create_dir_all(&root).unwrap();

    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(&fake_bin, "#!/bin/sh\ncat payload.json\n").unwrap();
    fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ..BarConfig::default()
    };
    let registry = ProjectsRegistry {
        projects: vec![local_project(&root)],
    };

    let now = now_unix();
    // 120 completed array tasks (exceeding MAX_SNAPSHOT_TERMINAL_JOBS = 100) + 1 failed task.
    let mut entries = Vec::new();
    for i in 0..120u64 {
        entries.push(serde_json::json!({
            "job_id": format!("500_{i}"),
            "scheduler_state": "COMPLETED",
            "scheduler_terminal": true,
            "submitted_at": now.saturating_sub(2000) + i,
            "attention": { "level": "completed", "headline": "done" },
            "freshness": { "state": "live" }
        }));
    }
    entries.push(serde_json::json!({
        "job_id": "500_999",
        "scheduler_state": "FAILED",
        "scheduler_terminal": true,
        "submitted_at": now.saturating_sub(100),
        "attention": { "level": "failed", "headline": "boom" },
        "freshness": { "state": "live" }
    }));
    fs::write(
        root.join("payload.json"),
        serde_json::json!({ "schema_version": 1, "jobs": entries }).to_string(),
    )
    .unwrap();

    let first = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(
        first.snapshot.jobs.len(),
        crate::snapshot::MAX_SNAPSHOT_TERMINAL_JOBS
    );
    // Array summary MUST reflect all 121 uncapped tasks, NOT just the 100 retained in snapshot.json.
    let failed_card = first
        .snapshot
        .jobs
        .iter()
        .find(|j| j.job_id == "500_999")
        .unwrap();
    assert_eq!(
        failed_card.array_summary.as_deref(),
        Some("array 500 · 121 tasks: 1 failed, 120 completed")
    );

    // Acknowledge the failed task so a previously dropped historical task re-enters
    // the top 100 on the next poll: ZERO phantom alerts may be raised.
    let mut seen = load_seen_state(&state_dir);
    seen.mark_job_seen(JobCardKey::new(None, None, "500_999"));
    save_seen_state(&state_dir, &seen).unwrap();

    let second = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert!(
        second.new_transitions.is_empty(),
        "re-entering historical terminal job must not raise phantom alerts: {:?}",
        second.new_transitions
    );
}
