use clap::Parser;

use super::*;
use crate::snapshot::{BannerAlert, JobCardSnapshot, demo_snapshot, write_snapshot_atomic};

#[derive(Parser)]
struct TestTargetCli {
    #[command(flatten)]
    target: HandOffTarget,
}

fn parse_target(args: &[&str]) -> HandOffTarget {
    let mut full = vec!["test"];
    full.extend_from_slice(args);
    TestTargetCli::try_parse_from(full).unwrap().target
}

fn non_demo_snapshot_with_jobs() -> BarSnapshot {
    let mut snap = demo_snapshot(1_700_000_000);
    snap.demo = false;
    snap.jobs = vec![
        JobCardSnapshot {
            job_id: "101".to_string(),
            display_name: "failed-run".to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("u@cluster.example".to_string()),
            scheduler_state: "FAILED".to_string(),
            terminal: true,
            seen: false,
            attention: VisualAttention::ActionRequired,
            ..Default::default()
        },
        JobCardSnapshot {
            job_id: "202".to_string(),
            display_name: "active-run".to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("u@cluster.example".to_string()),
            scheduler_state: "RUNNING".to_string(),
            terminal: false,
            attention: VisualAttention::Healthy,
            ..Default::default()
        },
    ];
    snap.banner_alerts = vec![
        BannerAlert {
            id: "a1".to_string(),
            kind: "job.failed".to_string(),
            job_card_key: Some("haicore|u@cluster.example/101".to_string()),
            urgent: true,
            ..Default::default()
        },
        BannerAlert {
            id: "a2".to_string(),
            kind: "job.degraded".to_string(),
            job_card_key: Some("haicore|u@cluster.example/202".to_string()),
            urgent: false,
            ..Default::default()
        },
    ];
    snap
}

#[test]
fn ack_and_snooze_enforce_demo_cluster_and_terminal_guards() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");

    // Demo snapshot blocks both ack and snooze.
    let demo = demo_snapshot(1_700_000_000);
    write_snapshot_atomic(&state, &demo).unwrap();
    let err = ack_job_command(
        &state,
        &JobTarget {
            job: "4242137".to_string(),
            profile: None,
            remote: None,
        },
    )
    .unwrap_err();
    assert!(err.to_string().contains("example data"));

    // Non-demo snapshot enforces cluster match and terminal/active distinction.
    let snap = non_demo_snapshot_with_jobs();
    write_snapshot_atomic(&state, &snap).unwrap();
    let wrong_cluster = ack_job_command(
        &state,
        &JobTarget {
            job: "101".to_string(),
            profile: Some("other".to_string()),
            remote: None,
        },
    )
    .unwrap_err();
    assert!(wrong_cluster.to_string().contains("different cluster"));

    let ack_running = ack_job_command(
        &state,
        &JobTarget {
            job: "202".to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("u@cluster.example".to_string()),
        },
    )
    .unwrap_err();
    assert!(ack_running.to_string().contains("still running"));

    let snooze_terminal = snooze_job_command(
        &state,
        &SnoozeCommandOptions {
            target: JobTarget {
                job: "101".to_string(),
                profile: Some("haicore".to_string()),
                remote: Some("u@cluster.example".to_string()),
            },
            job_root: None,
            minutes: 30,
        },
    )
    .unwrap_err();
    assert!(snooze_terminal.to_string().contains("already finished"));

    // Valid ack marks finished job seen and prunes its banner alert.
    ack_job_command(
        &state,
        &JobTarget {
            job: "101".to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("u@cluster.example".to_string()),
        },
    )
    .unwrap();
    let after_ack = read_snapshot(&state).unwrap();
    assert!(after_ack.jobs[0].seen);
    assert_eq!(after_ack.jobs[0].attention, VisualAttention::None);
    assert!(after_ack.banner_alerts.iter().all(|a| a.id != "a1"));

    // Valid snooze sets snooze window, drops non-urgent alert, and writes annotation.
    let job_root = tmp.path().join("job-202");
    snooze_job_command(
        &state,
        &SnoozeCommandOptions {
            target: JobTarget {
                job: "202".to_string(),
                profile: Some("haicore".to_string()),
                remote: Some("u@cluster.example".to_string()),
            },
            job_root: Some(job_root.clone()),
            minutes: 15,
        },
    )
    .unwrap();
    let after_snooze = read_snapshot(&state).unwrap();
    assert!(after_snooze.jobs[1].snoozed_until_unix.is_some());
    assert!(after_snooze.banner_alerts.is_empty());
    assert!(job_root.join("annotations.jsonl").is_file());
}

#[test]
fn render_icon_config_and_open_helpers_format_outputs_and_guard_demo_jobs() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg_dir = tmp.path().join("cfg");
    let state = tmp.path().join("state");
    let config = BarConfig::default();

    assert!(
        format_effective_config(&cfg_dir, &config, false)
            .unwrap()
            .starts_with("# Effective config from ")
    );
    let cfg_json: serde_json::Value =
        serde_json::from_str(&format_effective_config(&cfg_dir, &config, true).unwrap()).unwrap();
    assert!(cfg_json.get("config_path").is_some());

    // Missing snapshot yields `hpc?` for tmux and renders cleanly for swiftbar/waybar.
    assert_eq!(
        run_render_command(
            &state,
            &config,
            &RenderCommandOptions {
                target: RenderTarget::Tmux,
                glance: None,
                styled: false,
                light: false,
                pet: false,
                ascii: true,
                demo: false,
            }
        ),
        "hpc?"
    );
    assert!(
        run_render_command(
            &state,
            &config,
            &RenderCommandOptions {
                target: RenderTarget::Waybar,
                glance: None,
                styled: false,
                light: false,
                pet: false,
                ascii: false,
                demo: true,
            }
        )
        .starts_with('{')
    );

    for frame in [None, Some(1), Some(2), Some(3)] {
        let svg = run_icon_command(&IconCommandOptions {
            state: VisualAttention::Healthy,
            freshness: Freshness::Live,
            pet: true,
            pose: Some(PetPose::Rest),
            blink_frame: frame,
        });
        assert!(svg.starts_with("<svg"));
    }
    let waveform = run_icon_command(&IconCommandOptions {
        state: VisualAttention::ActionRequired,
        freshness: Freshness::AuthRequired,
        pet: false,
        pose: None,
        blink_frame: None,
    });
    assert!(waveform.starts_with("<svg"));

    // Add project dry-run, add, and duplicate detection.
    let project_dir = tmp.path().join("my-proj");
    std::fs::create_dir_all(&project_dir).unwrap();
    std::fs::write(project_dir.join("hpc-compose.yaml"), "version: '2'\n").unwrap();
    let dry = run_add_command(
        &cfg_dir,
        &AddProjectOptions {
            path: project_dir.clone(),
            alias: Some("proj".to_string()),
            compose_file: None,
            profile: Some("haicore".to_string()),
            remote: Some("u@cluster.example".to_string()),
            dry_run: true,
        },
    )
    .unwrap();
    assert!(dry.starts_with("# Would add to "));
    let added = run_add_command(
        &cfg_dir,
        &AddProjectOptions {
            path: project_dir.clone(),
            alias: Some("proj".to_string()),
            compose_file: None,
            profile: Some("haicore".to_string()),
            remote: Some("u@cluster.example".to_string()),
            dry_run: false,
        },
    )
    .unwrap();
    assert!(added.starts_with("Added project 'proj'"));
    let dup = run_add_command(
        &cfg_dir,
        &AddProjectOptions {
            path: project_dir,
            alias: None,
            compose_file: None,
            profile: Some("haicore".to_string()),
            remote: Some("u@cluster.example".to_string()),
            dry_run: false,
        },
    )
    .unwrap();
    assert!(dup.starts_with("Already tracked as 'proj'"));

    // Demo poll + demo-job open refusal + non-demo open dry-run / json / expect mismatch.
    let summary = run_poll_command(
        &cfg_dir,
        &state,
        &config,
        &PollCommandOptions {
            demo: true,
            manual: true,
            json: false,
            no_desktop_notify: true,
        },
    )
    .unwrap()
    .unwrap();
    assert!(summary.contains("Polled "));

    let demo_snap = read_snapshot(&state).unwrap();
    let demo_job = &demo_snap.jobs[0];
    let mut demo_args = vec!["--action", "status", "--job", &demo_job.job_id];
    if let Some(p) = demo_job.profile.as_deref() {
        demo_args.extend(["--profile", p]);
    }
    if let Some(r) = demo_job.remote.as_deref() {
        demo_args.extend(["--remote", r]);
    }
    let err = run_open_command(
        &state,
        &config,
        &OpenCommandOptions {
            target: parse_target(&demo_args),
            dry_run: true,
            json: false,
            expect_command: None,
        },
    )
    .unwrap_err();
    assert!(err.to_string().contains("example data"));

    let dry_cmd = run_open_command(
        &state,
        &config,
        &OpenCommandOptions {
            target: parse_target(&["--action", "status", "--job", "999999"]),
            dry_run: true,
            json: false,
            expect_command: None,
        },
    )
    .unwrap()
    .unwrap();
    assert!(dry_cmd.contains("999999"));
    let preview_json = run_open_command(
        &state,
        &config,
        &OpenCommandOptions {
            target: parse_target(&["--action", "status", "--job", "999999"]),
            dry_run: true,
            json: true,
            expect_command: Some(dry_cmd.trim_end().to_string()),
        },
    )
    .unwrap()
    .unwrap();
    assert!(preview_json.starts_with('{'));
    let mismatch = run_open_command(
        &state,
        &config,
        &OpenCommandOptions {
            target: parse_target(&["--action", "status", "--job", "999999"]),
            dry_run: true,
            json: false,
            expect_command: Some("different command".to_string()),
        },
    )
    .unwrap_err();
    assert!(mismatch.to_string().contains("changed since preview"));
}
