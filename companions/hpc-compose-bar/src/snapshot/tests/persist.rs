use std::fs;
use std::io;

use crate::fs_lock::{ensure_private_dir, is_flock_unsupported, write_private_atomic};

use super::super::persist::read_prompt_digest;
use super::super::*;
use super::card;

#[test]
fn bound_snapshot_jobs_caps_terminal_history_while_keeping_active_and_unseen_failures() {
    let now = 2_000_000u64;
    let mut jobs = Vec::new();
    // 5 active jobs
    for i in 0..5 {
        jobs.push(JobCardSnapshot {
            job_id: format!("100{i}"),
            display_name: format!("active-{i}"),
            project_root: "/work/proj".into(),
            scheduler_state: "RUNNING".into(),
            terminal: false,
            attention: VisualAttention::Healthy,
            freshness: Freshness::Live,
            observed_at_unix: Some(now),
            ..Default::default()
        });
    }
    // 2 unseen terminal failures
    for i in 0..2 {
        jobs.push(JobCardSnapshot {
            job_id: format!("200{i}"),
            display_name: format!("oom-{i}"),
            project_root: "/work/proj".into(),
            scheduler_state: "OUT_OF_MEMORY".into(),
            terminal: true,
            attention: VisualAttention::ActionRequired,
            freshness: Freshness::Live,
            observed_at_unix: Some(now - 500),
            seen: false,
            ..Default::default()
        });
    }
    // 1 old aged-out completed job (> 7 days old)
    jobs.push(JobCardSnapshot {
        job_id: "3000".into(),
        display_name: "ancient".into(),
        project_root: "/work/proj".into(),
        scheduler_state: "COMPLETED".into(),
        terminal: true,
        attention: VisualAttention::None,
        freshness: Freshness::Live,
        observed_at_unix: Some(now - TERMINAL_JOB_RETENTION_SECONDS - 10),
        seen: true,
        ..Default::default()
    });
    // 1200 recent completed jobs
    for i in 0..1200u64 {
        jobs.push(JobCardSnapshot {
            job_id: format!("{}", 4000 + i),
            display_name: format!("done-{i}"),
            project_root: "/work/proj".into(),
            scheduler_state: "COMPLETED".into(),
            terminal: true,
            attention: VisualAttention::None,
            freshness: Freshness::Live,
            observed_at_unix: Some(now - 1200 + i),
            seen: true,
            ..Default::default()
        });
    }

    bound_snapshot_jobs(&mut jobs, now);
    let active_count = jobs.iter().filter(|j| !j.terminal).count();
    let terminal_count = jobs.iter().filter(|j| j.terminal).count();
    assert_eq!(active_count, 5, "all active jobs must survive bounding");
    assert_eq!(terminal_count, MAX_SNAPSHOT_TERMINAL_JOBS);
    assert!(jobs.iter().any(|j| j.job_id == "2000"));
    assert!(jobs.iter().any(|j| j.job_id == "2001"));
    assert!(
        !jobs.iter().any(|j| j.job_id == "3000"),
        "aged-out completed job should be pruned"
    );
    // Newest completed jobs survive over oldest ones.
    assert!(jobs.iter().any(|j| j.job_id == "5199"));
    assert!(!jobs.iter().any(|j| j.job_id == "4000"));

    // Compact prompt.json written atomically alongside snapshot.json stays tiny.
    let tmp = tempfile::tempdir().unwrap();
    let (worst, fresh, counts) = reduce_fleet(&jobs, &[]);
    let snap = BarSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix: now,
        poll_interval_seconds: 30,
        worst_attention: worst,
        fleet_freshness: fresh,
        counts,
        jobs,
        sessions: vec![],
        ..Default::default()
    };
    write_snapshot_atomic(tmp.path(), &snap).unwrap();
    let digest = read_prompt_digest(tmp.path()).unwrap();
    assert_eq!(digest.schema_version, PROMPT_DIGEST_SCHEMA_VERSION);
    assert_eq!(digest.active_jobs, 5);
    assert_eq!(digest.failed_unseen_jobs, 2);
    assert_eq!(digest.jobs.len(), MAX_PROMPT_DIGEST_JOBS);
    assert_eq!(
        digest.jobs[0].job_id, "2000",
        "unseen terminal failure ranks first in prompt.json"
    );
    let prompt_len = fs::metadata(tmp.path().join(PROMPT_DIGEST_FILE))
        .unwrap()
        .len();
    assert!(
        prompt_len < 16 * 1024,
        "prompt.json must remain compact ({prompt_len} bytes)"
    );
}

#[test]
fn bound_snapshot_jobs_ranks_and_ages_by_finished_and_submitted_timestamps() {
    let now = 2_000_000u64;
    let mut jobs = vec![
        // Old completed job polled today (`observed_at_unix = now`), submitted >7d ago.
        JobCardSnapshot {
            job_id: "old-sub".into(),
            display_name: "old-sub".into(),
            project_root: "/work/proj".into(),
            scheduler_state: "COMPLETED".into(),
            terminal: true,
            attention: VisualAttention::Completed,
            freshness: Freshness::Live,
            observed_at_unix: Some(now),
            submitted_at_unix: Some(now - TERMINAL_JOB_RETENTION_SECONDS - 60),
            finished_at_unix: None,
            seen: false,
            ..Default::default()
        },
        // Long-running job submitted >7d ago, but finished 10 minutes ago -> must survive!
        JobCardSnapshot {
            job_id: "recent-fin".into(),
            display_name: "recent-fin".into(),
            project_root: "/work/proj".into(),
            scheduler_state: "COMPLETED".into(),
            terminal: true,
            attention: VisualAttention::Completed,
            freshness: Freshness::Live,
            observed_at_unix: Some(now),
            submitted_at_unix: Some(now - TERMINAL_JOB_RETENTION_SECONDS - 3600),
            finished_at_unix: Some(now - 600),
            seen: false,
            ..Default::default()
        },
    ];
    // Add 105 recent jobs all polled at `now`, with distinct `submitted_at_unix`
    // so ranking MUST prefer higher `submitted_at_unix` instead of input order.
    for i in 0..105u64 {
        jobs.push(JobCardSnapshot {
            job_id: format!("hist-{i}"),
            display_name: format!("hist-{i}"),
            project_root: "/work/proj".into(),
            scheduler_state: "COMPLETED".into(),
            terminal: true,
            attention: VisualAttention::Completed,
            freshness: Freshness::Live,
            observed_at_unix: Some(now),
            submitted_at_unix: Some(now - 10_000 + i),
            finished_at_unix: None,
            seen: false,
            ..Default::default()
        });
    }

    bound_snapshot_jobs(&mut jobs, now);
    assert!(
        !jobs.iter().any(|j| j.job_id == "old-sub"),
        "old completed job must age out by submitted_at_unix even when observed_at_unix == now"
    );
    assert!(
        jobs.iter().any(|j| j.job_id == "recent-fin"),
        "recently finished long-running job must survive by finished_at_unix"
    );
    assert_eq!(jobs.len(), MAX_SNAPSHOT_TERMINAL_JOBS);
    assert!(jobs.iter().any(|j| j.job_id == "hist-104"));
    assert!(!jobs.iter().any(|j| j.job_id == "hist-0"));
}

#[test]
fn is_flock_unsupported_distinguishes_unsupported_from_fatal_errors() {
    assert!(is_flock_unsupported(&io::Error::new(
        io::ErrorKind::Unsupported,
        "not supported"
    )));
    assert!(!is_flock_unsupported(&io::Error::new(
        io::ErrorKind::PermissionDenied,
        "denied"
    )));
    assert!(!is_flock_unsupported(&io::Error::new(
        io::ErrorKind::InvalidInput,
        "bad fd"
    )));
}

#[test]
fn summarize_arrays_tallies_attention_queued_cancelled_and_state_io_errors() {
    let mut deg = card("500_0", VisualAttention::Degraded, false);
    deg.scheduler_state = "RUNNING".into();
    let mut queued = card("500_1", VisualAttention::Progressing, false);
    queued.scheduler_state = "PENDING".into();
    let mut cancelled = card("500_2", VisualAttention::None, true);
    cancelled.scheduler_state = "CANCELLED".into();
    let mut jobs = vec![deg, queued, cancelled];
    summarize_arrays(&mut jobs);
    let summary = jobs[0].array_summary.as_deref().unwrap();
    assert!(summary.contains("1 need attention"), "{summary}");
    assert!(summary.contains("1 queued"), "{summary}");
    assert!(summary.contains("1 cancelled"), "{summary}");

    // Error branches in `read_prompt_state`, `ensure_private_dir`, `write_file_atomic`, `StateLock`.
    let tmp = tempfile::tempdir().unwrap();
    assert!(read_prompt_digest(tmp.path()).is_err());

    let file_blocking_dir = tmp.path().join("blocker");
    fs::write(&file_blocking_dir, "not a dir").unwrap();
    assert!(ensure_private_dir(&file_blocking_dir.join("child")).is_err());
    assert!(StateLock::acquire(&file_blocking_dir).is_err());

    // Attempting atomic rename over an existing directory fails cleanly and removes temp file.
    let target_dir = tmp.path().join("snapshot.json");
    fs::create_dir_all(&target_dir).unwrap();
    assert!(write_private_atomic(tmp.path(), "snapshot.json", b"{}").is_err());
}
