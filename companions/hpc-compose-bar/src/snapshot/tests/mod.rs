//! Shared unit test helpers and topical test submodules for `snapshot`.

use std::collections::BTreeSet;

use super::*;

mod model;
mod persist;
mod transitions;

fn demo_job(snap: &BarSnapshot, job_id: &str) -> JobCardSnapshot {
    snap.jobs
        .iter()
        .find(|job| job.job_id == job_id)
        .unwrap_or_else(|| panic!("no demo job {job_id}"))
        .clone()
}

fn card(job_id: &str, attention: VisualAttention, terminal: bool) -> JobCardSnapshot {
    // The demo's running job is all-settled, so readiness never changes
    // between `prev` and `next` unless a test edits its services.
    let mut job = demo_snapshot(0).jobs[1].clone();
    job.job_id = job_id.to_string();
    job.project_alias = "proj".to_string();
    job.attention = attention;
    job.terminal = terminal;
    job
}

/// The baseline of the project every [`card`] belongs to.
fn proj_baseline() -> BTreeSet<String> {
    BTreeSet::from([card("0", VisualAttention::Healthy, false).project_key()])
}

fn snapshot_with(jobs: Vec<JobCardSnapshot>, transitions: Vec<AlertTransition>) -> BarSnapshot {
    let mut snap = demo_snapshot(1_000);
    snap.jobs = jobs;
    snap.transitions = transitions;
    snap
}

fn kinds(transitions: &[AlertTransition]) -> Vec<(&str, TransitionKind, bool)> {
    transitions
        .iter()
        .map(|t| (t.job_id.as_str(), t.kind, t.urgent))
        .collect()
}

fn haicore_session(freshness: Freshness, email: bool) -> ClusterSessionSnapshot {
    ClusterSessionSnapshot {
        profile: "haicore".to_string(),
        settings_profile: Some("haicore".to_string()),
        login_host: "researcher@haicore.example".to_string(),
        freshness,
        deadline_unix: None,
        deadline_basis: None,
        notify_email_configured: email,
        note: None,
        ..Default::default()
    }
}

fn released(id: &str, released_at_unix: u64) -> BannerAlert {
    BannerAlert {
        id: id.to_string(),
        kind: "job.failed".to_string(),
        title: format!("{id} failed"),
        body: format!("job {id}"),
        urgent: true,
        job_card_key: Some(job_card_key(Some("haicore"), id)),
        session_key: None,
        released_at_unix,
        ..Default::default()
    }
}

fn lifecycle_card(job_id: &str, state: &str, terminal: bool) -> JobCardSnapshot {
    JobCardSnapshot {
        job_id: job_id.to_string(),
        scheduler_state: state.to_string(),
        terminal,
        freshness: Freshness::Live,
        attention: if terminal {
            VisualAttention::Completed
        } else {
            VisualAttention::Healthy
        },
        ..JobCardSnapshot::default()
    }
}
