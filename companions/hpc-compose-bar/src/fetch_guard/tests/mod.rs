//! Shared test helpers and topical unit test submodules for `fetch_guard`.

use std::path::Path;

use crate::config::TrackedProject;
use crate::snapshot::{BarSnapshot, ClusterSessionSnapshot, Freshness};

mod mux;
mod parse;
mod poll;

fn project_of(snapshot: &BarSnapshot, alias: &str) -> TrackedProject {
    let card = snapshot
        .jobs
        .iter()
        .find(|j| j.project_alias == alias)
        .unwrap();
    TrackedProject {
        alias: alias.to_string(),
        project_root: card.project_root.clone().into(),
        compose_file: card.project_compose_file.clone(),
        profile: card.profile.clone(),
        remote: card.remote.clone(),
        notify_email_configured: card.notify_email_configured,
    }
}

fn local_project(root: &Path) -> TrackedProject {
    TrackedProject {
        alias: "demo".to_string(),
        project_root: root.to_path_buf(),
        compose_file: None,
        profile: None,
        remote: None,
        notify_email_configured: false,
    }
}

fn session_row(
    login_host: &str,
    freshness: Freshness,
    deadline_unix: Option<u64>,
    note: Option<&str>,
    notify_email_configured: bool,
) -> ClusterSessionSnapshot {
    ClusterSessionSnapshot {
        profile: "haicore".to_string(),
        settings_profile: Some("haicore".to_string()),
        login_host: login_host.to_string(),
        freshness,
        deadline_unix,
        deadline_basis: deadline_unix.map(|d| format!("basis-{d}")),
        notify_email_configured,
        note: note.map(str::to_string),
        ..Default::default()
    }
}
