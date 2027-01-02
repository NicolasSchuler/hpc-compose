//! Platform-independent model of the Linux tray menu and tooltip, so what
//! the StatusNotifierItem adapter (`tray_linux`, Linux only) shows can be
//! tested on every platform.
//!
//! Every job entry names its action and cluster (`Debug: 501_9 trainer ·
//! gpu on login.example`), jobs are listed most urgent first, the rest are
//! counted, and every cluster that needs a sign-in has its own entry run in
//! its project directory. Example data (`poll --demo`) offers no command.

use std::path::PathBuf;

use clap::ValueEnum;

use crate::launcher::HandOffAction;
use crate::render_text::{
    action_label, count_noun, format_age, freshness_label, jobs_by_priority, monitoring_summary,
    primary_action,
};
use crate::sanitize::{middle_ellipsis, sanitize_remote_text};
use crate::snapshot::{
    BarSnapshot, ClusterSessionSnapshot, Freshness, JobCardSnapshot, MonitoringState,
    ProjectPollState, VisualAttention, effective_freshness,
};

/// Jobs listed before `+N more`.
pub const TRAY_LISTED_JOBS: usize = 6;

/// A hand-off an entry launches in a terminal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrayHandOff {
    /// Read-only `hpc-compose` hand-off verb launched when activated.
    pub action: HandOffAction,
    /// Target job ID, or `None` for cluster-level actions such as sign-in.
    pub job_id: Option<String>,
    /// Optional settings profile forwarded via `--profile`.
    pub profile: Option<String>,
    /// Optional SSH remote destination forwarded via `--remote`.
    pub remote: Option<String>,
    /// Directory the command runs in.
    pub project_root: Option<PathBuf>,
}

/// One menu entry. `label` is dbusmenu plain text with `_` doubled (a single
/// `_` would mark a mnemonic).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrayMenuEntry {
    /// Escaped plain-text label shown in the tray menu.
    pub label: String,
    /// Terminal action triggered when selected, or `None` for informational rows.
    pub handoff: Option<TrayHandOff>,
}

impl TrayMenuEntry {
    fn info(text: &str) -> Self {
        Self {
            label: menu_text(text),
            handoff: None,
        }
    }

    /// Whether activating the entry does something.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.handoff.is_some()
    }
}

/// Neutral dbusmenu text.
fn menu_text(text: &str) -> String {
    sanitize_remote_text(text).replace('_', "__")
}

fn freshness_note(job: &JobCardSnapshot, now_unix: u64) -> String {
    let age = job
        .observed_at_unix
        .map(|at| format!(" {}", format_age(now_unix.saturating_sub(at))))
        .unwrap_or_default();
    match job.freshness {
        Freshness::Live => String::new(),
        Freshness::Stale => format!(" · stale{age}"),
        Freshness::Offline => format!(" · offline{age}"),
        Freshness::AuthRequired => format!(" · sign-in needed{age}"),
    }
}

fn job_entry(job: &JobCardSnapshot, demo: bool, now_unix: u64) -> TrayMenuEntry {
    let primary = primary_action(job);
    let action = HandOffAction::from_str(primary, false).ok();
    let base = format!(
        "{} {} · {}{}",
        job.job_id,
        middle_ellipsis(&sanitize_remote_text(&job.display_name), 24, false),
        job.cluster_label(),
        freshness_note(job, now_unix)
    );
    match action.filter(|_| !demo) {
        Some(action) => TrayMenuEntry {
            label: menu_text(&format!("{}: {base}", action_label(primary))),
            handoff: Some(TrayHandOff {
                action,
                job_id: Some(job.job_id.clone()),
                profile: job.profile.clone(),
                remote: job.remote.clone(),
                project_root: (!job.project_root.trim().is_empty())
                    .then(|| PathBuf::from(&job.project_root)),
            }),
        },
        None => TrayMenuEntry::info(&base),
    }
}

fn sign_in_entry(session: &ClusterSessionSnapshot, demo: bool) -> TrayMenuEntry {
    let profile = sanitize_remote_text(&session.profile);
    let host = sanitize_remote_text(&session.login_host);
    let who = if profile == host {
        host
    } else {
        format!("{profile} ({host})")
    };
    if demo {
        return TrayMenuEntry::info(&format!("{who} · sign-in needed"));
    }
    TrayMenuEntry {
        label: menu_text(&format!("Sign in · {who}")),
        handoff: Some(TrayHandOff {
            action: HandOffAction::RemoteLogin,
            job_id: None,
            profile: session.effective_settings_profile().map(str::to_string),
            remote: Some(session.login_host.clone()),
            project_root: session
                .project_root
                .as_deref()
                .filter(|root| !root.trim().is_empty())
                .map(PathBuf::from),
        }),
    }
}

/// Header lines: example data, or what monitoring can say when it is not
/// simply live, and each project that is not live.
fn status_entries(snap: &BarSnapshot, now_unix: u64) -> Vec<TrayMenuEntry> {
    if snap.demo {
        return vec![TrayMenuEntry::info(
            "Example data (poll --demo): run hpc-compose-bar poll to return",
        )];
    }
    let mut entries = Vec::new();
    let fresh = effective_freshness(snap, now_unix);
    let state = snap.monitoring_state;
    if fresh != Freshness::Live || !matches!(state, None | Some(MonitoringState::Active)) {
        let summary = monitoring_summary(snap, fresh);
        let last = snap
            .last_success_unix
            .filter(|_| fresh != Freshness::Live)
            .map(|at| {
                format!(
                    " · last successful poll {} ago",
                    format_age(now_unix.saturating_sub(at))
                )
            })
            .unwrap_or_default();
        entries.push(TrayMenuEntry::info(&format!("{summary}{last}")));
    }
    for project in snap
        .projects
        .iter()
        .filter(|p| p.state != ProjectPollState::Live)
        .take(3)
    {
        entries.push(TrayMenuEntry::info(&format!(
            "{}: {}",
            project.alias,
            project.state.as_str().replace('_', " ")
        )));
    }
    entries
}

/// The tray menu for `snap` at `now_unix`.
#[must_use]
pub fn tray_menu_model(snap: &BarSnapshot, now_unix: u64) -> Vec<TrayMenuEntry> {
    let mut entries = status_entries(snap, now_unix);
    let jobs = jobs_by_priority(snap);
    entries.extend(
        jobs.iter()
            .take(TRAY_LISTED_JOBS)
            .map(|job| job_entry(job, snap.demo, now_unix)),
    );
    if jobs.len() > TRAY_LISTED_JOBS {
        entries.push(TrayMenuEntry::info(&format!(
            "+{} more job(s): run hpc-compose jobs list",
            jobs.len() - TRAY_LISTED_JOBS
        )));
    }
    entries.extend(
        snap.sessions
            .iter()
            .filter(|s| s.freshness == Freshness::AuthRequired)
            .map(|s| sign_in_entry(s, snap.demo)),
    );
    entries
}

/// `3 need attention` (failed and degraded jobs), else the best news there
/// is; nothing to say without jobs.
fn attention_note(snap: &BarSnapshot) -> Option<String> {
    let calm = match snap.counts.action_required + snap.counts.degraded {
        0 => match snap.worst_attention {
            VisualAttention::Healthy => "running normally",
            VisualAttention::Progressing => "waiting or starting",
            VisualAttention::Completed => "finished",
            _ => return None,
        },
        1 => return Some("1 needs attention".to_string()),
        n => return Some(format!("{n} need attention")),
    };
    Some(calm.to_string())
}

/// Tooltip title and description (neutral text; the adapter escapes it as
/// markup).
#[must_use]
pub fn tray_tool_tip(snap: &BarSnapshot, now_unix: u64) -> (String, String) {
    tray_tool_tip_with_pet(snap, now_unix, false)
}

/// Tooltip title and description, optionally appending Batch the lynx's
/// telemetry-/phase-reactive [`crate::snapshot::PetState`] when `pet` is
/// enabled.
#[must_use]
pub fn tray_tool_tip_with_pet(snap: &BarSnapshot, now_unix: u64, pet: bool) -> (String, String) {
    let fresh = effective_freshness(snap, now_unix);
    let title = if snap.demo {
        "hpc-compose · example data".to_string()
    } else {
        std::iter::once("hpc-compose".to_string())
            .chain(attention_note(snap))
            .chain((fresh != Freshness::Live).then(|| freshness_label(fresh).to_string()))
            .collect::<Vec<_>>()
            .join(" · ")
    };
    let state = snap
        .monitoring_state
        .map(|_| format!("{} · ", monitoring_summary(snap, fresh)))
        .unwrap_or_default();
    let pet_note = if pet {
        let pet_state = crate::snapshot::derive_pet_state(snap, now_unix);
        format!(" · Batch: {}", pet_state.status_note())
    } else {
        String::new()
    };
    let description = format!(
        "{state}{} on {}{pet_note}",
        count_noun(snap.jobs.len(), "job"),
        count_noun(snap.sessions.len(), "cluster")
    );
    (title, description)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{
        ProjectStatusSnapshot, demo_snapshot, job_actions, reduce_fleet, reduce_monitoring_state,
    };

    fn real(mut snap: BarSnapshot) -> BarSnapshot {
        snap.demo = false;
        snap
    }

    fn labels(entries: &[TrayMenuEntry]) -> Vec<&str> {
        entries.iter().map(|e| e.label.as_str()).collect()
    }

    #[test]
    fn tray_entries_name_action_and_cluster_and_list_failures_first() {
        let now = 1_765_100_000;
        let mut snap = real(demo_snapshot(now));
        // Seven jobs: six running ones listed before a late failure.
        let running = snap.jobs[1].clone();
        let mut failed = snap.jobs[0].clone();
        failed.job_id = "501_9".to_string();
        failed.display_name = "trainer".to_string();
        failed.profile = Some("gpu".to_string());
        failed.remote = Some("u@login.example".to_string());
        failed.actions = job_actions(&failed);
        snap.jobs = (0..6)
            .map(|i| {
                let mut job = running.clone();
                job.job_id = format!("90{i}");
                job
            })
            .chain([failed])
            .collect();
        snap.sessions.clear();
        snap.projects.clear();
        snap.monitoring_state = Some(MonitoringState::Active);
        (snap.worst_attention, snap.fleet_freshness, snap.counts) =
            reduce_fleet(&snap.jobs, &snap.sessions);
        let menu = tray_menu_model(&snap, now);
        assert_eq!(
            menu[0].label,
            "Debug: 501__9 trainer · gpu on login.example"
        );
        let handoff = menu[0].handoff.as_ref().unwrap();
        assert_eq!(handoff.action, HandOffAction::Debug);
        assert_eq!(handoff.remote.as_deref(), Some("u@login.example"));
        assert!(
            menu[1].label.starts_with("Watch: 900 "),
            "{:?}",
            labels(&menu)
        );
        assert_eq!(
            menu.last().unwrap().label,
            "+1 more job(s): run hpc-compose jobs list"
        );
        assert!(!menu.last().unwrap().enabled());
    }

    #[test]
    fn hostile_names_stay_plain_text_in_entries() {
        let now = 1_765_100_000;
        let mut snap = real(demo_snapshot(now));
        snap.jobs[0].display_name = "evil | <b>&\nx\x1b[31m_y".to_string();
        snap.sessions[0].freshness = Freshness::AuthRequired;
        snap.sessions[0].profile = "auth_4\n\x1b[31m".to_string();
        let menu = tray_menu_model(&snap, now);
        let job = menu
            .iter()
            .find(|e| e.label.contains("4242137"))
            .expect("the job is listed");
        assert!(
            job.label.contains(": 4242137 evil | <b>& x[31m__y · "),
            "{:?}",
            job.label
        );
        assert!(
            menu.iter()
                .any(|e| e.label.starts_with("Sign in · auth__4 [31m (")),
            "{:?}",
            labels(&menu)
        );
        assert!(menu.iter().all(|e| !e.label.contains(['\n', '\x1b'])));
    }

    #[test]
    fn every_cluster_needing_sign_in_gets_an_entry_run_in_its_project() {
        let now = 1_765_100_000;
        let mut snap = real(demo_snapshot(now));
        let base = snap.sessions[2].clone();
        snap.sessions = (1..=5)
            .map(|i| ClusterSessionSnapshot {
                profile: "shared".to_string(),
                settings_profile: Some("shared".to_string()),
                login_host: format!("u@login{i}.example"),
                project_root: Some(format!("/work/p{i}")),
                ..base.clone()
            })
            .collect();
        let menu = tray_menu_model(&snap, now);
        let sign_ins: Vec<&TrayMenuEntry> = menu
            .iter()
            .filter(|e| e.label.starts_with("Sign in"))
            .collect();
        assert_eq!(sign_ins.len(), 5, "{:?}", labels(&menu));
        assert_eq!(sign_ins[4].label, "Sign in · shared (u@login5.example)");
        let handoff = sign_ins[4].handoff.as_ref().unwrap();
        assert_eq!(handoff.action, HandOffAction::RemoteLogin);
        assert_eq!(handoff.profile.as_deref(), Some("shared"));
        assert_eq!(handoff.project_root, Some(PathBuf::from("/work/p5")));
    }

    #[test]
    fn tooltip_title_counts_the_jobs_needing_attention_in_plain_words() {
        let now = 1_765_100_000;
        let mut snap = real(demo_snapshot(now));
        let title = |snap: &BarSnapshot| tray_tool_tip(snap, now).0;
        let urgent = snap.counts.action_required + snap.counts.degraded;
        assert!(urgent > 1);
        assert_eq!(
            title(&snap),
            format!("hpc-compose · {urgent} need attention · sign-in needed")
        );
        snap.jobs.truncate(1);
        snap.sessions.clear();
        (snap.worst_attention, _, snap.counts) = reduce_fleet(&snap.jobs, &snap.sessions);
        snap.fleet_freshness = Freshness::Live;
        assert_eq!(title(&snap), "hpc-compose · 1 needs attention");
        snap.jobs[0].attention = VisualAttention::Healthy;
        (snap.worst_attention, _, snap.counts) = reduce_fleet(&snap.jobs, &snap.sessions);
        assert_eq!(title(&snap), "hpc-compose · running normally");
    }

    #[test]
    fn example_data_and_unreachable_projects_are_said_and_offer_no_command() {
        let now = 1_765_100_000;
        let demo = demo_snapshot(now);
        let menu = tray_menu_model(&demo, now);
        assert!(menu[0].label.starts_with("Example data"));
        assert!(menu.iter().all(|e| !e.enabled()), "{:?}", labels(&menu));
        assert_eq!(tray_tool_tip(&demo, now).0, "hpc-compose · example data");

        let mut failed_first = crate::snapshot::empty_offline_snapshot(now);
        failed_first.projects = vec![ProjectStatusSnapshot {
            alias: "vllm-eval".to_string(),
            project_root: "/work/vllm".to_string(),
            state: ProjectPollState::Unreachable,
            ..ProjectStatusSnapshot::default()
        }];
        failed_first.monitoring_state = Some(reduce_monitoring_state(
            &failed_first.projects,
            &failed_first.jobs,
        ));
        let menu = tray_menu_model(&failed_first, now);
        assert_eq!(
            labels(&menu),
            vec![
                "cannot reach hpc-compose · retrying",
                "vllm-eval: unreachable"
            ]
        );
        let (title, description) = tray_tool_tip(&failed_first, now);
        assert_eq!(title, "hpc-compose · offline");
        assert_eq!(
            description,
            "cannot reach hpc-compose · retrying · 0 jobs on 0 clusters"
        );
    }

    #[test]
    fn tray_menu_blocks_mutating_primary_actions_and_reports_delayed_when_stale() {
        let now = 1_765_100_000;
        let mut snap = real(demo_snapshot(now));
        snap.poll_interval_seconds = 30;
        snap.fleet_freshness = Freshness::Live;
        snap.monitoring_state = Some(MonitoringState::Active);
        snap.last_success_unix = Some(now);
        snap.sessions.clear();
        snap.projects.clear();
        snap.jobs.truncate(1);
        snap.jobs[0].terminal = false;
        snap.jobs[0].attention = VisualAttention::Healthy;
        snap.jobs[0].actions = vec!["cancel-graceful".to_string(), "restart".to_string()];

        let menu_live = tray_menu_model(&snap, now + 5);
        assert_eq!(
            menu_live[0].handoff.as_ref().unwrap().action,
            HandOffAction::Watch
        );
        assert!(menu_live[0].label.starts_with("Watch: "));

        // Once the poller goes stale (now + 600), status_entries and tooltip
        // report delayed instead of "all projects updating".
        let menu_stale = tray_menu_model(&snap, now + 600);
        assert_eq!(
            menu_stale[0].label,
            "updates delayed · last successful poll 10m ago"
        );
        let (_, desc) = tray_tool_tip(&snap, now + 600);
        assert!(
            desc.starts_with("updates delayed · "),
            "stale tooltip must not say updating: {desc}"
        );
    }
}
