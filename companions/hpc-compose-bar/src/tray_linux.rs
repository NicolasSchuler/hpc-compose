//! Linux D-Bus StatusNotifierItem tray adapter (`ksni` 0.3, Unlicense,
//! pure-Rust `zbus` backend) reading `snapshot.json` and delegating actions to
//! `launcher::launch_in_terminal`.

#![cfg(target_os = "linux")]

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use ksni::blocking::TrayMethods;
use ksni::{Icon, MenuItem, Status, ToolTip, Tray, menu::StandardItem};

use crate::config::BarConfig;
use crate::icons::{rasterize_argb32_24, upscale_argb32_24_to_48};
use crate::launcher::{HandOffAction, build_handoff_argv, launch_in_terminal};
use crate::sanitize::{escape_pango_markup, middle_ellipsis, sanitize_remote_text};
use crate::snapshot::{
    BarSnapshot, Freshness, VisualAttention, demo_snapshot, effective_freshness,
    empty_offline_snapshot, read_snapshot,
};

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SnapshotFileKey {
    mtime: Option<SystemTime>,
    len: u64,
    ino: u64,
}

struct CachedSnapshot {
    file_key: Option<SnapshotFileKey>,
    snapshot: BarSnapshot,
}

fn snapshot_file_key(path: &Path) -> Option<SnapshotFileKey> {
    let meta = std::fs::metadata(path).ok()?;
    Some(SnapshotFileKey {
        mtime: meta.modified().ok(),
        len: meta.len(),
        ino: meta.ino(),
    })
}

pub struct HpcComposeTray {
    pub state_dir: PathBuf,
    pub config: BarConfig,
    pub pet: bool,
    pub demo: bool,
    pub ink_rgb: [u8; 3],
    cache: Mutex<Option<CachedSnapshot>>,
}

impl HpcComposeTray {
    #[must_use]
    pub fn new(
        state_dir: PathBuf,
        config: BarConfig,
        pet: bool,
        demo: bool,
        ink_rgb: [u8; 3],
    ) -> Self {
        Self {
            state_dir,
            config,
            pet,
            demo,
            ink_rgb,
            cache: Mutex::new(None),
        }
    }

    fn current_snapshot(&self) -> BarSnapshot {
        let now = now_unix();
        if self.demo {
            return demo_snapshot(now);
        }
        let snap_path = self.state_dir.join("snapshot.json");
        let file_key = snapshot_file_key(&snap_path);
        let mut guard = self
            .cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(cached) = guard.as_ref()
            && cached.file_key == file_key
        {
            return cached.snapshot.clone();
        }
        let snapshot = match file_key {
            Some(_) => {
                read_snapshot(&self.state_dir).unwrap_or_else(|_| empty_offline_snapshot(now))
            }
            None => empty_offline_snapshot(now),
        };
        *guard = Some(CachedSnapshot {
            file_key,
            snapshot: snapshot.clone(),
        });
        snapshot
    }

    fn build_icons(&self, snap: &BarSnapshot, now: u64) -> Vec<Icon> {
        let fresh = effective_freshness(snap, now);
        let px24 = rasterize_argb32_24(snap.worst_attention, fresh, self.pet, self.ink_rgb);
        let px48 = upscale_argb32_24_to_48(&px24);
        vec![
            Icon {
                width: 24,
                height: 24,
                data: px24,
            },
            Icon {
                width: 48,
                height: 48,
                data: px48,
            },
        ]
    }
}

impl Tray for HpcComposeTray {
    const MENU_ON_ACTIVATE: bool = true;

    fn id(&self) -> String {
        "hpc-compose-bar".to_string()
    }

    fn title(&self) -> String {
        "hpc-compose".to_string()
    }

    fn status(&self) -> Status {
        let snap = self.current_snapshot();
        if snap.worst_attention == VisualAttention::ActionRequired {
            Status::NeedsAttention
        } else {
            Status::Active
        }
    }

    fn icon_pixmap(&self) -> Vec<Icon> {
        let now = now_unix();
        let snap = self.current_snapshot();
        self.build_icons(&snap, now)
    }

    fn attention_icon_pixmap(&self) -> Vec<Icon> {
        self.icon_pixmap()
    }

    fn tool_tip(&self) -> ToolTip {
        let now = now_unix();
        let snap = self.current_snapshot();
        let fresh = effective_freshness(&snap, now);
        // StatusNotifierItem hosts (KDE Plasma, Waybar) render tooltip text
        // as markup, so it is escaped even though it carries no remote text.
        ToolTip {
            title: escape_pango_markup(&format!(
                "hpc-compose · {} ({})",
                snap.worst_attention.as_str(),
                fresh.as_str()
            )),
            description: escape_pango_markup(&format!(
                "{} job(s), {} cluster(s)",
                snap.jobs.len(),
                snap.sessions.len()
            )),
            ..Default::default()
        }
    }

    fn menu(&self) -> Vec<MenuItem<Self>> {
        let snap = self.current_snapshot();
        let mut items: Vec<MenuItem<Self>> = Vec::new();
        for job in snap.jobs.iter().take(6) {
            let jid = job.job_id.clone();
            let prof = job.profile.clone();
            let remote = job.remote.clone();
            let root =
                (!job.project_root.trim().is_empty()).then(|| PathBuf::from(&job.project_root));
            let act = if job.attention == VisualAttention::ActionRequired && job.terminal {
                HandOffAction::Debug
            } else {
                HandOffAction::Watch
            };
            // dbusmenu labels are plain text (no markup) in which `_` marks a
            // mnemonic, so neutral text only needs literal underscores doubled.
            let label = format!(
                "{} {}",
                sanitize_remote_text(&job.job_id),
                middle_ellipsis(&job.display_name, 24, false)
            )
            .replace('_', "__");
            items.push(
                StandardItem {
                    label,
                    activate: Box::new(move |tray: &mut Self| {
                        match build_handoff_argv(
                            &tray.config.hpc_compose_bin,
                            act,
                            Some(&jid),
                            prof.as_deref(),
                            remote.as_deref(),
                            None,
                        ) {
                            Ok(argv) => {
                                if let Err(err) = launch_in_terminal(
                                    tray.config.terminal.as_deref(),
                                    root.as_deref(),
                                    &argv,
                                ) {
                                    eprintln!(
                                        "hpc-compose-bar: failed to launch terminal for job {jid}: {err:#}"
                                    );
                                }
                            }
                            Err(err) => {
                                eprintln!(
                                    "hpc-compose-bar: invalid handoff command for job {jid}: {err:#}"
                                );
                            }
                        }
                    }),
                    ..Default::default()
                }
                .into(),
            );
        }
        for s in snap
            .sessions
            .iter()
            .filter(|s| s.freshness == Freshness::AuthRequired)
            .take(3)
        {
            let display_prof = sanitize_remote_text(&s.profile);
            let settings_prof = s.effective_settings_profile().map(str::to_string);
            let login_host = s.login_host.clone();
            items.push(
                StandardItem {
                    label: format!("Sign in · {display_prof}").replace('_', "__"),
                    activate: Box::new(move |tray: &mut Self| {
                        match build_handoff_argv(
                            &tray.config.hpc_compose_bin,
                            HandOffAction::RemoteLogin,
                            None,
                            settings_prof.as_deref(),
                            Some(&login_host),
                            None,
                        ) {
                            Ok(argv) => {
                                if let Err(err) = launch_in_terminal(
                                    tray.config.terminal.as_deref(),
                                    None,
                                    &argv,
                                ) {
                                    eprintln!(
                                        "hpc-compose-bar: failed to launch sign-in terminal for {login_host}: {err:#}"
                                    );
                                }
                            }
                            Err(err) => {
                                eprintln!(
                                    "hpc-compose-bar: invalid sign-in handoff for {login_host}: {err:#}"
                                );
                            }
                        }
                    }),
                    ..Default::default()
                }
                .into(),
            );
        }
        items
    }
}

pub fn run_linux_tray(tray: HpcComposeTray) -> Result<()> {
    let state_dir = tray.state_dir.clone();
    let demo = tray.demo;
    let handle = tray.spawn()?;
    let snap_path = state_dir.join("snapshot.json");
    let mut last_sig: Option<(Option<SnapshotFileKey>, Freshness)> = None;
    let mut last_loaded_key: Option<SnapshotFileKey> = None;
    let mut last_snapshot: Option<BarSnapshot> = None;
    loop {
        if handle.is_closed() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_secs(2));
        if handle.is_closed() {
            break;
        }
        let file_key = snapshot_file_key(&snap_path);
        let now = now_unix();
        let fresh = if demo {
            Freshness::Live
        } else {
            if file_key != last_loaded_key || last_snapshot.is_none() {
                last_loaded_key = file_key;
                last_snapshot = file_key.and_then(|_| read_snapshot(&state_dir).ok());
            }
            last_snapshot
                .as_ref()
                .map(|s| effective_freshness(s, now))
                .unwrap_or(Freshness::Offline)
        };
        let sig = (file_key, fresh);
        if last_sig.as_ref() != Some(&sig) {
            last_sig = Some(sig);
            let refreshed = last_snapshot.clone();
            if handle
                .update(|t| {
                    if !t.demo {
                        let mut guard = t
                            .cache
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        *guard = refreshed.map(|snapshot| CachedSnapshot { file_key, snapshot });
                    }
                })
                .is_none()
            {
                break;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::ClusterSessionSnapshot;

    #[test]
    fn linux_tray_builds_24x24_and_48x48_pixmaps_and_menu_items() {
        const { assert!(<HpcComposeTray as Tray>::MENU_ON_ACTIVATE) };
        let tray = HpcComposeTray::new(
            PathBuf::from("/tmp"),
            BarConfig::default(),
            true,
            true,
            [245, 245, 247],
        );
        assert_eq!(tray.status(), Status::NeedsAttention);
        let icons = tray.icon_pixmap();
        assert_eq!(icons.len(), 2);
        assert_eq!(icons[0].width, 24);
        assert_eq!(icons[1].width, 48);
        assert!(!tray.menu().is_empty());
    }

    #[test]
    fn hostile_job_names_stay_plain_text_in_menu_labels_and_out_of_the_tooltip() {
        let tmp = tempfile::tempdir().unwrap();
        let mut snap = demo_snapshot(1_765_100_000);
        snap.jobs[0].display_name = "evil | <b>&\nx\x1b[31m_y".to_string();
        crate::snapshot::write_snapshot_atomic(tmp.path(), &snap).unwrap();
        let tray = HpcComposeTray::new(
            tmp.path().to_path_buf(),
            BarConfig::default(),
            false,
            false,
            [245, 245, 247],
        );
        let tip = tray.tool_tip();
        assert!(!tip.title.contains(['<', '>']) && !tip.description.contains(['<', '>']));
        let labels: Vec<String> = tray
            .menu()
            .into_iter()
            .filter_map(|item| match item {
                MenuItem::Standard(StandardItem { label, .. }) => Some(label),
                _ => None,
            })
            .collect();
        assert_eq!(labels[0], "4242137 evil | <b>& x[31m__y");
    }

    #[test]
    fn tray_filters_auth_required_before_limit_sanitizes_profile_and_caches_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let mut snap = demo_snapshot(1_765_100_000);
        snap.sessions = vec![
            ClusterSessionSnapshot {
                profile: "c1".to_string(),
                settings_profile: Some("c1".to_string()),
                login_host: "u@c1.example".to_string(),
                freshness: Freshness::Live,
                deadline_unix: None,
                deadline_basis: None,
                notify_email_configured: false,
                note: None,
            },
            ClusterSessionSnapshot {
                profile: "c2".to_string(),
                settings_profile: Some("c2".to_string()),
                login_host: "u@c2.example".to_string(),
                freshness: Freshness::Live,
                deadline_unix: None,
                deadline_basis: None,
                notify_email_configured: false,
                note: None,
            },
            ClusterSessionSnapshot {
                profile: "c3".to_string(),
                settings_profile: Some("c3".to_string()),
                login_host: "u@c3.example".to_string(),
                freshness: Freshness::Live,
                deadline_unix: None,
                deadline_basis: None,
                notify_email_configured: false,
                note: None,
            },
            ClusterSessionSnapshot {
                profile: "auth_4\n\x1b[31m".to_string(),
                settings_profile: None,
                login_host: "u@c4.example".to_string(),
                freshness: Freshness::AuthRequired,
                deadline_unix: None,
                deadline_basis: None,
                notify_email_configured: false,
                note: None,
            },
        ];
        crate::snapshot::write_snapshot_atomic(tmp.path(), &snap).unwrap();
        let tray = HpcComposeTray::new(
            tmp.path().to_path_buf(),
            BarConfig::default(),
            false,
            false,
            [245, 245, 247],
        );
        let labels: Vec<String> = tray
            .menu()
            .into_iter()
            .filter_map(|item| match item {
                MenuItem::Standard(StandardItem { label, .. }) => Some(label),
                _ => None,
            })
            .collect();
        assert!(
            labels.iter().any(|l| l == "Sign in · auth__4 [31m"),
            "4th AuthRequired session must appear sanitized: {labels:?}"
        );

        // Cache refreshes immediately when snapshot.json is replaced atomically (new inode).
        let mut updated = snap;
        updated.jobs.clear();
        updated.worst_attention = VisualAttention::None;
        crate::snapshot::write_snapshot_atomic(tmp.path(), &updated).unwrap();
        assert_eq!(tray.status(), Status::Active);
    }
}
