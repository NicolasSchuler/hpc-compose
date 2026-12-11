use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
#[cfg(not(target_os = "linux"))]
use anyhow::bail;
use clap::{Parser, Subcommand, ValueEnum};

use hpc_compose_bar::config::{
    GlanceMode, default_config_dir, default_state_dir, load_config, load_projects,
};
use hpc_compose_bar::fetch_guard::poll_all_projects_with_lock;
use hpc_compose_bar::icons::{BlinkFrame, PetPose, render_icon_svg, render_pet_pose_svg};
use hpc_compose_bar::launcher::{
    HandOffAction, build_handoff_argv, copy_to_clipboard, format_shell_command_in_dir,
    launch_in_terminal,
};
use hpc_compose_bar::notify::{
    SinkBinaries, dispatch_and_record_poll_alerts_with_lock, local_minute_of_day,
    record_snooze_annotation,
};
use hpc_compose_bar::render_text::{render_swiftbar, render_tmux, render_waybar_json};
use hpc_compose_bar::sanitize::{validate_job_id, validate_remote_host, validate_safe_ident};
use hpc_compose_bar::snapshot::{
    Freshness, StateLock, VisualAttention, demo_snapshot, empty_offline_snapshot, job_cluster_key,
    load_seen_state, read_snapshot, reduce_fleet, retain_transitions, save_seen_state,
    write_snapshot_atomic,
};

#[derive(Parser)]
#[command(
    name = "hpc-compose-bar",
    version,
    about = "Ambient visibility and policy-safe notifications for hpc-compose"
)]
struct Cli {
    #[arg(long, global = true)]
    config_dir: Option<PathBuf>,
    #[arg(long, global = true)]
    state_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum GlanceArg {
    Icon,
    Worst,
    Counts,
}

impl From<GlanceArg> for GlanceMode {
    fn from(v: GlanceArg) -> Self {
        match v {
            GlanceArg::Icon => Self::Icon,
            GlanceArg::Worst => Self::Worst,
            GlanceArg::Counts => Self::Counts,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RenderTarget {
    Tmux,
    Swiftbar,
    Waybar,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum StateArg {
    None,
    Completed,
    Healthy,
    Progressing,
    Degraded,
    ActionRequired,
}

impl From<StateArg> for VisualAttention {
    fn from(v: StateArg) -> Self {
        match v {
            StateArg::None => Self::None,
            StateArg::Completed => Self::Completed,
            StateArg::Healthy => Self::Healthy,
            StateArg::Progressing => Self::Progressing,
            StateArg::Degraded => Self::Degraded,
            StateArg::ActionRequired => Self::ActionRequired,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum PoseArg {
    Rest,
    WorkingA,
    WorkingB,
    HoverPerk,
    AlertBounce,
    CelebrateHop,
    SleepingZ,
}

impl From<PoseArg> for PetPose {
    fn from(v: PoseArg) -> Self {
        match v {
            PoseArg::Rest => Self::Rest,
            PoseArg::WorkingA => Self::WorkingA,
            PoseArg::WorkingB => Self::WorkingB,
            PoseArg::HoverPerk => Self::HoverPerk,
            PoseArg::AlertBounce => Self::AlertBounce,
            PoseArg::CelebrateHop => Self::CelebrateHop,
            PoseArg::SleepingZ => Self::SleepingZ,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum FreshArg {
    Live,
    Stale,
    Offline,
    AuthRequired,
}

impl From<FreshArg> for Freshness {
    fn from(v: FreshArg) -> Self {
        match v {
            FreshArg::Live => Self::Live,
            FreshArg::Stale => Self::Stale,
            FreshArg::Offline => Self::Offline,
            FreshArg::AuthRequired => Self::AuthRequired,
        }
    }
}

#[derive(Subcommand)]
enum Commands {
    /// Poll tracked projects through the fail-closed 0-packet 2FA guard, write
    /// snapshot.json, and send alerts for new job and cluster sign-in transitions
    Poll {
        /// Write a fabricated demo snapshot instead (never sends alerts)
        #[arg(long)]
        demo: bool,
        /// User-triggered poll: bypasses the keepalive policy pause
        #[arg(long)]
        manual: bool,
        /// Print the resulting snapshot as JSON, including the alerts this
        /// poll released (banner_alerts)
        #[arg(long)]
        json: bool,
        /// Skip the macOS and Linux desktop sinks (the macOS app posts the
        /// alerts a poll releases, banner_alerts in snapshot.json, as native
        /// banners itself); terminal, ntfy, and shell-hook sinks still fire
        #[arg(long)]
        no_desktop_notify: bool,
    },
    /// Render snapshot.json for tmux, SwiftBar, or Waybar (never performs network I/O)
    Render {
        target: RenderTarget,
        #[arg(long)]
        glance: Option<GlanceArg>,
        #[arg(long)]
        styled: bool,
        #[arg(long)]
        light: bool,
        #[arg(long)]
        pet: bool,
        #[arg(long)]
        ascii: bool,
        #[arg(long)]
        demo: bool,
    },
    /// Emit a deterministic 18x18pt monochrome SVG icon or opt-in status pet frame
    Icon {
        #[arg(long, value_enum, default_value_t = StateArg::Healthy)]
        state: StateArg,
        #[arg(long, value_enum, default_value_t = FreshArg::Live)]
        freshness: FreshArg,
        #[arg(long)]
        pet: bool,
        /// Pet pose (implies --pet)
        #[arg(long, value_enum)]
        pose: Option<PoseArg>,
        #[arg(long)]
        blink_frame: Option<u8>,
    },
    /// Launch a validated argv-only hpc-compose command in the user's terminal
    Open {
        #[arg(long, value_enum)]
        action: HandOffAction,
        #[arg(long)]
        job: Option<String>,
        #[arg(long)]
        profile: Option<String>,
        #[arg(long)]
        remote: Option<String>,
        #[arg(long)]
        service: Option<String>,
        #[arg(long)]
        project_root: Option<PathBuf>,
        #[arg(long)]
        dry_run: bool,
    },
    /// Copy a validated hpc-compose command to the system clipboard
    Copy {
        #[arg(long, value_enum)]
        action: HandOffAction,
        #[arg(long)]
        job: Option<String>,
        #[arg(long)]
        profile: Option<String>,
        #[arg(long)]
        remote: Option<String>,
        #[arg(long)]
        service: Option<String>,
        #[arg(long)]
        project_root: Option<PathBuf>,
    },
    /// Mark a terminal job ID as seen so it no longer pins the ambient badge
    Ack {
        #[arg(long)]
        job: String,
        #[arg(long)]
        profile: Option<String>,
        #[arg(long)]
        remote: Option<String>,
    },
    /// Snooze notifications for a job and mirror the snooze into <job_root>/annotations.jsonl
    Snooze {
        #[arg(long)]
        job: String,
        #[arg(long)]
        profile: Option<String>,
        #[arg(long)]
        remote: Option<String>,
        #[arg(long)]
        job_root: PathBuf,
        #[arg(long, default_value_t = 60)]
        minutes: u64,
    },
    /// Run the Linux D-Bus StatusNotifierItem tray adapter (Linux only)
    Tray {
        #[arg(long)]
        pet: bool,
        #[arg(long)]
        light: bool,
        #[arg(long)]
        demo: bool,
    },
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let cfg_dir = cli.config_dir.unwrap_or_else(default_config_dir);
    let state_dir = cli.state_dir.unwrap_or_else(default_state_dir);
    let config = load_config(&cfg_dir)?;

    match cli.command {
        Commands::Poll {
            demo,
            manual,
            json,
            no_desktop_notify,
        } => {
            let lock = StateLock::acquire(&state_dir)?;
            let snap = if demo {
                // Demo jobs are fabricated, so they never reach real alert sinks.
                let s = demo_snapshot(now_unix());
                write_snapshot_atomic(&state_dir, &s)?;
                s
            } else {
                let registry = load_projects(&cfg_dir)?;
                let mut outcome =
                    poll_all_projects_with_lock(&config, &registry, &state_dir, manual, &lock)?;
                // After every poll, also one without new transitions: that
                // is when alerts held back earlier are delivered. The alerts
                // released are added to the snapshot as `banner_alerts`.
                if let Err(err) = dispatch_and_record_poll_alerts_with_lock(
                    &config,
                    &state_dir,
                    &mut outcome,
                    local_minute_of_day(),
                    !no_desktop_notify,
                    &SinkBinaries::system_defaults(),
                    &lock,
                ) {
                    // snapshot.json is already written; report without failing the poll.
                    eprintln!("hpc-compose-bar: alert dispatch failed: {err:#}");
                }
                outcome.snapshot
            };
            drop(lock);
            if json {
                println!("{}", serde_json::to_string_pretty(&snap)?);
            }
        }
        Commands::Render {
            target,
            glance,
            styled,
            light,
            pet,
            ascii,
            demo,
        } => {
            let now = now_unix();
            let snap = if demo {
                demo_snapshot(now)
            } else {
                match read_snapshot(&state_dir) {
                    Ok(s) => s,
                    Err(_) => {
                        if matches!(target, RenderTarget::Tmux) {
                            println!("hpc?");
                            return Ok(());
                        }
                        empty_offline_snapshot(now)
                    }
                }
            };
            let mode = glance.map(Into::into).unwrap_or(config.glance_mode);
            let use_pet = pet || config.pet_enabled;
            let out = match target {
                RenderTarget::Tmux => render_tmux(&snap, now, mode, styled, light, use_pet, ascii),
                RenderTarget::Swiftbar => {
                    let self_bin = std::env::current_exe()
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|_| "hpc-compose-bar".to_string());
                    render_swiftbar(&snap, now, mode, use_pet, ascii, &self_bin)
                }
                RenderTarget::Waybar => render_waybar_json(&snap, now, mode, use_pet, ascii),
            };
            println!("{out}");
        }
        Commands::Icon {
            state,
            freshness,
            pet,
            pose,
            blink_frame,
        } => {
            let blink = match blink_frame {
                Some(1) => Some(BlinkFrame::SquashOld),
                Some(2) => Some(BlinkFrame::ClosedNew),
                Some(3) => Some(BlinkFrame::SquashNew),
                _ => None,
            };
            let svg = match pose {
                Some(pose) => {
                    render_pet_pose_svg(state.into(), freshness.into(), pose.into(), blink)
                }
                None => render_icon_svg(state.into(), freshness.into(), pet, blink),
            };
            print!("{svg}");
        }
        Commands::Open {
            action,
            job,
            profile,
            remote,
            service,
            project_root,
            dry_run,
        } => {
            let argv = build_handoff_argv(
                &config.hpc_compose_bin,
                action,
                job.as_deref(),
                profile.as_deref(),
                remote.as_deref(),
                service.as_deref(),
            )?;
            if dry_run {
                println!(
                    "{}",
                    format_shell_command_in_dir(project_root.as_deref(), &argv)?
                );
            } else {
                launch_in_terminal(config.terminal.as_deref(), project_root.as_deref(), &argv)?;
            }
        }
        Commands::Copy {
            action,
            job,
            profile,
            remote,
            service,
            project_root,
        } => {
            let argv = build_handoff_argv(
                &config.hpc_compose_bin,
                action,
                job.as_deref(),
                profile.as_deref(),
                remote.as_deref(),
                service.as_deref(),
            )?;
            let cmd = format_shell_command_in_dir(project_root.as_deref(), &argv)?;
            let backend = copy_to_clipboard(&cmd)?;
            println!("{cmd} (clipboard: {backend})");
        }
        Commands::Ack {
            job,
            profile,
            remote,
        } => {
            validate_job_id(&job)?;
            if let Some(p) = profile.as_deref() {
                validate_safe_ident("profile", p)?;
            }
            if let Some(r) = remote.as_deref() {
                validate_remote_host(r)?;
            }
            let _lock = StateLock::acquire(&state_dir)?;
            let mut seen = load_seen_state(&state_dir);
            seen.mark_job_seen(profile.as_deref(), remote.as_deref(), &job);
            save_seen_state(&state_dir, &seen)?;
            if let Ok(mut snap) = read_snapshot(&state_dir) {
                let target_cluster = job_cluster_key(profile.as_deref(), remote.as_deref());
                let mut changed = false;
                for card in &mut snap.jobs {
                    if card.terminal
                        && card.job_id == job
                        && card.cluster_key() == target_cluster
                        && (!card.seen || card.attention != VisualAttention::None)
                    {
                        card.seen = true;
                        card.attention = VisualAttention::None;
                        changed = true;
                    }
                }
                if changed {
                    let now = now_unix();
                    let retained = retain_transitions(&[], Some(&snap), &snap.jobs, now);
                    snap.transitions = retained;
                    let (worst_attention, fleet_freshness, counts) =
                        reduce_fleet(&snap.jobs, &snap.sessions);
                    snap.worst_attention = worst_attention;
                    snap.fleet_freshness = fleet_freshness;
                    snap.counts = counts;
                    write_snapshot_atomic(&state_dir, &snap)?;
                }
            }
        }
        Commands::Snooze {
            job,
            profile,
            remote,
            job_root,
            minutes,
        } => {
            validate_job_id(&job)?;
            if let Some(p) = profile.as_deref() {
                validate_safe_ident("profile", p)?;
            }
            if let Some(r) = remote.as_deref() {
                validate_remote_host(r)?;
            }
            let now = now_unix();
            let until = now.saturating_add(minutes.saturating_mul(60));
            let _lock = StateLock::acquire(&state_dir)?;
            let mut seen = load_seen_state(&state_dir);
            seen.set_job_snooze(profile.as_deref(), remote.as_deref(), &job, until);
            seen.prune_expired_snoozes(now);
            save_seen_state(&state_dir, &seen)?;
            if let Ok(mut snap) = read_snapshot(&state_dir) {
                let target_cluster = job_cluster_key(profile.as_deref(), remote.as_deref());
                for card in &mut snap.jobs {
                    if card.job_id == job && card.cluster_key() == target_cluster {
                        card.snoozed_until_unix = (until > now).then_some(until);
                    }
                }
                snap.snoozed_until_unix = seen.active_snooze_until(now);
                write_snapshot_atomic(&state_dir, &snap)?;
            }
            record_snooze_annotation(&job_root, &job, now, until)?;
        }
        Commands::Tray { pet, light, demo } => {
            #[cfg(target_os = "linux")]
            {
                let tray = hpc_compose_bar::tray_linux::HpcComposeTray::new(
                    state_dir,
                    config.clone(),
                    pet || config.pet_enabled,
                    demo,
                    if light { [29, 29, 31] } else { [245, 245, 247] },
                );
                hpc_compose_bar::tray_linux::run_linux_tray(tray)?;
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (pet, light, demo);
                bail!(
                    "`hpc-compose-bar tray` is Linux D-Bus StatusNotifierItem only; on macOS use companions/hpc-compose-bar/macos or `render swiftbar`"
                );
            }
        }
    }
    Ok(())
}
