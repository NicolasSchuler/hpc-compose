use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use clap::{Parser, Subcommand, ValueEnum};

use hpc_compose_bar::config::{
    AddProjectOptions, AddProjectOutcome, EffectiveConfigOutput, GlanceMode, add_project,
    default_config_dir, default_config_toml, default_state_dir, load_config, load_projects,
};
use hpc_compose_bar::fetch_guard::poll_all_projects_with_lock;
use hpc_compose_bar::icons::{BlinkFrame, PetPose, render_icon_svg, render_pet_pose_svg};
use hpc_compose_bar::launcher::{
    HandOffTarget, copy_to_clipboard, format_shell_command_in_dir, launch_in_terminal,
};
use hpc_compose_bar::notify::{
    PollAlertContext, SinkBinaries, dispatch_and_record_poll_alerts_with_lock, local_minute_of_day,
    record_snooze_annotation,
};
use hpc_compose_bar::render_text::{
    RenderOptions, render_swiftbar, render_tmux, render_waybar_json,
};
use hpc_compose_bar::sanitize::{validate_job_id, validate_remote_host, validate_safe_ident};
use hpc_compose_bar::snapshot::{
    BarSnapshot, Freshness, JobCardKey, StateLock, VisualAttention, demo_snapshot,
    derive_pet_state, empty_offline_snapshot, job_cluster_key, load_seen_state, read_snapshot,
    reduce_fleet, retain_transitions, save_seen_state, write_demo_snapshot, write_snapshot_atomic,
};

#[derive(Parser)]
#[command(
    name = "hpc-compose-bar",
    version,
    about = "Ambient visibility and policy-safe notifications for hpc-compose"
)]
struct Cli {
    /// Directory containing config.toml and projects.toml (overrides XDG_CONFIG_HOME)
    #[arg(long, global = true)]
    config_dir: Option<PathBuf>,
    /// Directory storing snapshot.json, prompt.json, and alert ledgers (overrides XDG_STATE_HOME)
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
    LoadingA,
    LoadingB,
    SprintingA,
    SprintingB,
    Sweating,
    Dozing,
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
            PoseArg::LoadingA => Self::LoadingA,
            PoseArg::LoadingB => Self::LoadingB,
            PoseArg::SprintingA => Self::SprintingA,
            PoseArg::SprintingB => Self::SprintingB,
            PoseArg::Sweating => Self::Sweating,
            PoseArg::Dozing => Self::Dozing,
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
    /// Poll tracked projects (reuses open SSH sessions only, never prompts for 2FA)
    Poll {
        /// Write a fabricated example snapshot instead. It is marked as
        /// example data, never sends alerts, and sets the real snapshot
        /// aside: the next ordinary poll resumes from it
        #[arg(long)]
        demo: bool,
        /// User-triggered poll: bypasses the keepalive policy pause and prints a summary line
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
        /// Status-bar host format to render (tmux, swiftbar, or waybar)
        target: RenderTarget,
        /// Override status-line density (icon, worst, or counts)
        #[arg(long)]
        glance: Option<GlanceArg>,
        /// Emit tmux color styling sequences (tmux target only)
        #[arg(long)]
        styled: bool,
        /// Use the light-theme color palette when --styled is set
        #[arg(long)]
        light: bool,
        /// Prefix the status line with Batch the lynx's five-character face
        #[arg(long)]
        pet: bool,
        /// Use plain ASCII status glyphs instead of Unicode symbols
        #[arg(long)]
        ascii: bool,
        /// Render the built-in example snapshot instead of reading snapshot.json
        #[arg(long)]
        demo: bool,
    },
    /// Emit an 18pt monochrome SVG of the GPU waveform or Batch the lynx
    Icon {
        /// Visual attention state to draw
        #[arg(long, value_enum, default_value_t = StateArg::Healthy)]
        state: StateArg,
        /// Freshness state to draw (live filled, stale/offline hollow, auth-required key)
        #[arg(long, value_enum, default_value_t = FreshArg::Live)]
        freshness: FreshArg,
        /// Draw Batch the lynx instead of the GPU waveform
        #[arg(long)]
        pet: bool,
        /// Draw Batch in this pose (implies --pet)
        #[arg(long, value_enum)]
        pose: Option<PoseArg>,
        /// Blink frame for Batch (1 and 3 squint, 2 closes the eyes)
        #[arg(long)]
        blink_frame: Option<u8>,
    },
    /// Inspect effective configuration or print a commented default config.toml
    Config {
        /// Print a fully commented default config.toml documenting all options
        #[arg(long, conflicts_with = "json")]
        print_defaults: bool,
        /// Print effective configuration as structured JSON
        #[arg(long)]
        json: bool,
    },
    /// Register a project directory in projects.toml for ambient monitoring
    Add {
        /// Project directory to track (defaults to the current directory)
        path: Option<PathBuf>,
        /// Display alias for menus and alerts (defaults to the directory name)
        #[arg(long)]
        alias: Option<String>,
        /// Compose file inside the project directory (auto-discovered if omitted)
        #[arg(long)]
        compose_file: Option<String>,
        /// Cluster settings profile passed via --profile
        #[arg(long)]
        profile: Option<String>,
        /// SSH login host passed via --remote (host or user@host)
        #[arg(long)]
        remote: Option<String>,
        /// Print the projects.toml entry without modifying disk
        #[arg(long)]
        dry_run: bool,
    },
    /// Launch a validated argv-only hpc-compose command in the user's terminal
    Open {
        #[command(flatten)]
        target: HandOffTarget,
        /// Preview the command. Rerun checks the selected job via read-only status.
        #[arg(long)]
        dry_run: bool,
        /// With --dry-run: print the preview as JSON (command, argv, target,
        /// input files in order, warnings)
        #[arg(long, requires = "dry_run")]
        json: bool,
        /// Refuse to launch if the resolved command differs from this preview.
        #[arg(long)]
        expect_command: Option<String>,
    },
    /// Copy a validated hpc-compose command to the system clipboard. Without
    /// a clipboard program the command is printed and the exit status is 1
    Copy {
        #[command(flatten)]
        target: HandOffTarget,
    },
    /// Acknowledge the outcome of a finished job (a running job has none
    /// yet; if the job runs again, the acknowledgment lapses). Supply its
    /// exact --profile and --remote when configured.
    Ack {
        /// Finished job ID to acknowledge
        #[arg(long)]
        job: String,
        /// Cluster settings profile configured for the job
        #[arg(long)]
        profile: Option<String>,
        /// SSH login host configured for the job
        #[arg(long)]
        remote: Option<String>,
    },
    /// Mute the non-urgent alerts of a job for a while; failures still alert.
    /// Supply its exact --profile and --remote when configured.
    Snooze {
        /// Job ID whose non-urgent alerts should be snoozed
        #[arg(long)]
        job: String,
        /// Cluster settings profile configured for the job
        #[arg(long)]
        profile: Option<String>,
        /// SSH login host configured for the job
        #[arg(long)]
        remote: Option<String>,
        /// Also record the snooze in this local job directory
        #[arg(long)]
        job_root: Option<PathBuf>,
        /// Duration of the snooze in minutes
        #[arg(long, default_value_t = 60)]
        minutes: u64,
    },
    /// Run the Linux D-Bus StatusNotifierItem tray adapter (Linux only)
    Tray {
        /// Show Batch the lynx instead of the GPU waveform
        #[arg(long)]
        pet: bool,
        /// Use dark ink for a light panel
        #[arg(long)]
        light: bool,
        /// Display the built-in example snapshot instead of reading snapshot.json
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

/// Refuse an incomplete target before persisting a mute for the wrong cluster.
/// Jobs outside the current snapshot can still be marked by their exact key.
fn snapshot_for_job(
    state_dir: &Path,
    job: &str,
    profile: Option<&str>,
    remote: Option<&str>,
) -> Result<Option<BarSnapshot>> {
    validate_job_id(job)?;
    if let Some(p) = profile {
        validate_safe_ident("profile", p)?;
    }
    if let Some(r) = remote {
        validate_remote_host(r)?;
    }
    let snapshot = read_snapshot(state_dir).ok();
    refuse_example_data(snapshot.as_ref())?;
    if let Some(snapshot) = &snapshot
        && snapshot.jobs.iter().any(|card| card.job_id == job)
        && !snapshot.jobs.iter().any(|card| {
            card.job_id == job
                && card.profile.as_deref() == profile
                && card.remote.as_deref() == remote
        })
    {
        bail!(
            "job {job} is listed on a different cluster. Supply its exact --profile and --remote when configured"
        );
    }
    Ok(snapshot)
}

/// Example data (`poll --demo`) describes no real job: nothing about it may
/// change monitoring state or reach a cluster.
fn refuse_example_data(snapshot: Option<&BarSnapshot>) -> Result<()> {
    if snapshot.is_some_and(|s| s.demo) {
        bail!(
            "snapshot.json shows example data from `poll --demo`; run `hpc-compose-bar poll` to return to your jobs first"
        );
    }
    Ok(())
}

/// Refuses a hand-off to a job of the example data shown right now.
fn refuse_example_job(state_dir: &Path, target: &HandOffTarget) -> Result<()> {
    let Some(job) = target.job() else {
        return Ok(());
    };
    let snapshot = read_snapshot(state_dir).ok().filter(|s| s.demo);
    let is_example_job = snapshot.as_ref().is_some_and(|s| {
        s.jobs.iter().any(|card| {
            card.job_id == job
                && card.profile.as_deref() == target.profile()
                && card.remote.as_deref() == target.remote()
        })
    });
    if is_example_job {
        refuse_example_data(snapshot.as_ref())?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    if matches!(
        cli.command,
        Commands::Config {
            print_defaults: true,
            ..
        }
    ) {
        print!("{}", default_config_toml());
        return Ok(());
    }
    let cfg_dir = cli.config_dir.unwrap_or_else(default_config_dir);
    let state_dir = cli.state_dir.unwrap_or_else(default_state_dir);
    let config = load_config(&cfg_dir)?;

    match cli.command {
        Commands::Config {
            print_defaults: false,
            json: true,
        } => {
            let output = EffectiveConfigOutput::from_config(&cfg_dir.join("config.toml"), &config);
            println!("{}", serde_json::to_string_pretty(&output)?);
        }
        Commands::Config {
            print_defaults: false,
            json: false,
        } => {
            println!(
                "# Effective config from {}",
                cfg_dir.join("config.toml").display()
            );
            print!("{}", toml::to_string_pretty(&config)?);
        }
        Commands::Config {
            print_defaults: true,
            ..
        } => unreachable!("handled before load_config"),
        Commands::Add {
            path,
            alias,
            compose_file,
            profile,
            remote,
            dry_run,
        } => {
            let outcome = add_project(
                &cfg_dir,
                &AddProjectOptions {
                    path: path.unwrap_or_else(|| PathBuf::from(".")),
                    alias,
                    compose_file,
                    profile,
                    remote,
                    dry_run,
                },
            )?;
            match outcome {
                AddProjectOutcome::Added {
                    project,
                    projects_path,
                } => {
                    let mut details = vec![project.project_root.display().to_string()];
                    if let Some(cf) = project.configured_compose_file() {
                        details.push(cf.to_string());
                    }
                    if let Some(p) = project.profile.as_deref() {
                        details.push(format!("profile={p}"));
                    }
                    if let Some(r) = project.remote.as_deref() {
                        details.push(format!("remote={r}"));
                    }
                    println!(
                        "Added project '{}' ({}) to {}",
                        project.alias,
                        details.join(", "),
                        projects_path.display()
                    );
                }
                AddProjectOutcome::AlreadyTracked {
                    existing_alias,
                    projects_path,
                } => {
                    println!(
                        "Already tracked as '{existing_alias}' in {}",
                        projects_path.display()
                    );
                }
                AddProjectOutcome::DryRun {
                    entry_toml,
                    projects_path,
                    ..
                } => {
                    print!("# Would add to {}\n{entry_toml}", projects_path.display());
                }
            }
        }
        Commands::Poll {
            demo,
            manual,
            json,
            no_desktop_notify,
        } => {
            let lock = StateLock::acquire(&state_dir)?;
            let snap = if demo {
                // Demo jobs are fabricated, so they never reach real alert
                // sinks, and the real snapshot is set aside, not replaced.
                let s = demo_snapshot(now_unix());
                write_demo_snapshot(&state_dir, &s)?;
                s
            } else {
                let registry = load_projects(&cfg_dir)?;
                let mut outcome =
                    poll_all_projects_with_lock(&config, &registry, &state_dir, manual, &lock)?;
                // After every poll, also one without new transitions: that
                // is when alerts held back earlier are delivered. The alerts
                // released are added to the snapshot as `banner_alerts`.
                let bins = SinkBinaries::system_defaults();
                if let Err(err) = dispatch_and_record_poll_alerts_with_lock(
                    &PollAlertContext {
                        config: &config,
                        state_dir: &state_dir,
                        local_minute: local_minute_of_day(),
                        desktop: !no_desktop_notify,
                        bins: &bins,
                    },
                    &mut outcome,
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
            } else if manual {
                let projects_n = if demo {
                    snap.sessions.len()
                } else {
                    snap.projects.len()
                };
                let jobs_n = snap.jobs.len();
                let attn_n = snap.counts.action_required;
                let degraded_n = snap.counts.degraded;
                let attention_summary = if degraded_n > 0 {
                    format!("{attn_n} need attention, {degraded_n} degraded")
                } else {
                    format!("{attn_n} need attention")
                };
                let snapshot_path = state_dir.join("snapshot.json");
                println!(
                    "Polled {projects_n} {}: {jobs_n} {} ({attention_summary}). Wrote {}",
                    if projects_n == 1 {
                        "project"
                    } else {
                        "projects"
                    },
                    if jobs_n == 1 { "job" } else { "jobs" },
                    snapshot_path.display()
                );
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
                RenderTarget::Tmux => render_tmux(
                    &snap,
                    now,
                    RenderOptions {
                        mode,
                        styled,
                        light_theme: light,
                        pet: use_pet,
                        ascii,
                    },
                ),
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
            target,
            dry_run,
            json,
            expect_command,
        } => {
            refuse_example_job(&state_dir, &target)?;
            let argv = target.argv(&config.hpc_compose_bin, &state_dir)?;
            let root = target.project_root.as_deref();
            let command = format_shell_command_in_dir(root, &argv)?;
            anyhow::ensure!(
                expect_command.is_none_or(|expected| expected == command),
                "the selected command changed since preview. Check the target and try again"
            );
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&target.preview(&argv, &command))?
                );
                return Ok(());
            }
            for warning in target.target_warnings() {
                eprintln!("hpc-compose-bar: warning: {warning}");
            }
            if dry_run {
                println!("{command}");
            } else {
                launch_in_terminal(config.terminal.as_deref(), root, &argv)?;
            }
        }
        Commands::Copy { target } => {
            refuse_example_job(&state_dir, &target)?;
            let argv = target.argv(&config.hpc_compose_bin, &state_dir)?;
            let cmd = format_shell_command_in_dir(target.project_root.as_deref(), &argv)?;
            for warning in target.target_warnings() {
                eprintln!("hpc-compose-bar: warning: {warning}");
            }
            match copy_to_clipboard(&cmd) {
                Ok(backend) => println!("{cmd} (clipboard: {backend})"),
                Err(err) => {
                    // The command stays selectable on stdout; the failure is
                    // reported, not passed off as a copy.
                    println!("{cmd}");
                    eprintln!("hpc-compose-bar: not copied: {err:#}");
                    std::process::exit(1);
                }
            }
        }
        Commands::Ack {
            job,
            profile,
            remote,
        } => {
            let _lock = StateLock::acquire(&state_dir)?;
            let snapshot =
                snapshot_for_job(&state_dir, &job, profile.as_deref(), remote.as_deref())?;
            let target_cluster = job_cluster_key(profile.as_deref(), remote.as_deref());
            if let Some(card) = snapshot.as_ref().and_then(|snap| {
                snap.jobs
                    .iter()
                    .find(|card| card.job_id == job && card.cluster_key() == target_cluster)
            }) && !card.terminal
            {
                bail!(
                    "job {job} is still {}: an acknowledgment is for the outcome of a finished job, and this one has none yet",
                    card.scheduler_state.to_lowercase()
                );
            }
            let target_key = JobCardKey::new(profile.as_deref(), remote.as_deref(), &job);
            let mut seen = load_seen_state(&state_dir);
            seen.mark_job_seen(target_key);
            save_seen_state(&state_dir, &seen)?;
            let card_key = target_key.encode();
            if let Some(mut snap) = snapshot {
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
                let before_alerts = snap.banner_alerts.len();
                snap.banner_alerts
                    .retain(|alert| alert.job_card_key.as_deref() != Some(card_key.as_str()));
                if snap.banner_alerts.len() != before_alerts {
                    changed = true;
                }
                if changed {
                    let now = now_unix();
                    let retained = retain_transitions(&[], Some(&snap), &snap.jobs, now);
                    snap.transitions = retained;
                    // An acknowledgment changes attention, not how current
                    // the data is: the poll's freshness stays.
                    let (worst_attention, _, counts) = reduce_fleet(&snap.jobs, &snap.sessions);
                    snap.worst_attention = worst_attention;
                    snap.counts = counts;
                    snap.pet_state = Some(derive_pet_state(&snap, now));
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
            let now = now_unix();
            let until = now.saturating_add(minutes.saturating_mul(60));
            let _lock = StateLock::acquire(&state_dir)?;
            let snapshot =
                snapshot_for_job(&state_dir, &job, profile.as_deref(), remote.as_deref())?;
            let target_cluster = job_cluster_key(profile.as_deref(), remote.as_deref());
            if let Some(card) = snapshot.as_ref().and_then(|snap| {
                snap.jobs
                    .iter()
                    .find(|card| card.job_id == job && card.cluster_key() == target_cluster)
            }) && card.terminal
            {
                bail!(
                    "job {job} has already finished ({}): snoozing is for active jobs; use `hpc-compose-bar ack` instead",
                    card.scheduler_state.to_lowercase()
                );
            }
            let target_key = JobCardKey::new(profile.as_deref(), remote.as_deref(), &job);
            let mut seen = load_seen_state(&state_dir);
            seen.set_job_snooze(target_key, until);
            seen.prune_expired_snoozes(now);
            save_seen_state(&state_dir, &seen)?;
            let card_key = target_key.encode();
            if let Some(mut snap) = snapshot {
                for card in &mut snap.jobs {
                    if card.job_id == job && card.cluster_key() == target_cluster {
                        card.snoozed_until_unix = (until > now).then_some(until);
                    }
                }
                if until > now {
                    snap.banner_alerts.retain(|alert| {
                        alert.urgent || alert.job_card_key.as_deref() != Some(card_key.as_str())
                    });
                    snap.transitions.retain(|transition| {
                        transition.urgent || transition.card_key() != card_key
                    });
                }
                snap.snoozed_until_unix = seen.active_snooze_until(now);
                write_snapshot_atomic(&state_dir, &snap)?;
            }
            if until > now
                && let Some(job_root) = job_root
            {
                record_snooze_annotation(&job_root, &job, now, until)?;
            }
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
