//! CLI entrypoint for the `hpc-compose-bar` ambient status-bar and
//! policy-safe notification companion.

use std::path::PathBuf;

use anyhow::Result;
#[cfg(not(target_os = "linux"))]
use anyhow::bail;
use clap::{Parser, Subcommand};

use hpc_compose_bar::commands::{
    CopyOutcome, IconCommandOptions, JobTarget, OpenCommandOptions, PollCommandOptions,
    RenderCommandOptions, RenderTarget, SnoozeCommandOptions, ack_job_command,
    format_effective_config, run_add_command, run_copy_command, run_icon_command, run_open_command,
    run_poll_command, run_render_command, snooze_job_command,
};
use hpc_compose_bar::config::{
    AddProjectOptions, GlanceMode, default_config_dir, default_config_toml, default_state_dir,
    load_config,
};
use hpc_compose_bar::icons::PetPose;
use hpc_compose_bar::launcher::HandOffTarget;
use hpc_compose_bar::snapshot::{Freshness, VisualAttention};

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
        #[arg(long, value_enum)]
        glance: Option<GlanceMode>,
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
        #[arg(long, value_enum, default_value_t = VisualAttention::Healthy)]
        state: VisualAttention,
        /// Freshness state to draw (live filled, stale/offline hollow, auth-required key)
        #[arg(long, value_enum, default_value_t = Freshness::Live)]
        freshness: Freshness,
        /// Draw Batch the lynx instead of the GPU waveform
        #[arg(long)]
        pet: bool,
        /// Draw Batch in this pose (implies --pet)
        #[arg(long, value_enum)]
        pose: Option<PetPose>,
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
            json,
        } => {
            print!("{}", format_effective_config(&cfg_dir, &config, json)?);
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
            let out = run_add_command(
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
            print!("{out}");
        }
        Commands::Poll {
            demo,
            manual,
            json,
            no_desktop_notify,
        } => {
            if let Some(out) = run_poll_command(
                &cfg_dir,
                &state_dir,
                &config,
                &PollCommandOptions {
                    demo,
                    manual,
                    json,
                    no_desktop_notify,
                },
            )? {
                print!("{out}");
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
            let out = run_render_command(
                &state_dir,
                &config,
                &RenderCommandOptions {
                    target,
                    glance,
                    styled,
                    light,
                    pet,
                    ascii,
                    demo,
                },
            );
            println!("{out}");
        }
        Commands::Icon {
            state,
            freshness,
            pet,
            pose,
            blink_frame,
        } => {
            print!(
                "{}",
                run_icon_command(&IconCommandOptions {
                    state,
                    freshness,
                    pet,
                    pose,
                    blink_frame,
                })
            );
        }
        Commands::Open {
            target,
            dry_run,
            json,
            expect_command,
        } => {
            if let Some(out) = run_open_command(
                &state_dir,
                &config,
                &OpenCommandOptions {
                    target,
                    dry_run,
                    json,
                    expect_command,
                },
            )? {
                print!("{out}");
            }
        }
        Commands::Copy { target } => match run_copy_command(&state_dir, &config, &target)? {
            CopyOutcome::Copied { command, backend } => {
                println!("{command} (clipboard: {backend})");
            }
            CopyOutcome::ClipboardUnavailable { command, error } => {
                // The command stays selectable on stdout; the failure is
                // reported, not passed off as a copy.
                println!("{command}");
                eprintln!("hpc-compose-bar: not copied: {error}");
                std::process::exit(1);
            }
        },
        Commands::Ack {
            job,
            profile,
            remote,
        } => {
            ack_job_command(
                &state_dir,
                &JobTarget {
                    job,
                    profile,
                    remote,
                },
            )?;
        }
        Commands::Snooze {
            job,
            profile,
            remote,
            job_root,
            minutes,
        } => {
            snooze_job_command(
                &state_dir,
                &SnoozeCommandOptions {
                    target: JobTarget {
                        job,
                        profile,
                        remote,
                    },
                    job_root,
                    minutes,
                },
            )?;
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
