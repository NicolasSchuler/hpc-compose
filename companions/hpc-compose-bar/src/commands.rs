//! High-level CLI command handlers and state-mutation transactions for
//! `hpc-compose-bar`, keeping [`crate`] entrypoints testable and `src/main.rs`
//! thin.

use std::path::{Path, PathBuf};

use anyhow::{Result, bail};
use clap::ValueEnum;

use crate::config::{
    AddProjectOptions, AddProjectOutcome, BarConfig, EffectiveConfigOutput, GlanceMode,
    add_project, load_projects,
};
use crate::fetch_guard::poll_all_projects_with_lock;
use crate::fs_lock::now_unix;
use crate::icons::{BlinkFrame, PetPose, render_icon_svg, render_pet_pose_svg};
use crate::launcher::{
    HandOffTarget, copy_to_clipboard, format_shell_command_in_dir, launch_in_terminal,
};
use crate::notify::{
    PollAlertContext, SinkBinaries, dispatch_and_record_poll_alerts_with_lock, local_minute_of_day,
    record_snooze_annotation,
};
use crate::render_text::{RenderOptions, render_swiftbar, render_tmux, render_waybar_json};
use crate::sanitize::{validate_job_id, validate_remote_host, validate_safe_ident};
use crate::snapshot::{
    BarSnapshot, Freshness, JobCardKey, StateLock, VisualAttention, demo_snapshot,
    derive_pet_state, empty_offline_snapshot, job_cluster_key, load_seen_state, read_snapshot,
    reduce_fleet, retain_transitions, save_seen_state, write_demo_snapshot, write_snapshot_atomic,
};

/// Status-bar host format accepted by `hpc-compose-bar render`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum RenderTarget {
    /// One-line tmux status segment.
    Tmux,
    /// SwiftBar / xbar plugin output with header and dropdown menu.
    Swiftbar,
    /// Waybar custom-module JSON object.
    Waybar,
}

/// Options for `hpc-compose-bar poll`.
#[derive(Debug, Clone, Copy, Default)]
pub struct PollCommandOptions {
    /// Write a fabricated example snapshot instead of polling real projects.
    pub demo: bool,
    /// User-triggered poll: bypass keepalive policy pauses and print a summary.
    pub manual: bool,
    /// Emit the resulting snapshot as pretty-printed JSON.
    pub json: bool,
    /// Skip macOS and Linux desktop notification sinks during alert dispatch.
    pub no_desktop_notify: bool,
}

/// Options for `hpc-compose-bar render`.
#[derive(Debug, Clone, Copy)]
pub struct RenderCommandOptions {
    /// Target host format (`tmux`, `swiftbar`, or `waybar`).
    pub target: RenderTarget,
    /// Optional status-line density override.
    pub glance: Option<GlanceMode>,
    /// Emit tmux color styling sequences (tmux target only).
    pub styled: bool,
    /// Use the light-theme color palette when `styled` is set.
    pub light: bool,
    /// Prefix the status line with Batch the lynx's five-character face.
    pub pet: bool,
    /// Use plain ASCII status glyphs instead of Unicode symbols.
    pub ascii: bool,
    /// Render the built-in example snapshot instead of reading `snapshot.json`.
    pub demo: bool,
}

/// Options for `hpc-compose-bar icon`.
#[derive(Debug, Clone, Copy)]
pub struct IconCommandOptions {
    /// Visual attention state to draw.
    pub state: VisualAttention,
    /// Freshness state to draw.
    pub freshness: Freshness,
    /// Draw Batch the lynx instead of the GPU waveform.
    pub pet: bool,
    /// Optional explicit pose for Batch (implies `pet`).
    pub pose: Option<PetPose>,
    /// Optional blink animation frame (`1`, `2`, or `3`).
    pub blink_frame: Option<u8>,
}

/// Options for `hpc-compose-bar open`.
#[derive(Debug, Clone)]
pub struct OpenCommandOptions {
    /// Validated command hand-off target.
    pub target: HandOffTarget,
    /// Print the previewed command instead of launching a terminal.
    pub dry_run: bool,
    /// Emit the dry-run preview as structured JSON.
    pub json: bool,
    /// Refuse to proceed if the resolved command differs from this preview.
    pub expect_command: Option<String>,
}

/// Cluster-qualified job identifier used by `ack` and `snooze`.
#[derive(Debug, Clone)]
pub struct JobTarget {
    /// Slurm job ID.
    pub job: String,
    /// Optional configured cluster profile.
    pub profile: Option<String>,
    /// Optional configured SSH login host.
    pub remote: Option<String>,
}

/// Options for `hpc-compose-bar snooze`.
#[derive(Debug, Clone)]
pub struct SnoozeCommandOptions {
    /// Cluster-qualified target job.
    pub target: JobTarget,
    /// Optional local job directory where a snooze annotation is appended.
    pub job_root: Option<PathBuf>,
    /// Duration of the snooze in minutes.
    pub minutes: u64,
}

/// Result of `hpc-compose-bar copy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyOutcome {
    /// Command was copied to the named system clipboard backend.
    Copied {
        /// Formatted shell command.
        command: String,
        /// Clipboard backend label reported by [`copy_to_clipboard`].
        backend: String,
    },
    /// No clipboard utility succeeded; callers print the command and exit 1.
    ClipboardUnavailable {
        /// Formatted shell command kept selectable on stdout.
        command: String,
        /// Human-readable clipboard error detail.
        error: String,
    },
}

/// Formats the effective configuration as either JSON or commented TOML.
pub fn format_effective_config(cfg_dir: &Path, config: &BarConfig, json: bool) -> Result<String> {
    let config_path = cfg_dir.join("config.toml");
    if json {
        let output = EffectiveConfigOutput::from_config(&config_path, config);
        Ok(format!("{}\n", serde_json::to_string_pretty(&output)?))
    } else {
        Ok(format!(
            "# Effective config from {}\n{}",
            config_path.display(),
            toml::to_string_pretty(config)?
        ))
    }
}

/// Registers a project directory in `projects.toml` and returns the CLI status
/// output (including trailing newline).
pub fn run_add_command(cfg_dir: &Path, opts: &AddProjectOptions) -> Result<String> {
    let outcome = add_project(cfg_dir, opts)?;
    let out = match outcome {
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
            format!(
                "Added project '{}' ({}) to {}\n",
                project.alias,
                details.join(", "),
                projects_path.display()
            )
        }
        AddProjectOutcome::AlreadyTracked {
            existing_alias,
            projects_path,
        } => format!(
            "Already tracked as '{existing_alias}' in {}\n",
            projects_path.display()
        ),
        AddProjectOutcome::DryRun {
            entry_toml,
            projects_path,
            ..
        } => format!("# Would add to {}\n{entry_toml}", projects_path.display()),
    };
    Ok(out)
}

/// Runs `hpc-compose-bar poll` under the exclusive state lock and returns any
/// optional stdout payload (`--json` or `--manual`).
pub fn run_poll_command(
    cfg_dir: &Path,
    state_dir: &Path,
    config: &BarConfig,
    opts: &PollCommandOptions,
) -> Result<Option<String>> {
    let lock = StateLock::acquire(state_dir)?;
    let snap = if opts.demo {
        // Demo jobs are fabricated, so they never reach real alert
        // sinks, and the real snapshot is set aside, not replaced.
        let s = demo_snapshot(now_unix());
        write_demo_snapshot(state_dir, &s)?;
        s
    } else {
        let registry = load_projects(cfg_dir)?;
        let mut outcome =
            poll_all_projects_with_lock(config, &registry, state_dir, opts.manual, &lock)?;
        // After every poll, also one without new transitions: that
        // is when alerts held back earlier are delivered. The alerts
        // released are added to the snapshot as `banner_alerts`.
        let bins = SinkBinaries::system_defaults();
        if let Err(err) = dispatch_and_record_poll_alerts_with_lock(
            &PollAlertContext {
                config,
                state_dir,
                local_minute: local_minute_of_day(),
                desktop: !opts.no_desktop_notify,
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

    if opts.json {
        return Ok(Some(format!("{}\n", serde_json::to_string_pretty(&snap)?)));
    }
    if opts.manual {
        let projects_n = if opts.demo {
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
        return Ok(Some(format!(
            "Polled {projects_n} {}: {jobs_n} {} ({attention_summary}). Wrote {}\n",
            if projects_n == 1 {
                "project"
            } else {
                "projects"
            },
            if jobs_n == 1 { "job" } else { "jobs" },
            snapshot_path.display()
        )));
    }
    Ok(None)
}

/// Renders the current (or demo) snapshot for `tmux`, `swiftbar`, or `waybar`.
pub fn run_render_command(
    state_dir: &Path,
    config: &BarConfig,
    opts: &RenderCommandOptions,
) -> String {
    let now = now_unix();
    let snap = if opts.demo {
        demo_snapshot(now)
    } else {
        match read_snapshot(state_dir) {
            Ok(s) => s,
            Err(_) => {
                if matches!(opts.target, RenderTarget::Tmux) {
                    return "hpc?".to_string();
                }
                empty_offline_snapshot(now)
            }
        }
    };
    let mode = opts.glance.unwrap_or(config.glance_mode);
    let use_pet = opts.pet || config.pet_enabled;
    match opts.target {
        RenderTarget::Tmux => render_tmux(
            &snap,
            now,
            RenderOptions {
                mode,
                styled: opts.styled,
                light_theme: opts.light,
                pet: use_pet,
                ascii: opts.ascii,
            },
        ),
        RenderTarget::Swiftbar => {
            let self_bin = std::env::current_exe()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|_| "hpc-compose-bar".to_string());
            render_swiftbar(&snap, now, mode, use_pet, opts.ascii, &self_bin)
        }
        RenderTarget::Waybar => render_waybar_json(&snap, now, mode, use_pet, opts.ascii),
    }
}

/// Renders an 18pt monochrome SVG of the GPU waveform or Batch the lynx.
pub fn run_icon_command(opts: &IconCommandOptions) -> String {
    let blink = match opts.blink_frame {
        Some(1) => Some(BlinkFrame::SquashOld),
        Some(2) => Some(BlinkFrame::ClosedNew),
        Some(3) => Some(BlinkFrame::SquashNew),
        _ => None,
    };
    match opts.pose {
        Some(pose) => render_pet_pose_svg(opts.state, opts.freshness, pose, blink),
        None => render_icon_svg(opts.state, opts.freshness, opts.pet, blink),
    }
}

/// Executes `hpc-compose-bar open`, returning stdout text on `--dry-run` /
/// `--json` or launching the validated command in the configured terminal.
pub fn run_open_command(
    state_dir: &Path,
    config: &BarConfig,
    opts: &OpenCommandOptions,
) -> Result<Option<String>> {
    refuse_example_job(state_dir, &opts.target)?;
    let argv = opts.target.argv(&config.hpc_compose_bin, state_dir)?;
    let root = opts.target.project_root.as_deref();
    let command = format_shell_command_in_dir(root, &argv)?;
    anyhow::ensure!(
        opts.expect_command
            .as_deref()
            .is_none_or(|expected| expected == command),
        "the selected command changed since preview. Check the target and try again"
    );
    if opts.json {
        return Ok(Some(format!(
            "{}\n",
            serde_json::to_string_pretty(&opts.target.preview(&argv, &command))?
        )));
    }
    for warning in opts.target.target_warnings() {
        eprintln!("hpc-compose-bar: warning: {warning}");
    }
    if opts.dry_run {
        Ok(Some(format!("{command}\n")))
    } else {
        launch_in_terminal(config.terminal.as_deref(), root, &argv)?;
        Ok(None)
    }
}

/// Executes `hpc-compose-bar copy`, validating the target and copying the
/// rendered command to the clipboard without exiting the process.
pub fn run_copy_command(
    state_dir: &Path,
    config: &BarConfig,
    target: &HandOffTarget,
) -> Result<CopyOutcome> {
    refuse_example_job(state_dir, target)?;
    let argv = target.argv(&config.hpc_compose_bin, state_dir)?;
    let command = format_shell_command_in_dir(target.project_root.as_deref(), &argv)?;
    for warning in target.target_warnings() {
        eprintln!("hpc-compose-bar: warning: {warning}");
    }
    match copy_to_clipboard(&command) {
        Ok(backend) => Ok(CopyOutcome::Copied {
            command,
            backend: backend.to_string(),
        }),
        Err(err) => Ok(CopyOutcome::ClipboardUnavailable {
            command,
            error: format!("{err:#}"),
        }),
    }
}

/// Acknowledges a finished job under the exclusive state lock, updating
/// `seen.json`, pruning matching `banner_alerts`, and recomputing fleet counts.
pub fn ack_job_command(state_dir: &Path, target: &JobTarget) -> Result<()> {
    let _lock = StateLock::acquire(state_dir)?;
    let snapshot = snapshot_for_job(
        state_dir,
        &target.job,
        target.profile.as_deref(),
        target.remote.as_deref(),
    )?;
    let target_cluster = job_cluster_key(target.profile.as_deref(), target.remote.as_deref());
    if let Some(card) = snapshot.as_ref().and_then(|snap| {
        snap.jobs
            .iter()
            .find(|card| card.job_id == target.job && card.cluster_key() == target_cluster)
    }) && !card.terminal
    {
        bail!(
            "job {} is still {}: an acknowledgment is for the outcome of a finished job, and this one has none yet",
            target.job,
            card.scheduler_state.to_lowercase()
        );
    }
    let target_key = JobCardKey::new(
        target.profile.as_deref(),
        target.remote.as_deref(),
        &target.job,
    );
    let mut seen = load_seen_state(state_dir);
    seen.mark_job_seen(target_key);
    save_seen_state(state_dir, &seen)?;
    let card_key = target_key.encode();
    if let Some(mut snap) = snapshot {
        let mut changed = false;
        for card in &mut snap.jobs {
            if card.terminal
                && card.job_id == target.job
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
            write_snapshot_atomic(state_dir, &snap)?;
        }
    }
    Ok(())
}

/// Snoozes non-urgent alerts for an active job under the exclusive state lock,
/// updating `seen.json`, `snapshot.json`, and an optional local `annotations.jsonl`.
pub fn snooze_job_command(state_dir: &Path, opts: &SnoozeCommandOptions) -> Result<()> {
    let now = now_unix();
    let until = now.saturating_add(opts.minutes.saturating_mul(60));
    let _lock = StateLock::acquire(state_dir)?;
    let target = &opts.target;
    let snapshot = snapshot_for_job(
        state_dir,
        &target.job,
        target.profile.as_deref(),
        target.remote.as_deref(),
    )?;
    let target_cluster = job_cluster_key(target.profile.as_deref(), target.remote.as_deref());
    if let Some(card) = snapshot.as_ref().and_then(|snap| {
        snap.jobs
            .iter()
            .find(|card| card.job_id == target.job && card.cluster_key() == target_cluster)
    }) && card.terminal
    {
        bail!(
            "job {} has already finished ({}): snoozing is for active jobs; use `hpc-compose-bar ack` instead",
            target.job,
            card.scheduler_state.to_lowercase()
        );
    }
    let target_key = JobCardKey::new(
        target.profile.as_deref(),
        target.remote.as_deref(),
        &target.job,
    );
    let mut seen = load_seen_state(state_dir);
    seen.set_job_snooze(target_key, until);
    seen.prune_expired_snoozes(now);
    save_seen_state(state_dir, &seen)?;
    let card_key = target_key.encode();
    if let Some(mut snap) = snapshot {
        for card in &mut snap.jobs {
            if card.job_id == target.job && card.cluster_key() == target_cluster {
                card.snoozed_until_unix = (until > now).then_some(until);
            }
        }
        if until > now {
            snap.banner_alerts.retain(|alert| {
                alert.urgent || alert.job_card_key.as_deref() != Some(card_key.as_str())
            });
            snap.transitions
                .retain(|transition| transition.urgent || transition.card_key() != card_key);
        }
        snap.snoozed_until_unix = seen.active_snooze_until(now);
        write_snapshot_atomic(state_dir, &snap)?;
    }
    if until > now
        && let Some(job_root) = opts.job_root.as_deref()
    {
        record_snooze_annotation(job_root, &target.job, now, until)?;
    }
    Ok(())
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

#[cfg(test)]
#[path = "commands_tests.rs"]
mod tests;
