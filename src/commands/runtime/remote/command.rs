//! Build delegated commands and forward parsed global options without changing workload arguments.

use super::super::MetricsOverrides;
use crate::shell_quote;
use anyhow::{Context, Result, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, RemoteInstallMode, WatchMode};
use hpc_compose::context::ResolvedContext;
use std::path::Path;

/// Options that preserve the local `up` CLI contract when delegating the actual
/// submission to a login node. Tool-path overrides are intentionally excluded:
/// the login node should resolve its own scheduler/runtime binaries from its
/// environment and staged settings.
#[derive(Debug, Clone)]
pub(crate) struct RemoteUpOptions {
    pub keep_failed_prep: bool,
    pub skip_prepare: bool,
    pub force_rebuild: bool,
    pub no_preflight: bool,
    pub allow_resume_changes: bool,
    pub resume_diff_only: bool,
    pub dry_run: bool,
    pub detach: bool,
    pub format: Option<OutputFormat>,
    pub print_endpoints: bool,
    pub watch_mode: WatchMode,
    pub hold_on_exit: HoldOnExit,
    pub notify: Option<hpc_compose::cli::TerminalNotificationMode>,
    /// Forward `--no-receipt` so the login node's watched `up` ends without
    /// printing the run receipt.
    pub no_receipt: bool,
    pub quiet: bool,
    pub install_mode: RemoteInstallMode,
    pub metrics_overrides: MetricsOverrides,
    /// Forward `--prepare-verbose` so the login node streams raw image-prepare
    /// output (the `HPC_COMPOSE_PREPARE_VERBOSE` env does not cross SSH).
    pub prepare_verbose: bool,
    /// Skip the confirmation prompt when the rsync preview shows that files on
    /// the login node would be deleted. Not forwarded to the remote `up`.
    pub yes: bool,
    /// Optional parent job id forwarded to remote `up --parent-job`.
    pub parent_job: Option<String>,
    /// Lineage relation forwarded with `--parent-job`.
    pub relation: crate::cli::LineageRelationArg,
    /// Optional `--wrap <[SERVICE=]ARGV>` overrides forwarded to remote `up`.
    pub wrap: Vec<String>,
}

fn output_format_arg(format: OutputFormat) -> &'static str {
    match format {
        OutputFormat::Text => "text",
        OutputFormat::Json => "json",
    }
}

fn watch_mode_arg(mode: WatchMode) -> &'static str {
    match mode {
        WatchMode::Auto => "auto",
        WatchMode::Tui => "tui",
        WatchMode::Line => "line",
    }
}

fn hold_on_exit_arg(hold: HoldOnExit) -> &'static str {
    match hold {
        HoldOnExit::Never => "never",
        HoldOnExit::Failure => "failure",
        HoldOnExit::Always => "always",
    }
}

/// Global flags forwarded before the `up` subcommand so the remote process uses
/// the same settings context as the local command resolution.
pub(super) fn forwarded_global_flags(
    context: &ResolvedContext,
    stage_root: &Path,
    quiet: bool,
) -> Result<Vec<String>> {
    let mut flags = Vec::new();
    if quiet {
        flags.push("--quiet".to_string());
    }
    if let Some(settings_path) = context.settings_path.as_ref() {
        let rel = settings_path.strip_prefix(stage_root).with_context(|| {
            format!(
                "up --remote cannot forward settings file '{}' because it is outside the staged project '{}'",
                settings_path.display(),
                stage_root.display()
            )
        })?;
        flags.push("--settings-file".to_string());
        flags.push(shell_quote::quote(&rel.to_string_lossy()));
    }
    if let Some(profile) = context.selected_profile.as_ref() {
        flags.push("--profile".to_string());
        flags.push(shell_quote::quote(profile));
    }
    Ok(flags)
}

/// Flags forwarded to the remote `hpc-compose up`. When not detaching, the
/// default remote stream runs over a non-TTY SSH pipe, so auto mode is converted
/// to line mode to keep output deterministic. Explicit TUI mode is rejected
/// before SSH because it cannot work through that non-TTY pipe.
pub(super) fn forwarded_up_flags(options: RemoteUpOptions) -> Result<Vec<String>> {
    if !options.detach && options.watch_mode == WatchMode::Tui {
        bail!("up --remote cannot be combined with --watch-mode tui; use --watch-mode line");
    }

    let mut flags = Vec::new();
    if options.keep_failed_prep {
        flags.push("--keep-failed-prep".to_string());
    }
    if options.skip_prepare {
        flags.push("--skip-prepare".to_string());
    }
    if options.force_rebuild {
        flags.push("--force-rebuild".to_string());
    }
    if options.no_preflight {
        flags.push("--no-preflight".to_string());
    }
    if options.allow_resume_changes {
        flags.push("--allow-resume-changes".to_string());
    }
    if options.resume_diff_only {
        flags.push("--resume-diff-only".to_string());
    }
    if options.dry_run {
        flags.push("--dry-run".to_string());
    }
    if options.detach {
        flags.push("--detach".to_string());
    }
    if let Some(format) = options.format {
        flags.push("--format".to_string());
        flags.push(output_format_arg(format).to_string());
    }
    if options.print_endpoints {
        flags.push("--print-endpoints".to_string());
    }
    if !options.detach {
        flags.push("--watch-mode".to_string());
        flags.push(
            match options.watch_mode {
                WatchMode::Auto => "line",
                WatchMode::Line => "line",
                WatchMode::Tui => unreachable!("TUI mode rejected above"),
            }
            .to_string(),
        );
    } else if options.watch_mode != WatchMode::Auto {
        flags.push("--watch-mode".to_string());
        flags.push(watch_mode_arg(options.watch_mode).to_string());
    }
    if options.hold_on_exit != HoldOnExit::Failure {
        flags.push("--hold-on-exit".to_string());
        flags.push(hold_on_exit_arg(options.hold_on_exit).to_string());
    }
    if !options.detach
        && !options.dry_run
        && let Some(notify) = options.notify
    {
        flags.push(format!("--notify={}", notify.as_cli_str()));
    }
    if options.no_receipt && !options.detach && !options.dry_run {
        flags.push("--no-receipt".to_string());
    }
    if options.prepare_verbose {
        flags.push("--prepare-verbose".to_string());
    }
    if options.metrics_overrides.disable {
        flags.push("--no-metrics".to_string());
    } else if let Some(interval) = options.metrics_overrides.interval_seconds {
        flags.push("--metrics-interval".to_string());
        flags.push(interval.to_string());
    }
    if let Some(parent_job) = options.parent_job {
        validate_forwarded_job_id(&parent_job)?;
        flags.push("--parent-job".to_string());
        flags.push(shell_quote::quote(&parent_job));
        flags.push("--relation".to_string());
        flags.push(options.relation.as_str().to_string());
    }
    for wrap in options.wrap {
        flags.push("--wrap".to_string());
        flags.push(shell_quote::quote(&wrap));
    }
    Ok(flags)
}

fn validate_forwarded_job_id(job_id: &str) -> Result<()> {
    let trimmed = job_id.trim();
    if trimmed.is_empty() || trimmed != job_id {
        return Err(crate::exit::UsageError::new(format!(
            "--parent-job {job_id:?} must be a non-empty job id without leading or trailing whitespace"
        ))
        .into());
    }
    let mut components = Path::new(job_id).components();
    let single_normal = matches!(
        (components.next(), components.next()),
        (Some(std::path::Component::Normal(c)), None) if c == std::ffi::OsStr::new(job_id)
    );
    if !single_normal
        || !job_id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
    {
        return Err(crate::exit::UsageError::new(format!(
            "--parent-job {job_id:?} contains unsupported characters; expected a Slurm or local job id"
        ))
        .into());
    }
    Ok(())
}

/// The remote shell command: cd into the staged project, then run `up`. The
/// user-controlled values (stage, spec path(s), forwarded settings/profile values)
/// are passed through the canonical shell quoter; `cd`, `&&`, and flag names are
/// fixed safe tokens.
#[cfg(test)]
pub(super) fn build_remote_command(
    remote_bin: &str,
    stage: &str,
    spec_rel: &str,
    global_flags: &[String],
    up_flags: &[String],
) -> String {
    build_remote_command_many(
        remote_bin,
        stage,
        &[spec_rel.to_string()],
        global_flags,
        up_flags,
    )
}

/// Multi-file variant of [`build_remote_command`] that forwards every staged
/// `-f <rel>` compose file in overlay order.
#[cfg(test)]
pub(super) fn build_remote_command_many(
    remote_bin: &str,
    stage: &str,
    spec_rels: &[String],
    global_flags: &[String],
    up_flags: &[String],
) -> String {
    build_remote_command_many_with_env(remote_bin, stage, spec_rels, global_flags, up_flags, None)
}

/// Like [`build_remote_command_many`], optionally prepending trusted POSIX
/// `KEY=VAL` env assignments (such as local notification dialect/TTY hints)
/// immediately before `remote_bin`.
pub(super) fn build_remote_command_many_with_env(
    remote_bin: &str,
    stage: &str,
    spec_rels: &[String],
    global_flags: &[String],
    up_flags: &[String],
    env_prefix: Option<&str>,
) -> String {
    let mut parts = vec![
        "cd".to_string(),
        "--".to_string(),
        shell_quote::quote(stage),
        "&&".to_string(),
    ];
    if let Some(prefix) = env_prefix.filter(|p| !p.trim().is_empty()) {
        parts.push(prefix.to_string());
    }
    parts.push(shell_quote::quote(remote_bin));
    parts.extend(global_flags.iter().cloned());
    parts.push("up".to_string());
    for spec_rel in spec_rels {
        parts.push("-f".to_string());
        parts.push(shell_quote::quote(spec_rel));
    }
    parts.extend(up_flags.iter().cloned());
    parts.join(" ")
}

/// Extra laptop-local presentation and hint context forwarded to `watch --remote --watch-mode tui`
/// when the remote `hpc-compose` binary version supports it (`>= 0.4.0`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct WatchRemoteForwarding {
    pub(crate) remote_hint: Option<String>,
    pub(crate) local_files: Vec<String>,
    pub(crate) profile: Option<String>,
    pub(crate) local_unicode: bool,
    pub(crate) explicit_glyphs: bool,
    pub(crate) forward_no_color: bool,
    pub(crate) explicit_color: bool,
}

/// Per-command adjustments applied when a follow-up argv is delegated with
/// `--remote`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct FollowupAdjustments {
    /// Append `--yes`: a destructive `cancel`/`down` was already confirmed on
    /// the laptop, and the SSH session has no terminal to prompt on.
    pub(crate) assume_yes: bool,
    /// Pin `--watch-mode line`: the alternate-screen watch TUI cannot be relayed
    /// over a non-interactive SSH session.
    pub(crate) force_line_watch: bool,
    /// Allocate an interactive remote PTY (`ssh -t`, `RemoteCommand=none`) over
    /// the active ControlMaster socket (used by `shell --service --remote` and
    /// `watch --remote --watch-mode tui`).
    pub(crate) tty: bool,
    /// Fail closed with zero network packets when no live SSH ControlMaster
    /// socket exists (`--mux-only` / `HPC_COMPOSE_REMOTE_MUX_ONLY=1`).
    pub(crate) mux_only: bool,
    /// Optional laptop-local hint/glyph/color context for `watch --remote --watch-mode tui`.
    pub(crate) watch_tui: Option<WatchRemoteForwarding>,
    /// Resolved local notification mode to forward (with laptop TTY/OSC/tmux hints).
    pub(crate) notify_mode: Option<hpc_compose::cli::TerminalNotificationMode>,
    /// Extra internal flags appended before any trailing `--` payload
    /// (for example `pull --remote` forwarding the laptop's SSH destination and
    /// effective ControlMaster/extra options).
    pub(crate) extra_args: Vec<String>,
}

/// Local `HPC_COMPOSE_*` defaults that must be spelled out as flags because the
/// environment does not cross SSH.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct FollowupEnvDefaults<'a> {
    pub(super) profile: Option<&'a str>,
    pub(super) settings_file: bool,
}

fn is_short_flag_cluster_with(arg: &str, short: char) -> bool {
    arg.strip_prefix('-').is_some_and(|rest| {
        !rest.starts_with('-') && !rest.starts_with('f') && rest.contains(short)
    })
}

/// Rewrites a local follow-up argv (`status`/`ps`/`stats`/`logs`/`pull`/
/// `watch`/`debug`/`cancel`/`down` plus its flags) for delegation to the remote
/// staged checkout: drops the `--remote` flag, rewrites local compose/settings
/// paths to stage-relative paths, forwards environment-only defaults as flags,
/// applies `adjust`, and forwards every other argument — the subcommand name,
/// `--job-id`, `--format`, `--follow`, … — verbatim, so new flags work without
/// touching this code.
#[cfg(test)]
pub(super) fn rewrite_followup_args(
    raw: &[String],
    spec_rel: &str,
    staged_settings_rel: Option<&str>,
    env_defaults: FollowupEnvDefaults<'_>,
    adjust: FollowupAdjustments,
) -> Vec<String> {
    let (flags, workload) =
        raw.split_at(crate::cli::find_trailing_payload_start(raw).unwrap_or(raw.len()));
    rewrite_followup_args_many(
        flags,
        workload,
        &[spec_rel.to_string()],
        staged_settings_rel,
        env_defaults,
        adjust,
    )
}

pub(super) fn rewrite_followup_args_many(
    raw: &[String],
    workload: &[String],
    spec_rels: &[String],
    staged_settings_rel: Option<&str>,
    env_defaults: FollowupEnvDefaults<'_>,
    adjust: FollowupAdjustments,
) -> Vec<String> {
    let mut out: Vec<String> = Vec::with_capacity(raw.len() + spec_rels.len() * 2 + 4);
    let mut emitted_files = false;
    let mut saw_settings = false;
    let mut saw_profile = false;
    let mut saw_yes = false;
    let mut saw_watch_mode = false;
    let mut iter = raw.iter();
    while let Some(arg) = iter.next() {
        // `--remote` uses require_equals, so the bare form carries no separate
        // value token (only `--remote=HOST` does) — never consume the next arg.
        // `--mux-only` is a laptop-side SSH transport flag; never forward it.
        if arg == "--remote" || arg.starts_with("--remote=") || arg == "--mux-only" {
            continue;
        }
        if arg == "-f" || arg == "--file" {
            iter.next(); // drop the local path
            if !emitted_files {
                for spec_rel in spec_rels {
                    out.push("-f".to_string());
                    out.push(spec_rel.clone());
                }
                emitted_files = true;
            }
            continue;
        }
        // `--file=PATH`, `-f=PATH`, and the attached short form `-fPATH`.
        if arg.starts_with("--file=") || (arg.starts_with("-f") && !arg.starts_with("--")) {
            if !emitted_files {
                for spec_rel in spec_rels {
                    out.push("-f".to_string());
                    out.push(spec_rel.clone());
                }
                emitted_files = true;
            }
            continue;
        }
        if arg == "--settings-file" || arg.starts_with("--settings-file=") {
            if arg == "--settings-file" {
                iter.next(); // drop the local path
            }
            if let Some(settings_rel) = staged_settings_rel {
                out.push("--settings-file".to_string());
                out.push(settings_rel.to_string());
            }
            saw_settings = true;
            continue;
        }
        if adjust.force_line_watch && (arg == "--watch-mode" || arg.starts_with("--watch-mode=")) {
            if arg == "--watch-mode" {
                iter.next(); // replaced below
            }
            out.push("--watch-mode".to_string());
            out.push("line".to_string());
            saw_watch_mode = true;
            continue;
        }
        saw_profile |= arg == "--profile" || arg.starts_with("--profile=");
        saw_yes |= arg == "--yes" || is_short_flag_cluster_with(arg, 'y');
        out.push(arg.clone());
    }
    if !emitted_files {
        // The user relied on default compose discovery or settings compose_files; pin staged paths.
        for spec_rel in spec_rels {
            out.push("-f".to_string());
            out.push(spec_rel.clone());
        }
    }
    if !saw_profile && let Some(profile) = env_defaults.profile {
        out.push("--profile".to_string());
        out.push(profile.to_string());
    }
    if !saw_settings
        && env_defaults.settings_file
        && let Some(settings_rel) = staged_settings_rel
    {
        out.push("--settings-file".to_string());
        out.push(settings_rel.to_string());
    }
    if adjust.force_line_watch && !saw_watch_mode {
        out.push("--watch-mode".to_string());
        out.push("line".to_string());
    }
    if adjust.assume_yes && !saw_yes {
        out.push("--yes".to_string());
    }
    out.extend(adjust.extra_args);
    if !workload.is_empty() {
        if workload.first().map(String::as_str) != Some("--") {
            out.push("--".to_string());
        }
        out.extend(workload.iter().cloned());
    }
    out
}
