//! Thin CLI orchestration for remote cluster delegation and SSH ControlMaster
//! session commands (`up --remote`, `remote status|login|logout`, remote
//! follow-ups, `diff --remote --against-spec`, and `jobs export --remote`).
//!
//! All non-presentation SSH/rsync transport, staging, probing, capture, and
//! session mechanics live in Layer-2 [`crate::remote`].

use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use anyhow::{Context, Result, anyhow, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, RemoteInstallMode, WatchMode};
use hpc_compose::context::ResolvedContext;

use super::common::{DiffOutputFormat, JobsExportCliOptions, MetricsOverrides};
use crate::cli::Invocation;
use crate::job::diagnosis::remote_comparison_yaml;
use crate::path_util::repo_root_or_cwd;
use crate::progress::ProgressReporter;
use crate::remote::{
    FollowupArgRewrite, FollowupEnvDefaults, InstallPolicy, LocalStagingGuard, OTP_MULTIPLEX_NOTE,
    REMOTE_INSTALL_ENV, REMOTE_USER_ENV, RemoteCommandBuilder, RemoteFollowupTarget,
    RemoteInstallEvent, RemoteStagingGuard, RemoteUnreachableReason, RsyncProgress,
    SSH_REMOTE_CAPTURE_TIMEOUT, TimedCommandOutput, apply_login_user, build_base_ssh_args,
    build_interactive_ssh_args, build_remote_command_many_with_env, build_rsync_args,
    build_rsync_ssh_transport, child_status_result, choose_rsync_progress, close_remote_session,
    combine_remote_env_prefix, effective_remote_ssh_opts_for_context, ensure_control_master_dir,
    ensure_remote_binary, format_remote_ssh_preview, format_version, forwarded_global_flags,
    manual_install_hint, open_remote_login_session, parse_rsync_deletions, parse_version,
    prepare_followup_ssh_opts, probe_remote_binary, probe_remote_session_status,
    remote_deletion_details, remote_protect_filters_for_spec, remote_stage_path_with_base,
    remote_stage_root, rendered_script_protect_filter, resolve_install_policy, resolve_remote_host,
    resolve_remote_session_targets, rewrite_followup_args_many, rsync_preview_args,
    rsync_supports_info_progress2, run_command_output_with_timeout, run_delegate_capturing_job_id,
    run_live_rsync, stage_relative_compose_files, validate_forwarded_job_id,
    validate_remote_destination, without_rsync_delete,
};
use crate::term::StyleContext;

/// Number of `[n/N]` phases `up --remote` reports.
const REMOTE_UP_STEPS: usize = 4;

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

/// Extra laptop-local presentation and hint context forwarded to
/// `watch --remote --watch-mode tui` when the remote `hpc-compose` binary
/// version supports it (`>= 0.4.0`).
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
    /// Extra internal flags appended before any trailing `--` payload.
    pub(crate) extra_args: Vec<String>,
}

fn install_policy_from_cli(mode: RemoteInstallMode) -> InstallPolicy {
    match mode {
        RemoteInstallMode::Auto => InstallPolicy::Auto,
        RemoteInstallMode::Never => InstallPolicy::Never,
        RemoteInstallMode::Force => InstallPolicy::Force,
    }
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
                WatchMode::Auto | WatchMode::Line => "line",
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
        flags.push(parent_job);
        flags.push("--relation".to_string());
        flags.push(options.relation.as_str().to_string());
    }
    for wrap in options.wrap {
        flags.push("--wrap".to_string());
        flags.push(wrap);
    }
    Ok(flags)
}

pub(super) fn remote_protect_filters(
    context: &ResolvedContext,
    project_dir: &Path,
) -> Result<Vec<String>> {
    let compose_file = &context.compose_file.value;
    let input = crate::commands::load::LoadRequest::from_context(context);
    let resolved = input.resolve_spec().with_context(|| {
        format!(
            "failed to load '{}' to find slurm.artifacts.export_dir",
            compose_file.display()
        )
    })?;
    Ok(remote_protect_filters_for_spec(
        &resolved.spec,
        compose_file,
        project_dir,
    ))
}

pub(crate) fn remote_up(
    context: &ResolvedContext,
    remote_flag: &str,
    local: bool,
    options: RemoteUpOptions,
) -> Result<()> {
    if local {
        return Err(crate::exit::UsageError::new(
            "up --remote cannot be combined with --local: --local launches on this host, \
             --remote delegates submission to the login node",
        )
        .into());
    }

    let bare_host = resolve_remote_host(remote_flag, context.login_host.as_deref())?;
    let env_user = env::var(REMOTE_USER_ENV).ok();
    let host = apply_login_user(
        &bare_host,
        context.login_user.as_deref(),
        env_user.as_deref(),
    );
    validate_remote_destination(&host)?;
    let compose_files = context.effective_compose_files();
    let compose_file = compose_files[0].clone();
    let project_dir = remote_stage_root(context, &compose_file)?;
    let quiet = options.quiet;
    let json = options
        .format
        .is_some_and(|format| format == OutputFormat::Json)
        || crate::diagnostics::current_notice_format() == crate::diagnostics::NoticeFormat::Json;
    let show_progress = !quiet && !json;
    if context.settings_base_dir.is_none() && show_progress {
        let repo_root = repo_root_or_cwd(&project_dir);
        if repo_root != project_dir {
            eprintln!(
                "{}",
                StyleContext::stderr().muted(&format!(
                    "  note: staging only '{}'; add a repo-root .hpc-compose/settings.toml \
                     to stage the whole repo",
                    project_dir.display()
                ))
            );
        }
    }
    let spec_rels = stage_relative_compose_files(&compose_files, &project_dir)?;
    let global_flags = forwarded_global_flags(context, &project_dir, options.quiet)?;
    let install_env = env::var(REMOTE_INSTALL_ENV).ok();
    let install_policy = resolve_install_policy(
        install_policy_from_cli(options.install_mode),
        install_env.as_deref(),
    );
    let dry_run = options.dry_run;
    let assume_yes = options.yes;
    let compose_displays = context
        .effective_compose_files()
        .iter()
        .map(|path| display_compose_path(path))
        .collect::<Vec<_>>();
    let notify_env_prefix = (!options.detach && !options.dry_run)
        .then_some(options.notify)
        .flatten()
        .and_then(crate::term::remote_notify_env_prefix);
    let hint_env = if !options.detach && !options.dry_run && !options.no_receipt && !quiet {
        super::run_receipt::remote_hint_env_assignments(
            &host,
            &compose_displays,
            context.selected_profile.as_deref(),
        )
    } else {
        Vec::new()
    };
    let remote_env_prefix = combine_remote_env_prefix(notify_env_prefix.as_deref(), &hint_env);
    let up_flags = forwarded_up_flags(options)?;
    let stage = remote_stage_path_with_base(&project_dir, context.remote_dir.as_deref());
    ensure_control_master_dir()?;

    let extra_opts = effective_remote_ssh_opts_for_context(context)?;
    let base_ssh_args = build_base_ssh_args(&extra_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let rsync_bin = context.binaries.rsync.value.as_str();
    let ssh_command = build_rsync_ssh_transport(ssh_bin, &base_ssh_args);
    let hpcignore_path = project_dir.join(".hpcignore");
    let hpcignore = hpcignore_path.exists().then_some(hpcignore_path.as_path());
    let (protect_filters, protect_error) = match remote_protect_filters(context, &project_dir) {
        Ok(filters) => (filters, None),
        Err(err) => (
            rendered_script_protect_filter(&compose_file, &project_dir)
                .into_iter()
                .collect(),
            Some(err),
        ),
    };
    let rsync_progress = choose_rsync_progress(
        show_progress,
        ProgressReporter::interactive(show_progress),
        || rsync_supports_info_progress2(rsync_bin),
    );
    let mut rsync_args = build_rsync_args(
        &project_dir,
        &host,
        &stage,
        &ssh_command,
        hpcignore,
        &protect_filters,
        rsync_progress,
    );
    let preview_args = rsync_preview_args(&build_rsync_args(
        &project_dir,
        &host,
        &stage,
        &ssh_command,
        hpcignore,
        &protect_filters,
        RsyncProgress::None,
    ));

    let style = StyleContext::stderr();
    let remote_step = |index: usize, label: &str| {
        if show_progress {
            eprintln!(
                "{} {label}",
                style.muted(&format!("[{index}/{REMOTE_UP_STEPS}]"))
            );
        }
    };
    if show_progress {
        eprintln!("{}", style.heading("Remote submit"));
        eprintln!("  {}    {host}", style.muted("host:"));
        eprintln!("  {}   {host}:{stage}", style.muted("stage:"));
        eprintln!("  {} {}", style.muted("syncing:"), project_dir.display());
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    remote_step(1, &format!("Connecting to {host}"));
    let mut mkdir_args = base_ssh_args.clone();
    mkdir_args.push("--".to_string());
    mkdir_args.push(host.clone());
    mkdir_args.push(RemoteCommandBuilder::mkdir(&stage).to_posix_sh());
    let mkdir_status = Command::new(ssh_bin)
        .args(&mkdir_args)
        .status()
        .context("failed to run ssh")?;
    if !mkdir_status.success() {
        return Err(crate::exit::EnvironmentError::new(format!(
            "failed to create remote stage dir '{stage}' on {host}; check your ~/.ssh/config"
        ))
        .into());
    }

    remote_step(2, "Checking remote hpc-compose");
    let remote_bin = ensure_remote_binary(
        ssh_bin,
        &base_ssh_args,
        &host,
        install_policy,
        |event| {
            if !show_progress {
                return;
            }
            match event {
                RemoteInstallEvent::UsingExisting(binary) => {
                    eprintln!(
                        "      remote hpc-compose: {}{}",
                        binary.path,
                        binary
                            .version
                            .map(|version| format!(" ({})", format_version(version)))
                            .unwrap_or_default()
                    );
                }
                RemoteInstallEvent::Installing { reason } => {
                    eprintln!(
                        "{}",
                        style.muted(&format!(
                            "      remote hpc-compose: {reason}; installing newest release into ~/.local/bin"
                        ))
                    );
                }
                RemoteInstallEvent::Installed(binary) => {
                    eprintln!(
                        "      installed remote hpc-compose: {}{}",
                        binary.path,
                        binary
                            .version
                            .map(|version| format!(" ({})", format_version(version)))
                            .unwrap_or_default()
                    );
                }
            }
        },
    )?;

    remote_step(3, &format!("Syncing project to {host}:{stage}"));
    let preview = Command::new(rsync_bin)
        .args(&preview_args)
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .context("failed to run rsync (is rsync installed on this host?)")?;
    if !preview.status.success() {
        return Err(crate::exit::EnvironmentError::new(format!(
            "rsync preview to {host} failed; check the destination and your ~/.ssh/config"
        ))
        .into());
    }
    let deletions = parse_rsync_deletions(&String::from_utf8_lossy(&preview.stdout));
    if deletions.is_empty() {
        rsync_args = without_rsync_delete(rsync_args);
    } else {
        if let Some(err) = protect_error {
            return Err(err.context(format!(
                "refusing a deleting sync to {host}:{stage}: the remote slurm.artifacts.export_dir \
                 could not be resolved, so exported results there cannot be protected from rsync \
                 --delete; fix the spec locally or list remote-only paths in .hpcignore"
            )));
        }
        crate::commands::confirm::confirm_destructive_action_with_details(
            "remote sync will delete files on the login node that do not exist locally",
            &remote_deletion_details(&host, &stage, &deletions),
            assume_yes,
        )?;
        crate::commands::load::LoadRequest::from_context(context).verify_unchanged()?;
    }

    let spinner = (rsync_progress == RsyncProgress::Stats && ProgressReporter::interactive(true))
        .then(|| ProgressReporter::new(true).start("transferring files"));
    let rsync_outcome = run_live_rsync(rsync_bin, &rsync_args, rsync_progress);
    if let Some(spinner) = spinner {
        spinner.clear();
    }
    let rsync_outcome = rsync_outcome?;
    if let Some(summary) = rsync_outcome.stats_summary {
        eprintln!("      {}", style.muted(&summary));
    }
    if !rsync_outcome.status.success() {
        return Err(crate::exit::EnvironmentError::new(format!(
            "rsync to {host} failed; check the destination and your ~/.ssh/config"
        ))
        .into());
    }

    let remote_command = build_remote_command_many_with_env(
        &remote_bin,
        &stage,
        &spec_rels,
        &global_flags,
        &up_flags,
        remote_env_prefix.as_deref(),
    );
    remote_step(4, &format!("Running up on {host}"));
    if show_progress {
        eprintln!(
            "{}",
            style.muted(&format_remote_ssh_preview(&host, &remote_command))
        );
    }
    let mut ssh_args = base_ssh_args;
    ssh_args.push("--".to_string());
    ssh_args.push(host.clone());
    ssh_args.push(remote_command);
    let (ssh_status, submitted_job_id) = run_delegate_capturing_job_id(ssh_bin, &ssh_args)?;
    child_status_result(
        ssh_status,
        "remote hpc-compose up was terminated by a signal",
    )?;
    if !dry_run && show_progress {
        eprintln!(
            "{}",
            StyleContext::stderr().muted(&remote_followup_hints(
                &host,
                &compose_displays,
                context.selected_profile.as_deref(),
                submitted_job_id.as_deref(),
            ))
        );
    }
    Ok(())
}

/// Checks local SSH ControlMaster session state with zero network packets.
pub(crate) fn remote_status(
    context: &ResolvedContext,
    settings_file_override: Option<PathBuf>,
    remote_flag: Option<&str>,
    all_profiles: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let targets =
        resolve_remote_session_targets(context, settings_file_override, remote_flag, all_profiles)?;
    let sessions = targets
        .into_iter()
        .map(probe_remote_session_status)
        .map(|probe| {
            let (session_state, freshness, reason_kind) = match probe.failure_reason {
                None => (
                    "authenticated".to_string(),
                    hpc_compose::job::diagnosis::FreshnessLevel::Live,
                    None,
                ),
                Some(RemoteUnreachableReason::AuthRequired) => (
                    RemoteUnreachableReason::AuthRequired.as_str().to_string(),
                    hpc_compose::job::diagnosis::FreshnessLevel::AuthRequired,
                    Some(RemoteUnreachableReason::AuthRequired.as_str().to_string()),
                ),
                Some(other) => (
                    other.as_str().to_string(),
                    hpc_compose::job::diagnosis::FreshnessLevel::Offline,
                    Some(other.as_str().to_string()),
                ),
            };
            crate::output::contract::RemoteSessionStatusEntry {
                profile: probe.profile,
                login_host: probe.login_host,
                authenticated: probe.authenticated,
                session_state,
                freshness,
                reason_kind,
                detail: probe.detail,
                socket_path: probe.socket_path.map(|p| p.display().to_string()),
                socket_present: probe.socket_present,
                control_persist_seconds: probe.control_persist_seconds,
                socket_age_seconds: probe.socket_age_seconds,
                estimated_expires_in_seconds: probe.estimated_expires_in_seconds,
                next_command: probe.next_command,
            }
        })
        .collect();
    let output = crate::output::contract::RemoteStatusOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        sessions,
    };
    match crate::output::resolve_output_format(format) {
        OutputFormat::Text => crate::output::print_remote_status_output(&output)
            .context("failed to write remote status output")?,
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output)
                    .context("failed to serialize remote status output")?
            );
        }
    }
    Ok(())
}

/// Opens (or reuses) an interactive SSH ControlMaster session so a 2FA/OTP
/// login node prompts once and subsequent `--remote` commands reuse the socket.
pub(crate) fn remote_login(
    context: &ResolvedContext,
    remote_flag: Option<&str>,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
    let targets = resolve_remote_session_targets(context, None, remote_flag, false)?;
    let target = targets
        .into_iter()
        .next()
        .context("no remote login_host configured")?;
    let output_format = crate::output::resolve_output_format(format);
    let outcome =
        open_remote_login_session(target, output_format == OutputFormat::Json, |login_host| {
            if !quiet && output_format == OutputFormat::Text {
                eprintln!("Opening ControlMaster SSH session for {login_host}...");
            }
        })?;
    let output = crate::output::contract::RemoteLoginOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        profile: outcome.profile,
        login_host: outcome.login_host,
        authenticated: true,
        reused_existing: outcome.reused_existing,
        stale_socket_removed: outcome.stale_socket_removed,
        socket_path: outcome.socket_path.map(|p| p.display().to_string()),
        control_persist_seconds: outcome.control_persist_seconds,
    };
    match output_format {
        OutputFormat::Text => crate::output::print_remote_login_output(&output)
            .context("failed to write remote login output")?,
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output)
                    .context("failed to serialize remote login output")?
            );
        }
    }
    Ok(())
}

/// Closes one or all active SSH ControlMaster sessions cleanly (`ssh -O exit`).
pub(crate) fn remote_logout(
    context: &ResolvedContext,
    settings_file_override: Option<PathBuf>,
    remote_flag: Option<&str>,
    all_profiles: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let targets =
        resolve_remote_session_targets(context, settings_file_override, remote_flag, all_profiles)?;
    let sessions = targets
        .into_iter()
        .map(close_remote_session)
        .map(|entry| crate::output::contract::RemoteLogoutEntry {
            profile: entry.profile,
            login_host: entry.login_host,
            closed: entry.closed,
            already_closed: entry.already_closed,
            socket_path: entry.socket_path.map(|p| p.display().to_string()),
            detail: entry.detail,
        })
        .collect();
    let output = crate::output::contract::RemoteLogoutOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        sessions,
    };
    match crate::output::resolve_output_format(format) {
        OutputFormat::Text => crate::output::print_remote_logout_output(&output)
            .context("failed to write remote logout output")?,
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output)
                    .context("failed to serialize remote logout output")?
            );
        }
    }
    let failed: Vec<&crate::output::contract::RemoteLogoutEntry> = output
        .sessions
        .iter()
        .filter(|entry| !entry.closed && !entry.already_closed)
        .collect();
    if !failed.is_empty() {
        let summary = failed
            .iter()
            .map(|entry| {
                format!(
                    "{} ({})",
                    entry.login_host,
                    entry.detail.as_deref().unwrap_or("unknown error")
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new(format!(
                "failed to close {} remote ControlMaster session(s): {summary}",
                failed.len()
            )),
        ));
    }
    Ok(())
}

/// Dispatch helper for tracked-job follow-up commands.
pub(crate) fn maybe_remote_followup(
    invocation: &Invocation,
    context: &ResolvedContext,
    remote: Option<&str>,
    adjust: FollowupAdjustments,
    quiet: bool,
) -> Option<Result<()>> {
    remote.map(|remote_flag| remote_followup(invocation, context, remote_flag, adjust, quiet))
}

/// Runs a read-only command inside the login node's staged checkout over the
/// active ControlMaster SSH connection and returns its captured stdout.
pub(crate) fn run_remote_followup_capture(
    context: &ResolvedContext,
    target: &RemoteFollowupTarget,
    subcommand_args: &[String],
    quiet: bool,
) -> Result<String> {
    run_remote_followup_capture_with_min_version(context, target, subcommand_args, None, quiet)
}

fn run_remote_followup_capture_with_min_version(
    context: &ResolvedContext,
    target: &RemoteFollowupTarget,
    subcommand_args: &[String],
    min_version: Option<(u64, u64, u64)>,
    quiet: bool,
) -> Result<String> {
    let RemoteFollowupTarget {
        bare_host,
        host,
        staged_settings_rel,
        stage,
        ..
    } = target;
    let show_banner = !quiet
        && crate::diagnostics::current_notice_format() != crate::diagnostics::NoticeFormat::Json;
    ensure_control_master_dir()?;
    let effective_opts = prepare_followup_ssh_opts(context, host, false)?;
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let probe_required = min_version
        .unwrap_or_else(|| parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0)));
    let binary = probe_remote_binary(ssh_bin, &base_ssh_args, host, probe_required)?.ok_or_else(
        || {
            anyhow!(
                "remote hpc-compose was not found on {host}; run `hpc-compose up --remote={bare_host}` \
                 first (it installs it), or {}",
                manual_install_hint()
            )
        },
    )?;
    if let Some(required) = min_version {
        match binary.version {
            Some(v) if v >= required => {}
            Some(v) => bail!(
                "remote hpc-compose at {} on {host} is version {}.{}.{}, older than required {}.{}.{}. Update hpc-compose on both hosts",
                binary.path,
                v.0,
                v.1,
                v.2,
                required.0,
                required.1,
                required.2
            ),
            None => bail!(
                "remote hpc-compose at {} on {host} reported an unrecognized version (required >= {}.{}.{}). Update hpc-compose on both hosts",
                binary.path,
                required.0,
                required.1,
                required.2
            ),
        }
    }
    let remote_bin = binary.path;

    let mut builder = RemoteCommandBuilder::exec(&remote_bin).in_stage(stage);
    if let Some(settings_rel) = staged_settings_rel.as_deref() {
        builder = builder.arg("--settings-file").arg(settings_rel);
    }
    if let Some(profile) = context.selected_profile.as_deref() {
        builder = builder.arg("--profile").arg(profile);
    }
    let remote_cmd = builder.args(subcommand_args.iter().cloned()).to_posix_sh();

    if show_banner {
        let style = StyleContext::stderr();
        eprintln!("{}", style.heading("Remote follow-up"));
        eprintln!("  {}  {host}", style.muted("host:"));
        eprintln!("  {} {host}:{stage}", style.muted("stage:"));
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    let mut args = base_ssh_args;
    args.push("--".to_string());
    args.push(host.clone());
    args.push(remote_cmd);
    let (status, stdout, stderr) = match run_command_output_with_timeout(
        Command::new(ssh_bin).args(&args),
        SSH_REMOTE_CAPTURE_TIMEOUT,
    )
    .context("failed to run ssh for the remote follow-up command")?
    {
        TimedCommandOutput::Exited {
            status,
            stdout,
            stderr,
        } => (status, stdout, stderr),
        TimedCommandOutput::TimedOut => {
            return Err(crate::exit::EnvironmentError::new(format!(
                "remote follow-up command on {host} timed out after {}s",
                SSH_REMOTE_CAPTURE_TIMEOUT.as_secs()
            ))
            .into());
        }
    };
    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr).trim().to_string();
        if !stderr.is_empty() {
            bail!("{stderr}");
        }
        return child_status_result(
            status,
            "remote follow-up command was terminated by a signal",
        )
        .map(|()| String::new());
    }
    Ok(String::from_utf8_lossy(&stdout).to_string())
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct ComparisonInput {
    job_id: String,
    submitted_at: u64,
    comparison_yaml: Option<String>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct RemoteStatusRecordEnvelope {
    record: ComparisonInput,
}

/// Prints the redacted comparison input for `status --for-spec-diff`.
pub(crate) fn print_comparison_input(
    context: &ResolvedContext,
    job_id: Option<&str>,
) -> Result<()> {
    let record =
        crate::job::repository::load_submission_record(&context.compose_file.value, job_id)?;
    let snapshot = (record.kind == crate::job::repository::SubmissionKind::Main)
        .then_some(record.config_snapshot_yaml)
        .flatten();
    let envelope = RemoteStatusRecordEnvelope {
        record: ComparisonInput {
            job_id: record.job_id,
            submitted_at: record.submitted_at,
            comparison_yaml: snapshot
                .as_deref()
                .map(remote_comparison_yaml)
                .transpose()?,
        },
    };
    println!("{}", serde_json::to_string(&envelope)?);
    Ok(())
}

/// Laptop-side `diff --remote --against-spec`.
pub(crate) fn remote_diff_against_spec(
    context: &ResolvedContext,
    remote_flag: &str,
    job_id: Option<String>,
    fail_on_change: bool,
    format: Option<DiffOutputFormat>,
    quiet: bool,
) -> Result<()> {
    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    let mut remote_args = vec![
        "status".to_string(),
        "--for-spec-diff".to_string(),
        "-f".to_string(),
        target.spec_rel().to_string(),
        "--format".to_string(),
        "json".to_string(),
    ];
    if let Some(id) = job_id.as_deref() {
        remote_args.push("--job-id".to_string());
        remote_args.push(id.to_string());
    }
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let stdout = run_remote_followup_capture_with_min_version(
        context,
        &target,
        &remote_args,
        Some(required),
        quiet,
    )
    .map_err(|err| enrich_spec_diff_remote_error(err, target.host()))?;
    let envelope: RemoteStatusRecordEnvelope =
        serde_json::from_str(&stdout).with_context(|| {
            format!(
                "failed to parse comparison input from {}. Update hpc-compose on both hosts",
                target.host()
            )
        })?;
    let record = envelope.record;
    let Some(snapshot_yaml) = record.comparison_yaml.as_deref() else {
        bail!(
            "remote tracked job {} on {} has no config snapshot to compare against; `run`-style submissions and records written before config snapshots existed do not carry one",
            record.job_id,
            target.host()
        );
    };

    let (effective_config, explicit_cache_dir) =
        crate::commands::load::load_effective_config_with_spec_cache_dir(
            crate::commands::load::LoadRequest::from_context(context),
        )?;
    let current_yaml = crate::job::repository::effective_config_snapshot_yaml(
        &effective_config,
        &context.diagnostic_secret_values(),
    )?;
    let project_dir = remote_stage_root(context, &context.compose_file.value)?;
    let local_cache_path = Path::new(&effective_config.slurm.cache_dir);
    let relative_cache_dir_suffix = local_cache_path
        .strip_prefix(&project_dir)
        .ok()
        .map(|rel| rel.to_string_lossy().replace('\\', "/"))
        .filter(|rel| !rel.is_empty())
        .map(|rel| (target.stage().to_string(), rel));
    let diff_options = hpc_compose::job::diagnosis::SpecDiffOptions {
        normalize_implicit_cache_dir: explicit_cache_dir.is_none()
            && context.cache_dir.source == crate::context::ValueSource::Builtin,
        relative_cache_dir_suffix,
    };
    let report = hpc_compose::job::diagnosis::build_spec_diff_report_with_options(
        &record.job_id,
        record.submitted_at,
        &context.compose_file.value,
        snapshot_yaml,
        &remote_comparison_yaml(&current_yaml)?,
        &diff_options,
    )?;
    let changed = report.has_changes();
    match format.unwrap_or(DiffOutputFormat::Text) {
        DiffOutputFormat::Text => {
            crate::output::print_spec_diff_report(&report)
                .context("failed to write diff output")?;
        }
        DiffOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&crate::output::contract::DiffSpecOutput::new(
                    report
                ))
                .context("failed to serialize diff output")?
            );
        }
        DiffOutputFormat::Markdown => {
            crate::output::print_spec_diff_markdown(&report)
                .context("failed to write diff markdown output")?;
        }
    }
    if fail_on_change && changed {
        bail!(
            "config changed since remote job {} on {}; review the diff above before resubmitting",
            record.job_id,
            target.host()
        );
    }
    Ok(())
}

pub(super) fn enrich_spec_diff_remote_error(err: anyhow::Error, host: &str) -> anyhow::Error {
    let msg = err.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("--for-spec-diff")
        && (lower.contains("unexpected argument")
            || lower.contains("unknown")
            || lower.contains("unrecognized")
            || lower.contains("found argument"))
    {
        anyhow!(
            "remote hpc-compose on {host} does not support `status --for-spec-diff`. Update hpc-compose on both hosts"
        )
    } else {
        err
    }
}

/// Delegates `jobs export --remote` to the login node, fetches the bundle over
/// ControlMaster `rsync`, verifies it locally, and optionally writes a tarball.
pub(crate) fn remote_jobs_export(
    context: &ResolvedContext,
    remote_flag: &str,
    options: JobsExportCliOptions,
    quiet: bool,
) -> Result<()> {
    let Some(raw_out) = options.out.as_ref() else {
        return Err(crate::exit::UsageError::new(
            "jobs export --remote requires --out <DIR> (or use --verify <DIR> locally to verify an existing bundle)",
        )
        .into());
    };
    let local_out = crate::path_util::absolute_path(raw_out, &context.cwd);
    if fs::symlink_metadata(&local_out).is_ok() {
        bail!(
            "bundle destination {} already exists; choose a fresh --out directory",
            local_out.display()
        );
    }
    let out_name = local_out
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            anyhow!(
                "bundle destination {} has no file name",
                local_out.display()
            )
        })?;
    let local_parent = local_out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if options.tarball {
        let tar_path = local_parent.join(format!("{out_name}.tar.gz"));
        let sha_path = local_parent.join(format!("{out_name}.tar.gz.sha256"));
        if fs::symlink_metadata(&tar_path).is_ok() {
            bail!(
                "bundle tarball destination {} already exists; remove it or choose a fresh --out path",
                tar_path.display()
            );
        }
        if fs::symlink_metadata(&sha_path).is_ok() {
            bail!(
                "bundle tarball checksum destination {} already exists; remove it or choose a fresh --out path",
                sha_path.display()
            );
        }
    }

    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    let RemoteFollowupTarget {
        bare_host,
        host,
        spec_rels,
        staged_settings_rel,
        stage,
    } = target;
    let show_banner = !quiet
        && crate::diagnostics::current_notice_format() != crate::diagnostics::NoticeFormat::Json;
    ensure_control_master_dir()?;
    let effective_opts = prepare_followup_ssh_opts(context, &host, false)?;
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let remote_bin = match probe_remote_binary(ssh_bin, &base_ssh_args, &host, required)? {
        Some(binary) => match binary.version {
            Some(v) if v >= required => binary.path,
            Some(v) => bail!(
                "remote hpc-compose at {} on {host} is version {}.{}.{}, older than required {}.{}.{}",
                binary.path,
                v.0,
                v.1,
                v.2,
                required.0,
                required.1,
                required.2
            ),
            None => bail!(
                "remote hpc-compose at {} on {host} reported an unrecognized version",
                binary.path
            ),
        },
        None => bail!(
            "remote hpc-compose was not found on {host}; run `hpc-compose up --remote={bare_host}` first (it installs it), or {}",
            manual_install_hint()
        ),
    };

    let nonce = format!(
        "{}-{}",
        std::process::id(),
        crate::time_util::unix_timestamp_millis()
    );
    let remote_tmp_root = format!(".hpc-compose-export-{nonce}");
    let remote_out_rel = format!("{remote_tmp_root}/bundle");
    let mut export_builder = RemoteCommandBuilder::home_relative_export(
        &remote_tmp_root,
        &remote_out_rel,
        &stage,
        &remote_bin,
    );
    if let Some(settings_rel) = staged_settings_rel.as_deref() {
        export_builder = export_builder.arg("--settings-file").arg(settings_rel);
    }
    if let Some(profile) = context.selected_profile.as_deref() {
        export_builder = export_builder.arg("--profile").arg(profile);
    }
    export_builder = export_builder.args(["jobs", "export"]);
    for spec_rel in &spec_rels {
        export_builder = export_builder.arg("-f").arg(spec_rel);
    }
    if let Some(job_id) = options.job_id.as_deref() {
        export_builder = export_builder.arg("--job-id").arg(job_id);
    }
    if !options.jobs.is_empty() {
        export_builder = export_builder.arg("--jobs").arg(options.jobs.join(","));
    }
    if options.include_logs {
        export_builder = export_builder.arg("--include-logs");
    }
    if options.include_artifacts {
        export_builder = export_builder.arg("--include-artifacts");
    }
    if options.include_annotations {
        export_builder = export_builder.arg("--include-annotations");
    }
    if options.ro_crate {
        export_builder = export_builder.arg("--ro-crate");
    }
    if options.report {
        export_builder = export_builder.arg("--report");
    }
    if options.badge {
        export_builder = export_builder.arg("--badge");
    }
    let remote_cmd = export_builder.args(["--format", "json"]).to_posix_sh();

    if show_banner {
        let style = StyleContext::stderr();
        eprintln!("{}", style.heading("Remote jobs export"));
        eprintln!("  {}  {host}", style.muted("host:"));
        eprintln!("  {} {host}:{stage}", style.muted("stage:"));
        eprintln!("  {}  {}", style.muted("dest:"), local_out.display());
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    fs::create_dir_all(local_parent)
        .with_context(|| format!("failed to create {}", local_parent.display()))?;
    let local_staging = local_parent.join(format!(".{out_name}.remote-fetch-{nonce}"));
    fs::create_dir_all(&local_staging)
        .with_context(|| format!("failed to create {}", local_staging.display()))?;
    let mut local_guard = LocalStagingGuard::new(local_staging.clone());

    let mut ssh_cmd_args = base_ssh_args.clone();
    ssh_cmd_args.push("--".to_string());
    ssh_cmd_args.push(host.clone());
    ssh_cmd_args.push(remote_cmd);
    let remote_output = Command::new(ssh_bin)
        .args(&ssh_cmd_args)
        .output()
        .context("failed to run ssh for remote `jobs export`")?;
    let mut remote_guard =
        RemoteStagingGuard::new(ssh_bin, &base_ssh_args, &host, &remote_tmp_root);

    if !remote_output.status.success() {
        let stderr = String::from_utf8_lossy(&remote_output.stderr);
        let stdout = String::from_utf8_lossy(&remote_output.stdout);
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        bail!("remote `jobs export` on {host} failed: {detail}");
    }

    let rsync_bin = context.binaries.rsync.value.as_str();
    let ssh_transport = build_rsync_ssh_transport(ssh_bin, &base_ssh_args);
    let remote_src = format!("{host}:{remote_out_rel}/");
    let local_dst = format!("{}/", local_staging.display());
    let rsync_status = Command::new(rsync_bin)
        .args([
            "-a",
            "-z",
            "-e",
            &ssh_transport,
            "--",
            &remote_src,
            &local_dst,
        ])
        .stdout(Stdio::from(io::stderr()))
        .status()
        .with_context(|| format!("failed to run '{rsync_bin}' to fetch exported bundle"))?;

    remote_guard.cleanup_now();

    if !rsync_status.success() {
        bail!("failed to fetch exported bundle from {host} via {rsync_bin}");
    }

    let verified = hpc_compose::job::archives::verify_run_bundle(&local_staging)
        .context("fetched remote bundle failed local integrity verification")?;

    fs::rename(&local_staging, &local_out).with_context(|| {
        format!(
            "failed to commit fetched bundle {} to {}",
            local_staging.display(),
            local_out.display()
        )
    })?;
    local_guard.disarm();

    let (tarball_path, tarball_sha256) = if options.tarball {
        let (path, sha) = hpc_compose::job::archives::build_bundle_tarball_no_clobber(&local_out)?;
        (Some(path), Some(sha))
    } else {
        (None, None)
    };

    let report = hpc_compose::job::archives::RunBundleExportReport {
        out_dir: local_out.clone(),
        receipt_path: local_out.join("bundle-receipt.json"),
        redaction_report_path: local_out.join("redaction-report.json"),
        provenance_statement_path: local_out
            .join("provenance-statement.json")
            .is_file()
            .then(|| local_out.join("provenance-statement.json")),
        checksums_path: local_out.join("SHA256SUMS"),
        ro_crate_path: options
            .ro_crate
            .then(|| local_out.join("ro-crate-metadata.json")),
        report_path: options.report.then(|| local_out.join("report.html")),
        badge_path: options.badge.then(|| local_out.join("badge.svg")),
        tarball_path,
        tarball_sha256,
        signature_path: None,
        tarball_signature_path: None,
        signer_fingerprint: None,
        file_count: verified.files_verified,
        receipt: verified.receipt,
        redaction: verified.redaction,
    };

    match crate::output::resolve_output_format(options.format) {
        OutputFormat::Text => {
            println!(
                "Exported publish-safe bundle from {host} to {} ({} files, {} job(s), replay verified)",
                report.out_dir.display(),
                report.file_count,
                report.receipt.jobs.len()
            );
            println!("  receipt:    {}", report.receipt_path.display());
            println!("  redaction:  {}", report.redaction_report_path.display());
            if let Some(provenance) = &report.provenance_statement_path {
                println!("  provenance: {}", provenance.display());
            }
            println!("  checksums:  {}", report.checksums_path.display());
            if let Some(ro_crate) = &report.ro_crate_path {
                println!("  ro-crate:   {}", ro_crate.display());
            }
            if let Some(html_report) = &report.report_path {
                println!("  report:     {}", html_report.display());
            }
            if let Some(badge) = &report.badge_path {
                println!("  badge:      {}", badge.display());
            }
            if let Some(tarball) = &report.tarball_path {
                println!(
                    "  tarball:    {} (sha256: {})",
                    tarball.display(),
                    report.tarball_sha256.as_deref().unwrap_or("")
                );
            }
            println!(
                "  replay:     hpc-compose status --offline --archive-root {}",
                report.out_dir.display()
            );
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(
                    &crate::output::contract::JobsExportOutput::exported(report)
                )
                .context("failed to serialize jobs export output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn remote_followup(
    invocation: &Invocation,
    context: &ResolvedContext,
    remote_flag: &str,
    adjust: FollowupAdjustments,
    quiet: bool,
) -> Result<()> {
    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    remote_followup_to(invocation, context, &target, adjust, quiet)
}

/// Runs the follow-up on an already-resolved destination.
pub(crate) fn remote_followup_to(
    invocation: &Invocation,
    context: &ResolvedContext,
    target: &RemoteFollowupTarget,
    mut adjust: FollowupAdjustments,
    quiet: bool,
) -> Result<()> {
    let RemoteFollowupTarget {
        bare_host,
        host,
        spec_rels,
        staged_settings_rel,
        stage,
    } = target;
    let show_banner = !quiet
        && crate::diagnostics::current_notice_format() != crate::diagnostics::NoticeFormat::Json;
    ensure_control_master_dir()?;
    let effective_opts = prepare_followup_ssh_opts(context, host, adjust.mux_only)?;
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let remote_binary = probe_remote_binary(ssh_bin, &base_ssh_args, host, required)?
        .ok_or_else(|| {
            anyhow!(
                "remote hpc-compose was not found on {host}; run `hpc-compose up --remote={bare_host}` \
                 first (it installs it), or {}",
                manual_install_hint()
            )
        })?;
    let remote_bin = remote_binary.path;
    let remote_supports_watch_tui_flags = remote_binary
        .version
        .is_some_and(|version| version >= (0, 4, 0));

    let to_utf8 = |args: &[std::ffi::OsString]| -> Result<Vec<String>> {
        args.iter()
            .map(|arg| {
                arg.to_str()
                    .context("remote forwarding requires UTF-8 arguments")
                    .map(str::to_owned)
            })
            .collect()
    };
    let raw = to_utf8(invocation.arguments())?;
    let workload = to_utf8(&invocation.payload)?;
    let env_profile = env::var("HPC_COMPOSE_PROFILE")
        .ok()
        .filter(|value| !value.is_empty());
    let env_defaults = FollowupEnvDefaults {
        profile: env_profile.as_deref(),
        settings_file: staged_settings_rel.is_some(),
    };
    let mut prepend_no_color = false;
    if let Some(fwd) = adjust.watch_tui.take()
        && remote_supports_watch_tui_flags
    {
        let hint_remote = fwd
            .remote_hint
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| host.clone());
        adjust.extra_args.push("--hint-remote".to_string());
        adjust.extra_args.push(hint_remote);
        for file in fwd.local_files {
            adjust.extra_args.push("--hint-file".to_string());
            adjust.extra_args.push(file);
        }
        if let Some(profile) = fwd.profile.filter(|value| !value.trim().is_empty()) {
            adjust.extra_args.push("--hint-profile".to_string());
            adjust.extra_args.push(profile);
        }
        if !fwd.explicit_glyphs {
            adjust.extra_args.push("--glyphs".to_string());
            adjust.extra_args.push(if fwd.local_unicode {
                "utf8".to_string()
            } else {
                "ascii".to_string()
            });
        }
        if fwd.forward_no_color && !fwd.explicit_color {
            prepend_no_color = true;
        }
    }
    let notify_env_prefix = adjust
        .notify_mode
        .and_then(crate::term::remote_notify_env_prefix);
    if let Some(mode) = adjust.notify_mode
        && !raw
            .iter()
            .any(|arg| arg == "--notify" || arg.starts_with("--notify="))
    {
        adjust
            .extra_args
            .push(format!("--notify={}", mode.as_cli_str()));
    }
    let interactive_tty = adjust.tty;
    let rewrite = FollowupArgRewrite {
        assume_yes: adjust.assume_yes,
        force_line_watch: adjust.force_line_watch,
        extra_args: adjust.extra_args,
    };
    let mut builder = RemoteCommandBuilder::exec(&remote_bin)
        .in_stage(stage)
        .env_prefix(notify_env_prefix.as_deref());
    if prepend_no_color {
        builder = builder.arg("--color").arg("never");
    }
    let remote_cmd = builder
        .args(rewrite_followup_args_many(
            &raw,
            &workload,
            spec_rels,
            staged_settings_rel.as_deref(),
            env_defaults,
            rewrite,
        ))
        .to_posix_sh();

    if show_banner {
        let style = StyleContext::stderr();
        eprintln!("{}", style.heading("Remote follow-up"));
        eprintln!("  {}  {host}", style.muted("host:"));
        eprintln!("  {} {host}:{stage}", style.muted("stage:"));
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    let mut args = if interactive_tty {
        build_interactive_ssh_args(&effective_opts, false)
    } else {
        base_ssh_args
    };
    args.push("--".to_string());
    args.push(host.clone());
    args.push(remote_cmd);
    let status = Command::new(ssh_bin)
        .args(&args)
        .status()
        .context("failed to run ssh for the remote follow-up command")?;
    child_status_result(
        status,
        "remote follow-up command was terminated by a signal",
    )
}

/// Best-effort display path for a compose file in follow-up hints.
fn display_compose_path(compose_file: &Path) -> String {
    std::env::current_dir()
        .ok()
        .and_then(|cwd| compose_file.strip_prefix(&cwd).ok().map(Path::to_path_buf))
        .unwrap_or_else(|| compose_file.to_path_buf())
        .display()
        .to_string()
}

/// The remote-aware follow-up command hints shown after `up --remote`.
pub(super) fn remote_followup_hints(
    host: &str,
    compose_displays: &[String],
    profile: Option<&str>,
    job_id: Option<&str>,
) -> String {
    let target = job_id.unwrap_or("<job-id>");
    let hint_ctx = crate::output::HintContext {
        remote: Some(host.to_string()),
        files: compose_displays.to_vec(),
        profile: profile.map(ToOwned::to_owned),
        archive_root: None,
    };
    let line = |cmd: &str| {
        let formatted = hint_ctx.format_command_posix(cmd, Some(target), &[]);
        if cmd.len() < 6 {
            let prefix = format!("hpc-compose {cmd}");
            let padded = format!("hpc-compose {cmd:<6}");
            format!("  {}", formatted.replacen(&prefix, &padded, 1))
        } else {
            format!("  {formatted}")
        }
    };
    format!(
        "Next (run these from your laptop):\n{}\n{}\n{}\n{}\nStop the job:\n{}",
        line("status"),
        line("stats"),
        line("logs"),
        line("pull"),
        line("cancel"),
    )
}
