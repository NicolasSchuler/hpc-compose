//! Remote submission delegation (`hpc-compose up --remote`): staging sync,
//! deletion protection, remote binary installation, and forwarded `up` flags.

use std::env;
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, Result, bail};

use crate::cli::{
    HoldOnExit, LineageRelationArg, OutputFormat, RemoteInstallMode, TerminalNotificationMode,
    WatchMode,
};
use crate::context::ResolvedContext;
use crate::path_util::repo_root_or_cwd;
use crate::progress::ProgressReporter;
use crate::remote::{
    InstallPolicy, OTP_MULTIPLEX_NOTE, REMOTE_INSTALL_ENV, REMOTE_USER_ENV, RemoteCommandBuilder,
    RemoteInstallEvent, RsyncProgress, apply_login_user, build_base_ssh_args,
    build_remote_command_many_with_env, build_rsync_args, build_rsync_ssh_transport,
    child_status_result, choose_rsync_progress, combine_remote_env_prefix,
    effective_remote_ssh_opts_for_context, ensure_control_master_dir, ensure_remote_binary,
    format_remote_ssh_preview, format_version, forwarded_global_flags, parse_rsync_deletions,
    remote_deletion_details, remote_protect_filters_for_spec, remote_stage_path_with_base,
    remote_stage_root, rendered_script_protect_filter, resolve_install_policy, resolve_remote_host,
    rsync_preview_args, rsync_supports_info_progress2, run_delegate_capturing_job_id,
    run_live_rsync, stage_relative_compose_files, validate_forwarded_job_id,
    validate_remote_destination, without_rsync_delete,
};
use crate::term::StyleContext;

use super::super::common::MetricsOverrides;
use super::super::run_receipt::remote_hint_env_assignments;
use super::followup::{display_compose_path, remote_followup_hints};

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
    pub notify: Option<TerminalNotificationMode>,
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
    pub relation: LineageRelationArg,
    /// Optional `--wrap <[SERVICE=]ARGV>` overrides forwarded to remote `up`.
    pub wrap: Vec<String>,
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
        remote_hint_env_assignments(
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
