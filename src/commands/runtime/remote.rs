//! Remote cluster delegation and SSH ControlMaster session management:
//! `up --remote[=HOST]`, read-only and interactive follow-up commands
//! (`status`, `ps`, `stats`, `logs`, `watch`, `shell`, `pull`, `jobs list`,
//! `jobs export`, `diff`, `cancel`, `down`), fail-closed `--mux-only` /
//! `HPC_COMPOSE_REMOTE_MUX_ONLY=1` polling, and `remote status` / `login` /
//! `logout` session control.
//!
//! Explicit opt-in with SSH ControlMaster multiplexing reused from `ssh_hint`
//! so a 2FA/OTP login node prompts once per session. The destination's port,
//! identity, and user belong in the caller's `~/.ssh/config` (or settings
//! `ssh_opts`), keeping the CLI surface a bare host or host alias.

mod capture;
mod command;
mod followup;
mod install;
mod probe_cache;
mod relay;
mod session;
mod staging;
mod sync;
#[cfg(test)]
mod tests;
mod transport;

pub(crate) use capture::{
    RemoteHostCaptureOutcome, run_remote_host_command_capture,
    run_remote_host_command_capture_with_options,
};
pub(crate) use command::{FollowupAdjustments, RemoteUpOptions, WatchRemoteForwarding};
use command::{forwarded_global_flags, forwarded_up_flags};
pub(crate) use followup::{
    RemoteFollowupTarget, maybe_remote_followup, print_comparison_input, remote_diff_against_spec,
    remote_followup, remote_followup_to, remote_jobs_export, run_remote_followup_capture,
};
use install::{REMOTE_INSTALL_ENV, ensure_remote_binary, resolve_install_mode};
use relay::run_delegate_capturing_job_id;
pub(crate) use session::{remote_login, remote_logout, remote_status};
use staging::{
    REMOTE_USER_ENV, remote_stage_root, stage_relative_compose_files, validate_remote_destination,
};
pub(crate) use staging::{apply_login_user, remote_stage_path_with_base, resolve_remote_host};
use sync::{
    RsyncProgress, build_rsync_args, choose_rsync_progress, parse_rsync_deletions,
    remote_deletion_details, remote_protect_filters, rendered_script_protect_filter,
    rsync_preview_args, rsync_supports_info_progress2, run_live_rsync, without_rsync_delete,
};
pub(crate) use transport::effective_remote_ssh_opts_for_context;
use transport::{build_base_ssh_args, child_status_result, ensure_control_master_dir};

use super::ssh_hint::OTP_MULTIPLEX_NOTE;
use crate::path_util::repo_root_or_cwd;
use crate::progress::ProgressReporter;
use crate::shell_quote;
use crate::term::StyleContext;
use anyhow::{Context, Result};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use std::env;
use std::path::Path;
use std::process::{Command, Stdio};

/// Number of `[n/N]` phases `up --remote` reports.
const REMOTE_UP_STEPS: usize = 4;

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
    // Warn when only a compose subdir is staged: without a repo-root
    // .hpc-compose/settings.toml the source tree above the compose file is hidden
    // from the remote job (a common --remote pitfall).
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
    let install_mode = resolve_install_mode(options.install_mode, install_env.as_deref());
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
    let up_flags = forwarded_up_flags(options.clone())?;
    let stage = remote_stage_path_with_base(&project_dir, context.remote_dir.as_deref());
    ensure_control_master_dir()?;

    let extra_opts = effective_remote_ssh_opts_for_context(context)?;
    // One option set for every connection this run makes (mkdir, probe, rsync,
    // delegate): multiplexing so an OTP login node authenticates once, plus
    // RemoteCommand=none/RequestTTY=no so an interactive Host alias does not
    // hijack the non-interactive commands.
    let base_ssh_args = build_base_ssh_args(&extra_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let rsync_bin = context.binaries.rsync.value.as_str();
    let ssh_command = shell_quote::join_quoted_for_shell(
        std::iter::once(ssh_bin).chain(base_ssh_args.iter().map(String::as_str)),
    );
    let hpcignore_path = project_dir.join(".hpcignore");
    let hpcignore = hpcignore_path.exists().then_some(hpcignore_path.as_path());
    // When the spec cannot be read locally, fall back to protecting only the
    // rendered script; a sync that would then delete anything is refused
    // below rather than run without export-dir protection.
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
    // The deletion preview parses itemized output, so it never carries the
    // live sync's progress flags.
    let preview_args = rsync_preview_args(&build_rsync_args(
        &project_dir,
        &host,
        &stage,
        &ssh_command,
        hpcignore,
        &protect_filters,
        RsyncProgress::None,
    ));

    // Progress goes to stderr so the remote command's stdout (e.g. "Submitted
    // batch job N") stays clean for callers that parse it. Steps are plain
    // lines rather than spinners: ssh may prompt for a password or OTP, and
    // the delegated `up` streams its own progress.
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

    // 1. Create the remote stage dir (rsync does not portably create the
    // intermediate parent), then mirror the project into it.
    remote_step(1, &format!("Connecting to {host}"));
    let mut mkdir_args = base_ssh_args.clone();
    mkdir_args.push("--".to_string());
    mkdir_args.push(host.clone());
    mkdir_args.push(format!("mkdir -p -- {}", shell_quote::quote(&stage)));
    let mkdir_status = Command::new(ssh_bin)
        .args(&mkdir_args)
        .status()
        .context("failed to run ssh")?;
    if !mkdir_status.success() {
        // The first ssh connection failed: the login node is unreachable, so
        // exit 3 rather than the generic 1.
        return Err(crate::exit::EnvironmentError::new(format!(
            "failed to create remote stage dir '{stage}' on {host}; check your ~/.ssh/config"
        ))
        .into());
    }

    // 2. With the ControlMaster connection already open (the mkdir prompted for
    // any OTP), probe the login node's hpc-compose and bootstrap/upgrade it
    // before the expensive rsync, so an old/missing binary fails fast and gets
    // fixed rather than surfacing a raw shell error after a multi-GB sync.
    remote_step(2, "Checking remote hpc-compose");
    let remote_bin =
        ensure_remote_binary(ssh_bin, &base_ssh_args, &host, install_mode, quiet || json)?;

    // Preview the mirror first: `--delete` removes login-node files that are
    // missing locally (e.g. results written by an earlier remote run), so any
    // deletion must be shown and confirmed before the live sync runs.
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
        // Nothing to delete was previewed, so the live sync runs without
        // `--delete`: a file a running job writes into the stage between the
        // preview and the transfer can never be removed unprompted.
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
        // Never apply a deleting preview after its source or overlays changed.
        crate::commands::load::LoadRequest::from_context(context).verify_unchanged()?;
    }

    let rsync_status = run_live_rsync(rsync_bin, &rsync_args, rsync_progress, &style)?;
    if !rsync_status.success() {
        // The transport to the login node failed: exit 3.
        return Err(crate::exit::EnvironmentError::new(format!(
            "rsync to {host} failed; check the destination and your ~/.ssh/config"
        ))
        .into());
    }

    // 3. Delegate to the login node's hpc-compose, streaming output back.
    let remote_command = command::build_remote_command_many_with_env(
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
    let mut ssh_args = base_ssh_args.clone();
    ssh_args.push("--".to_string());
    ssh_args.push(host.clone());
    ssh_args.push(remote_command);
    let (ssh_status, submitted_job_id) = run_delegate_capturing_job_id(ssh_bin, &ssh_args)?;
    match child_status_result(
        ssh_status,
        "remote hpc-compose up was terminated by a signal",
    ) {
        Ok(()) => {
            // A real submission produced a Slurm job id above; point the user at
            // the remote-aware follow-ups so they do not need to know the internal
            // remote staging paths. Skipped for dry runs (no job was submitted).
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
        Err(err) => Err(err),
    }
}

/// Formats the `ssh <host> <quoted-cmd>` progress preview line with POSIX shell
/// quoting so embedded single quotes inside `remote_command` stay copy-pasteable.
fn format_remote_ssh_preview(host: &str, remote_command: &str) -> String {
    format!("      ssh {host} {}", shell_quote::quote(remote_command))
}

/// Best-effort display path for a compose file in follow-up hints: relative to
/// the current directory when possible (so it is copy-pasteable), else absolute.
fn display_compose_path(compose_file: &Path) -> String {
    std::env::current_dir()
        .ok()
        .and_then(|cwd| compose_file.strip_prefix(&cwd).ok().map(Path::to_path_buf))
        .unwrap_or_else(|| compose_file.to_path_buf())
        .display()
        .to_string()
}

/// The remote-aware follow-up command hints shown after `up --remote`, so the
/// metrics/logs/artifacts workflow stays laptop-native instead of requiring an
/// SSH into the remote staged checkout.
fn remote_followup_hints(
    host: &str,
    compose_displays: &[String],
    profile: Option<&str>,
    job_id: Option<&str>,
) -> String {
    // The real id when we captured it (copy-pasteable); otherwise a placeholder
    // the user fills from the `Submitted batch job N` line above.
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

/// Merges optional POSIX `env KEY=VAL ...` prefixes (such as notification
/// capability hints and delegated receipt-command hints) into one `env ...`
/// prefix safe for Bourne, zsh, fish, and csh/tcsh remote login shells.
fn combine_remote_env_prefix(
    notify_env_prefix: Option<&str>,
    extra_assignments: &[String],
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(prefix) = notify_env_prefix.map(str::trim).filter(|p| !p.is_empty()) {
        let stripped = prefix.strip_prefix("env ").unwrap_or(prefix).trim();
        if !stripped.is_empty() {
            parts.push(stripped.to_string());
        }
    }
    parts.extend(extra_assignments.iter().cloned());
    if parts.is_empty() {
        None
    } else {
        Some(format!("env {}", parts.join(" ")))
    }
}
