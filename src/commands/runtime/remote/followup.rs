//! Remote follow-up command delegation and stdout capture over SSH ControlMaster.

use std::env;
use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, anyhow, bail};

use crate::cli::{Invocation, TerminalNotificationMode};
use crate::context::ResolvedContext;
use crate::remote::{
    FollowupArgRewrite, FollowupEnvDefaults, OTP_MULTIPLEX_NOTE, RemoteCommandBuilder,
    RemoteFollowupTarget, SSH_REMOTE_CAPTURE_TIMEOUT, TimedCommandOutput, build_base_ssh_args,
    build_interactive_ssh_args, child_status_result, ensure_control_master_dir,
    manual_install_hint, parse_version, prepare_followup_ssh_opts, probe_remote_binary,
    rewrite_followup_args_many, run_command_output_with_timeout,
};
use crate::term::StyleContext;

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
    pub(crate) notify_mode: Option<TerminalNotificationMode>,
    /// Extra internal flags appended before any trailing `--` payload.
    pub(crate) extra_args: Vec<String>,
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

pub(super) fn run_remote_followup_capture_with_min_version(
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
pub(super) fn display_compose_path(compose_file: &Path) -> String {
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
