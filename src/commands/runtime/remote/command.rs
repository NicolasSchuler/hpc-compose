//! Build delegated commands and forward parsed global options without changing workload arguments.

use super::super::common::MetricsOverrides;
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
        flags.push(rel.to_string_lossy().into_owned());
    }
    if let Some(profile) = context.selected_profile.as_ref() {
        flags.push("--profile".to_string());
        flags.push(profile.clone());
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

/// Concrete builder for POSIX-shell-wrapped remote SSH commands.
///
/// Every remote SSH execution passes through [`Self::to_posix_sh`] so commands
/// run under `/bin/sh` regardless of whether the login node's default shell is
/// `sh`, `bash`, `zsh`, `csh`, or `tcsh`. Dynamic paths, environment
/// assignments, and arguments are passed as positional parameters (`_ <arg1> ...`)
/// rather than interpolated into shell source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RemoteCommandBuilder {
    kind: RemoteCommandKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RemoteCommandKind {
    Exec {
        stage_dir: Option<String>,
        env_assignments: Vec<String>,
        program: String,
        args: Vec<String>,
    },
    Mkdir {
        dir: String,
    },
    RemoveHomeRelative {
        rel_path: String,
    },
    HomeRelativeExport {
        home_root_rel: String,
        home_out_rel: String,
        stage_dir: String,
        program: String,
        args: Vec<String>,
    },
    PosixSnippet {
        snippet: String,
    },
}

impl RemoteCommandBuilder {
    /// Builds a direct program execution, optionally inside a stage directory
    /// and/or preceded by `env KEY=VAL ...` assignments.
    pub(super) fn exec(program: impl Into<String>) -> Self {
        Self {
            kind: RemoteCommandKind::Exec {
                stage_dir: None,
                env_assignments: Vec::new(),
                program: program.into(),
                args: Vec::new(),
            },
        }
    }

    /// Builds `/bin/sh -c 'mkdir -p -- "$1"' _ <quoted-dir>`.
    pub(super) fn mkdir(dir: impl Into<String>) -> Self {
        Self {
            kind: RemoteCommandKind::Mkdir { dir: dir.into() },
        }
    }

    /// Builds `/bin/sh -c 'rm -rf -- "$HOME/$1"' _ <quoted-rel-path>`.
    pub(super) fn remove_home_relative(rel_path: impl Into<String>) -> Self {
        Self {
            kind: RemoteCommandKind::RemoveHomeRelative {
                rel_path: rel_path.into(),
            },
        }
    }

    /// Builds a `$HOME`-relative export staging command passing the root dir,
    /// output dir, stage dir, and delegated argv strictly as positional args.
    pub(super) fn home_relative_export(
        home_root_rel: impl Into<String>,
        home_out_rel: impl Into<String>,
        stage_dir: impl Into<String>,
        program: impl Into<String>,
    ) -> Self {
        Self {
            kind: RemoteCommandKind::HomeRelativeExport {
                home_root_rel: home_root_rel.into(),
                home_out_rel: home_out_rel.into(),
                stage_dir: stage_dir.into(),
                program: program.into(),
                args: Vec::new(),
            },
        }
    }

    /// Wraps a trusted POSIX-sh snippet as `/bin/sh -c <quoted-snippet>`.
    pub(super) fn posix_snippet(snippet: impl Into<String>) -> Self {
        Self {
            kind: RemoteCommandKind::PosixSnippet {
                snippet: snippet.into(),
            },
        }
    }

    /// Sets the remote stage directory to `cd --` into before running `exec`.
    pub(super) fn in_stage(mut self, stage_dir: impl Into<String>) -> Self {
        debug_assert!(
            matches!(self.kind, RemoteCommandKind::Exec { .. }),
            "in_stage is only valid for RemoteCommandBuilder::exec"
        );
        if let RemoteCommandKind::Exec {
            stage_dir: target, ..
        } = &mut self.kind
        {
            *target = Some(stage_dir.into());
        }
        self
    }

    /// Appends trusted `KEY=VAL` assignments parsed from a POSIX `env ...`
    /// prefix (such as notification or delegated receipt-hint hints).
    pub(super) fn env_prefix(mut self, prefix: Option<&str>) -> Self {
        debug_assert!(
            matches!(self.kind, RemoteCommandKind::Exec { .. }),
            "env_prefix is only valid for RemoteCommandBuilder::exec"
        );
        if let Some(raw) = prefix.map(str::trim).filter(|p| !p.is_empty())
            && let RemoteCommandKind::Exec {
                env_assignments, ..
            } = &mut self.kind
            && let Ok(words) = shell_quote::split_shell_words(raw)
        {
            let mut iter = words.into_iter();
            if let Some(first) = iter.next() {
                if first != "env" {
                    env_assignments.push(first);
                }
                env_assignments.extend(iter);
            }
        }
        self
    }

    /// Appends one raw argument (quoted by [`Self::to_posix_sh`]).
    pub(super) fn arg(mut self, arg: impl Into<String>) -> Self {
        match &mut self.kind {
            RemoteCommandKind::Exec { args, .. }
            | RemoteCommandKind::HomeRelativeExport { args, .. } => args.push(arg.into()),
            _ => debug_assert!(
                false,
                "arg is only valid for exec or home_relative_export builders"
            ),
        }
        self
    }

    /// Appends raw arguments (quoted by [`Self::to_posix_sh`]).
    pub(super) fn args<I, S>(mut self, extra: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        match &mut self.kind {
            RemoteCommandKind::Exec { args, .. }
            | RemoteCommandKind::HomeRelativeExport { args, .. } => {
                args.extend(extra.into_iter().map(Into::into));
            }
            _ => debug_assert!(
                false,
                "args is only valid for exec or home_relative_export builders"
            ),
        }
        self
    }

    /// Renders a `/bin/sh -c ...` command string safe to pass as the remote
    /// command operand of `ssh` regardless of the remote login shell.
    #[must_use]
    pub(super) fn to_posix_sh(&self) -> String {
        fn push_quoted<'a>(out: &mut String, items: impl IntoIterator<Item = &'a str>) {
            for item in items {
                out.push(' ');
                out.push_str(&shell_quote::quote(item));
            }
        }

        match &self.kind {
            RemoteCommandKind::Exec {
                stage_dir,
                env_assignments,
                program,
                args,
            } => {
                let mut out = if stage_dir.is_some() {
                    String::from("/bin/sh -c 'cd -- \"$1\" && shift && exec \"$@\"' _")
                } else {
                    String::from("/bin/sh -c 'exec \"$@\"' _")
                };
                if let Some(stage) = stage_dir {
                    push_quoted(&mut out, [stage.as_str()]);
                }
                if !env_assignments.is_empty() {
                    push_quoted(&mut out, ["env"]);
                    push_quoted(&mut out, env_assignments.iter().map(String::as_str));
                }
                push_quoted(&mut out, [program.as_str()]);
                push_quoted(&mut out, args.iter().map(String::as_str));
                out
            }
            RemoteCommandKind::Mkdir { dir } => {
                format!(
                    "/bin/sh -c 'mkdir -p -- \"$1\"' _ {}",
                    shell_quote::quote(dir)
                )
            }
            RemoteCommandKind::RemoveHomeRelative { rel_path } => {
                format!(
                    "/bin/sh -c 'rm -rf -- \"$HOME/$1\"' _ {}",
                    shell_quote::quote(rel_path)
                )
            }
            RemoteCommandKind::HomeRelativeExport {
                home_root_rel,
                home_out_rel,
                stage_dir,
                program,
                args,
            } => {
                let mut out = String::from(
                    "/bin/sh -c 'remote_export_root=\"$HOME/$1\"; remote_export_out=\"$HOME/$2\"; stage_dir=\"$3\"; shift 3 && mkdir -p -- \"$remote_export_root\" && cd -- \"$stage_dir\" && exec \"$@\" --out \"$remote_export_out\"' _",
                );
                push_quoted(
                    &mut out,
                    [
                        home_root_rel.as_str(),
                        home_out_rel.as_str(),
                        stage_dir.as_str(),
                        program.as_str(),
                    ],
                );
                push_quoted(&mut out, args.iter().map(String::as_str));
                out
            }
            RemoteCommandKind::PosixSnippet { snippet } => {
                format!("/bin/sh -c {}", shell_quote::quote(snippet))
            }
        }
    }
}

/// The remote shell command: cd into the staged project, then run `up` under
/// `/bin/sh -c` with positional parameters so csh/tcsh login shells never
/// interpret POSIX syntax directly.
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
    let mut builder = RemoteCommandBuilder::exec(remote_bin)
        .in_stage(stage)
        .env_prefix(env_prefix)
        .args(global_flags.iter().cloned())
        .arg("up");
    for spec_rel in spec_rels {
        builder = builder.arg("-f").arg(spec_rel.clone());
    }
    builder.args(up_flags.iter().cloned()).to_posix_sh()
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
