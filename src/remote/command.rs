//! Build POSIX-shell-safe remote SSH commands and rewrite follow-up argvs
//! without modifying trailing workload arguments.

use crate::context::ResolvedContext;
use crate::shell_quote;
use anyhow::{Context, Result};
use std::path::Path;

/// Global flags forwarded before the `up` subcommand so the remote process uses
/// the same settings context as the local command resolution.
pub(crate) fn forwarded_global_flags(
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

/// Validates a job identifier before forwarding it over `--remote`.
pub(crate) fn validate_forwarded_job_id(job_id: &str) -> Result<()> {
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
pub(crate) struct RemoteCommandBuilder {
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
    pub(crate) fn exec(program: impl Into<String>) -> Self {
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
    pub(crate) fn mkdir(dir: impl Into<String>) -> Self {
        Self {
            kind: RemoteCommandKind::Mkdir { dir: dir.into() },
        }
    }

    /// Builds `/bin/sh -c 'rm -rf -- "$HOME/$1"' _ <quoted-rel-path>`.
    pub(crate) fn remove_home_relative(rel_path: impl Into<String>) -> Self {
        Self {
            kind: RemoteCommandKind::RemoveHomeRelative {
                rel_path: rel_path.into(),
            },
        }
    }

    /// Builds a `$HOME`-relative export staging command passing the root dir,
    /// output dir, stage dir, and delegated argv strictly as positional args.
    pub(crate) fn home_relative_export(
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
    pub(crate) fn posix_snippet(snippet: impl Into<String>) -> Self {
        Self {
            kind: RemoteCommandKind::PosixSnippet {
                snippet: snippet.into(),
            },
        }
    }

    /// Sets the remote stage directory to `cd --` into before running `exec`.
    pub(crate) fn in_stage(mut self, stage_dir: impl Into<String>) -> Self {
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
    /// prefix (such as notification or delegated receipt hints).
    pub(crate) fn env_prefix(mut self, prefix: Option<&str>) -> Self {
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
    pub(crate) fn arg(mut self, arg: impl Into<String>) -> Self {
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
    pub(crate) fn args<I, S>(mut self, extra: I) -> Self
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
    pub(crate) fn to_posix_sh(&self) -> String {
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
    build_remote_command_many_with_env(
        remote_bin,
        stage,
        &[spec_rel.to_string()],
        global_flags,
        up_flags,
        None,
    )
}

/// Builds the remote `up` invocation forwarding every staged `-f <rel>`
/// compose file in overlay order and optionally prepending trusted POSIX
/// `KEY=VAL` env assignments immediately before `remote_bin`.
pub(crate) fn build_remote_command_many_with_env(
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

/// Formats the `ssh <host> <quoted-cmd>` progress preview line with POSIX shell
/// quoting so embedded single quotes inside `remote_command` stay copy-pasteable.
pub(crate) fn format_remote_ssh_preview(host: &str, remote_command: &str) -> String {
    format!("      ssh {host} {}", shell_quote::quote(remote_command))
}

/// Merges optional POSIX `env KEY=VAL ...` prefixes (such as notification
/// capability hints and delegated receipt-command hints) into one `env ...`
/// prefix safe for Bourne, zsh, fish, and csh/tcsh remote login shells.
pub(crate) fn combine_remote_env_prefix(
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

/// Local `HPC_COMPOSE_*` defaults that must be spelled out as flags because the
/// environment does not cross SSH.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FollowupEnvDefaults<'a> {
    pub(crate) profile: Option<&'a str>,
    pub(crate) settings_file: bool,
}

/// Low-level argv-rewriting toggles applied when delegating a follow-up command
/// to a remote staged checkout.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct FollowupArgRewrite {
    pub(crate) assume_yes: bool,
    pub(crate) force_line_watch: bool,
    pub(crate) extra_args: Vec<String>,
}

fn is_short_flag_cluster_with(arg: &str, short: char) -> bool {
    arg.strip_prefix('-').is_some_and(|rest| {
        !rest.starts_with('-') && !rest.starts_with('f') && rest.contains(short)
    })
}

/// Rewrites a local follow-up argv (`status`/`ps`/`stats`/`logs`/`pull`/
/// `watch`/`debug`/`cancel`/`down` plus its flags) for delegation to the remote
/// staged checkout: drops `--remote` and `--mux-only`, rewrites local
/// compose/settings paths to stage-relative paths, forwards environment-only
/// defaults as flags, applies `rewrite`, and forwards every other argument and
/// trailing workload payload verbatim.
pub(crate) fn rewrite_followup_args_many(
    raw: &[String],
    workload: &[String],
    spec_rels: &[String],
    staged_settings_rel: Option<&str>,
    env_defaults: FollowupEnvDefaults<'_>,
    rewrite: FollowupArgRewrite,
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
        if rewrite.force_line_watch && (arg == "--watch-mode" || arg.starts_with("--watch-mode=")) {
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
    if rewrite.force_line_watch && !saw_watch_mode {
        out.push("--watch-mode".to_string());
        out.push("line".to_string());
    }
    if rewrite.assume_yes && !saw_yes {
        out.push("--yes".to_string());
    }
    out.extend(rewrite.extra_args);
    if !workload.is_empty() {
        if workload.first().map(String::as_str) != Some("--") {
            out.push("--".to_string());
        }
        out.extend(workload.iter().cloned());
    }
    out
}
