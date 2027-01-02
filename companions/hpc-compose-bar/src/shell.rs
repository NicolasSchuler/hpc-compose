//! Pure POSIX shell quoting/splitting, fail-closed SSH option assembly,
//! target flag formatting, and safe Compose path mapping.

use std::path::Path;

use anyhow::{Result, bail};

use crate::sanitize::sanitize_remote_text;

/// Fail-closed OpenSSH options prepended ahead of any user-configured SSH
/// options so automated probes never spawn interactive 2FA/OTP prompts or open
/// new network connections.
pub const FAIL_CLOSED_MUX_SSH_OPTS: &str = "-o BatchMode=yes -o ControlMaster=no -o ProxyCommand=false -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2";

/// Builds the fail-closed `HPC_COMPOSE_REMOTE_SSH_OPTS` string, prepending
/// `BatchMode=yes ControlMaster=no ProxyCommand=false ConnectTimeout=5
/// ServerAliveInterval=5 ServerAliveCountMax=2` BEFORE any user-configured SSH
/// options so OpenSSH's first-match-wins rule always enforces fail-closed mode.
#[must_use]
pub fn build_fail_closed_ssh_opts(existing: Option<&str>) -> String {
    match existing.map(str::trim).filter(|s| !s.is_empty()) {
        Some(base) => format!("{FAIL_CLOSED_MUX_SSH_OPTS} {base}"),
        None => FAIL_CLOSED_MUX_SSH_OPTS.to_string(),
    }
}

/// Splits a shell-style option string into argument tokens using POSIX
/// single-quote, double-quote, and backslash-escape rules.
pub fn split_shell_words(input: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut in_word = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            c if c.is_whitespace() => {
                if in_word {
                    words.push(std::mem::take(&mut current));
                    in_word = false;
                }
            }
            '\'' => {
                in_word = true;
                let mut closed = false;
                for next in chars.by_ref() {
                    if next == '\'' {
                        closed = true;
                        break;
                    }
                    current.push(next);
                }
                if !closed {
                    return Err("unclosed single quote".to_string());
                }
            }
            '"' => {
                in_word = true;
                let mut closed = false;
                while let Some(next) = chars.next() {
                    match next {
                        '"' => {
                            closed = true;
                            break;
                        }
                        '\\' => match chars.next() {
                            Some(escaped @ ('"' | '\\' | '$' | '`' | '\n')) => {
                                if escaped != '\n' {
                                    current.push(escaped);
                                }
                            }
                            Some(other) => {
                                current.push('\\');
                                current.push(other);
                            }
                            None => return Err("unclosed double quote".to_string()),
                        },
                        other => current.push(other),
                    }
                }
                if !closed {
                    return Err("unclosed double quote".to_string());
                }
            }
            '\\' => {
                in_word = true;
                match chars.next() {
                    Some('\n') => {}
                    Some(escaped) => current.push(escaped),
                    None => return Err("trailing backslash escape".to_string()),
                }
            }
            other => {
                in_word = true;
                current.push(other);
            }
        }
    }
    if in_word {
        words.push(current);
    }
    Ok(words)
}

/// Appends `--profile <p>` and/or `--remote[=<host>]` flags to `argv`.
pub(crate) fn append_target(argv: &mut Vec<String>, profile: Option<&str>, remote: Option<&str>) {
    if let Some(p) = profile {
        argv.extend(["--profile".to_string(), p.to_string()]);
    }
    if let Some(r) = remote {
        argv.push(if r.is_empty() {
            "--remote".to_string()
        } else {
            format!("--remote={r}")
        });
    }
}

/// Quotes one argument for POSIX shell display/execution. Empty strings become
/// `''` so they are never silently dropped when pasted or evaluated.
#[must_use]
pub fn quote_shell_arg(arg: &str) -> String {
    if !arg.is_empty()
        && arg.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'_' | b'-' | b'=' | b':' | b'@')
        })
    {
        arg.to_string()
    } else {
        format!("'{}'", arg.replace('\'', "'\\''"))
    }
}

/// Joins an argument vector into a POSIX-quoted display command string.
#[must_use]
pub fn format_shell_display_command(argv: &[String]) -> String {
    argv.iter()
        .map(|arg| quote_shell_arg(arg))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Formats `argv` as a shell display command, prepending `cd <dir> && ` when
/// `project_root` is provided and non-empty.
pub fn format_shell_command_in_dir(project_root: Option<&Path>, argv: &[String]) -> Result<String> {
    let display = format_shell_display_command(argv);
    if let Some(dir) = project_root
        && !dir.as_os_str().is_empty()
    {
        let dir_str = dir.to_string_lossy();
        if dir_str.chars().any(char::is_control) {
            bail!("project_root contains control characters");
        }
        return Ok(format!("cd {} && {display}", quote_shell_arg(&dir_str)));
    }
    Ok(display)
}

/// A `next_command` suggested by `hpc-compose` (already checked to be a
/// read-only `hpc-compose` command), resolved against a job card's verified
/// target: run from `project_root` with the card's `--profile` and `--remote`.
/// Any remote-supplied `--profile` or `--remote` flag is rejected so the
/// suggestion can never redirect the user to another cluster or profile.
/// `None` when `fix` is not an `hpc-compose` command, carries `--profile` or
/// `--remote`, or the root cannot be quoted safely.
#[must_use]
pub fn resolved_fix_command(
    fix: &str,
    project_root: &str,
    profile: Option<&str>,
    remote: Option<&str>,
) -> Option<String> {
    let mut argv: Vec<String> = fix.split_whitespace().map(str::to_string).collect();
    if argv.first().map(String::as_str) != Some("hpc-compose") {
        return None;
    }
    let names = |flag: &str| {
        argv.iter()
            .any(|a| a == flag || a.starts_with(&format!("{flag}=")))
    };
    if names("--profile") || names("--remote") {
        return None;
    }
    append_target(&mut argv, profile, remote);
    let root = (!project_root.is_empty()).then(|| Path::new(project_root));
    format_shell_command_in_dir(root, &argv).ok()
}

/// Remote submissions name paths in the staged checkout. Map only paths
/// below its submission directory into this project's local checkout.
pub(crate) fn mapped_compose_file(
    file: &Path,
    submit_dir: &Path,
    project_root: &Path,
    remote: bool,
) -> Option<String> {
    if !file.is_absolute() || !submit_dir.is_absolute() || !project_root.is_absolute() {
        return None;
    }
    let relative = file.strip_prefix(submit_dir).ok()?;
    if relative.as_os_str().is_empty()
        || !relative
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
    {
        return None;
    }
    if !remote
        && submit_dir != project_root
        && submit_dir.canonicalize().ok()? != project_root.canonicalize().ok()?
    {
        return None;
    }
    let local = project_root.join(relative);
    let text = local.to_str()?;
    (sanitize_remote_text(text) == text).then(|| text.to_string())
}
