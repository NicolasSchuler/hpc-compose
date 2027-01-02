//! Strict read-only allowlist validator for untrusted `next_command`
//! suggestions emitted inside `hpc-compose jobs list --with-status`.

use crate::sanitize::{sanitize_remote_text, validate_job_id, validate_safe_ident};

/// Per-subcommand allowlist of safe, strictly read-only long flags for an
/// untrusted `next_command` suggestion: `(value_flags, bool_flags, max_positionals)`.
/// Explicitly excludes file writers (`--html`, `--svg`), target/config
/// overrides (`--remote`, `--profile`, `--archive-root`, `--file`/`-f`,
/// `--settings-file`), session spawners (`--tmux`), confirmation flags
/// (`--yes`/`-y`), and tool overrides (`--*-bin`, `--*-ssh-opts`).
fn safe_next_subcommand_spec(
    subcmd: &str,
) -> Option<(&'static [&'static str], &'static [&'static str], usize)> {
    match subcmd {
        "status" => Some((&["job-id", "format"], &["array", "verify"], 0)),
        "logs" => Some((
            &["job-id", "service", "grep", "since", "lines"],
            &["follow"],
            1,
        )),
        "stats" => Some((
            &["job-id", "format", "window"],
            &["accounting", "summary", "by-phase"],
            0,
        )),
        "debug" => Some((&["job-id", "service", "lines", "format"], &["preflight"], 0)),
        "events" => Some((
            &[
                "job-id", "since", "service", "kind", "attempt", "limit", "format",
            ],
            &[],
            0,
        )),
        "diff" => Some((
            &["jobs", "factor", "job-id", "format"],
            &["by-phase", "against-spec", "fail-on-change"],
            2,
        )),
        "watch" => Some((
            &[
                "job-id",
                "service",
                "lines",
                "watch-mode",
                "hold-on-exit",
                "glyphs",
            ],
            &["readonly"],
            0,
        )),
        _ => None,
    }
}

fn safe_next_flag_value(flag: &str, val: &str) -> bool {
    if val.is_empty() || val.starts_with('-') {
        return false;
    }
    match flag {
        "job-id" => validate_job_id(val).is_ok(),
        "jobs" => val.split(',').all(|id| validate_job_id(id).is_ok()),
        "service" => validate_safe_ident("service", val).is_ok(),
        "lines" | "limit" | "attempt" => val.bytes().all(|b| b.is_ascii_digit()),
        "format" => matches!(val, "text" | "json" | "csv" | "jsonl"),
        "watch-mode" => matches!(val, "auto" | "tui" | "line"),
        "hold-on-exit" => matches!(val, "never" | "failure" | "always"),
        "glyphs" => matches!(val, "auto" | "utf8" | "ascii"),
        _ => true,
    }
}

/// Keeps only a sanitized read-only `hpc-compose …` command whose subcommand
/// and flags belong to the strict per-subcommand allowlist; free-form advice
/// prose, mutating subcommands, short flags, file-writing/target-override/tool
/// flags, and shell metacharacters (`|`, `&`, `;`, `<`, `>`, `$`, quotes, ...)
/// are dropped.
pub(super) fn safe_next_command(raw: &str) -> Option<String> {
    let cmd = sanitize_remote_text(raw);
    if !cmd
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b" ._/=:,@+-".contains(&b))
    {
        return None;
    }
    let tokens: Vec<&str> = cmd.split_whitespace().collect();
    if tokens.first().copied() != Some("hpc-compose") {
        return None;
    }
    let subcmd = *tokens.get(1)?;
    let (value_flags, bool_flags, max_positionals) = safe_next_subcommand_spec(subcmd)?;
    let mut positionals = 0usize;
    let mut iter = tokens[2..].iter().copied();
    while let Some(tok) = iter.next() {
        if let Some(long) = tok.strip_prefix("--") {
            if long.is_empty() {
                return None;
            }
            if let Some((name, val)) = long.split_once('=') {
                if !value_flags.contains(&name) || !safe_next_flag_value(name, val) {
                    return None;
                }
            } else if bool_flags.contains(&long) {
                continue;
            } else if value_flags.contains(&long) {
                let val = iter.next()?;
                if !safe_next_flag_value(long, val) {
                    return None;
                }
            } else {
                return None;
            }
            continue;
        }
        if tok.starts_with('-') {
            return None;
        }
        positionals += 1;
        if positionals > max_positionals {
            return None;
        }
        let valid_pos = match subcmd {
            "logs" => validate_safe_ident("service", tok).is_ok(),
            "diff" => validate_job_id(tok).is_ok(),
            _ => false,
        };
        if !valid_pos {
            return None;
        }
    }
    Some(cmd)
}
