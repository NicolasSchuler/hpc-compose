//! Interactive TTY confirmation prompts and byte-size previews for destructive
//! commands (`clean`, `cancel`, `down`, `cache prune`).

use std::fs;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

pub(crate) fn confirm_destructive_action(action: &str, yes: bool) -> Result<()> {
    confirm_destructive_action_with_details(action, &[], yes)
}

/// Prompts on stderr before a destructive action. The prompt is only shown when
/// both stdin (to read the answer) and stderr (where the preview and prompt are
/// written) are terminals; otherwise `--yes` is required and its absence is a
/// usage error (exit code 2) so scripts fail fast instead of hanging. Under
/// `--format json` that non-interactive preview is written as NDJSON notices,
/// keeping stderr machine-readable line by line.
pub(crate) fn confirm_destructive_action_with_details(
    action: &str,
    details: &[String],
    yes: bool,
) -> Result<()> {
    let mut stdin = io::stdin().lock();
    let mut stderr = io::stderr();
    confirm_destructive_action_with_io(
        action,
        details,
        yes,
        ConfirmTerminals {
            stdin: io::stdin().is_terminal(),
            stderr: io::stderr().is_terminal(),
            json: crate::diagnostics::current_notice_format()
                == crate::diagnostics::NoticeFormat::Json,
        },
        &mut stdin,
        &mut stderr,
    )
}

/// Where the confirmation runs: which streams are terminals, and whether
/// stderr carries NDJSON notices (`--format json`).
#[derive(Debug, Clone, Copy)]
struct ConfirmTerminals {
    stdin: bool,
    stderr: bool,
    json: bool,
}

pub(crate) fn estimate_paths_bytes(paths: &[PathBuf]) -> u64 {
    paths
        .iter()
        .map(|path| estimate_path_bytes(path))
        .fold(0_u64, u64::saturating_add)
}

fn confirm_destructive_action_with_io(
    action: &str,
    details: &[String],
    yes: bool,
    terminals: ConfirmTerminals,
    input: &mut impl BufRead,
    output: &mut impl Write,
) -> Result<()> {
    if yes {
        return Ok(());
    }
    let interactive = terminals.stdin && terminals.stderr;
    if !interactive && terminals.json {
        write_confirmation_details_ndjson(output, details)?;
    } else {
        write_confirmation_details(output, details)?;
    }
    if !interactive {
        return Err(crate::exit::UsageError::new(format!(
            "{action} requires --yes when stdin or stderr is not a terminal"
        ))
        .into());
    }

    write!(output, "{action}. Continue? [y/N] ").context("failed to write confirmation prompt")?;
    output
        .flush()
        .context("failed to flush confirmation prompt")?;

    let mut answer = String::new();
    input
        .read_line(&mut answer)
        .context("failed to read confirmation response")?;
    match answer.trim().to_ascii_lowercase().as_str() {
        "y" | "yes" => Ok(()),
        // The user saw the prompt and declined: one summary line, exit 1.
        _ => Err(crate::exit::already_reported(anyhow::anyhow!(
            "aborted: {action}"
        ))),
    }
}

fn estimate_path_bytes(path: &Path) -> u64 {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return 0;
    };
    if metadata.is_file() {
        return metadata.len();
    }
    if !metadata.is_dir() {
        return 0;
    }
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .map(|entry| estimate_path_bytes(&entry.path()))
        .fold(0_u64, u64::saturating_add)
}

/// The non-interactive preview under `--format json`: one `diagnostic-notice`
/// object per detail, so a wrapper reading stderr line by line still sees what
/// `--yes` would approve.
fn write_confirmation_details_ndjson(output: &mut impl Write, details: &[String]) -> Result<()> {
    for detail in details {
        let notice = crate::diagnostics::Notice::informational(format!(
            "destructive action preview: {detail}"
        ))
        .with_code("destructive_action_preview");
        let line =
            serde_json::to_string(&notice).context("failed to serialize confirmation details")?;
        writeln!(output, "{line}").context("failed to write confirmation details")?;
    }
    Ok(())
}

fn write_confirmation_details(output: &mut impl Write, details: &[String]) -> Result<()> {
    if details.is_empty() {
        return Ok(());
    }
    writeln!(output, "destructive action preview:")
        .context("failed to write confirmation details")?;
    for detail in details {
        writeln!(output, "  - {detail}").context("failed to write confirmation details")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn json_mode_non_terminal_preview_is_ndjson_only() {
        let details = vec![
            "cache dir: /shared/cache".to_string(),
            "will delete: 2 cached artifact(s), 1.0 KiB".to_string(),
        ];
        for (stdin, stderr) in [(false, false), (true, false), (false, true)] {
            let mut input = Cursor::new(Vec::<u8>::new());
            let mut output = Vec::new();
            let err = confirm_destructive_action_with_io(
                "prune cached artifacts by age",
                &details,
                false,
                ConfirmTerminals {
                    stdin,
                    stderr,
                    json: true,
                },
                &mut input,
                &mut output,
            )
            .expect_err("missing --yes");
            assert_eq!(crate::exit::exit_code_for(&err), 2);
            let output = String::from_utf8(output).expect("utf8");
            let lines = output.lines().collect::<Vec<_>>();
            assert_eq!(lines.len(), details.len(), "{output}");
            for (line, detail) in lines.iter().zip(&details) {
                let notice: serde_json::Value =
                    serde_json::from_str(line).unwrap_or_else(|_| panic!("not NDJSON: {line}"));
                assert_eq!(notice["code"], "destructive_action_preview");
                assert_eq!(notice["level"], "notice");
                assert_eq!(
                    notice["message"],
                    format!("destructive action preview: {detail}")
                );
            }
        }

        // A person at a terminal still gets the readable preview and prompt.
        let mut input = Cursor::new(b"n\n".to_vec());
        let mut output = Vec::new();
        let _ = confirm_destructive_action_with_io(
            "prune cached artifacts by age",
            &details,
            false,
            ConfirmTerminals {
                stdin: true,
                stderr: true,
                json: true,
            },
            &mut input,
            &mut output,
        );
        let output = String::from_utf8(output).expect("utf8");
        assert!(
            output.starts_with("destructive action preview:\n"),
            "{output}"
        );
        assert!(output.contains("[y/N]"), "{output}");
    }

    #[test]
    fn yes_bypasses_confirmation() {
        let mut input = Cursor::new(Vec::<u8>::new());
        let mut output = Vec::new();
        confirm_destructive_action_with_io(
            "delete files",
            &[],
            true,
            ConfirmTerminals {
                stdin: false,
                stderr: false,
                json: false,
            },
            &mut input,
            &mut output,
        )
        .expect("--yes should bypass prompt");
        assert!(output.is_empty());
    }

    #[test]
    fn non_terminal_without_yes_is_rejected() {
        let mut input = Cursor::new(Vec::<u8>::new());
        let mut output = Vec::new();
        let err = confirm_destructive_action_with_io(
            "delete files",
            &[],
            false,
            ConfirmTerminals {
                stdin: false,
                stderr: false,
                json: false,
            },
            &mut input,
            &mut output,
        )
        .expect_err("non-tty destructive action should require --yes");
        assert!(err.to_string().contains("requires --yes"));
        assert!(
            err.downcast_ref::<crate::exit::UsageError>().is_some(),
            "missing --yes in non-interactive mode is a usage error (exit 2)"
        );
        assert_eq!(crate::exit::exit_code_for(&err), 2);
    }

    #[test]
    fn redirected_stderr_requires_yes_even_with_terminal_stdin() {
        // A prompt written to a redirected stderr is invisible to the user, so
        // a terminal stdin alone must not be enough to block on input.
        let mut input = Cursor::new(b"y\n".to_vec());
        let mut output = Vec::new();
        let err = confirm_destructive_action_with_io(
            "delete files",
            &[],
            false,
            ConfirmTerminals {
                stdin: true,
                stderr: false,
                json: false,
            },
            &mut input,
            &mut output,
        )
        .expect_err("redirected stderr should require --yes");
        assert!(err.to_string().contains("requires --yes"));
        assert_eq!(crate::exit::exit_code_for(&err), 2);
        assert!(
            !String::from_utf8(output).expect("utf8").contains("[y/N]"),
            "no prompt may be written when stderr is not a terminal"
        );
    }

    #[test]
    fn terminal_accepts_yes_and_rejects_default() {
        let mut input = Cursor::new(b"yes\n".to_vec());
        let mut output = Vec::new();
        confirm_destructive_action_with_io(
            "delete files",
            &[],
            false,
            ConfirmTerminals {
                stdin: true,
                stderr: true,
                json: false,
            },
            &mut input,
            &mut output,
        )
        .expect("yes should accept");
        assert!(String::from_utf8(output).expect("utf8").contains("[y/N]"));

        let mut input = Cursor::new(b"\n".to_vec());
        let mut output = Vec::new();
        let err = confirm_destructive_action_with_io(
            "delete files",
            &[],
            false,
            ConfirmTerminals {
                stdin: true,
                stderr: true,
                json: false,
            },
            &mut input,
            &mut output,
        )
        .expect_err("default response should abort");
        assert!(err.to_string().contains("aborted"));
    }

    #[test]
    fn details_are_printed_before_prompt_and_non_tty_rejection() {
        let details = vec!["job id: 12345".to_string(), "purge paths: 2".to_string()];
        let mut input = Cursor::new(Vec::<u8>::new());
        let mut output = Vec::new();
        let err = confirm_destructive_action_with_io(
            "delete files",
            &details,
            false,
            ConfirmTerminals {
                stdin: false,
                stderr: false,
                json: false,
            },
            &mut input,
            &mut output,
        )
        .expect_err("non-tty destructive action should require --yes");
        let output = String::from_utf8(output).expect("utf8");
        assert!(err.to_string().contains("requires --yes"));
        assert!(output.contains("destructive action preview"));
        assert!(output.contains("job id: 12345"));
        assert!(output.contains("purge paths: 2"));
    }
}
