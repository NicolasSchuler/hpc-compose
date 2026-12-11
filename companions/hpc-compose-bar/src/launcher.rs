//! Safe argv-only terminal hand-off and clipboard helper (`open` / `copy`).
//!
//! Security invariants:
//! - Strictly validates `job_id` (`^[0-9]+(_[0-9]+)?$`), `profile`, and `service`.
//! - Never interpolates untrusted remote job names or headlines into shell strings.
//! - Never passes `--yes` on mutating verbs (`restart`, `cancel`, `rerun`, `down`).

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, Result, bail, ensure};
use clap::ValueEnum;

use crate::sanitize::{validate_job_id, validate_remote_host, validate_safe_ident};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HandOffAction {
    Watch,
    Debug,
    Logs,
    Status,
    /// Interactive sibling step next to a running service (needs `--service`).
    Shell,
    RemoteLogin,
    Restart,
    CancelGraceful,
    Rerun,
    Down,
}

impl HandOffAction {
    #[must_use]
    pub const fn is_mutating(self) -> bool {
        matches!(
            self,
            Self::Restart | Self::CancelGraceful | Self::Rerun | Self::Down
        )
    }
}

/// Constructs an argv array for `hpc-compose` without ever passing `--yes`.
///
/// `profile` and `remote` are carried separately:
/// - `--profile <p>` is emitted only when `profile` is `Some`.
/// - `--remote=<host>` is emitted when `remote` is `Some(host)` (non-empty), or
///   bare `--remote` when `remote` is `Some("")` (explicitly remote using the
///   profile's configured `login_host`). A local profile (`remote == None`)
///   never receives `--remote`.
pub fn build_handoff_argv(
    hpc_compose_bin: &str,
    action: HandOffAction,
    job_id: Option<&str>,
    profile: Option<&str>,
    remote: Option<&str>,
    service: Option<&str>,
) -> Result<Vec<String>> {
    if let Some(jid) = job_id {
        validate_job_id(jid)?;
    }
    if let Some(p) = profile {
        validate_safe_ident("profile", p)?;
    }
    if let Some(r) = remote
        && !r.is_empty()
    {
        validate_remote_host(r)?;
    }
    if let Some(s) = service {
        validate_safe_ident("service", s)?;
    }

    let mut argv = vec![hpc_compose_bin.to_string()];
    match action {
        HandOffAction::RemoteLogin => {
            argv.push("remote".to_string());
            argv.push("login".to_string());
            if let Some(p) = profile {
                argv.push("--profile".to_string());
                argv.push(p.to_string());
            }
            if let Some(r) = remote {
                if r.is_empty() {
                    argv.push("--remote".to_string());
                } else {
                    argv.push(format!("--remote={r}"));
                }
            }
            ensure!(
                !argv.iter().any(|a| a == "--yes" || a == "-y"),
                "refusing to emit confirmation flag in hand-off command"
            );
            return Ok(argv);
        }
        HandOffAction::Watch => argv.push("watch".to_string()),
        HandOffAction::Debug => argv.push("debug".to_string()),
        HandOffAction::Logs => {
            argv.push("logs".to_string());
            if let Some(s) = service {
                argv.push("--service".to_string());
                argv.push(s.to_string());
            }
        }
        HandOffAction::Status => argv.push("status".to_string()),
        HandOffAction::Shell => {
            let Some(s) = service else {
                bail!(
                    "the shell action needs --service (hpc-compose shell joins a running service)"
                );
            };
            argv.push("shell".to_string());
            argv.push("--service".to_string());
            argv.push(s.to_string());
        }
        HandOffAction::Restart => {
            argv.push("restart".to_string());
            if service.is_none() {
                argv.push("--all".to_string());
            }
        }
        HandOffAction::CancelGraceful => {
            argv.push("cancel".to_string());
            argv.push("--graceful".to_string());
        }
        HandOffAction::Rerun => {
            argv.push("up".to_string());
            if let Some(jid) = job_id {
                argv.push("--parent-job".to_string());
                argv.push(jid.to_string());
                argv.push("--relation".to_string());
                argv.push("rerun".to_string());
            }
        }
        HandOffAction::Down => {
            argv.push("down".to_string());
            argv.push("--graceful".to_string());
        }
    }

    if action != HandOffAction::Rerun
        && let Some(jid) = job_id
    {
        argv.push("--job-id".to_string());
        argv.push(jid.to_string());
    }
    if let Some(p) = profile {
        argv.push("--profile".to_string());
        argv.push(p.to_string());
    }
    if let Some(r) = remote {
        if r.is_empty() {
            argv.push("--remote".to_string());
        } else {
            argv.push(format!("--remote={r}"));
        }
    }
    if action == HandOffAction::Restart
        && let Some(s) = service
    {
        argv.push("--".to_string());
        argv.push(s.to_string());
    }

    // Hard runtime safety invariant: mutating verbs NEVER carry `--yes` / `-y`.
    ensure!(
        !argv.iter().any(|a| a == "--yes" || a == "-y"),
        "refusing to emit confirmation flag in hand-off command"
    );
    Ok(argv)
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

/// Copies the formatted CLI command to the system clipboard (or prints it as fallback).
pub fn copy_to_clipboard(text: &str) -> Result<&'static str> {
    let candidates: &[(&str, &[&str])] = &[
        ("pbcopy", &[]),
        ("wl-copy", &[]),
        ("xclip", &["-selection", "clipboard"]),
    ];
    for (bin, args) in candidates {
        if let Ok(mut child) = Command::new(bin)
            .args(*args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(text.as_bytes());
            }
            if child.wait().is_ok_and(|s| s.success()) {
                return Ok(bin);
            }
        }
    }
    Ok("stdout")
}

const LINUX_TERMINAL_CANDIDATES: &[&str] = &[
    "x-terminal-emulator",
    "gnome-terminal",
    "konsole",
    "foot",
    "kitty",
    "alacritty",
    "xterm",
];

fn is_executable_file(path: &Path) -> bool {
    if !path.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).is_ok_and(|m| m.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn find_program_in_path(program: &str, path_var: Option<&std::ffi::OsStr>) -> bool {
    let Some(path_var) = path_var else {
        return false;
    };
    std::env::split_paths(path_var).any(|dir| is_executable_file(&dir.join(program)))
}

fn probe_linux_terminal(path_var: Option<&std::ffi::OsStr>) -> String {
    LINUX_TERMINAL_CANDIDATES
        .iter()
        .copied()
        .find(|prog| find_program_in_path(prog, path_var))
        .unwrap_or("x-terminal-emulator")
        .to_string()
}

fn resolve_terminal_choice(
    terminal: Option<&str>,
    env_terminal: Option<&str>,
    path_var: Option<&std::ffi::OsStr>,
) -> String {
    terminal
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            env_terminal
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| {
            if cfg!(target_os = "macos") {
                "Terminal.app".to_string()
            } else {
                probe_linux_terminal(path_var)
            }
        })
}

fn build_terminal_command(
    choice: &str,
    project_root: Option<&Path>,
    argv: &[String],
) -> Result<Command> {
    if argv.is_empty() {
        bail!("cannot launch empty command argv");
    }
    let validated_dir = match project_root {
        Some(dir) if !dir.as_os_str().is_empty() => {
            if !dir.is_dir() {
                bail!(
                    "project_root '{}' does not exist or is not a directory",
                    dir.display()
                );
            }
            Some(dir)
        }
        _ => None,
    };

    let lower = choice.to_ascii_lowercase();
    let mut cmd = if lower.contains("ghostty") {
        let mut c = Command::new(choice);
        c.arg("-e").args(argv);
        c
    } else if lower.contains("kitty") {
        let mut c = Command::new(choice);
        c.arg("--").args(argv);
        c
    } else if lower.contains("wezterm") {
        let mut c = Command::new(choice);
        c.args(["cli", "spawn"]);
        if let Some(dir) = validated_dir {
            c.arg("--cwd").arg(dir);
        }
        c.arg("--").args(argv);
        c
    } else if lower.contains("gnome-terminal") || lower == "foot" || lower.ends_with("/foot") {
        let mut c = Command::new(choice);
        c.arg("--").args(argv);
        c
    } else if lower.contains("terminal.app") || lower == "terminal" || lower.contains("iterm") {
        // Parameterized AppleScript: command string passed via argv, never interpolated into script source.
        let display = format_shell_command_in_dir(validated_dir, argv)?;
        let script = if lower.contains("iterm") {
            "on run argv\ntell application \"iTerm\"\nactivate\ncreate window with default profile command (item 1 of argv)\nend tell\nend run"
        } else {
            "on run argv\ntell application \"Terminal\"\nactivate\ndo script (item 1 of argv)\nend tell\nend run"
        };
        let mut c = Command::new("osascript");
        c.args(["-e", script, "--", &display]);
        c
    } else {
        let mut c = Command::new(choice);
        c.arg("-e").args(argv);
        c
    };

    if let Some(dir) = validated_dir {
        cmd.current_dir(dir);
    }
    Ok(cmd)
}

/// Launches the validated argv array inside the user's configured terminal
/// (`ghostty`, `kitty`, `wezterm`, `iterm2`, `terminal.app`, or `$TERMINAL -e`).
pub fn launch_in_terminal(
    terminal: Option<&str>,
    project_root: Option<&Path>,
    argv: &[String],
) -> Result<()> {
    let env_terminal = std::env::var("TERMINAL").ok();
    let path_var = std::env::var_os("PATH");
    let choice = resolve_terminal_choice(terminal, env_terminal.as_deref(), path_var.as_deref());
    let mut cmd = build_terminal_command(&choice, project_root, argv)?;
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| format!("failed to launch terminal '{choice}'"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mutating_handoff_commands_never_include_yes_and_validate_inputs() {
        for act in [
            HandOffAction::Restart,
            HandOffAction::CancelGraceful,
            HandOffAction::Rerun,
            HandOffAction::Down,
        ] {
            assert!(act.is_mutating());
            let argv = build_handoff_argv(
                "hpc-compose",
                act,
                Some("4242137"),
                Some("haicore"),
                Some("researcher@haicore.example"),
                Some("server"),
            )
            .unwrap();
            assert!(!argv.iter().any(|a| a == "--yes" || a == "-y"), "{argv:?}");
            assert!(argv.contains(&"4242137".to_string()));
        }
        assert!(
            build_handoff_argv(
                "hpc-compose",
                HandOffAction::Watch,
                Some("12;evil"),
                None,
                None,
                None,
            )
            .is_err()
        );
        assert!(
            build_handoff_argv(
                "hpc-compose",
                HandOffAction::Restart,
                Some("4242137"),
                None,
                None,
                Some("--all"),
            )
            .is_err()
        );
        assert!(
            build_handoff_argv(
                "hpc-compose",
                HandOffAction::Watch,
                Some("4242137"),
                None,
                Some("-oProxyCommand=evil"),
                None,
            )
            .is_err()
        );
    }

    #[test]
    fn per_service_logs_shell_restart_rerun_and_remote_login_build_valid_cli_argv() {
        let logs = build_handoff_argv(
            "hpc-compose",
            HandOffAction::Logs,
            Some("4242155"),
            Some("haicore"),
            Some("researcher@haicore.example"),
            Some("trainer-head"),
        )
        .unwrap();
        assert_eq!(
            format_shell_display_command(&logs),
            "hpc-compose logs --service trainer-head --job-id 4242155 --profile haicore --remote=researcher@haicore.example"
        );

        // Local profile NEVER adds `--remote`.
        let local_prof = build_handoff_argv(
            "hpc-compose",
            HandOffAction::Logs,
            Some("4242155"),
            Some("local_gpu"),
            None,
            Some("trainer-head"),
        )
        .unwrap();
        assert_eq!(
            format_shell_display_command(&local_prof),
            "hpc-compose logs --service trainer-head --job-id 4242155 --profile local_gpu"
        );

        // Explicit empty remote with profile uses bare `--remote`.
        let bare_remote = build_handoff_argv(
            "hpc-compose",
            HandOffAction::Status,
            Some("4242155"),
            Some("haicore"),
            Some(""),
            None,
        )
        .unwrap();
        assert_eq!(
            format_shell_display_command(&bare_remote),
            "hpc-compose status --job-id 4242155 --profile haicore --remote"
        );

        // Restart puts `--` before positional service after all flags.
        let restart = build_handoff_argv(
            "hpc-compose",
            HandOffAction::Restart,
            Some("4242155"),
            Some("haicore"),
            Some("u@host"),
            Some("vllm"),
        )
        .unwrap();
        assert_eq!(
            restart,
            vec![
                "hpc-compose",
                "restart",
                "--job-id",
                "4242155",
                "--profile",
                "haicore",
                "--remote=u@host",
                "--",
                "vllm",
            ]
        );
        let restart_all = build_handoff_argv(
            "hpc-compose",
            HandOffAction::Restart,
            Some("4242155"),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            restart_all,
            vec!["hpc-compose", "restart", "--all", "--job-id", "4242155"]
        );

        // Rerun emits `--parent-job` (never `--job-id`), and omits `--relation rerun` without a job ID.
        let rerun = build_handoff_argv(
            "hpc-compose",
            HandOffAction::Rerun,
            Some("4242137"),
            Some("haicore"),
            Some("u@host"),
            None,
        )
        .unwrap();
        assert_eq!(
            rerun,
            vec![
                "hpc-compose",
                "up",
                "--parent-job",
                "4242137",
                "--relation",
                "rerun",
                "--profile",
                "haicore",
                "--remote=u@host",
            ]
        );
        let rerun_no_job = build_handoff_argv(
            "hpc-compose",
            HandOffAction::Rerun,
            None,
            None,
            Some("u@host"),
            None,
        )
        .unwrap();
        assert_eq!(rerun_no_job, vec!["hpc-compose", "up", "--remote=u@host"]);

        // RemoteLogin supports `--remote=<host>` even without a profile.
        let login_remote_only = build_handoff_argv(
            "hpc-compose",
            HandOffAction::RemoteLogin,
            None,
            None,
            Some("u@login.example"),
            None,
        )
        .unwrap();
        assert_eq!(
            login_remote_only,
            vec!["hpc-compose", "remote", "login", "--remote=u@login.example"]
        );

        let shell = build_handoff_argv(
            "hpc-compose",
            HandOffAction::Shell,
            Some("4242155"),
            None,
            None,
            Some("trainer-head"),
        )
        .unwrap();
        assert_eq!(
            format_shell_display_command(&shell),
            "hpc-compose shell --service trainer-head --job-id 4242155"
        );
        assert!(!HandOffAction::Shell.is_mutating());
        assert!(
            build_handoff_argv(
                "hpc-compose",
                HandOffAction::Shell,
                Some("1"),
                None,
                None,
                None,
            )
            .is_err()
        );
        assert!(
            build_handoff_argv(
                "hpc-compose",
                HandOffAction::Logs,
                None,
                None,
                None,
                Some("a;rm"),
            )
            .is_err()
        );
    }

    #[test]
    fn shell_display_quotes_empty_strings_and_terminal_commands_preserve_cwd_and_custom_paths() {
        assert_eq!(
            format_shell_display_command(&["cmd".to_string(), String::new(), "a b".to_string()]),
            "cmd '' 'a b'"
        );

        let tmp = tempfile::tempdir().unwrap();
        let dir_with_space = tmp.path().join("my project");
        std::fs::create_dir_all(&dir_with_space).unwrap();
        let argv = vec!["hpc-compose".to_string(), "watch".to_string()];

        // Missing project_root fails cleanly rather than launching in the wrong dir.
        let missing = tmp.path().join("does-not-exist");
        assert!(build_terminal_command("Terminal.app", Some(&missing), &argv).is_err());

        // Terminal.app and iTerm prepend `cd <quoted-dir> && ` to the AppleScript argv.
        for app in ["Terminal.app", "iTerm2"] {
            let cmd = build_terminal_command(app, Some(&dir_with_space), &argv).unwrap();
            assert_eq!(cmd.get_program(), "osascript");
            let args: Vec<String> = cmd
                .get_args()
                .map(|a| a.to_string_lossy().into_owned())
                .collect();
            let expected_display = format!(
                "cd {} && hpc-compose watch",
                quote_shell_arg(&dir_with_space.to_string_lossy())
            );
            assert_eq!(
                args.last().map(String::as_str),
                Some(expected_display.as_str())
            );
        }

        // Custom paths for kitty and wezterm use `choice` directly; wezterm gets `--cwd`.
        let kitty =
            build_terminal_command("/opt/custom/bin/kitty", Some(&dir_with_space), &argv).unwrap();
        assert_eq!(kitty.get_program(), "/opt/custom/bin/kitty");

        let wez = build_terminal_command("/opt/custom/bin/wezterm", Some(&dir_with_space), &argv)
            .unwrap();
        assert_eq!(wez.get_program(), "/opt/custom/bin/wezterm");
        let wez_args: Vec<String> = wez
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            wez_args,
            vec![
                "cli",
                "spawn",
                "--cwd",
                &dir_with_space.to_string_lossy(),
                "--",
                "hpc-compose",
                "watch",
            ]
        );

        // Empty `TERMINAL=""` is ignored; Linux terminal probe finds available binary in PATH.
        let fake_bin_dir = tmp.path().join("bin");
        std::fs::create_dir_all(&fake_bin_dir).unwrap();
        let fake_foot = fake_bin_dir.join("foot");
        std::fs::write(&fake_foot, "#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake_foot, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        assert_eq!(probe_linux_terminal(Some(fake_bin_dir.as_os_str())), "foot");
        let chosen = resolve_terminal_choice(Some(""), Some(""), Some(fake_bin_dir.as_os_str()));
        if cfg!(target_os = "macos") {
            assert_eq!(chosen, "Terminal.app");
        } else {
            assert_eq!(chosen, "foot");
        }
    }
}
