//! Safe argv-only terminal hand-off and clipboard helper (`open` / `copy`).
//!
//! Security invariants:
//! - Strictly validates Slurm and local job IDs, `profile`, and `service`.
//! - Never interpolates untrusted remote job names or headlines into shell strings.
//! - Never passes `--yes` on mutating verbs (`restart`, `cancel`, `rerun`, `down`).

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use clap::{Args, ValueEnum};
use serde::Deserialize;

use crate::fetch_guard::{
    build_fail_closed_ssh_opts, mapped_compose_file, run_hpc_compose_json_with_timeout,
};
use crate::sanitize::{validate_job_id, validate_remote_host, validate_safe_ident};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HandOffAction {
    /// Open the interactive `hpc-compose watch` TUI for a job.
    Watch,
    /// Open `hpc-compose debug` failure diagnostics for a job.
    Debug,
    /// Tail `hpc-compose logs` for a job or single service.
    Logs,
    /// Print `hpc-compose status` for a job.
    Status,
    /// Open an interactive sibling step next to a running service (needs `--service`).
    Shell,
    /// Open an interactive `hpc-compose remote login` SSH session (2FA).
    RemoteLogin,
    /// Request `hpc-compose restart` for a service or whole job.
    Restart,
    /// Graceful stop of a running job through its supervisor.
    CancelGraceful,
    /// Withdraws a job that is still queued (`hpc-compose cancel` without
    /// `--graceful`: no supervisor runs yet to stop it gracefully).
    CancelQueued,
    /// Resubmit a finished application job with its original Compose stack.
    Rerun,
    /// Gracefully tear down a running job via `hpc-compose down --graceful`.
    Down,
}

impl HandOffAction {
    #[must_use]
    pub const fn is_mutating(self) -> bool {
        matches!(
            self,
            Self::Restart | Self::CancelGraceful | Self::CancelQueued | Self::Rerun | Self::Down
        )
    }

    /// The `--action` spelling (`cancel-graceful`), as listed in a job
    /// card's `actions`.
    #[must_use]
    pub fn name(self) -> String {
        self.to_possible_value()
            .map(|v| v.get_name().to_string())
            .unwrap_or_default()
    }
}

/// Common selection for terminal and clipboard actions.
#[derive(Args)]
pub struct HandOffTarget {
    /// Read-only or mutating hpc-compose action to open or copy
    #[arg(long, value_enum)]
    action: HandOffAction,
    /// Tracked Slurm or local job ID to act on
    #[arg(long)]
    job: Option<String>,
    /// Cluster settings profile (`--profile`) for the target job or login
    #[arg(long)]
    profile: Option<String>,
    /// SSH login destination (`--remote=<host>`) for remote jobs or login
    #[arg(long)]
    remote: Option<String>,
    /// Service name within the job (used with `logs`, `shell`, or `restart`)
    #[arg(long)]
    service: Option<String>,
    /// Local project directory to `cd` into before running the command
    #[arg(long)]
    pub project_root: Option<PathBuf>,
    /// Local primary Compose file for the selected job. Required for rerun.
    #[arg(long)]
    compose_file: Option<PathBuf>,
}

/// Only read the inputs needed for a new application submission. Never
/// persist status or try to execute a recorded command or script.
#[derive(Deserialize)]
struct SubmissionInputs {
    schema_version: u32,
    job_id: String,
    kind: String,
    backend: String,
    submit_dir: PathBuf,
    compose_file: PathBuf,
    #[serde(default)]
    overlay_files: Vec<PathBuf>,
    cluster_profile: Option<String>,
}

impl HandOffTarget {
    #[must_use]
    pub fn action(&self) -> HandOffAction {
        self.action
    }

    #[must_use]
    pub fn job(&self) -> Option<&str> {
        self.job.as_deref()
    }

    #[must_use]
    pub fn profile(&self) -> Option<&str> {
        self.profile.as_deref()
    }

    #[must_use]
    pub fn remote(&self) -> Option<&str> {
        self.remote.as_deref()
    }

    /// What may make the command reach another destination than the one the
    /// card shows: a profile looked up without the project directory, or a
    /// project directory missing on this machine.
    #[must_use]
    pub fn target_warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        match self.project_root.as_deref() {
            None => {
                if let Some(profile) = self.profile.as_deref() {
                    warnings.push(format!(
                        "no --project-root: profile '{profile}' is looked up in the settings of the directory the command runs in, which may not define it"
                    ));
                }
            }
            Some(root) if !root.as_os_str().is_empty() && !root.is_dir() => {
                warnings.push(format!(
                    "project root {} is not a directory on this machine: the command cannot read the project's settings there",
                    root.display()
                ));
            }
            Some(_) => {}
        }
        warnings
    }

    /// Structured preview of the resolved command (`open --dry-run --json`):
    /// the target it acts on and the input files in the order they are
    /// passed (primary Compose file first, then overrides).
    pub fn preview(&self, argv: &[String], command: &str) -> serde_json::Value {
        let compose_files: Vec<&str> = argv
            .windows(2)
            .filter(|pair| pair[0] == "-f")
            .map(|pair| pair[1].as_str())
            .collect();
        serde_json::json!({
            "command": command,
            "argv": argv,
            "action": self.action.name(),
            "mutating": self.action.is_mutating(),
            "job_id": self.job,
            "profile": self.profile,
            "remote": self.remote,
            "service": self.service,
            "project_root": self.project_root.as_deref().map(|p| p.display().to_string()),
            "compose_files": compose_files,
            "warnings": self.target_warnings(),
        })
    }

    pub fn argv(&self, bin: &str, state_dir: &Path) -> Result<Vec<String>> {
        let job = self.job.as_deref();
        let profile = self.profile.as_deref();
        let remote = self.remote.as_deref();
        if self.action != HandOffAction::Rerun {
            ensure!(
                self.compose_file.is_none(),
                "--compose-file is only supported for rerun"
            );
            return build_handoff_argv(
                bin,
                self.action,
                job,
                profile,
                remote,
                self.service.as_deref(),
            );
        }

        ensure!(self.service.is_none(), "rerun is for a whole application");
        let id = job.context("rerun requires --job")?;
        let root = self
            .project_root
            .as_deref()
            .context("rerun requires --project-root")?;
        let file = self
            .compose_file
            .as_deref()
            .context("rerun requires the selected job's --compose-file")?;
        let canonical_root = root
            .canonicalize()
            .context("cannot resolve the rerun project")?;
        let check_file = |path: &Path| -> Result<PathBuf> {
            ensure!(
                path.is_absolute() && path.is_file(),
                "rerun requires a local file inside the selected project: {}",
                path.display()
            );
            let canonical = path.canonicalize()?;
            ensure!(
                canonical.starts_with(&canonical_root),
                "rerun requires a local file inside the selected project: {}",
                path.display()
            );
            Ok(canonical)
        };
        let canonical_file = check_file(file)?;
        let mut status =
            build_handoff_argv(bin, HandOffAction::Status, job, profile, remote, None)?;
        status.extend([
            "-f".into(),
            file.to_str().context("invalid Compose path")?.into(),
            "--format".into(),
            "json".into(),
        ]);
        let ssh_opts = remote.map(|_| {
            build_fail_closed_ssh_opts(std::env::var("HPC_COMPOSE_REMOTE_SSH_OPTS").ok().as_deref())
        });
        let mut snapshot = run_hpc_compose_json_with_timeout(
            bin,
            root,
            &status[1..],
            ssh_opts.as_deref(),
            state_dir,
            Duration::from_secs(8),
        )
        .context("could not verify the selected rerun target")?;
        let record: SubmissionInputs = serde_json::from_value(
            snapshot
                .get_mut("record")
                .context("missing submission record")?
                .take(),
        )
        .context("rerun needs a tracked application submission")?;
        ensure!(
            record.schema_version == 3 && record.job_id == id && record.kind == "main",
            "rerun needs a current application record for the selected job"
        );
        ensure!(
            record.cluster_profile.as_deref() == profile,
            "rerun profile differs from the original submission"
        );
        let mut argv = vec![bin.to_owned(), "up".into()];
        match record.backend.as_str() {
            "slurm" if !id.starts_with("local-") => {}
            "local" if id.starts_with("local-") && remote.is_none() => argv.push("--local".into()),
            _ => bail!("cannot map the original submission backend for rerun"),
        }
        let mapping_root = if root.is_absolute()
            && !root.components().any(|c| {
                matches!(
                    c,
                    std::path::Component::CurDir | std::path::Component::ParentDir
                )
            }) {
            root
        } else {
            canonical_root.as_path()
        };
        for (i, source) in std::iter::once(&record.compose_file)
            .chain(&record.overlay_files)
            .enumerate()
        {
            let path =
                mapped_compose_file(source, &record.submit_dir, mapping_root, remote.is_some())
                    .context("cannot map the original Compose stack into the selected project")?;
            let canonical_mapped = check_file(Path::new(&path))?;
            ensure!(
                i != 0 || canonical_mapped == canonical_file,
                "the selected job's primary Compose file has changed"
            );
            argv.extend(["-f".into(), path]);
        }
        argv.extend([
            "--parent-job".into(),
            id.to_owned(),
            "--relation".into(),
            "rerun".into(),
        ]);
        append_target(&mut argv, profile, remote);
        Ok(argv)
    }
}

fn append_target(argv: &mut Vec<String>, profile: Option<&str>, remote: Option<&str>) {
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
            append_target(&mut argv, profile, remote);
            ensure!(
                !argv.iter().any(|a| a == "--yes" || a == "-y"),
                "refusing to emit confirmation flag in hand-off command"
            );
            return Ok(argv);
        }
        // The full-screen view: without `--watch-mode tui`, `watch --remote`
        // falls back to line output, unlike the same job watched locally.
        HandOffAction::Watch => {
            argv.extend([
                "watch".to_string(),
                "--watch-mode".to_string(),
                "tui".to_string(),
            ]);
        }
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
        HandOffAction::CancelQueued => argv.push("cancel".to_string()),
        HandOffAction::Rerun => bail!("rerun requires a verified Compose stack"),
        HandOffAction::Down => {
            argv.push("down".to_string());
            argv.push("--graceful".to_string());
        }
    }

    if let Some(jid) = job_id {
        argv.push("--job-id".to_string());
        argv.push(jid.to_string());
    }
    append_target(&mut argv, profile, remote);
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

/// Copies the formatted CLI command to the system clipboard. Returns the
/// clipboard program used, or an error naming the ones tried when none
/// accepted the text (the caller still prints it).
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
    bail!("no clipboard program accepted the command (tried pbcopy, wl-copy, xclip)")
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
    fn suggested_fix_runs_in_the_project_against_the_card_target_once() {
        assert_eq!(
            resolved_fix_command(
                "hpc-compose debug --job-id 501",
                "/work/my train",
                Some("gpu"),
                Some("u@login.example"),
            )
            .as_deref(),
            Some(
                "cd '/work/my train' && hpc-compose debug --job-id 501 --profile gpu --remote=u@login.example"
            )
        );
        // Remote-supplied target overrides are rejected rather than preserved.
        for hijacked in [
            "hpc-compose logs --job-id 501 --remote=u@other.example",
            "hpc-compose logs --job-id 501 --remote u@other.example",
            "hpc-compose logs --job-id 501 --remote",
            "hpc-compose logs --job-id 501 --profile evil",
            "hpc-compose logs --job-id 501 --profile=evil",
        ] {
            assert_eq!(
                resolved_fix_command(hijacked, "", Some("gpu"), Some("u@login.example")),
                None,
                "{hijacked}"
            );
        }
        assert_eq!(resolved_fix_command("rm -rf /", "/work", None, None), None);
    }

    #[test]
    fn mutating_handoff_commands_never_include_yes_and_validate_inputs() {
        for act in [
            HandOffAction::Restart,
            HandOffAction::CancelGraceful,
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

        // A lineage ID alone is insufficient to select the original workload.
        assert!(HandOffAction::Rerun.is_mutating());
        for id in [Some("4242137"), None] {
            assert!(
                build_handoff_argv(
                    "hpc-compose",
                    HandOffAction::Rerun,
                    id,
                    Some("haicore"),
                    Some("u@host"),
                    None,
                )
                .is_err()
            );
        }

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
