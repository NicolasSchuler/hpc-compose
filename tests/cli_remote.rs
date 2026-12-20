//! Integration coverage for the `up --remote` / remote follow-up delegation
//! path, exercised with injected fake `ssh`/`rsync` binaries (resolved through
//! the settings `binaries` block, exactly like every other tool override). These
//! assert on the recorded argv logs: that rsync mirrors the project to the login
//! node, that ssh carries the ControlMaster multiplexing opts on mkdir/probe,
//! that follow-ups forward the right delegated command line, and that a failing
//! ssh surfaces an actionable error instead of a silent success.

use hpc_compose::job::diagnosis::remote_comparison_yaml;
use std::fs;

use crate::support::*;

/// Minimal compose spec; the remote path never parses services beyond volume
/// checks, so a single trivial service is enough.
fn write_remote_compose(tmpdir: &std::path::Path) -> std::path::PathBuf {
    write_compose(
        tmpdir,
        "compose.yaml",
        &format!(
            "slurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: /bin/true\n",
            tmpdir.join("cache").display(),
            tmpdir.join("local.sqsh").display(),
        ),
    )
}

/// Writes `.hpc-compose/settings.toml` pointing ssh/rsync at the injected fakes.
fn write_remote_settings(tmpdir: &std::path::Path, ssh: &std::path::Path, rsync: &std::path::Path) {
    let dir = tmpdir.join(".hpc-compose");
    fs::create_dir_all(&dir).expect("settings dir");
    fs::write(
        dir.join("settings.toml"),
        format!(
            "version = 1\n\n[defaults.binaries]\nssh = \"{}\"\nrsync = \"{}\"\n",
            ssh.display(),
            rsync.display(),
        ),
    )
    .expect("write settings");
}

#[test]
fn up_remote_stages_project_over_ssh_and_rsync() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = write_remote_compose(root);

    let ssh_log = root.join("ssh.log");
    let rsync_log = root.join("rsync.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &rsync_log);
    write_remote_settings(root, &ssh, &rsync);

    // Canned responses for each connection the staging flow makes.
    write_ssh_rule(&rules, "10-mkdir", "mkdir -p", 0, "");
    // Probe: report a usable, newer-than-client hpc-compose so no install runs.
    write_ssh_rule(
        &rules,
        "20-probe",
        "--version",
        0,
        "hpc-compose\thpc-compose 999.0.0\n",
    );
    // Delegated `up` returns a Slurm submission line so the flow completes.
    write_ssh_rule(&rules, "30-up", "up -f", 0, "Submitted batch job 12345\n");

    let output = run_cli_with_env(
        root,
        &[
            "up",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&output);

    let ssh_recorded = fs::read_to_string(&ssh_log).expect("ssh log");
    // mkdir on the stage dir and the version probe both ran over ssh...
    assert!(
        ssh_recorded.contains("mkdir -p"),
        "ssh should create the remote stage dir; log:\n{ssh_recorded}"
    );
    assert!(
        ssh_recorded.contains("--version"),
        "ssh should probe the remote hpc-compose; log:\n{ssh_recorded}"
    );
    // ...carrying the ControlMaster multiplexing opts (one OTP per session).
    assert!(
        ssh_recorded.contains("ControlMaster=auto"),
        "ssh must carry ControlMaster opts; log:\n{ssh_recorded}"
    );
    assert!(
        ssh_recorded.contains("ControlPath=~/.ssh/cm-%r@%h:%p"),
        "ssh must carry the ControlPath spelling; log:\n{ssh_recorded}"
    );
    assert!(
        ssh_recorded
            .lines()
            .all(|line| line.contains(" -- fakehost ") || line.ends_with(" -- fakehost")),
        "every ssh invocation must terminate option parsing before the destination; log:\n{ssh_recorded}"
    );

    let rsync_recorded = fs::read_to_string(&rsync_log).expect("rsync log");
    // rsync mirrors the local project into the host's stage dir with --delete...
    assert!(
        rsync_recorded.contains("--delete"),
        "rsync should mirror with --delete; log:\n{rsync_recorded}"
    );
    assert!(
        rsync_recorded.contains(&format!(" -- {}/", root.display())),
        "rsync must terminate option parsing before local and remote operands; log:\n{rsync_recorded}"
    );
    assert!(
        rsync_recorded.contains(&format!("{}/", root.display())),
        "rsync source should be the local project; log:\n{rsync_recorded}"
    );
    assert!(
        rsync_recorded.contains("fakehost:.hpc-compose-remote/"),
        "rsync destination should be the host stage dir; log:\n{rsync_recorded}"
    );
    // ...transporting over the injected fake ssh via rsync -e.
    assert!(
        rsync_recorded.contains(ssh.to_str().expect("ssh path")),
        "rsync -e should use the resolved ssh binary; log:\n{rsync_recorded}"
    );
}

#[test]
fn up_remote_dry_run_is_static_and_does_not_ssh_or_rsync() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = write_remote_compose(root);

    let ssh_log = root.join("ssh.log");
    let rsync_log = root.join("rsync.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &rsync_log);
    write_remote_settings(root, &ssh, &rsync);

    let output = run_cli_with_env(
        root,
        &[
            "--offline",
            "up",
            "--remote=fakehost",
            "--dry-run",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&output);
    assert!(stdout_text(&output).contains("Dry run: script rendered, sbatch submission skipped"));
    assert!(
        !ssh_log.exists(),
        "remote dry-run must not open ssh; log:\n{}",
        fs::read_to_string(&ssh_log).unwrap_or_default()
    );
    assert!(
        !rsync_log.exists(),
        "remote dry-run must not run rsync; log:\n{}",
        fs::read_to_string(&rsync_log).unwrap_or_default()
    );
}

#[test]
fn up_remote_rejects_option_like_configured_user_before_ssh() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = write_remote_compose(root);

    let ssh_log = root.join("ssh.log");
    let rsync_log = root.join("rsync.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &rsync_log);
    write_remote_settings(root, &ssh, &rsync);

    let output = run_cli_with_env(
        root,
        &[
            "up",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[
            ("HOME", root.to_str().expect("home")),
            ("HPC_COMPOSE_REMOTE_USER", "-oProxyCommand=touch"),
        ],
    );
    assert_failure(&output);
    assert!(
        stderr_text(&output).contains("invalid SSH destination"),
        "invalid configured user should be diagnosed: {}",
        stderr_text(&output)
    );
    assert!(
        !ssh_log.exists(),
        "invalid user must be rejected before ssh"
    );
    assert!(
        !rsync_log.exists(),
        "invalid user must be rejected before rsync"
    );
}

#[test]
fn remote_followup_forwards_status_command() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = write_remote_compose(root);

    let ssh_log = root.join("ssh.log");
    let rsync_log = root.join("rsync.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &rsync_log);
    write_remote_settings(root, &ssh, &rsync);

    // The follow-up only probes, then delegates the rewritten command. The
    // default (no-match) response is a permissive exit 0, so the status
    // delegation itself needs no rule.
    write_ssh_rule(
        &rules,
        "20-probe",
        "--version",
        0,
        "hpc-compose\thpc-compose 999.0.0\n",
    );

    let output = run_cli_with_env(
        root,
        &[
            "status",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "424242",
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&output);

    let ssh_recorded = fs::read_to_string(&ssh_log).expect("ssh log");
    // The delegated command line cd's into the stage dir and forwards `status`
    // with the stage-relative compose path and the verbatim --job-id.
    assert!(
        ssh_recorded.contains("cd -- '.hpc-compose-remote/"),
        "follow-up should cd into the staged checkout; log:\n{ssh_recorded}"
    );
    assert!(
        ssh_recorded.contains("'status'"),
        "follow-up should forward the status subcommand; log:\n{ssh_recorded}"
    );
    assert!(
        ssh_recorded.contains("'--job-id' '424242'"),
        "follow-up should forward --job-id verbatim; log:\n{ssh_recorded}"
    );
    // The --remote flag itself is dropped before delegation.
    assert!(
        !ssh_recorded.contains("--remote"),
        "follow-up must not forward --remote; log:\n{ssh_recorded}"
    );
}

#[test]
fn remote_followup_forwards_pull_command() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = write_remote_compose(root);

    let ssh_log = root.join("ssh.log");
    let rsync_log = root.join("rsync.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &rsync_log);
    write_remote_settings(root, &ssh, &rsync);

    write_ssh_rule(
        &rules,
        "20-probe",
        "--version",
        0,
        "hpc-compose\thpc-compose 999.0.0\n",
    );

    let output = run_cli_with_env(
        root,
        &[
            "pull",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "777",
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&output);

    let ssh_recorded = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(
        ssh_recorded.contains("'pull'"),
        "follow-up should forward the pull subcommand; log:\n{ssh_recorded}"
    );
    assert!(
        ssh_recorded.contains("'--job-id' '777'"),
        "follow-up should forward --job-id verbatim; log:\n{ssh_recorded}"
    );
}

/// Shared setup for follow-up tests: fake ssh/rsync wired through settings and
/// a probe rule reporting a usable remote binary.
fn followup_fixture(root: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let compose = write_remote_compose(root);
    let ssh_log = root.join("ssh.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &root.join("rsync.log"));
    write_remote_settings(root, &ssh, &rsync);
    write_ssh_rule(
        &rules,
        "20-probe",
        "--version",
        0,
        "hpc-compose\thpc-compose 999.0.0\n",
    );
    (compose, ssh_log)
}

#[test]
fn remote_cancel_and_down_confirm_locally_before_any_ssh() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let (compose, ssh_log) = followup_fixture(root);
    let home = [("HOME", root.to_str().expect("home"))];

    // Without a terminal and without --yes, the laptop-side confirmation
    // refuses before opening any SSH connection.
    for command in ["cancel", "down"] {
        let output = run_cli_with_env(
            root,
            &[
                command,
                "--remote=fakehost",
                "-f",
                compose.to_str().expect("path"),
                "--job-id",
                "42",
            ],
            &home,
        );
        assert_eq!(output.status.code(), Some(2), "{command}");
        assert!(
            stderr_text(&output).contains("--yes"),
            "{command}: {}",
            stderr_text(&output)
        );
        assert!(
            !ssh_log.exists(),
            "{command} must not ssh before confirming"
        );
    }

    // Confirmed with -y: the delegated command carries the confirmation, so
    // the login node never prompts over a terminal-less SSH session.
    let output = run_cli_with_env(
        root,
        &[
            "cancel",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "42",
            "-y",
        ],
        &home,
    );
    assert_success(&output);
    let ssh_recorded = fs::read_to_string(&ssh_log).expect("ssh log");
    let delegated = ssh_recorded
        .lines()
        .find(|line| line.contains("'cancel'"))
        .expect("delegated cancel");
    assert!(delegated.contains("'--job-id' '42'"), "{delegated}");
    assert!(delegated.contains("'-y'"), "{delegated}");
    assert!(!delegated.contains("--remote"), "{delegated}");
    assert!(
        !delegated.contains("'--yes'"),
        "no duplicate confirmation: {delegated}"
    );
}

#[test]
fn remote_watch_streams_in_line_mode_and_debug_is_delegated() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let (compose, ssh_log) = followup_fixture(root);
    let home = [("HOME", root.to_str().expect("home"))];
    let compose = compose.to_str().expect("path");

    // The alternate-screen TUI cannot be relayed over SSH.
    let tui = run_cli_with_env(
        root,
        &[
            "watch",
            "--remote=fakehost",
            "-f",
            compose,
            "--watch-mode",
            "tui",
        ],
        &home,
    );
    assert_eq!(tui.status.code(), Some(2));
    assert!(
        stderr_text(&tui).contains("--watch-mode tui"),
        "{}",
        stderr_text(&tui)
    );
    assert!(!ssh_log.exists(), "rejected watch must not ssh");

    let watch = run_cli_with_env(root, &["watch", "--remote=fakehost", "-f", compose], &home);
    assert_success(&watch);
    let debug = run_cli_with_env(
        root,
        &["debug", "--remote=fakehost", "-f", compose, "--lines", "20"],
        &home,
    );
    assert_success(&debug);

    let ssh_recorded = fs::read_to_string(&ssh_log).expect("ssh log");
    let watch_line = ssh_recorded
        .lines()
        .find(|line| line.contains("'watch'"))
        .expect("delegated watch");
    assert!(watch_line.contains("'--watch-mode' 'line'"), "{watch_line}");
    let debug_line = ssh_recorded
        .lines()
        .find(|line| line.contains("'debug'"))
        .expect("delegated debug");
    assert!(debug_line.contains("'--lines' '20'"), "{debug_line}");
    assert!(
        watch_line.contains("'--hint-remote' 'fakehost'"),
        "line-mode remote watch forwards laptop hint context:\n{watch_line}"
    );
    assert!(
        !watch_line.contains("'--remote") && !debug_line.contains("--remote"),
        "{ssh_recorded}"
    );

    // `stats --remote --receipt` forwards cleanly as plain stdout text, while
    // file-writing `--receipt-svg` still conflicts with `--remote`.
    fs::write(&ssh_log, "").expect("clear ssh log");
    let remote_receipt = run_cli_with_env(
        root,
        &[
            "stats",
            "--remote=fakehost",
            "-f",
            compose,
            "--job-id",
            "42",
            "--receipt",
            "--receipt-layout",
            "summary",
            "--co2-g-per-kwh",
            "380",
        ],
        &home,
    );
    assert_success(&remote_receipt);
    let receipt_ssh = fs::read_to_string(&ssh_log).expect("receipt ssh log");
    let stats_line = receipt_ssh
        .lines()
        .find(|line| line.contains("'stats'"))
        .expect("delegated stats --receipt");
    assert!(
        stats_line.contains("'--receipt'")
            && stats_line.contains("'--receipt-layout' 'summary'")
            && stats_line.contains("'--co2-g-per-kwh' '380'"),
        "{stats_line}"
    );
    assert!(!stats_line.contains("--remote"), "{stats_line}");

    // When an interactive terminal is present (or HPC_COMPOSE_FORCE_WATCH_UI=1),
    // `watch --remote --watch-mode tui` uses `ssh -t` and forwards laptop-local
    // hint context, glyph mode, and NO_COLOR (`--color never`).
    let overlay = root.join("overlay.yaml");
    fs::write(
        &overlay,
        "services:\n  app:\n    environment:\n      FOO: bar\n",
    )
    .expect("overlay");
    fs::write(&ssh_log, "").expect("clear ssh log");
    let pty_tui = std::process::Command::new(env!("CARGO_BIN_EXE_hpc-compose"))
        .current_dir(root)
        .envs(home)
        .env("HPC_COMPOSE_FORCE_WATCH_UI", "1")
        .env("NO_COLOR", "1")
        .args([
            "watch",
            "--remote=fakehost",
            "-f",
            compose,
            "-f",
            overlay.to_str().expect("overlay"),
            "--watch-mode",
            "tui",
        ])
        .output()
        .expect("run remote watch tui");
    assert_success(&pty_tui);
    let pty_recorded = fs::read_to_string(&ssh_log).expect("pty ssh log");
    let pty_line = pty_recorded
        .lines()
        .find(|line| line.contains("'watch'"))
        .expect("delegated remote watch tui");
    assert!(
        pty_line.contains(" -t ") || pty_line.starts_with("-t "),
        "{pty_line}"
    );
    assert!(pty_line.contains("RemoteCommand=none"), "{pty_line}");
    assert!(pty_line.contains("'--watch-mode' 'tui'"), "{pty_line}");
    assert!(
        pty_line.contains("'--hint-remote' 'fakehost'"),
        "{pty_line}"
    );
    assert!(pty_line.contains("'--hint-file'"), "{pty_line}");
    assert!(pty_line.contains("overlay.yaml"), "{pty_line}");
    assert!(pty_line.contains("'--glyphs'"), "{pty_line}");
    assert!(pty_line.contains("--color never"), "{pty_line}");
}

#[test]
fn up_remote_surfaces_ssh_failure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = write_remote_compose(root);

    let ssh_log = root.join("ssh.log");
    let rsync_log = root.join("rsync.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &rsync_log);
    write_remote_settings(root, &ssh, &rsync);

    // The very first connection (mkdir on the stage dir) fails: the command must
    // stop with an actionable error, not silently continue to rsync/dispatch.
    write_ssh_rule(
        &rules,
        "10-mkdir",
        "mkdir -p",
        17,
        "ssh: could not resolve host\n",
    );

    let output = run_cli_with_env(
        root,
        &[
            "up",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("failed to create remote stage dir"),
        "ssh failure should surface an actionable error; stderr:\n{stderr}"
    );
    // rsync must not have run after the ssh mkdir failed (no silent success).
    assert!(
        !rsync_log.exists(),
        "rsync should not run once the ssh staging step failed"
    );
}

/// Fake rsync whose `--dry-run` preview reports a login-node file that the live
/// `--delete` sync would remove.
fn write_fake_rsync_reporting_deletion(
    tmpdir: &std::path::Path,
    log_path: &std::path::Path,
) -> std::path::PathBuf {
    let path = tmpdir.join("rsync-deleting");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
printf '%s\n' "$*" >> '{log}'
for arg in "$@"; do
  if [ "$arg" = "--dry-run" ]; then
    printf '*deleting   results/12345/metrics.json\n'
    printf '<f+++++++++ compose.yaml\n'
    exit 0
  fi
done
exit 0
"#,
            log = log_path.display(),
        ),
    );
    path
}

fn write_remote_ssh_rules(rules: &std::path::Path) {
    write_ssh_rule(rules, "10-mkdir", "mkdir -p", 0, "");
    write_ssh_rule(
        rules,
        "20-probe",
        "--version",
        0,
        "hpc-compose\thpc-compose 999.0.0\n",
    );
    write_ssh_rule(rules, "30-up", "up -f", 0, "Submitted batch job 12345\n");
}

#[test]
fn up_remote_requires_confirmation_before_rsync_deletes_login_node_files() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = write_remote_compose(root);
    let ssh_log = root.join("ssh.log");
    let rsync_log = root.join("rsync.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync_reporting_deletion(root, &rsync_log);
    write_remote_settings(root, &ssh, &rsync);
    write_remote_ssh_rules(&rules);

    let output = run_cli_with_env(
        root,
        &[
            "up",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_eq!(
        output.status.code(),
        Some(2),
        "non-interactive deletion without --yes is a usage error; stderr:\n{}",
        stderr_text(&output)
    );
    let stderr = stderr_text(&output);
    assert!(stderr.contains("results/12345/metrics.json"), "{stderr}");
    let rsync_calls = fs::read_to_string(&rsync_log).expect("rsync log");
    assert_eq!(
        rsync_calls.lines().count(),
        1,
        "only the dry-run preview may run; log:\n{rsync_calls}"
    );
    assert!(rsync_calls.contains("--dry-run --itemize-changes"));
    assert!(
        !fs::read_to_string(&ssh_log)
            .unwrap_or_default()
            .contains("up -f"),
        "nothing may be delegated after the sync was refused"
    );

    let confirmed = run_cli_with_env(
        root,
        &[
            "up",
            "--remote=fakehost",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&confirmed);
    let rsync_calls = fs::read_to_string(&rsync_log).expect("rsync log");
    let live_sync = rsync_calls.lines().last().expect("live sync");
    assert!(
        live_sync.contains("--delete") && !live_sync.contains("--dry-run"),
        "--yes must run the live sync after the preview; log:\n{rsync_calls}"
    );
}

#[test]
fn remote_followup_forwards_artifacts_and_pairwise_and_matrix_diff() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let (compose, ssh_log) = followup_fixture(root);

    let artifacts_out = run_cli_with_env(
        root,
        &[
            "artifacts",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
            "--tarball",
            "--job-id",
            "888",
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&artifacts_out);
    let recorded = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(
        recorded.contains("'artifacts'") && recorded.contains("'--tarball'"),
        "artifacts --remote must forward subcommand and flags; log:\n{recorded}"
    );

    let diff_out = run_cli_with_env(
        root,
        &[
            "diff",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
            "--jobs",
            "101,102",
            "--format",
            "csv",
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&diff_out);
    let recorded = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(
        recorded.contains("'diff'") && recorded.contains("'--jobs' '101,102'"),
        "diff --remote --jobs must forward cleanly; log:\n{recorded}"
    );
}

#[test]
fn remote_diff_against_spec_compares_laptop_edits_without_rsync() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = root.join("compose.yaml");
    // Local laptop spec edited to time: 00:30:00 (remote snapshot had 00:10:00).
    fs::write(
        &compose,
        "slurm:\n  cache_dir: /shared/cache\n  time: 00:30:00\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
    )
    .expect("compose");

    let ssh_log = root.join("ssh.log");
    let rsync_log = root.join("rsync.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &rsync_log);
    write_remote_settings(root, &ssh, &rsync);
    write_ssh_rule(
        &rules,
        "20-probe",
        "--version",
        0,
        "hpc-compose\thpc-compose 999.0.0\n",
    );

    let status_payload = serde_json::json!({
        "schema_version": 1,
        "record": {
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "555",
            "submitted_at": 1_765_000_000u64,
            "compose_file": "/remote/stage/compose.yaml",
            "submit_dir": "/remote/stage",
            "script_path": "/remote/stage/hpc-compose.sbatch",
            "cache_dir": "/shared/cache",
            "batch_log": "/remote/stage/slurm-555.out",
            "batch_log_managed": false,
            "service_logs": {},
            "comparison_yaml": remote_comparison_yaml("name: compose\nslurm:\n  cache_dir: /shared/cache\n  time: 00:10:00\nservices:\n  app:\n    image: alpine:3.20\n    command:\n    - echo\n    - ok\n").unwrap()
        }
    });
    write_ssh_rule(
        &rules,
        "30-status",
        "'status'",
        0,
        &format!(
            "{}\n",
            serde_json::to_string(&status_payload).expect("json")
        ),
    );

    let output = run_cli_with_env(
        root,
        &[
            "diff",
            "--remote=fakehost",
            "--against-spec",
            "--job-id",
            "555",
            "--fail-on-change",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_failure(&output);
    let json: serde_json::Value =
        serde_json::from_str(&stdout_text(&output)).expect("diff spec json");
    assert_eq!(json["job_id"], "555");
    assert!(
        json["resource_changes"]
            .as_array()
            .expect("resource_changes")
            .iter()
            .any(|c| c["path"] == "slurm.time"
                && c["left"] == "00:10:00"
                && c["right"] == "00:30:00"),
        "expected laptop-side diff to catch local time change: {json}"
    );
    assert!(
        !rsync_log.exists(),
        "diff --remote --against-spec must NEVER rsync or clobber the remote stage"
    );

    assert!(
        fs::read_to_string(&ssh_log)
            .unwrap()
            .contains("'--for-spec-diff'")
    );

    // Explicit failure when the remote record has no config snapshot.
    let no_snap_payload = serde_json::json!({
        "schema_version": 1,
        "record": {
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "556",
            "submitted_at": 1_765_000_000u64,
            "compose_file": "/remote/stage/compose.yaml",
            "submit_dir": "/remote/stage",
            "script_path": "/remote/stage/hpc-compose.sbatch",
            "cache_dir": "/shared/cache",
            "batch_log": "/remote/stage/slurm-556.out",
            "batch_log_managed": false,
            "service_logs": {},
            "comparison_yaml": null
        }
    });
    write_ssh_rule(
        &rules,
        "30-status",
        "'status'",
        0,
        &format!(
            "{}\n",
            serde_json::to_string(&no_snap_payload).expect("json")
        ),
    );
    let missing_snap = run_cli_with_env(
        root,
        &[
            "diff",
            "--remote=fakehost",
            "--against-spec",
            "--job-id",
            "556",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_failure(&missing_snap);
    assert!(stderr_text(&missing_snap).contains("has no config snapshot"));
}

#[test]
fn remote_diff_against_spec_normalizes_implicit_cache_dir_and_catches_explicit_removal() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = root.join("compose.yaml");
    // Omit slurm.cache_dir so laptop resolves to <HOME>/.cache/hpc-compose.
    fs::write(
        &compose,
        "name: compose\nslurm:\n  time: 00:10:00\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
    )
    .expect("compose");

    let ssh_log = root.join("ssh.log");
    let rsync_log = root.join("rsync.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &rsync_log);
    write_remote_settings(root, &ssh, &rsync);
    write_ssh_rule(
        &rules,
        "20-probe",
        "--version",
        0,
        "hpc-compose\thpc-compose 999.0.0\n",
    );

    // Generate a realistic snapshot matching `hpc-compose config` and rewrite its
    // cache_dir to a cluster-side default `/home/clusteruser/.cache/hpc-compose`.
    let cfg_out = run_cli_with_env(
        root,
        &["config", "-f", compose.to_str().expect("path")],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&cfg_out);
    let local_cache_dir = root.join(".cache/hpc-compose");
    let local_snapshot = stdout_text(&cfg_out);
    let remote_default_snapshot = local_snapshot.replace(
        &local_cache_dir.display().to_string(),
        "/home/clusteruser/.cache/hpc-compose",
    );
    let remote_explicit_snapshot =
        local_snapshot.replace(&local_cache_dir.display().to_string(), "/shared/cache");

    // Remote snapshot used cluster default /home/clusteruser/.cache/hpc-compose.
    let status_payload = serde_json::json!({
        "schema_version": 1,
        "record": {
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "558",
            "submitted_at": 1_765_000_000u64,
            "compose_file": "/remote/stage/compose.yaml",
            "submit_dir": "/remote/stage",
            "script_path": "/remote/stage/hpc-compose.sbatch",
            "cache_dir": "/home/clusteruser/.cache/hpc-compose",
            "batch_log": "/remote/stage/slurm-558.out",
            "batch_log_managed": false,
            "service_logs": {},
            "comparison_yaml": remote_comparison_yaml(&remote_default_snapshot).unwrap()
        }
    });
    write_ssh_rule(
        &rules,
        "30-status",
        "'status'",
        0,
        &format!(
            "{}\n",
            serde_json::to_string(&status_payload).expect("json")
        ),
    );

    let unchanged = run_cli_with_env(
        root,
        &[
            "diff",
            "--remote=fakehost",
            "--against-spec",
            "--job-id",
            "558",
            "--fail-on-change",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&unchanged);
    let json: serde_json::Value =
        serde_json::from_str(&stdout_text(&unchanged)).expect("diff spec json");
    assert!(
        json["config_changes"].as_array().unwrap().is_empty(),
        "implicit host-default cache_dir should not produce a false diff: {json}"
    );
    assert!(
        json["notes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n.as_str().unwrap_or("").contains("cache_dir")),
        "expected transparent normalization note: {json}"
    );

    // If the remote run had an EXPLICIT /shared/cache and the user deleted it locally,
    // --fail-on-change must still catch the real change.
    let explicit_payload = serde_json::json!({
        "schema_version": 1,
        "record": {
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "559",
            "submitted_at": 1_765_000_000u64,
            "compose_file": "/remote/stage/compose.yaml",
            "submit_dir": "/remote/stage",
            "script_path": "/remote/stage/hpc-compose.sbatch",
            "cache_dir": "/shared/cache",
            "batch_log": "/remote/stage/slurm-559.out",
            "batch_log_managed": false,
            "service_logs": {},
            "comparison_yaml": remote_comparison_yaml(&remote_explicit_snapshot).unwrap()
        }
    });
    write_ssh_rule(
        &rules,
        "30-status",
        "'status'",
        0,
        &format!(
            "{}\n",
            serde_json::to_string(&explicit_payload).expect("json")
        ),
    );
    let removed_explicit = run_cli_with_env(
        root,
        &[
            "diff",
            "--remote=fakehost",
            "--against-spec",
            "--job-id",
            "559",
            "--fail-on-change",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_failure(&removed_explicit);
    let json: serde_json::Value =
        serde_json::from_str(&stdout_text(&removed_explicit)).expect("diff spec json");
    assert!(
        json["config_changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["path"] == "slurm.cache_dir"),
        "deleting explicit /shared/cache must still be reported: {json}"
    );
}

#[test]
fn pull_exported_and_remote_ssh_host_mux_preservation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let (compose, ssh_log) = followup_fixture(root);

    // 1. pull --remote --exported forwards laptop destination and effective SSH opts.
    let remote_pull = run_cli_with_env(
        root,
        &[
            "pull",
            "--remote=alice@fakehost",
            "--exported",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "777",
        ],
        &[
            ("HOME", root.to_str().expect("home")),
            (
                "HPC_COMPOSE_REMOTE_SSH_OPTS",
                "-p 2222 -o ControlPath=/tmp/cm-test",
            ),
        ],
    );
    assert_success(&remote_pull);
    let ssh_recorded = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(
        ssh_recorded.contains("'--exported'"),
        "expected --exported forwarded: {ssh_recorded}"
    );
    assert!(
        ssh_recorded.contains("'--ssh-host-override' 'alice@fakehost'"),
        "expected laptop destination forwarded: {ssh_recorded}"
    );
    assert!(
        ssh_recorded.contains("'-p 2222 -o ControlPath=/tmp/cm-test -o ControlMaster=auto"),
        "expected effective SSH opts + ControlMaster forwarded: {ssh_recorded}"
    );

    // 2. Local pull --exported fails before export_dir exists, then succeeds once populated.
    let job_dir = root.join(".hpc-compose/777");
    let jobs_dir = root.join(".hpc-compose/jobs");
    fs::create_dir_all(job_dir.join("artifacts/payload")).expect("payload dir");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    let record_json = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "777",
        "submitted_at": 1_765_000_000u64,
        "compose_file": compose.display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": root.join("hpc-compose.sbatch").display().to_string(),
        "cache_dir": root.join("cache").display().to_string(),
        "batch_log": root.join("slurm-777.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {},
        "artifact_export_dir": "results/${SLURM_JOB_ID}",
    });
    fs::write(
        jobs_dir.join("777.json"),
        serde_json::to_string_pretty(&record_json).expect("record json"),
    )
    .expect("write record");
    fs::write(
        job_dir.join("artifacts/manifest.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "schema_version": 4,
            "job_id": "777",
            "collect_policy": "always",
            "collected_at": "2026-12-07T10:00:00Z",
            "job_outcome": "success",
            "declared_source_patterns": [],
            "matched_source_paths": [],
            "copied_relative_paths": ["out.txt"],
            "warnings": [],
            "bundles": {}
        }))
        .expect("manifest"),
    )
    .expect("write manifest");

    let missing_export = run_cli(
        root,
        &[
            "pull",
            "--exported",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "777",
        ],
    );
    assert_failure(&missing_export);
    assert!(stderr_text(&missing_export).contains("hpc-compose artifacts --job-id 777"));

    let export_dir = root.join("results/777");
    fs::create_dir_all(export_dir.join("_hpc-compose/bundles")).expect("export bundles dir");
    fs::write(export_dir.join("out.txt"), "hello").expect("write out.txt");
    fs::write(
        export_dir.join("_hpc-compose/bundles/default.sha256"),
        "deadbeef  out.txt\n",
    )
    .expect("write sha256");
    // Provenance from a DIFFERENT job id must be rejected by pull --exported.
    fs::write(
        export_dir.join("_hpc-compose/bundles/default.json"),
        r#"{"schema_version":2,"job_id":"999","bundle":"default"}"#,
    )
    .expect("write wrong provenance");
    let wrong_job_export = run_cli(
        root,
        &[
            "pull",
            "--exported",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "777",
        ],
    );
    assert_failure(&wrong_job_export);
    assert!(
        stderr_text(&wrong_job_export).contains("999"),
        "{}",
        stderr_text(&wrong_job_export)
    );

    // Provenance matching job 777 succeeds.
    fs::write(
        export_dir.join("_hpc-compose/bundles/default.json"),
        r#"{"schema_version":2,"job_id":"777","bundle":"default"}"#,
    )
    .expect("write matching provenance");

    let ok_export = run_cli(
        root,
        &[
            "pull",
            "--exported",
            "--ssh-host-override",
            "alice@fakehost",
            "--ssh-opts-override",
            "-p 2222 -o ControlMaster=auto -o ControlPath=/tmp/cm-test -o ControlPersist=10m",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "777",
            "--format",
            "json",
        ],
    );
    assert_success(&ok_export);
    let pull_json: serde_json::Value =
        serde_json::from_str(&stdout_text(&ok_export)).expect("pull json");
    assert_eq!(pull_json["exported"], true);
    assert_eq!(pull_json["login_host"], "alice@fakehost");
    assert_eq!(pull_json["files"], 3);
    let cmd = pull_json["suggested_command"]
        .as_str()
        .expect("suggested_command");
    assert!(cmd.contains("-p 2222"), "{cmd}");
    assert!(cmd.contains("ControlPath=/tmp/cm-test"), "{cmd}");
    assert!(cmd.contains("alice@fakehost:"), "{cmd}");
    assert!(cmd.contains("/results/777/"), "{cmd}");
}

#[test]
fn remote_reach_two_phase_resolves_remotely_and_tunnels_locally() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = &fs::canonicalize(tmpdir.path()).expect("canonicalize tmpdir");
    let root = root.as_path();
    let compose = write_remote_compose(root);
    let ssh_log = root.join("ssh.log");
    let rules = root.join("ssh-rules");
    let ssh = write_fake_ssh(root, &ssh_log, &rules);
    let rsync = write_fake_rsync(root, &root.join("rsync.log"));
    write_remote_settings(root, &ssh, &rsync);
    write_ssh_rule(
        &rules,
        "20-probe",
        "--version",
        0,
        "hpc-compose\thpc-compose 999.0.0\n",
    );
    let phase1_json = serde_json::json!({
        "schema_version": 1,
        "service": "app",
        "job_id": "900",
        "compute_node": "gpu042",
        "login_host": "cluster-internal-hostname",
        "local_port": 18000,
        "remote_port": 8000,
        "url": "http://127.0.0.1:18000/health",
        "ssh_command": "ssh -N -L 18000:gpu042:8000 cluster-internal-hostname",
        "loopback_warning": "readiness check targets loopback (127.0.0.1); SSH forwarding from the login node to gpu042 requires the service to listen on 0.0.0.0 or the compute node interface"
    });
    write_ssh_rule(
        &rules,
        "30-reach",
        "'reach'",
        0,
        &format!("{}\n", serde_json::to_string(&phase1_json).expect("json")),
    );

    // 1. JSON mode: Phase 1 resolves remotely, Phase 2 rewrites login_host & ssh_command locally.
    let json_out = run_cli_with_env(
        root,
        &[
            "reach",
            "app",
            "--remote=alice@fakehost",
            "--local-port",
            "18000",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
        &[
            ("HOME", root.to_str().expect("home")),
            ("HPC_COMPOSE_REMOTE_SSH_OPTS", "-p 2222"),
        ],
    );
    assert_success(&json_out);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout_text(&json_out)).expect("reach json");
    assert_eq!(parsed["compute_node"], "gpu042");
    assert_eq!(parsed["login_host"], "alice@fakehost");
    let ssh_cmd = parsed["ssh_command"].as_str().expect("ssh_command");
    assert!(ssh_cmd.contains("-p 2222"), "{ssh_cmd}");
    assert!(ssh_cmd.contains("ControlMaster=auto"), "{ssh_cmd}");
    assert!(
        ssh_cmd.ends_with("-L 18000:gpu042:8000 alice@fakehost"),
        "{ssh_cmd}"
    );
    assert!(
        parsed["loopback_warning"]
            .as_str()
            .unwrap_or_default()
            .contains("0.0.0.0")
    );

    // 2. --open mode: Phase 1 resolves remotely, Phase 2 runs `ssh -N ... -L ...` LOCALLY.
    let open_out = run_cli_with_env(
        root,
        &[
            "reach",
            "app",
            "--remote=alice@fakehost",
            "--local-port",
            "18000",
            "--open",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[
            ("HOME", root.to_str().expect("home")),
            ("HPC_COMPOSE_REMOTE_SSH_OPTS", "-p 2222"),
        ],
    );
    assert_success(&open_out);
    let recorded = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(
        recorded.contains("-N -p 2222") && recorded.contains("-L 18000:gpu042:8000 alice@fakehost"),
        "reach --remote --open must execute foreground ssh -L on the laptop; log:\n{recorded}"
    );
}

#[test]
fn shell_service_remote_uses_interactive_pty_over_control_master_and_rejects_image() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root_buf = fs::canonicalize(tmpdir.path()).expect("canonicalize");
    let root = root_buf.as_path();
    let compose = write_compose(
        root,
        "compose.yaml",
        "services:\n  app:\n    image: alpine:3.20\n    command: [\"sleep\", \"30\"]\n",
    );
    let ssh_log = root.join("ssh.log");
    let fake_ssh = root.join("fake-ssh");
    write_script(
        &fake_ssh,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> '{log}'
cmd="${{@: -1}}"
case "$cmd" in
  *"--version"*)
    printf '/usr/local/bin/hpc-compose\thpc-compose {ver}\n'
    ;;
  *)
    printf 'interactive-shell-ok\n'
    ;;
esac
"#,
            log = ssh_log.display(),
            ver = env!("CARGO_PKG_VERSION")
        ),
    );
    fs::create_dir_all(root.join(".hpc-compose")).expect("settings dir");
    fs::write(
        root.join(".hpc-compose/settings.toml"),
        format!(
            "version = 1\n[defaults]\nlogin_host = \"alice@fakehost\"\n[defaults.binaries]\nssh = \"{}\"\n",
            fake_ssh.display()
        ),
    )
    .expect("settings");

    // 1. `shell --remote --service app -- echo hi` uses `-t` + ControlMaster + RemoteCommand=none.
    let out = run_cli_with_env(
        root,
        &[
            "shell",
            "--remote",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--",
            "echo",
            "hi",
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&out);
    assert!(stdout_text(&out).contains("interactive-shell-ok"));
    let log = fs::read_to_string(&ssh_log).expect("ssh log");
    let lines: Vec<&str> = log.lines().collect();
    assert!(
        lines.len() >= 2,
        "expected probe + interactive call:\n{log}"
    );
    assert!(
        lines[0].contains("RequestTTY=no"),
        "probe call must stay non-interactive: {}",
        lines[0]
    );
    let exec_line = lines.last().expect("exec line");
    assert!(
        exec_line.contains("-o RemoteCommand=none -t -o ControlMaster=auto"),
        "interactive shell --remote must allocate -t over ControlMaster: {exec_line}"
    );
    assert!(
        exec_line.contains("'--service' 'app'")
            && exec_line.contains("'--settings-file' '.hpc-compose/settings.toml'")
            && exec_line.contains("'--' 'echo' 'hi'"),
        "trailing command must be forwarded verbatim: {exec_line}"
    );

    // 2. `shell --remote --image ...` is rejected with UsageError (exit 2).
    let bad = run_cli_with_env(
        root,
        &["shell", "--remote", "--image", "alpine:3.20"],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_eq!(bad.status.code(), Some(2));
}

#[test]
fn restart_queues_control_request_waits_for_ack_and_supports_remote_delegation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let compose = write_compose(
        root,
        "compose.yaml",
        "services:\n  api:\n    image: alpine:3.20\n  worker:\n    image: alpine:3.20\n",
    );
    let jobs_dir = root.join(".hpc-compose/jobs");
    let job_dir = root.join(".hpc-compose/9201");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(job_dir.join("logs")).expect("logs dir");
    let record_json = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "9201",
        "submitted_at": 1_796_637_600u64,
        "compose_file": compose,
        "submit_dir": root,
        "script_path": root.join("job.sbatch"),
        "cache_dir": root.join("cache"),
        "batch_log": root.join("hpc-compose-9201.out"),
        "service_logs": {
            "api": job_dir.join("logs/api.log"),
            "worker": job_dir.join("logs/worker.log")
        }
    });
    fs::write(
        jobs_dir.join("9201.json"),
        serde_json::to_string_pretty(&record_json).expect("json"),
    )
    .expect("write record");
    fs::write(
        root.join(".hpc-compose/latest.json"),
        serde_json::to_string_pretty(&record_json).expect("json"),
    )
    .expect("write latest");

    let fake_squeue = root.join("squeue");
    write_script(
        &fake_squeue,
        "#!/usr/bin/env bash\necho '9201|RUNNING|None'\n",
    );
    let fake_sacct = root.join("sacct");
    write_script(&fake_sacct, "#!/usr/bin/env bash\nexit 0\n");

    // Unknown service name fails with UsageError (exit 2) and helpful suggestion.
    let typo = run_cli(
        root,
        &[
            "restart",
            "-f",
            compose.to_str().expect("path"),
            "workr",
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
    );
    assert_eq!(typo.status.code(), Some(2));

    // Spawn a lightweight watcher simulating the in-allocation supervisor writing ack-<id>.
    let restart_dir = job_dir.join("control/restart");
    let ack_handle = std::thread::spawn(move || {
        for _ in 0..400 {
            if let Ok(entries) = fs::read_dir(&restart_dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().and_then(|e| e.to_str()) == Some("request")
                        && let Some(req_id) = path
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .map(str::to_string)
                    {
                        let ack = restart_dir.join(format!("ack-{req_id}"));
                        let _ = fs::write(
                            &ack,
                            format!(
                                "request_id={req_id}\nrestarted_at=1796637655\nservices=worker\n"
                            ),
                        );
                        return;
                    }
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    });

    let out = run_cli(
        root,
        &[
            "restart",
            "-f",
            compose.to_str().expect("path"),
            "worker",
            "--wait",
            "--timeout",
            "10s",
            "--format",
            "json",
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
    );
    ack_handle.join().expect("ack thread");
    assert_success(&out);
    let parsed: serde_json::Value = serde_json::from_str(&stdout_text(&out)).expect("restart json");
    assert_eq!(parsed["schema_version"], 1);
    assert_eq!(parsed["job_id"], "9201");
    assert_eq!(parsed["services"], serde_json::json!(["worker"]));
    assert_eq!(parsed["waited"], true);
    assert_eq!(parsed["acknowledged"], true);
    assert_eq!(parsed["restarted_at"], 1_796_637_655u64);
}

#[test]
fn multi_cluster_profiles_apply_remote_dir_ssh_opts_and_jobs_list_all_profiles() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root_buf = fs::canonicalize(tmpdir.path()).expect("canonicalize");
    let root = root_buf.as_path();
    let compose = write_compose(
        root,
        "compose.yaml",
        "services:\n  app:\n    image: alpine:3.20\n",
    );
    let ssh_log = root.join("ssh.log");
    let fake_ssh = root.join("fake-ssh");
    write_script(
        &fake_ssh,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> '{log}'
if [[ "$*" == *"offline-cluster"* ]]; then
  echo "ssh: Could not resolve hostname offline-cluster" >&2
  exit 255
fi
cmd="${{@: -1}}"
case "$cmd" in
  *"--version"*)
    printf '/usr/local/bin/hpc-compose\thpc-compose {ver}\n'
    ;;
  *"jobs"*"list"*)
    printf '{{"schema_version":1,"scan_root":"/remote","jobs":[{{"compose_file":"/remote/compose.yaml","compose_metadata_root":"/remote/.hpc-compose","job_id":"77701","kind":"main","is_latest":true,"submitted_at":1796637600,"age_seconds":10,"submit_dir":"/remote","record_path":"/remote/.hpc-compose/jobs/77701.json","runtime_job_root":"/remote/.hpc-compose/77701","runtime_job_root_present":true,"legacy_runtime_job_root":"/remote/.hpc-compose/77701","legacy_runtime_job_root_present":false}}]}}\n'
    ;;
esac
"#,
            log = ssh_log.display(),
            ver = env!("CARGO_PKG_VERSION")
        ),
    );
    fs::create_dir_all(root.join(".hpc-compose")).expect("settings dir");
    fs::write(
        root.join(".hpc-compose/haicore.toml"),
        "schema_version = 1\nslurm_version = \"slurm 24.05.3\"\n",
    )
    .expect("cluster profile");
    fs::write(
        root.join(".hpc-compose/settings.toml"),
        format!(
            r#"version = 1
[defaults.binaries]
ssh = "{ssh}"

[profiles.haicore]
login_host = "alice@haicore-login"
remote_dir = "/scratch/stage"
ssh_opts = ["-p", "2222"]
cluster_profile = ".hpc-compose/haicore.toml"

[profiles.offline]
login_host = "bob@offline-cluster"
"#,
            ssh = fake_ssh.display()
        ),
    )
    .expect("settings");

    // 1. `context --profile haicore --format json` exposes remote_dir, ssh_opts, cluster_profile.
    let ctx_out = run_cli(
        root,
        &[
            "--profile",
            "haicore",
            "context",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&ctx_out);
    let ctx: serde_json::Value = serde_json::from_str(&stdout_text(&ctx_out)).expect("ctx json");
    assert_eq!(ctx["remote_dir"], "/scratch/stage");
    assert_eq!(ctx["ssh_opts"], serde_json::json!(["-p", "2222"]));
    assert!(
        ctx["cluster_profile"]
            .as_str()
            .unwrap_or_default()
            .ends_with(".hpc-compose/haicore.toml")
    );

    // 2. `jobs list --all-profiles --format json` queries every profile, reporting ok + unreachable cleanly.
    let list_out = run_cli_with_env(
        root,
        &["jobs", "list", "--all-profiles", "--format", "json"],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&list_out);
    let list_json: serde_json::Value =
        serde_json::from_str(&stdout_text(&list_out)).expect("jobs list json");
    let profiles = list_json["profile_results"]
        .as_array()
        .expect("profile_results array");
    assert_eq!(profiles.len(), 2);
    let haicore = profiles
        .iter()
        .find(|p| p["profile"] == "haicore")
        .expect("haicore entry");
    assert_eq!(haicore["status"], "ok");
    assert_eq!(haicore["jobs"][0]["job_id"], "77701");
    let offline = profiles
        .iter()
        .find(|p| p["profile"] == "offline")
        .expect("offline entry");
    assert_eq!(offline["status"], "unreachable");
    assert!(
        offline["error"]
            .as_str()
            .unwrap_or_default()
            .contains("offline-cluster")
    );

    // Confirm profile ssh_opts & remote_dir were honored in the SSH invocation.
    let log = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(log.contains("-p 2222"), "profile ssh_opts missing:\n{log}");
    assert!(
        log.contains("/scratch/stage/"),
        "profile remote_dir missing:\n{log}"
    );
}

#[test]
fn remote_forwards_in_repo_overlays_and_rejects_out_of_tree_overlays() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root_buf = fs::canonicalize(tmpdir.path()).expect("canonicalize");
    let project = root_buf.join("project");
    let outside = root_buf.join("outside");
    fs::create_dir_all(project.join("overlays")).expect("project overlays");
    fs::create_dir_all(&outside).expect("outside dir");

    let (base, ssh_log) = followup_fixture(&project);
    let site = write_compose(&project, "overlays/site.yaml", "slurm:\n  partition: gpu\n");
    let outside_overlay = write_compose(&outside, "external.yaml", "slurm:\n  partition: gpu\n");

    // 1. In-repo multi-file overlay forwards both `-f` files in order.
    let ok = run_cli_with_env(
        &project,
        &[
            "status",
            "--remote=fakehost",
            "-f",
            base.to_str().expect("base"),
            "-f",
            site.to_str().expect("site"),
        ],
        &[("HOME", project.to_str().expect("home"))],
    );
    assert_success(&ok);
    let log = fs::read_to_string(&ssh_log).expect("ssh log");
    let exec_line = log.lines().last().expect("exec line");
    assert!(
        exec_line.contains("'-f' 'compose.yaml' '-f' 'overlays/site.yaml'"),
        "expected both staged -f paths forwarded in order:\n{exec_line}"
    );

    // 2. Out-of-tree overlay fails fast with UsageError (exit 2).
    let bad = run_cli_with_env(
        &project,
        &[
            "status",
            "--remote=fakehost",
            "-f",
            base.to_str().expect("base"),
            "-f",
            outside_overlay.to_str().expect("outside"),
        ],
        &[("HOME", project.to_str().expect("home"))],
    );
    assert_eq!(bad.status.code(), Some(2));
    assert!(stderr_text(&bad).contains("outside staged project"));
}

#[test]
fn restart_resume_uses_job_root_control_and_fails_on_skipped_ack() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let resume_dir = root.join("resume-run");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            "slurm:\n  resume:\n    path: {}\nservices:\n  api:\n    image: alpine:3.20\n",
            resume_dir.display()
        ),
    );
    let jobs_dir = root.join(".hpc-compose/jobs");
    let job_root = root.join(".hpc-compose/9301");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(job_root.join("logs")).expect("logs dir");
    fs::create_dir_all(resume_dir.join("attempts/0/logs")).expect("attempt dir");

    let record_json = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "9301",
        "submitted_at": 1_796_637_600u64,
        "compose_file": compose,
        "submit_dir": root,
        "script_path": root.join("job.sbatch"),
        "cache_dir": root.join("cache"),
        "batch_log": root.join("hpc-compose-9301.out"),
        "service_logs": {
            "api": resume_dir.join("attempts/0/logs/api.log"),
        },
        "resume_dir": resume_dir,
    });
    fs::write(
        jobs_dir.join("9301.json"),
        serde_json::to_string_pretty(&record_json).expect("json"),
    )
    .expect("write record");
    fs::write(
        root.join(".hpc-compose/latest.json"),
        r#"{"job_id":"9301"}"#,
    )
    .expect("latest");

    let fake_squeue = root.join("squeue");
    write_script(&fake_squeue, "#!/bin/sh\necho 'RUNNING'\n");
    let fake_sacct = root.join("sacct");
    write_script(&fake_sacct, "#!/bin/sh\necho 'RUNNING'\n");

    // 1. Restart on a resume-enabled job writes into `$JOB_ROOT/control/restart/*.request`
    //    (NOT into `$RESUME_DIR/attempts/0/control/restart`).
    let out = run_cli(
        root,
        &[
            "restart",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "9301",
            "api",
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&out);
    let restart_dir = job_root.join("control/restart");
    let has_request = fs::read_dir(&restart_dir)
        .expect("restart dir")
        .flatten()
        .any(|e| e.path().extension().and_then(|s| s.to_str()) == Some("request"));
    assert!(
        has_request,
        "restart must write request under $JOB_ROOT/control/restart for resume jobs"
    );
    assert!(
        !resume_dir.join("attempts/0/control/restart").exists(),
        "restart must not write into resume attempt dir"
    );
    // Clean initial request before exercising `--wait` skipped ack.
    for entry in fs::read_dir(&restart_dir)
        .expect("clean restart dir")
        .flatten()
    {
        let _ = fs::remove_file(entry.path());
    }

    // 2. When supervisor writes an ack reporting `skipped=api`, `restart --wait` fails.
    let restart_clone = restart_dir.clone();
    let responder = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if let Ok(entries) = fs::read_dir(&restart_clone) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().and_then(|e| e.to_str()) == Some("request")
                        && let Some(req_id) = path
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .map(str::to_string)
                    {
                        let _ = fs::write(
                            restart_clone.join(format!("ack-{req_id}")),
                            format!(
                                "request_id={req_id}\nrestarted_at=1796637655\nservices=\nskipped=api\n"
                            ),
                        );
                        let _ = fs::remove_file(&path);
                        return;
                    }
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    });

    let wait_out = run_cli(
        root,
        &[
            "restart",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "9301",
            "api",
            "--wait",
            "--timeout",
            "5s",
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
    );
    responder.join().expect("responder thread");
    assert_failure(&wait_out);
    assert!(
        stderr_text(&wait_out).contains("skipped") || stderr_text(&wait_out).contains("api"),
        "expected skipped-service failure, got: {}",
        stderr_text(&wait_out)
    );
}

#[test]
fn jobs_list_all_profiles_inherits_defaults_login_host_and_settings_base() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmpdir.path()).expect("canonicalize");
    let project = root.join("proj");
    let elsewhere = root.join("elsewhere");
    fs::create_dir_all(project.join(".hpc-compose")).expect("project settings");
    fs::create_dir_all(&elsewhere).expect("elsewhere");

    let ssh_log = root.join("ssh.log");
    let fake_ssh = root.join("fake-ssh");
    write_script(
        &fake_ssh,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "{log}"
cmd="${{@: -1}}"
case "$cmd" in
  *"--version"*)
    printf '/usr/local/bin/hpc-compose\thpc-compose {ver}\n'
    ;;
  *)
    echo '{{"jobs":[]}}'
    ;;
esac
"#,
            log = ssh_log.display(),
            ver = env!("CARGO_PKG_VERSION")
        ),
    );
    let settings = project.join(".hpc-compose/settings.toml");
    fs::write(
        &settings,
        format!(
            "version = 1\n\
             [defaults]\n\
             login_host = \"inherited@default-cluster\"\n\
             [defaults.binaries]\n\
             ssh = \"{ssh}\"\n\
             [profiles.gpu]\n\
             ssh_opts = []\n",
            ssh = fake_ssh.display()
        ),
    )
    .expect("settings");

    let out = run_cli_with_env(
        &elsewhere,
        &[
            "jobs",
            "list",
            "--all-profiles",
            "--settings-file",
            settings.to_str().expect("settings"),
            "--format",
            "json",
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&out);
    let payload: serde_json::Value = serde_json::from_str(&stdout_text(&out)).expect("json");
    let profiles = payload["profile_results"]
        .as_array()
        .expect("profile_results");
    let gpu = profiles
        .iter()
        .find(|p| p["profile"] == "gpu")
        .expect("gpu profile entry");
    assert_eq!(gpu["status"], "ok");
    assert_eq!(gpu["login_host"], "inherited@default-cluster");

    let log = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(
        log.contains("proj-"),
        "remote stage should be derived from settings base (`proj`), not cwd (`elsewhere`):\n{log}"
    );
}

#[test]
fn jobs_list_all_profiles_passes_remote_status_briefs_of_both_generations_through_unchanged() {
    // What a login node's `jobs list --with-status --format json` printed:
    // from the release before the telemetry and service insight fields
    // existed, and with them (the same job later; the jobs of the local
    // end-to-end test with measured per-service GPU use, a waiting service,
    // and a sampling gap).
    let recordings = [
        (
            "without_insight_fields",
            include_str!("fixtures/jobs_list_with_status/without_insight_fields.json"),
        ),
        (
            "with_insight_fields",
            include_str!("fixtures/jobs_list_with_status/with_insight_fields.json"),
        ),
        (
            "with_service_insight_fields",
            include_str!("fixtures/jobs_list_with_status/with_service_insight_fields.json"),
        ),
    ];
    let insight_keys = [
        "gpu_count",
        "history_interval_seconds",
        "history_end_unix",
        "cpu_util_history",
        "pattern_findings",
        "pattern_window_seconds",
        "waiting_on",
    ];

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmpdir.path()).expect("canonicalize");
    let project = root.join("proj");
    fs::create_dir_all(project.join(".hpc-compose")).expect("project settings");
    let remote_payload = root.join("remote-jobs-list.json");
    let fake_ssh = root.join("fake-ssh");
    write_script(
        &fake_ssh,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
cmd="${{@: -1}}"
case "$cmd" in
  *"--version"*)
    printf '/usr/local/bin/hpc-compose\thpc-compose {ver}\n'
    ;;
  *"--with-status"*)
    cat "{payload}"
    ;;
  *)
    echo "the laptop CLI did not ask for status briefs: $cmd" >&2
    exit 1
    ;;
esac
"#,
            payload = remote_payload.display(),
            ver = env!("CARGO_PKG_VERSION")
        ),
    );
    let settings = project.join(".hpc-compose/settings.toml");
    fs::write(
        &settings,
        format!(
            "version = 1\n\
             [defaults]\n\
             login_host = \"researcher@cluster\"\n\
             [defaults.binaries]\n\
             ssh = \"{ssh}\"\n\
             [profiles.gpu]\n\
             ssh_opts = []\n",
            ssh = fake_ssh.display()
        ),
    )
    .expect("settings");

    for (name, recording) in recordings {
        fs::write(&remote_payload, recording).expect("remote payload");
        let out = run_cli_with_env(
            &project,
            &[
                "jobs",
                "list",
                "--all-profiles",
                "--with-status",
                "--settings-file",
                settings.to_str().expect("settings"),
                "--format",
                "json",
            ],
            &[("HOME", root.to_str().expect("home"))],
        );
        assert_success(&out);
        let payload: serde_json::Value = serde_json::from_str(&stdout_text(&out)).expect("json");
        let gpu = payload["profile_results"]
            .as_array()
            .expect("profile_results")
            .iter()
            .find(|profile| profile["profile"] == "gpu")
            .expect("gpu profile entry");
        assert_eq!(gpu["status"], "ok", "{name}: {gpu}");
        // Every job comes out as the login node printed it: no field lost,
        // reinterpreted, or added.
        let recorded: serde_json::Value = serde_json::from_str(recording).expect("recording");
        assert_eq!(gpu["jobs"], recorded["jobs"], "{name}");

        let text = gpu["jobs"].to_string();
        let carried: Vec<&str> = insight_keys
            .iter()
            .copied()
            .filter(|key| text.contains(&format!("\"{key}\"")))
            .collect();
        match name {
            "without_insight_fields" => assert!(carried.is_empty(), "{carried:?}"),
            "with_insight_fields" => assert_eq!(carried, insight_keys[..6]),
            _ => assert_eq!(carried, insight_keys),
        }
    }
}

#[test]
fn jobs_export_remote_fetches_and_verifies_bundle_locally() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmpdir.path()).expect("canonicalize");
    let compose = write_compose(
        &root,
        "compose.yaml",
        "services:\n  app:\n    image: alpine:3.20\n    command: ['true']\n",
    );

    // Prepare a real valid publish-safe bundle on the "remote" side that fake-rsync copies.
    let remote_source = root.join("remote-src");
    fs::create_dir_all(&remote_source).expect("remote-src");
    let remote_compose = write_compose(
        &remote_source,
        "compose.yaml",
        "services:\n  app:\n    image: alpine:3.20\n    command: ['true']\n",
    );
    let jobs_dir = remote_source.join(".hpc-compose/jobs");
    let job_dir = remote_source.join(".hpc-compose/9401");
    fs::create_dir_all(&jobs_dir).expect("jobs");
    fs::create_dir_all(job_dir.join("logs")).expect("logs");
    fs::write(job_dir.join("logs/app.log"), "ok\n").expect("log");
    fs::write(
        jobs_dir.join("9401.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "9401",
            "submitted_at": 1_796_637_600u64,
            "compose_file": remote_compose,
            "submit_dir": remote_source,
            "script_path": remote_source.join("job.sbatch"),
            "cache_dir": remote_source.join("cache"),
            "batch_log": remote_source.join("hpc-compose-9401.out"),
            "service_logs": { "app": job_dir.join("logs/app.log") }
        }))
        .expect("record json"),
    )
    .expect("write record");
    let prebuilt_remote_bundle = root.join("remote-bundle");
    let prep_export = run_cli(
        &remote_source,
        &[
            "jobs",
            "export",
            "-f",
            remote_compose.to_str().expect("remote compose"),
            "--job-id",
            "9401",
            "--out",
            prebuilt_remote_bundle.to_str().expect("prebuilt"),
        ],
    );
    assert_success(&prep_export);

    let ssh_log = root.join("ssh-export.log");
    let fake_ssh = root.join("fake-ssh-export");
    write_script(
        &fake_ssh,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "{log}"
cmd="${{@: -1}}"
case "$cmd" in
  *"--version"*)
    printf '/usr/local/bin/hpc-compose\thpc-compose {ver}\n'
    ;;
  *)
    exit 0
    ;;
esac
"#,
            log = ssh_log.display(),
            ver = env!("CARGO_PKG_VERSION")
        ),
    );
    let fake_rsync = root.join("fake-rsync-export");
    write_script(
        &fake_rsync,
        &format!(
            r#"#!/bin/sh
# Last argument is the local destination directory.
for last; do :; done
mkdir -p "$last"
cp -R "{src}/." "$last/"
"#,
            src = prebuilt_remote_bundle.display()
        ),
    );
    fs::create_dir_all(root.join(".hpc-compose")).expect("settings dir");
    fs::write(
        root.join(".hpc-compose/settings.toml"),
        format!(
            "version = 1\n\
             [defaults]\n\
             login_host = \"alice@fakehost\"\n\
             [defaults.binaries]\n\
             ssh = \"{}\"\n\
             rsync = \"{}\"\n",
            fake_ssh.display(),
            fake_rsync.display()
        ),
    )
    .expect("settings");

    let local_out = root.join("fetched-bundle");
    let out = run_cli_with_env(
        &root,
        &[
            "jobs",
            "export",
            "--remote",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "9401",
            "--out",
            local_out.to_str().expect("local_out"),
            "--tarball",
            "--format",
            "json",
        ],
        &[("HOME", root.to_str().expect("home"))],
    );
    assert_success(&out);
    assert!(local_out.join("bundle-receipt.json").is_file());
    assert!(local_out.join("SHA256SUMS").is_file());
    assert!(root.join("fetched-bundle.tar.gz").is_file());
    assert!(root.join("fetched-bundle.tar.gz.sha256").is_file());
    let log = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(
        log.contains("jobs") && log.contains("export") && log.contains("rm -rf"),
        "expected remote export + cleanup in ssh log:\n{log}"
    );
}

#[test]
fn mux_only_jobs_list_and_remote_session_commands_fail_closed_with_zero_probe_calls() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("proj");
    fs::create_dir_all(root.join(".hpc-compose")).expect("meta");
    let ssh_log = tmpdir.path().join("ssh.log");
    let state_file = tmpdir.path().join("master.alive");

    let fake_ssh = tmpdir.path().join("fake-ssh");
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\n\
             printf '%s\\n' \"$*\" >> '{}'\n\
             case \"$*\" in\n\
               *\"-O check\"*)\n\
                 if [ -f '{}' ]; then\n\
                   echo 'Master running (pid=4242)' >&2\n\
                   exit 0\n\
                 fi\n\
                 echo 'Control socket connect(/tmp/cm-fake): No such file or directory' >&2\n\
                 exit 255\n\
                 ;;\n\
               *\"-MNf\"*)\n\
                 touch '{}'\n\
                 exit 0\n\
                 ;;\n\
               *\"-O exit\"*)\n\
                 rm -f '{}'\n\
                 exit 0\n\
                 ;;\n\
             esac\n\
             echo 'UNEXPECTED_NETWORK_CALL' >&2\n\
             exit 99\n",
            ssh_log.display(),
            state_file.display(),
            state_file.display(),
            state_file.display()
        ),
    )
    .expect("fake ssh");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");
    }

    let settings = root.join(".hpc-compose/settings.toml");
    fs::write(
        &settings,
        format!(
            "version = 1\n\
             [defaults]\n\
             login_host = \"alice@haicore-login\"\n\
             [defaults.binaries]\n\
             ssh = \"{}\"\n\
             [profiles.haicore]\n\
             login_host = \"alice@haicore-login\"\n",
            fake_ssh.display()
        ),
    )
    .expect("settings");

    // 1. jobs list --all-profiles --mux-only with no active master returns auth_required and never probes remote binary
    let poll = run_cli_with_env(
        &root,
        &[
            "jobs",
            "list",
            "--settings-file",
            settings.to_str().expect("settings"),
            "--all-profiles",
            "--mux-only",
            "--format",
            "json",
        ],
        &[("HOME", tmpdir.path().to_str().expect("home"))],
    );
    assert_success(&poll);
    let poll_json: serde_json::Value =
        serde_json::from_str(&stdout_text(&poll)).expect("poll json");
    assert_eq!(poll_json["profile_results"][0]["status"], "unreachable");
    assert_eq!(
        poll_json["profile_results"][0]["reason_kind"],
        "auth_required"
    );
    assert_eq!(
        poll_json["profile_results"][0]["freshness"],
        "auth_required"
    );
    let log_after_poll = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(log_after_poll.contains("-O check"), "{log_after_poll}");
    assert!(
        !log_after_poll.contains("UNEXPECTED_NETWORK_CALL")
            && !log_after_poll.contains("command -v"),
        "mux-only poll must never run probe_remote_binary when -O check fails:\n{log_after_poll}"
    );

    // 2. remote status -> auth_required -> remote login -> remote status -> authenticated -> remote logout
    let st1 = run_cli_with_env(
        &root,
        &["remote", "status", "--format", "json"],
        &[("HOME", tmpdir.path().to_str().expect("home"))],
    );
    assert_success(&st1);
    let st1_json: serde_json::Value = serde_json::from_str(&stdout_text(&st1)).expect("st1");
    assert_eq!(st1_json["sessions"][0]["authenticated"], false);
    assert_eq!(st1_json["sessions"][0]["session_state"], "auth_required");

    let login = run_cli_with_env(
        &root,
        &["remote", "login", "--format", "json"],
        &[("HOME", tmpdir.path().to_str().expect("home"))],
    );
    assert_success(&login);
    let login_json: serde_json::Value = serde_json::from_str(&stdout_text(&login)).expect("login");
    assert_eq!(login_json["authenticated"], true);
    assert_eq!(login_json["reused_existing"], false);

    let st2 = run_cli_with_env(
        &root,
        &["remote", "status", "--format", "json"],
        &[("HOME", tmpdir.path().to_str().expect("home"))],
    );
    assert_success(&st2);
    let st2_json: serde_json::Value = serde_json::from_str(&stdout_text(&st2)).expect("st2");
    assert_eq!(st2_json["sessions"][0]["authenticated"], true);
    assert_eq!(st2_json["sessions"][0]["session_state"], "authenticated");

    let logout = run_cli_with_env(
        &root,
        &["remote", "logout", "--format", "json"],
        &[("HOME", tmpdir.path().to_str().expect("home"))],
    );
    assert_success(&logout);
    let logout_json: serde_json::Value =
        serde_json::from_str(&stdout_text(&logout)).expect("logout");
    assert_eq!(logout_json["sessions"][0]["closed"], true);
}

#[test]
fn diff_jobs_remote_forwards_matrix_flag_and_returns_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let raw_root = tmpdir.path().join("proj");
    fs::create_dir_all(raw_root.join(".hpc-compose")).expect("meta");
    let root = fs::canonicalize(&raw_root).expect("canonical root");
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        "services:\n  app:\n    image: alpine\n    command: echo hi\n",
    )
    .expect("compose");
    let ssh_log = tmpdir.path().join("ssh.log");
    let fake_ssh = tmpdir.path().join("fake-ssh");
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\n\
             printf '%s\\n' \"$*\" >> '{}'\n\
             case \"$*\" in\n\
               *\"command -v\"*)\n\
                 printf '/usr/local/bin/hpc-compose\\thpc-compose 9.9.9\\n'\n\
                 exit 0\n\
                 ;;\n\
               *\"--jobs\"*)\n\
                 printf '{{\"schema_version\":1,\"runs\":[],\"rows\":[]}}\\n'\n\
                 exit 0\n\
                 ;;\n\
             esac\n\
             exit 0\n",
            ssh_log.display()
        ),
    )
    .expect("fake ssh");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");
    }
    fs::write(
        root.join(".hpc-compose/settings.toml"),
        format!(
            "version = 1\n\
             [defaults]\n\
             login_host = \"alice@fakehost\"\n\
             [defaults.binaries]\n\
             ssh = \"{}\"\n",
            fake_ssh.display()
        ),
    )
    .expect("settings");

    let out = run_cli_with_env(
        &root,
        &[
            "diff",
            "--jobs",
            "101,102,103",
            "--remote",
            "-f",
            compose.to_str().expect("compose"),
            "--format",
            "json",
        ],
        &[("HOME", tmpdir.path().to_str().expect("home"))],
    );
    assert_success(&out);
    let json: serde_json::Value =
        serde_json::from_str(&stdout_text(&out)).expect("diff matrix json");
    assert_eq!(json["schema_version"], 1);
    let log = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(
        log.contains("--jobs") && log.contains("101,102,103"),
        "expected --jobs 101,102,103 in ssh log:\n{log}"
    );
}
