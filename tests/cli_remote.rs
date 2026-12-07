//! Integration coverage for the `up --remote` / remote follow-up delegation
//! path, exercised with injected fake `ssh`/`rsync` binaries (resolved through
//! the settings `binaries` block, exactly like every other tool override). These
//! assert on the recorded argv logs: that rsync mirrors the project to the login
//! node, that ssh carries the ControlMaster multiplexing opts on mkdir/probe,
//! that follow-ups forward the right delegated command line, and that a failing
//! ssh surfaces an actionable error instead of a silent success.

use std::fs;

use crate::support::*;

/// Minimal compose spec; the remote path never parses services beyond volume
/// checks, so a single trivial service is enough.
fn write_remote_compose(tmpdir: &std::path::Path) -> std::path::PathBuf {
    write_compose(
        tmpdir,
        "compose.yaml",
        &format!(
            "x-slurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: /bin/true\n",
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
            .all(|line| line.contains(" -- fakehost ")),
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
        ssh_recorded.contains("cd '.hpc-compose-remote/"),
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
    assert!(!ssh_recorded.contains("--remote"), "{ssh_recorded}");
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
        "x-slurm:\n  cache_dir: /shared/cache\n  time: 00:30:00\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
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
            "config_snapshot_yaml": "name: compose\nx-slurm:\n  cache_dir: /shared/cache\n  time: 00:10:00\nservices:\n  app:\n    image: alpine:3.20\n    command:\n    - echo\n    - ok\n"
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
            .any(|c| c["path"] == "x-slurm.time"
                && c["left"] == "00:10:00"
                && c["right"] == "00:30:00"),
        "expected laptop-side diff to catch local time change: {json}"
    );
    assert!(
        !rsync_log.exists(),
        "diff --remote --against-spec must NEVER rsync or clobber the remote stage"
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
            "config_snapshot_yaml": null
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
    // Omit x-slurm.cache_dir so laptop resolves to <HOME>/.cache/hpc-compose.
    fs::write(
        &compose,
        "name: compose\nx-slurm:\n  time: 00:10:00\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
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
            "config_snapshot_yaml": remote_default_snapshot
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
            "config_snapshot_yaml": remote_explicit_snapshot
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
            .any(|c| c["path"] == "x-slurm.cache_dir"),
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
