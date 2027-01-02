use std::fs;
use std::process::Command;
use std::time::{Duration, Instant};

use crate::config::{BarConfig, KeepalivePolicy, ProjectsRegistry, TrackedProject};
use crate::fs_lock::{StateLock, ensure_private_dir};
use crate::process::{
    AUDIT_KEEP_ENTRIES, AUDIT_MAX_ENTRIES, append_audit_entry, run_command_with_timeout,
    run_hpc_compose_json_with_timeout,
};
use crate::snapshot::{Freshness, ProjectPollState};
#[cfg(unix)]
use crate::test_support::write_test_script;

use super::super::mux::{
    check_ssh_mux_local, check_ssh_mux_local_with_timeout, check_ssh_mux_via_remote_status,
};
use super::super::poll::{PollBudget, poll_all_projects_with_lock_and_budget};
use super::super::*;

#[test]
fn fail_closed_ssh_opts_prepend_proxy_command_false_and_keepalives() {
    let opts = build_fail_closed_ssh_opts(Some("-p 2222 -o ControlMaster=auto"));
    assert!(opts.starts_with(FAIL_CLOSED_MUX_SSH_OPTS), "{opts}");
    assert!(opts.contains("-p 2222"));
    assert!(opts.contains("BatchMode=yes"));
    assert!(opts.contains("ControlMaster=no"));
    assert!(opts.contains("ProxyCommand=false"));
    assert!(!opts.contains("/usr/bin/false"));
    assert!(opts.contains("ServerAliveInterval=5"));
    assert!(opts.contains("ServerAliveCountMax=2"));
    // Fail-closed options precede user options (OpenSSH first-match-wins).
    assert!(
        opts.find("ControlMaster=no").unwrap() < opts.find("ControlMaster=auto").unwrap(),
        "{opts}"
    );
}

#[test]
fn keepalive_policy_enforces_manual_active_and_cap_hours() {
    assert!(!keepalive_allows_poll(&KeepalivePolicy::Manual, false, true, Some(100), 110).0);
    assert!(keepalive_allows_poll(&KeepalivePolicy::Manual, true, false, Some(100), 110).0);
    assert!(
        !keepalive_allows_poll(
            &KeepalivePolicy::WhileJobsActive,
            false,
            false,
            Some(100),
            110
        )
        .0
    );
    assert!(
        keepalive_allows_poll(
            &KeepalivePolicy::CapHours { cap_hours: 2 },
            false,
            true,
            Some(1000),
            4000
        )
        .0
    );
    assert!(
        !keepalive_allows_poll(
            &KeepalivePolicy::CapHours { cap_hours: 2 },
            false,
            true,
            Some(1000),
            9000
        )
        .0
    );
}

#[cfg(unix)]
#[test]
fn check_ssh_mux_places_fail_closed_first_splits_quoted_opts_redacts_audit_and_times_out() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let args_log = tmp.path().join("ssh.args");
    let fake_ssh = tmp.path().join("ssh");
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done > '{}'\nexit 0\n",
            args_log.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).unwrap();

    let opts = "-i \"/path with spaces/id_ed25519\" -o 'ProxyCommand=ssh -W %h:%p jump' -p 2222";
    assert!(check_ssh_mux_local(
        &fake_ssh.display().to_string(),
        "u@login.example",
        Some(opts),
        &state_dir,
    ));
    let recorded: Vec<String> = fs::read_to_string(&args_log)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    // Fail-closed options come BEFORE user options; fallback ControlPath comes AFTER.
    assert_eq!(
        &recorded[..4],
        ["-o", "BatchMode=yes", "-o", "ControlMaster=no"]
    );
    assert_eq!(recorded[4], "-i");
    assert_eq!(recorded[5], "/path with spaces/id_ed25519");
    assert_eq!(recorded[6], "-o");
    assert_eq!(recorded[7], "ProxyCommand=ssh -W %h:%p jump");
    let cp_idx = recorded
        .iter()
        .position(|a| a == "ControlPath=~/.ssh/cm-%r@%h:%p")
        .unwrap();
    let port_idx = recorded.iter().position(|a| a == "2222").unwrap();
    assert!(
        cp_idx > port_idx,
        "fallback ControlPath must follow user opts: {recorded:?}"
    );

    // Audit log redacts sensitive SSH options (`-i` and `ProxyCommand`).
    let audit_raw = fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
    assert!(!audit_raw.contains("id_ed25519"), "{audit_raw}");
    assert!(!audit_raw.contains("ssh -W"), "{audit_raw}");
    assert!(audit_raw.contains("<redacted>"), "{audit_raw}");

    // Malformed quotes fail closed without spawning ssh.
    assert!(!check_ssh_mux_local(
        &fake_ssh.display().to_string(),
        "u@login.example",
        Some("-i \"unclosed"),
        &state_dir,
    ));

    // Hung ssh is killed and reaped within timeout.
    let hung_ssh = tmp.path().join("hung-ssh");
    fs::write(&hung_ssh, "#!/bin/sh\nsleep 30\n").unwrap();
    fs::set_permissions(&hung_ssh, fs::Permissions::from_mode(0o755)).unwrap();
    let t0 = Instant::now();
    assert!(!check_ssh_mux_local_with_timeout(
        &hung_ssh.display().to_string(),
        "u@login.example",
        None,
        &state_dir,
        Duration::from_millis(120),
    ));
    assert!(t0.elapsed() < Duration::from_secs(5));
}

#[test]
fn audit_log_rotates_above_limit_with_owner_only_permissions() {
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    ensure_private_dir(&state_dir).unwrap();
    let path = state_dir.join("audit.jsonl");
    let mut seed = String::new();
    for i in 0..AUDIT_MAX_ENTRIES + 50 {
        let line = serde_json::to_string(&AuditLogEntry {
            ts_unix: i as u64,
            program: "ssh".to_string(),
            argv: vec!["-O".to_string(), "check".to_string()],
            exit_code: Some(0),
            duration_ms: 1,
            note: Some("mux_live".to_string()),
        })
        .unwrap();
        seed.push_str(&line);
        seed.push('\n');
    }
    fs::write(&path, seed).unwrap();

    append_audit_entry(
        &state_dir,
        &AuditLogEntry {
            ts_unix: 99_999,
            program: "ssh".to_string(),
            argv: vec!["-O".to_string(), "check".to_string()],
            exit_code: Some(0),
            duration_ms: 1,
            note: Some("newest".to_string()),
        },
    );
    let raw = fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = raw.lines().collect();
    assert_eq!(lines.len(), AUDIT_KEEP_ENTRIES);
    assert!(lines.last().unwrap().contains("99999"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
}

#[cfg(unix)]
#[test]
fn run_command_with_timeout_bounds_reader_joins_and_kills_pipe_holding_grandchild() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let script = tmp.path().join("leaky.sh");
    fs::write(&script, "#!/bin/sh\necho ok\n(sleep 30) &\nexit 0\n").unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

    let t0 = Instant::now();
    let out = run_command_with_timeout(
        Command::new(&script),
        None,
        true,
        Duration::from_millis(150),
    )
    .unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "pipe-holding grandchild must not block run_command_with_timeout"
    );
    assert!(out.timed_out);
}

#[cfg(unix)]
#[cfg(unix)]
#[test]
fn poll_checks_ssh_mux_via_remote_status_with_plain_ssh_fallback() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let root = tmp.path().join("proj");
    fs::create_dir_all(&root).unwrap();
    fs::write(
        root.join("payload.json"),
        serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "701",
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": { "level": "ok", "headline": "ok" },
                "freshness": { "state": "live" }
            }]
        })
        .to_string(),
    )
    .unwrap();

    // 1. Even without a project `.hpc-compose/settings.toml`, bar delegates
    // directly to `hpc-compose remote status --format json` without spawning
    // a separate local `ssh -O check`.
    let ssh_args_log = tmp.path().join("ssh.args");
    let fake_ssh = tmp.path().join("ssh");
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
            ssh_args_log.display()
        ),
    )
    .unwrap();
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(
        &fake_bin,
        r#"#!/bin/sh
if [ "$1" = "remote" ] && [ "$2" = "status" ]; then
  echo '{"schema_version":1,"sessions":[{"profile":"haicore","login_host":"u@haicore.example","authenticated":true,"session_state":"authenticated","freshness":"live"}]}'
  exit 0
fi
cat payload.json
"#,
    )
    .unwrap();
    for script in [&fake_ssh, &fake_bin] {
        fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let registry = ProjectsRegistry {
        projects: vec![TrackedProject {
            alias: "proj".into(),
            project_root: root.clone(),
            compose_file: None,
            profile: Some("haicore".into()),
            remote: Some("u@haicore.example".into()),
            notify_email_configured: false,
        }],
    };
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        ..BarConfig::default()
    };

    let via_remote_status = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(
        via_remote_status.snapshot.sessions[0].freshness,
        Freshness::Live
    );
    assert_eq!(via_remote_status.snapshot.jobs.len(), 1);
    assert!(
        !ssh_args_log.exists(),
        "remote status handled mux check directly without separate ssh -O check"
    );

    // 2. When `hpc-compose remote status` fails/is unsupported, fallback runs
    // plain fail-closed `ssh -O check` without reading `.hpc-compose/settings.toml`.
    fs::create_dir_all(root.join(".hpc-compose")).unwrap();
    fs::write(
        root.join(".hpc-compose/settings.toml"),
        "[profiles.haicore]\nssh_opts = [\"-o\", \"ControlPath=~/.ssh/cm-%C\"]\n",
    )
    .unwrap();
    fs::write(
        &fake_bin,
        "#!/bin/sh\nif [ \"$1\" = \"remote\" ]; then exit 2; fi\ncat payload.json\n",
    )
    .unwrap();
    let fallback = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(fallback.snapshot.sessions[0].freshness, Freshness::Live);
    let ssh_recorded = fs::read_to_string(&ssh_args_log).unwrap();
    assert!(
        ssh_recorded.contains("ControlPath=~/.ssh/cm-%r@%h:%p"),
        "fallback ssh check must use default ControlPath without reading settings.toml directly: {ssh_recorded}"
    );
    assert!(
        !ssh_recorded.contains("cm-%C"),
        "companion must not bypass the CLI contract to read .hpc-compose/settings.toml: {ssh_recorded}"
    );
}

#[cfg(unix)]
#[test]
fn poll_detects_sign_in_required_after_live_to_stale_to_auth_required() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let root = tmp.path().join("proj");
    fs::create_dir_all(&root).unwrap();
    fs::write(
        root.join("payload.json"),
        serde_json::json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "801",
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": { "level": "ok", "headline": "running" },
                "freshness": { "state": "live" }
            }]
        })
        .to_string(),
    )
    .unwrap();

    let ssh_exit = tmp.path().join("ssh-exit");
    let fake_ssh = tmp.path().join("ssh");
    fs::write(
        &fake_ssh,
        format!("#!/bin/sh\nexit \"$(cat '{}')\"\n", ssh_exit.display()),
    )
    .unwrap();
    let fail_flag = tmp.path().join("fail");
    let fake_bin = tmp.path().join("hpc-compose");
    fs::write(
        &fake_bin,
        format!(
            "#!/bin/sh\nif [ -f '{}' ]; then echo 'transient error' >&2; exit 2; fi\ncat payload.json\n",
            fail_flag.display()
        ),
    )
    .unwrap();
    for script in [&fake_ssh, &fake_bin] {
        fs::set_permissions(script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let registry = ProjectsRegistry {
        projects: vec![TrackedProject {
            alias: "proj".into(),
            project_root: root,
            compose_file: None,
            profile: Some("haicore".into()),
            remote: Some("u@haicore.example".into()),
            notify_email_configured: false,
        }],
    };
    let config = BarConfig {
        hpc_compose_bin: fake_bin.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        ..BarConfig::default()
    };

    // Poll 1: Live baseline.
    fs::write(&ssh_exit, "0").unwrap();
    let live = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(live.snapshot.sessions[0].freshness, Freshness::Live);

    // Poll 2: Transient fetch failure -> Stale (indefinite).
    fs::write(&fail_flag, "1").unwrap();
    let stale = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(stale.snapshot.sessions[0].freshness, Freshness::Stale);
    assert!(stale.new_session_transitions.is_empty());

    // Poll 3: SSH mux expires -> AuthRequired MUST still trigger SignInRequired!
    fs::remove_file(&fail_flag).unwrap();
    fs::write(&ssh_exit, "255").unwrap();
    let expired = poll_all_projects(&config, &registry, &state_dir, false).unwrap();
    assert_eq!(
        expired.snapshot.sessions[0].freshness,
        Freshness::AuthRequired
    );
    assert_eq!(expired.new_session_transitions.len(), 1);
    assert_eq!(
        expired.new_session_transitions[0].kind,
        crate::snapshot::SessionTransitionKind::SignInRequired
    );
}

#[cfg(unix)]
#[cfg(unix)]
#[test]
fn ssh_mux_remote_status_fetch_errors_and_zero_overall_poll_budget() {
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let root = tmp.path().join("proj");
    fs::create_dir_all(&root).unwrap();

    // `check_ssh_mux_local_with_timeout` spawn failure -> false + audit entry.
    assert!(!check_ssh_mux_local_with_timeout(
        "/nonexistent/ssh-bin",
        "u@host.example",
        None,
        &state_dir,
        Duration::from_secs(1),
    ));

    // `check_ssh_mux_via_remote_status`: nonexistent project_root, absent mux JSON,
    // unsupported non-JSON output, and spawn error.
    assert_eq!(
        check_ssh_mux_via_remote_status(
            "hpc-compose",
            &tmp.path().join("missing-dir"),
            None,
            "u@host.example",
            None,
            &state_dir,
            Duration::from_secs(1),
        ),
        None
    );

    let fake_absent = tmp.path().join("hpc-absent.sh");
    write_test_script(
        &fake_absent,
        "#!/bin/sh\necho '{\"schema_version\":1,\"sessions\":[{\"authenticated\":false}]}'\n",
    );
    assert_eq!(
        check_ssh_mux_via_remote_status(
            fake_absent.to_str().unwrap(),
            &root,
            Some("gpu"),
            "u@host.example",
            None,
            &state_dir,
            Duration::from_secs(2),
        ),
        Some(false)
    );

    let fake_unsup = tmp.path().join("hpc-unsup.sh");
    write_test_script(&fake_unsup, "#!/bin/sh\necho 'plain text'\n");
    assert_eq!(
        check_ssh_mux_via_remote_status(
            fake_unsup.to_str().unwrap(),
            &root,
            None,
            "u@host.example",
            None,
            &state_dir,
            Duration::from_secs(2),
        ),
        None
    );

    assert_eq!(
        check_ssh_mux_via_remote_status(
            "/nonexistent/hpc-compose-bin",
            &root,
            None,
            "u@host.example",
            None,
            &state_dir,
            Duration::from_secs(1),
        ),
        None
    );

    // `fetch_jobs_json`: missing cwd, non-executable binary spawn error, and bad schema_version.
    let jobs_args = vec!["jobs".to_string(), "list".to_string()];
    let missing_cwd_err = run_hpc_compose_json_with_timeout(
        "hpc-compose",
        &tmp.path().join("no-such-dir"),
        &jobs_args,
        None,
        &state_dir,
        Duration::from_secs(1),
    )
    .unwrap_err();
    assert!(
        missing_cwd_err
            .to_string()
            .contains("project folder not found")
    );

    let non_exec = tmp.path().join("not-exec.sh");
    fs::write(&non_exec, "#!/bin/sh\necho ok\n").unwrap();
    assert!(
        run_hpc_compose_json_with_timeout(
            non_exec.to_str().unwrap(),
            &root,
            &jobs_args,
            None,
            &state_dir,
            Duration::from_secs(1),
        )
        .is_err()
    );

    let bad_schema = tmp.path().join("bad-schema.sh");
    write_test_script(
        &bad_schema,
        "#!/bin/sh\necho '{\"schema_version\":99,\"jobs\":[]}'\n",
    );
    let schema_err = run_hpc_compose_json_with_timeout(
        bad_schema.to_str().unwrap(),
        &root,
        &jobs_args,
        None,
        &state_dir,
        Duration::from_secs(2),
    )
    .unwrap_err();
    assert!(
        schema_err
            .to_string()
            .contains("unsupported hpc-compose schema_version")
    );

    // `run_command_with_timeout` kills a hanging child after 50ms timeout.
    let mut sleep_cmd = Command::new("/bin/sh");
    sleep_cmd.args(["-c", "sleep 5"]);
    let t0 = Instant::now();
    let res = run_command_with_timeout(sleep_cmd, None, true, Duration::from_millis(50)).unwrap();
    assert!(res.timed_out);
    assert!(t0.elapsed() < Duration::from_secs(2));

    // Zero overall poll budget exercises budget-exhausted carry-forward for both
    // previously-known jobs (Stale) and previously-empty remote project (Offline).
    let proj_live = tmp.path().join("p1");
    let proj_empty = tmp.path().join("p2");
    fs::create_dir_all(&proj_live).unwrap();
    fs::create_dir_all(&proj_empty).unwrap();
    let fake_ok = tmp.path().join("fake-ok.sh");
    write_test_script(
        &fake_ok,
        r#"#!/bin/sh
echo '{"schema_version":1,"jobs":[{"job_id":"77","scheduler_state":"RUNNING","scheduler_terminal":false,"attention":{"level":"running","headline":"running"},"freshness":{"state":"live"}}]}'
"#,
    );
    let fake_ssh = tmp.path().join("fake-ssh.sh");
    write_test_script(&fake_ssh, "#!/bin/sh\nexit 0\n");

    let cfg = BarConfig {
        hpc_compose_bin: fake_ok.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        keepalive_policy: KeepalivePolicy::WhileJobsActive,
        ..BarConfig::default()
    };
    let reg_seed = ProjectsRegistry {
        projects: vec![TrackedProject {
            alias: "p1".into(),
            project_root: proj_live.clone(),
            compose_file: None,
            profile: Some("gpu".into()),
            remote: Some("u@gpu.example".into()),
            notify_email_configured: false,
        }],
    };
    let _ = poll_all_projects(&cfg, &reg_seed, &state_dir, true).unwrap();

    let reg_two = ProjectsRegistry {
        projects: vec![
            reg_seed.projects[0].clone(),
            TrackedProject {
                alias: "p2".into(),
                project_root: proj_empty.clone(),
                compose_file: None,
                profile: None,
                remote: Some("u@other.example".into()),
                notify_email_configured: true,
            },
        ],
    };
    let lock = StateLock::acquire(&state_dir).unwrap();
    let exhausted = poll_all_projects_with_lock_and_budget(
        &cfg,
        &reg_two,
        &state_dir,
        true,
        &lock,
        PollBudget {
            overall: Duration::ZERO,
            per_project: Duration::from_secs(1),
        },
    )
    .unwrap();
    assert_eq!(exhausted.snapshot.projects.len(), 2);
    assert_eq!(
        exhausted.snapshot.projects[0].state,
        ProjectPollState::Unreachable
    );
    assert_eq!(exhausted.snapshot.sessions[0].freshness, Freshness::Stale);
    assert_eq!(exhausted.snapshot.sessions[1].freshness, Freshness::Offline);
}

#[cfg(unix)]
#[test]
fn poll_resolves_local_watch_paths_via_context_json_and_never_runs_context_for_remote() {
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let local_root = tmp.path().join("local-proj");
    let remote_root = tmp.path().join("remote-proj");
    fs::create_dir_all(&local_root).unwrap();
    fs::create_dir_all(&remote_root).unwrap();

    let calls_log = tmp.path().join("calls.log");
    let fake_compose = tmp.path().join("hpc-compose");
    let expected_meta = local_root.join("sub/.hpc-compose");
    let expected_jobs = expected_meta.join("jobs");
    write_test_script(
        &fake_compose,
        &format!(
            r#"#!/bin/sh
printf '%s\n' "$*" >> '{}'
if [ "$1" = "context" ]; then
  printf '{{"schema_version":1,"runtime_paths":{{"metadata_root":{{"value":"{}","source":"builtin"}},"jobs_dir":{{"value":"{}","source":"builtin"}}}}}}\n'
  exit 0
fi
if [ "$1" = "remote" ]; then
  exit 1
fi
printf '{{"schema_version":1,"jobs":[{{"job_id":"local-1730000000-1","scheduler_state":"OUT_OF_MEMORY","scheduler_terminal":true,"attention":{{"level":"failed","headline":"oom"}},"freshness":{{"state":"live"}},"failure":{{"exit_code":137,"first_failure_service":"worker","first_failure_node":"n1","next_command":"hpc-compose stats --job-id local-1730000000-1 --accounting"}}}}]}}\n'
"#,
            calls_log.display(),
            expected_meta.display(),
            expected_jobs.display(),
        ),
    );
    let fake_ssh = tmp.path().join("ssh");
    write_test_script(&fake_ssh, "#!/bin/sh\nexit 1\n");

    let cfg = BarConfig {
        hpc_compose_bin: fake_compose.display().to_string(),
        ssh_bin: fake_ssh.display().to_string(),
        ..BarConfig::default()
    };
    let registry = ProjectsRegistry {
        projects: vec![
            TrackedProject {
                alias: "local-sub".to_string(),
                project_root: local_root.clone(),
                compose_file: Some("sub/train.yaml".to_string()),
                profile: None,
                remote: None,
                notify_email_configured: false,
            },
            TrackedProject {
                alias: "remote-gpu".to_string(),
                project_root: remote_root,
                compose_file: None,
                profile: Some("haicore".to_string()),
                remote: Some("u@haicore.example".to_string()),
                notify_email_configured: true,
            },
        ],
    };

    let outcome = poll_all_projects(&cfg, &registry, &state_dir, true).unwrap();
    let snap = outcome.snapshot;
    assert_eq!(
        snap.projects[0].watch_paths,
        vec![
            expected_meta.display().to_string(),
            expected_jobs.display().to_string(),
        ]
    );
    assert!(
        snap.projects[1].watch_paths.is_empty(),
        "remote project must never receive watch_paths"
    );
    // Verify context was called only for the local project with `-f sub/train.yaml`.
    let calls = fs::read_to_string(&calls_log).unwrap();
    let context_calls: Vec<&str> = calls
        .lines()
        .filter(|line| line.starts_with("context "))
        .collect();
    assert_eq!(
        context_calls,
        vec!["context --format json -f sub/train.yaml"]
    );

    // Verify Rust-computed presentation fields on snapshot.
    assert_eq!(snap.pet_state, Some(crate::snapshot::PetState::Alert));
    assert_eq!(snap.jobs[0].cluster_label.as_deref(), Some("local"));
    assert_eq!(
        snap.jobs[0].failure_headline.as_deref(),
        Some("Out of memory: worker was killed on n1 (exit 137)")
    );
    let expected_next = format!(
        "cd {} && hpc-compose stats --job-id local-1730000000-1 --accounting",
        crate::shell::quote_shell_arg(&local_root.display().to_string())
    );
    assert_eq!(
        snap.jobs[0]
            .post_mortem
            .as_ref()
            .and_then(|pm| pm.next_command.as_deref()),
        Some(expected_next.as_str())
    );
    assert_eq!(
        snap.sessions[0].sign_in_detail.as_deref(),
        Some("no running jobs affected")
    );
}
