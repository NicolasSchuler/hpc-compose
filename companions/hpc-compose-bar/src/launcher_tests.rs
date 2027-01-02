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
            HandOffSpec {
                job_id: Some("4242137"),
                profile: Some("haicore"),
                remote: Some("researcher@haicore.example"),
                service: Some("server"),
            },
        )
        .unwrap();
        assert!(!argv.iter().any(|a| a == "--yes" || a == "-y"), "{argv:?}");
        assert!(argv.contains(&"4242137".to_string()));
    }
    assert!(
        build_handoff_argv(
            "hpc-compose",
            HandOffAction::Watch,
            HandOffSpec {
                job_id: Some("12;evil"),
                ..HandOffSpec::default()
            },
        )
        .is_err()
    );
    assert!(
        build_handoff_argv(
            "hpc-compose",
            HandOffAction::Restart,
            HandOffSpec {
                job_id: Some("4242137"),
                service: Some("--all"),
                ..HandOffSpec::default()
            },
        )
        .is_err()
    );
    assert!(
        build_handoff_argv(
            "hpc-compose",
            HandOffAction::Watch,
            HandOffSpec {
                job_id: Some("4242137"),
                remote: Some("-oProxyCommand=evil"),
                ..HandOffSpec::default()
            },
        )
        .is_err()
    );
}

#[test]
fn per_service_logs_shell_restart_rerun_and_remote_login_build_valid_cli_argv() {
    let logs = build_handoff_argv(
        "hpc-compose",
        HandOffAction::Logs,
        HandOffSpec {
            job_id: Some("4242155"),
            profile: Some("haicore"),
            remote: Some("researcher@haicore.example"),
            service: Some("trainer-head"),
        },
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
        HandOffSpec {
            job_id: Some("4242155"),
            profile: Some("local_gpu"),
            remote: None,
            service: Some("trainer-head"),
        },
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
        HandOffSpec {
            job_id: Some("4242155"),
            profile: Some("haicore"),
            remote: Some(""),
            service: None,
        },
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
        HandOffSpec {
            job_id: Some("4242155"),
            profile: Some("haicore"),
            remote: Some("u@host"),
            service: Some("vllm"),
        },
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
        HandOffSpec {
            job_id: Some("4242155"),
            ..HandOffSpec::default()
        },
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
                HandOffSpec {
                    job_id: id,
                    profile: Some("haicore"),
                    remote: Some("u@host"),
                    service: None,
                },
            )
            .is_err()
        );
    }

    // RemoteLogin supports `--remote=<host>` even without a profile.
    let login_remote_only = build_handoff_argv(
        "hpc-compose",
        HandOffAction::RemoteLogin,
        HandOffSpec {
            remote: Some("u@login.example"),
            ..HandOffSpec::default()
        },
    )
    .unwrap();
    assert_eq!(
        login_remote_only,
        vec!["hpc-compose", "remote", "login", "--remote=u@login.example"]
    );

    let shell = build_handoff_argv(
        "hpc-compose",
        HandOffAction::Shell,
        HandOffSpec {
            job_id: Some("4242155"),
            service: Some("trainer-head"),
            ..HandOffSpec::default()
        },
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
            HandOffSpec {
                job_id: Some("1"),
                ..HandOffSpec::default()
            },
        )
        .is_err()
    );
    assert!(
        build_handoff_argv(
            "hpc-compose",
            HandOffAction::Logs,
            HandOffSpec {
                service: Some("a;rm"),
                ..HandOffSpec::default()
            },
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

    let wez =
        build_terminal_command("/opt/custom/bin/wezterm", Some(&dir_with_space), &argv).unwrap();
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

#[test]
fn terminal_flavor_detects_supported_terminals_and_generic_fallback() {
    assert_eq!(TerminalFlavor::detect("ghostty"), TerminalFlavor::Ghostty);
    assert_eq!(
        TerminalFlavor::detect("/opt/bin/kitty"),
        TerminalFlavor::Kitty
    );
    assert_eq!(TerminalFlavor::detect("wezterm"), TerminalFlavor::WezTerm);
    assert_eq!(
        TerminalFlavor::detect("gnome-terminal"),
        TerminalFlavor::DoubleDash
    );
    assert_eq!(TerminalFlavor::detect("foot"), TerminalFlavor::DoubleDash);
    assert_eq!(
        TerminalFlavor::detect("/usr/bin/foot"),
        TerminalFlavor::DoubleDash
    );
    assert_eq!(TerminalFlavor::detect("iTerm2"), TerminalFlavor::ITerm);
    assert_eq!(
        TerminalFlavor::detect("Terminal.app"),
        TerminalFlavor::AppleTerminal
    );
    assert_eq!(
        TerminalFlavor::detect("terminal"),
        TerminalFlavor::AppleTerminal
    );
    assert_eq!(TerminalFlavor::detect("alacritty"), TerminalFlavor::Generic);
}
