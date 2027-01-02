use super::*;

fn args(values: &[&str]) -> Vec<OsString> {
    values.iter().map(OsString::from).collect()
}

#[test]
fn early_color_policy_accepts_global_forms_and_last_value() {
    assert_eq!(
        color_policy_from_raw_args(&args(&[
            "hpc-compose",
            "plan",
            "--color=always",
            "--color",
            "never",
        ])),
        ColorPolicy::Never
    );
    assert_eq!(
        color_policy_from_raw_args(&args(&["hpc-compose", "--color", "always", "--help"])),
        ColorPolicy::Always
    );
    assert_eq!(
        color_policy_from_raw_args(&args(&["hpc-compose", "--help"])),
        ColorPolicy::Auto
    );
}

#[test]
fn empty_environment_defaults_drop_only_their_own_env_binding() {
    let env_of = |command: &clap::Command, id: &str| {
        command
            .get_arguments()
            .find(|arg| arg.get_id() == id)
            .and_then(|arg| arg.get_env().map(|name| name.to_os_string()))
    };
    let untouched = ignore_empty_env_defaults(build_cli_command(), |_| false);
    for (id, variable) in EMPTY_MEANS_UNSET_ENV_DEFAULTS {
        assert_eq!(env_of(&untouched, id), Some(OsString::from(variable)));
    }

    let cleared = ignore_empty_env_defaults(build_cli_command(), |name| {
        name == "HPC_COMPOSE_FILE" || name == "HPC_COMPOSE_PROFILE"
    });
    assert_eq!(env_of(&cleared, "file"), None);
    assert_eq!(env_of(&cleared, "profile"), None);
    assert_eq!(
        env_of(&cleared, "settings_file"),
        Some(OsString::from("HPC_COMPOSE_SETTINGS_FILE"))
    );
    assert_eq!(
        env_of(&cleared, "offline"),
        Some(OsString::from("HPC_COMPOSE_OFFLINE"))
    );
}

#[test]
fn invalid_early_color_value_is_left_for_clap_to_report() {
    assert_eq!(
        color_policy_from_raw_args(&args(&["hpc-compose", "--color=surprise", "--help"])),
        ColorPolicy::Auto
    );
}

#[test]
fn early_color_policy_stops_at_the_forwarded_argv_separator() {
    assert_eq!(
        color_policy_from_raw_args(&args(&[
            "hpc-compose",
            "--color",
            "always",
            "run",
            "service",
            "--",
            "child",
            "--color=never",
        ])),
        ColorPolicy::Always
    );
    assert_eq!(
        color_policy_from_raw_args(&args(&[
            "hpc-compose",
            "run",
            "service",
            "--",
            "child",
            "--color=always",
        ])),
        ColorPolicy::Auto
    );
}

#[test]
fn clustered_global_files_expand_for_remote_forwarding_only_before_the_workload() {
    let raw = args(&[
        "hpc-compose",
        "-qfbase.yaml",
        "shell",
        "-qf",
        "overlay.yaml",
        "--service",
        "svc",
        "--",
        "-qfapp.yaml",
    ]);
    let mut files = Vec::new();
    let invocation = Invocation::capture(&raw, &mut files);
    assert_eq!(
        files,
        [PathBuf::from("base.yaml"), PathBuf::from("overlay.yaml")]
    );
    assert_eq!(
        invocation.arguments(),
        args(&[
            "-q",
            "-f=base.yaml",
            "shell",
            "-q",
            "-f",
            "overlay.yaml",
            "--service",
            "svc"
        ])
    );
    assert_eq!(invocation.payload, args(&["--", "-qfapp.yaml"]));
}

#[test]
fn explicit_compose_files_preserve_straddling_order_and_ignore_payload() {
    let tree = cached_cli_scan_tree();
    let collect = |argv: &[&str]| {
        let os = args(argv);
        let mut out = Vec::new();
        let _ = tree.scan_with_files(&os[1..], |_, _, path| out.push(PathBuf::from(path)));
        out
    };

    assert_eq!(
        collect(&[
            "hpc-compose",
            "-f",
            "base.yaml",
            "context",
            "-f",
            "overlay.yaml",
            "--file=extra.yaml",
            "-fattached.yaml",
        ]),
        vec![
            PathBuf::from("base.yaml"),
            PathBuf::from("overlay.yaml"),
            PathBuf::from("extra.yaml"),
            PathBuf::from("attached.yaml"),
        ]
    );
    assert_eq!(
        collect(&[
            "hpc-compose",
            "-f",
            "base.yaml",
            "jobs",
            "list",
            "-f",
            "overlay.yaml",
        ]),
        vec![PathBuf::from("base.yaml"), PathBuf::from("overlay.yaml")]
    );
    // Trailing payload of `shell` and `run` (even without `--`) must never leak `-f`.
    assert_eq!(
        collect(&[
            "hpc-compose",
            "-f",
            "base.yaml",
            "shell",
            "--service",
            "app",
            "curl",
            "-fsSL",
            "https://example.com",
        ]),
        vec![PathBuf::from("base.yaml")]
    );
    assert_eq!(
        collect(&[
            "hpc-compose",
            "-f",
            "base.yaml",
            "run",
            "train",
            "python",
            "-f",
            "not-a-compose.yaml",
        ]),
        vec![PathBuf::from("base.yaml")]
    );
    // Full `parse_cli_from` preserves both straddling files in exact order.
    let parsed = parse_cli_from(&args(&[
        "hpc-compose",
        "-f",
        "base.yaml",
        "context",
        "-f",
        "overlay.yaml",
    ]));
    assert_eq!(
        parsed.file,
        vec![PathBuf::from("base.yaml"), PathBuf::from("overlay.yaml")]
    );
    assert!(!parsed.file_from_env);
}

#[test]
fn find_trailing_payload_start_handles_separator_and_bare_trailing_commands() {
    let to_vec = |items: &[&str]| items.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(
        find_trailing_payload_start(&to_vec(&[
            "shell",
            "--service",
            "app",
            "--remote",
            "hostname",
        ])),
        Some(4)
    );
    assert_eq!(
        find_trailing_payload_start(&to_vec(&[
            "shell",
            "--service",
            "app",
            "curl",
            "-fsSL",
            "https://example.com",
        ])),
        Some(3)
    );
    assert_eq!(
        find_trailing_payload_start(&to_vec(&["shell", "--service", "app", "--", "-f", "foo",])),
        Some(3)
    );
    assert_eq!(
        find_trailing_payload_start(&to_vec(&["jobs", "list", "--all-profiles"])),
        None
    );
}

#[test]
fn trailing_hyphen_values_stop_flag_and_file_scanning_at_unknown_flags() {
    let to_vec = |items: &[&str]| items.iter().map(|s| s.to_string()).collect::<Vec<_>>();

    // 1. Unknown long flag at `run`'s trailing-var-arg boundary starts the payload before `--`.
    assert_eq!(
        find_trailing_payload_start(&to_vec(&[
            "run",
            "--image",
            "ubuntu:24.04",
            "--bogus",
            "--",
            "echo",
            "hi",
        ])),
        Some(3)
    );
    let raw_run = args(&[
        "hpc-compose",
        "run",
        "--image",
        "ubuntu:24.04",
        "--bogus",
        "--",
        "echo",
        "hi",
    ]);
    let mut run_files = Vec::new();
    let run_inv = Invocation::capture(&raw_run, &mut run_files);
    assert!(run_files.is_empty());
    assert_eq!(
        run_inv.arguments(),
        args(&["run", "--image", "ubuntu:24.04"])
    );
    assert_eq!(run_inv.payload, args(&["--bogus", "--", "echo", "hi"]));

    // 2. Unknown short flag at `shell`'s trailing-var-arg boundary starts the payload so a
    //    subsequent `-f` is not captured as a compose file.
    let raw_shell_short = args(&[
        "hpc-compose",
        "-f",
        "base.yaml",
        "shell",
        "--service",
        "app",
        "-x",
        "-f",
        "not-compose.yaml",
    ]);
    let mut shell_files = Vec::new();
    let shell_short_inv = Invocation::capture(&raw_shell_short, &mut shell_files);
    assert_eq!(shell_files, vec![PathBuf::from("base.yaml")]);
    assert_eq!(
        shell_short_inv.arguments(),
        args(&["-f", "base.yaml", "shell", "--service", "app"])
    );
    assert_eq!(
        shell_short_inv.payload,
        args(&["-x", "-f", "not-compose.yaml"])
    );
    assert_eq!(
        find_trailing_payload_start(&to_vec(&[
            "shell",
            "--service",
            "app",
            "-x",
            "-f",
            "not-compose.yaml",
        ])),
        Some(3)
    );

    // 3. Unknown long flag at `shell`'s trailing-var-arg boundary prevents subsequent
    //    `--format=json` and `--color=always` from leaking into early presentation/flags.
    let raw_shell_long = args(&[
        "hpc-compose",
        "shell",
        "--service",
        "app",
        "--bogus",
        "--format=json",
        "--color=always",
    ]);
    let mut long_files = Vec::new();
    let shell_long_inv = Invocation::capture(&raw_shell_long, &mut long_files);
    assert!(long_files.is_empty());
    assert_eq!(
        shell_long_inv.arguments(),
        args(&["shell", "--service", "app"])
    );
    assert_eq!(
        shell_long_inv.payload,
        args(&["--bogus", "--format=json", "--color=always"])
    );
    assert_eq!(
        color_policy_from_raw_args(&shell_long_inv.flags),
        ColorPolicy::Auto
    );

    // Known built-in flags (`--help`, `-h`) are still recognized as CLI flags, not payload.
    assert_eq!(
        find_trailing_payload_start(&to_vec(&["shell", "--service", "app", "--help"])),
        None
    );
    assert_eq!(
        find_trailing_payload_start(&to_vec(&["shell", "--service", "app", "-h"])),
        None
    );
}

#[test]
fn subcommand_long_help_omits_short_help_hint_and_preserves_examples() {
    let mut root = build_cli_command().term_width(120);
    root.build();
    let short_hint = "run with --help for tool overrides and remote flags";

    for name in ["up", "plan", "render", "cache"] {
        let sub = root
            .find_subcommand_mut(name)
            .unwrap_or_else(|| panic!("missing subcommand {name}"));
        let short = sub.render_help().to_string();
        let long = sub.render_long_help().to_string();
        assert!(
            short.contains(short_hint),
            "short help for `{name}` should include compact-help hint:\n{short}"
        );
        assert!(
            !long.contains(short_hint),
            "long help for `{name}` must not tell users to run --help:\n{long}"
        );
    }

    // Subcommands with existing after-help examples still preserve them in `--help`.
    let plan = root.find_subcommand_mut("plan").expect("plan");
    let plan_long = plan.render_long_help().to_string();
    assert!(
        plan_long.contains("Examples:"),
        "long help for `plan` should preserve its examples section:\n{plan_long}"
    );

    // Nested subcommands (such as `cache prune`) also keep the hint out of `--help`.
    let prune = root
        .find_subcommand_mut("cache")
        .expect("cache")
        .find_subcommand_mut("prune")
        .expect("cache prune");
    let prune_short = prune.render_help().to_string();
    let prune_long = prune.render_long_help().to_string();
    assert!(prune_short.contains(short_hint), "{prune_short}");
    assert!(!prune_long.contains(short_hint), "{prune_long}");
}

#[test]
fn subcommand_help_detection_skips_option_values_and_handles_nested_help() {
    assert!(!asks_for_subcommand_help(&args(&[
        "hpc-compose",
        "--profile",
        "status",
        "--help",
    ])));
    assert!(!asks_for_subcommand_help(&args(&[
        "hpc-compose",
        "-f",
        "up",
        "--help",
    ])));
    assert!(!asks_for_subcommand_help(&args(&["hpc-compose", "help"])));
    assert!(asks_for_subcommand_help(&args(&[
        "hpc-compose",
        "--color=never",
        "help",
        "up",
    ])));
    assert!(asks_for_subcommand_help(&args(&[
        "hpc-compose",
        "jobs",
        "help",
        "list",
    ])));
    assert!(asks_for_subcommand_help(&args(&[
        "hpc-compose",
        "up",
        "--help",
    ])));
}

#[test]
fn improve_subcommand_tip_scopes_moved_commands_and_finds_short_swaps() {
    let run_err = |argv: &[&str]| {
        let raw = args(argv);
        let mut cmd = build_cli_command();
        let mut err = cmd
            .try_get_matches_from_mut(&raw)
            .expect_err("expected clap error");
        improve_subcommand_tip(&cmd, &raw, &mut err);
        err.to_string()
    };

    // Case-insensitive root moved command works.
    let moved = run_err(&["hpc-compose", "SUBMIT"]);
    assert!(moved.contains("is now 'hpc-compose up'"), "{moved}");

    // Nested invalid subcommand must NOT fire top-level MOVED_COMMANDS.
    let nested = run_err(&["hpc-compose", "jobs", "submit"]);
    assert!(
        !nested.contains("is now 'hpc-compose up'"),
        "nested subcommand triggered root moved tip:\n{nested}"
    );

    // Short 2-letter transpositions suggest the transposed command first.
    let pu = run_err(&["hpc-compose", "pu"]);
    assert!(pu.contains("'up'"), "{pu}");
    let sp = run_err(&["hpc-compose", "sp"]);
    assert!(sp.contains("'ps'"), "{sp}");
}

#[test]
fn default_sigpipe_is_limited_to_pure_read_only_stdout_commands() {
    let parse_command = |argv: &[&str]| -> Commands { parse_cli_from(&args(argv)).command };

    for allowed in [
        &["hpc-compose", "plan"][..],
        &["hpc-compose", "render"][..],
        &["hpc-compose", "validate"][..],
        &["hpc-compose", "config"][..],
        &["hpc-compose", "context"][..],
        &["hpc-compose", "inspect"][..],
        &["hpc-compose", "explain"][..],
        &["hpc-compose", "lint"][..],
        &["hpc-compose", "lint", "--fix", "--dry-run"][..],
        &["hpc-compose", "lint", "--migrate", "--dry-run"][..],
        &["hpc-compose", "prompt"][..],
        &["hpc-compose", "cache", "list"][..],
        &["hpc-compose", "cache", "inspect"][..],
    ] {
        let cmd = parse_command(allowed);
        assert!(
            cmd.allows_default_sigpipe(),
            "read-only command {allowed:?} should allow SIG_DFL SIGPIPE"
        );
    }

    for guarded in [
        &["hpc-compose", "up"][..],
        &["hpc-compose", "watch"][..],
        &["hpc-compose", "down"][..],
        &["hpc-compose", "cancel"][..],
        &["hpc-compose", "notebook"][..],
        &["hpc-compose", "dev"][..],
        &["hpc-compose", "run", "app", "--", "true"][..],
        &["hpc-compose", "prepare"][..],
        &["hpc-compose", "render", "-o", "job.sbatch"][..],
        &["hpc-compose", "lint", "--fix"][..],
        &["hpc-compose", "lint", "--migrate"][..],
        &["hpc-compose", "schema"][..],
        &["hpc-compose", "completions", "bash"][..],
        &["hpc-compose", "cache", "prune", "--all-unused"][..],
        &["hpc-compose", "remote", "status"][..],
    ] {
        let cmd = parse_command(guarded);
        assert!(
            !cmd.allows_default_sigpipe(),
            "stateful/interactive/broken-pipe-handled command {guarded:?} must keep SIG_IGN"
        );
    }
}
