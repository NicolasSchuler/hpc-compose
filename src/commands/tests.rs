
use super::authoring::parse_doctor_timeout;
use super::lifecycle::cancel_requires_confirmation;
use super::observation::merge_logs_service;
use super::reports::pairwise_diff_format;
use super::submission::ensure_run_image_mode_uses_separator;
use super::submission::split_run_service_args;
fn raw_args_request_json_output(raw_args: &[OsString]) -> bool {
    Invocation::capture(raw_args, &mut Vec::new()).requests_json_output()
}

use std::path::Path;

use super::*;

#[test]
fn hidden_completion_endpoint_is_only_top_level_command() {
    let top_level = vec![
        OsString::from("hpc-compose"),
        OsString::from("--profile"),
        OsString::from("dev"),
        OsString::from("__complete-values"),
        OsString::from("--kind"),
        OsString::from("service"),
    ];
    assert_eq!(completion_values_command_index(&top_level), Some(3));

    let user_argument = vec![
        OsString::from("hpc-compose"),
        OsString::from("run"),
        OsString::from("app"),
        OsString::from("--"),
        OsString::from("__complete-values"),
    ];
    assert_eq!(completion_values_command_index(&user_argument), None);
}

#[test]
fn completion_endpoint_is_found_after_every_global_flag_form() {
    let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
    let cases: &[&[&str]] = &[
        &["-f", "compose.yaml"],
        &["--file", "compose.yaml"],
        &["--file=compose.yaml"],
        &["-fcompose.yaml"],
        &["-v"],
        &["-vv"],
        &["-qv"],
        &["--verbose", "--debug"],
        &["-q", "--offline", "--color", "never"],
        &["--profile=dev", "--settings-file", "settings.toml"],
    ];
    for globals in cases {
        let mut raw = args(&["hpc-compose"]);
        raw.extend(args(globals));
        raw.extend(args(&["__complete-values", "--kind", "service"]));
        assert_eq!(
            completion_values_command_index(&raw),
            Some(globals.len() + 1),
            "{globals:?}"
        );
    }
    // An unknown option or a real subcommand first is not the endpoint.
    assert_eq!(
        completion_values_command_index(&args(&["hpc-compose", "-x", "__complete-values"])),
        None
    );
    assert_eq!(
        completion_values_command_index(&args(&["hpc-compose", "logs", "__complete-values"])),
        None
    );
}

#[test]
fn compose_file_source_is_the_environment_only_for_the_inherited_default() {
    let from_env = GlobalCommandOptions {
        files: vec![PathBuf::from("env.yaml")],
        file_from_env: true,
        ..GlobalCommandOptions::default()
    };
    assert!(compose_file_came_from_env(
        &from_env,
        &[PathBuf::from("env.yaml")]
    ));
    // A command that passes no file or a different file is not env-sourced.
    assert!(!compose_file_came_from_env(&from_env, &[]));
    assert!(!compose_file_came_from_env(
        &from_env,
        &[PathBuf::from("other.yaml")]
    ));
    let from_flag = GlobalCommandOptions {
        files: vec![PathBuf::from("flag.yaml")],
        ..GlobalCommandOptions::default()
    };
    assert!(!compose_file_came_from_env(
        &from_flag,
        &[PathBuf::from("flag.yaml")]
    ));
}

#[test]
fn invalid_timeout_flag_values_are_usage_errors() {
    assert_eq!(parse_doctor_timeout("90s").expect("valid"), 90);
    for error in [
        parse_doctor_timeout("soon").expect_err("doctor timeout"),
        parse_timeout_flag("soon", "--timeout", "30s, 10m, or 1h").expect_err("timeout"),
    ] {
        assert_eq!(hpc_compose::exit::exit_code_for(&error), 2, "{error:#}");
        assert!(error.to_string().contains("'soon' must be like"), "{error}");
    }
}

#[test]
fn raw_json_output_detection_ignores_command_payload_after_separator() {
    let json_command = vec![
        OsString::from("hpc-compose"),
        OsString::from("jobs"),
        OsString::from("list"),
        OsString::from("--format"),
        OsString::from("json"),
    ];
    assert!(raw_args_request_json_output(&json_command));

    let payload_args = vec![
        OsString::from("hpc-compose"),
        OsString::from("run"),
        OsString::from("--image"),
        OsString::from("docker://python:3.12"),
        OsString::from("--"),
        OsString::from("python"),
        OsString::from("-c"),
        OsString::from("print('--format json')"),
    ];
    assert!(!raw_args_request_json_output(&payload_args));

    // Like Clap, the last format flag wins in either spelling.
    let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
    assert!(!raw_args_request_json_output(&args(&[
        "hpc-compose",
        "--offline",
        "run",
        "app",
        "echo",
        "--format",
        "json",
    ])));
    assert!(!raw_args_request_json_output(&args(&[
        "hpc-compose",
        "status",
        "--format",
        "json",
        "--format",
        "text",
    ])));
    assert!(!raw_args_request_json_output(&args(&[
        "hpc-compose",
        "status",
        "--format=json",
        "--format=text",
    ])));
    assert!(raw_args_request_json_output(&args(&[
        "hpc-compose",
        "status",
        "--format",
        "text",
        "--format=json",
    ])));
    assert!(raw_args_request_json_output(&args(&[
        "hpc-compose",
        "diff",
        "--jobs",
        "1,2",
        "--matrix-format",
        "json",
        "--",
        "--format",
        "text",
    ])));
}

#[test]
fn flag_helpers_and_strategy_validation_cover_remaining_paths() {
    let options = GlobalCommandOptions {
        invocation: Invocation::capture(
            &[
                OsString::from("hpc-compose"),
                OsString::from("--srun-bin=/opt/slurm/bin/srun"),
                OsString::from("--sbatch-bin"),
                OsString::from("--"),
                OsString::from("--enroot-bin=/ignored/after/separator"),
            ],
            &mut Vec::new(),
        ),
        ..GlobalCommandOptions::default()
    };
    assert!(has_long_flag(&options, "--srun-bin"));
    assert!(has_long_flag(&options, "--sbatch-bin"));
    assert!(!has_long_flag(&options, "--enroot-bin"));

    let container_overrides = crate::cli::ContainerBinArgs {
        enroot_bin: Some("/opt/enroot".to_string()),
        apptainer_bin: None,
        singularity_bin: Some("/opt/singularity".to_string()),
    }
    .into_binary_overrides();
    assert_eq!(container_overrides.enroot.as_deref(), Some("/opt/enroot"));
    assert_eq!(container_overrides.apptainer, None);
    assert_eq!(
        container_overrides.singularity.as_deref(),
        Some("/opt/singularity")
    );

    assert!(!cancel_requires_confirmation(Some("42"), true, false));
    assert!(cancel_requires_confirmation(None, true, false));
    assert!(cancel_requires_confirmation(Some("42"), false, false));
    assert!(cancel_requires_confirmation(Some("42"), true, true));
    assert_eq!(
        runtime::cancel_confirmation_action(runtime::CancelMode::Teardown, Some("42"), true, true),
        "tear down tracked job 42 and purge tracked cache artifacts"
    );
    assert_eq!(
        runtime::cancel_confirmation_action(
            runtime::CancelMode::StopOnly,
            Some("42"),
            false,
            false
        ),
        "cancel untracked job 42"
    );

    let missing_cache_strategy = run_command(Commands::Lifecycle(LifecycleCommand::Cache {
        command: CacheCommands::Prune {
            cache_dir: None,
            age: None,
            all_unused: false,
            dry_run: false,
            yes: false,
            format: None,
        },
    }))
    .expect_err("cache prune should require a strategy");
    assert!(
        missing_cache_strategy
            .to_string()
            .contains("either --age DAYS or --all-unused")
    );

    let conflicting_cache_strategy = run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: None,
                age: Some(1),
                all_unused: true,
                dry_run: false,
                yes: false,
                format: None,
            },
        }),
        Some(PathBuf::from("compose.yaml")),
    )
    .expect_err("cache prune should reject multiple strategies");
    assert!(
        conflicting_cache_strategy
            .to_string()
            .contains("accepts only one strategy")
    );

    let all_unused_without_file = run_command(Commands::Lifecycle(LifecycleCommand::Cache {
        command: CacheCommands::Prune {
            cache_dir: None,
            age: None,
            all_unused: true,
            dry_run: false,
            yes: false,
            format: None,
        },
    }))
    .expect_err("all-unused requires a file");
    assert!(
        all_unused_without_file
            .to_string()
            .contains("requires -f/--file")
    );

    let missing_clean_strategy =
        run_command(Commands::Lifecycle(LifecycleCommand::Clean(Box::default())))
            .expect_err("clean should require a strategy");
    assert!(
        missing_clean_strategy
            .to_string()
            .contains("clean requires either --age DAYS or --all")
    );
}

#[test]
fn run_cli_dispatches_jobs_list() {
    hpc_compose::term::with_test_color_policy(hpc_compose::cli::ColorPolicy::Auto, || {
        run_cli(crate::cli::parse_cli_from(
            &["hpc-compose", "jobs", "list", "--format", "json"].map(OsString::from),
        ))
    })
    .expect("run cli jobs list");
}

#[test]
fn run_service_mode_requires_the_separator_before_the_command() {
    let args = |values: &[&str]| values.iter().map(|v| (*v).to_string()).collect();
    assert_eq!(
        split_run_service_args(args(&["app", "--", "python", "-m", "pytest"]))
            .expect("separator form"),
        (
            "app".to_string(),
            vec!["python".to_string(), "-m".to_string(), "pytest".to_string()]
        )
    );
    // A forwarded `--` inside the command survives.
    assert_eq!(
        split_run_service_args(args(&["app", "--", "env", "--", "x"]))
            .expect("nested separator")
            .1,
        vec!["env".to_string(), "--".to_string(), "x".to_string()]
    );

    let missing = split_run_service_args(args(&["app", "python", "train.py"]))
        .expect_err("missing separator");
    assert!(
            missing
                .to_string()
                .contains("requires -- between the service and its command: hpc-compose run app -- python train.py"),
            "{missing}"
        );
    let misplaced_flag = split_run_service_args(args(&["app", "--watch-mode", "line"]))
        .expect_err("flag after SERVICE");
    assert!(
        misplaced_flag
            .to_string()
            .contains("put hpc-compose flags before SERVICE"),
        "{misplaced_flag}"
    );
    assert!(split_run_service_args(args(&["app", "--"])).is_err());
    assert!(split_run_service_args(args(&["app"])).is_err());
}

#[test]
fn logs_service_positional_and_flag_merge_or_conflict() {
    assert_eq!(
        merge_logs_service(Some("app".into()), None).expect("positional"),
        Some("app".to_string())
    );
    assert_eq!(
        merge_logs_service(None, Some("app".into())).expect("flag"),
        Some("app".to_string())
    );
    assert_eq!(
        merge_logs_service(Some("app".into()), Some("app".into())).expect("same"),
        Some("app".to_string())
    );
    let conflict =
        merge_logs_service(Some("app".into()), Some("db".into())).expect_err("different services");
    assert!(conflict.to_string().contains("two different services"));
}

#[test]
fn pairwise_diff_rejects_csv_but_keeps_text_json_and_markdown() {
    assert_eq!(
        pairwise_diff_format(Some(CsvOutputFormat::Json), false).expect("json"),
        Some(runtime::DiffOutputFormat::Json)
    );
    assert_eq!(
        pairwise_diff_format(Some(CsvOutputFormat::Markdown), false).expect("markdown"),
        Some(runtime::DiffOutputFormat::Markdown)
    );
    assert_eq!(
        pairwise_diff_format(Some(CsvOutputFormat::Markdown), true).expect("against-spec md"),
        Some(runtime::DiffOutputFormat::Markdown)
    );
    assert_eq!(pairwise_diff_format(None, true).expect("default"), None);
    let pairwise =
        pairwise_diff_format(Some(CsvOutputFormat::Csv), false).expect_err("pairwise csv");
    assert!(
        pairwise
            .to_string()
            .contains("pairwise diff does not support --format csv")
    );
    let against =
        pairwise_diff_format(Some(CsvOutputFormat::Csv), true).expect_err("against-spec csv");
    assert!(
        against
            .to_string()
            .contains("diff --against-spec does not support")
    );
}

#[test]
fn environment_file_default_is_not_an_explicit_file_flag() {
    let from_flag = GlobalCommandOptions {
        files: vec![PathBuf::from("compose.yaml")],
        ..GlobalCommandOptions::default()
    };
    assert!(explicit_file_flag(&from_flag));
    let from_env = GlobalCommandOptions {
        files: vec![PathBuf::from("compose.yaml")],
        file_from_env: true,
        ..GlobalCommandOptions::default()
    };
    assert!(!explicit_file_flag(&from_env));
    assert!(!explicit_file_flag(&GlobalCommandOptions::default()));
}

#[test]
fn detail_views_open_with_verbose_or_debug() {
    assert!(!detail_enabled(&GlobalCommandOptions::default()));
    assert!(detail_enabled(&GlobalCommandOptions {
        verbose: 1,
        ..GlobalCommandOptions::default()
    }));
    assert!(detail_enabled(&GlobalCommandOptions {
        debug: true,
        ..GlobalCommandOptions::default()
    }));
}

#[test]
fn run_image_mode_accepts_huggingface_cli_bin_value_before_separator() {
    let options = GlobalCommandOptions {
        invocation: Invocation::capture(
            &[
                OsString::from("hpc-compose"),
                OsString::from("run"),
                OsString::from("--image"),
                OsString::from("ubuntu:24.04"),
                OsString::from("--huggingface-cli-bin"),
                OsString::from("/opt/bin/hf"),
                OsString::from("--"),
                OsString::from("echo"),
                OsString::from("hi"),
            ],
            &mut Vec::new(),
        ),
        ..GlobalCommandOptions::default()
    };
    ensure_run_image_mode_uses_separator(&options)
        .expect("--huggingface-cli-bin value should not be mistaken for a service name");
}

#[test]
fn offline_allows_doctor_phases_while_rejecting_other_doctor_probes() {
    let phases_cmd =
        Commands::Authoring(AuthoringCommand::Doctor(Box::new(crate::cli::DoctorArgs {
            command: Some(DoctorCommands::Phases(Box::new(crate::cli::PhasesArgs {
                service: None,
                log_file: PathBuf::from("trainer.log"),
                format: None,
            }))),
            ..Default::default()
        })));
    assert_eq!(offline_rejection_reason(&phases_cmd), None);

    let general_doctor = Commands::Authoring(AuthoringCommand::Doctor(Box::default()));
    assert!(offline_rejection_reason(&general_doctor).is_some());
}

#[test]
fn offline_allows_stats_markdown_and_archived_jobs_list_with_status() {
    let parse = |argv: &[&str]| {
        crate::cli::parse_cli_from(&argv.iter().map(OsString::from).collect::<Vec<_>>()).command
    };

    assert_eq!(
        offline_rejection_reason(&parse(&["hpc-compose", "stats", "--format", "markdown"])),
        None,
        "stats --format markdown must be allowed offline"
    );
    assert!(
        offline_rejection_reason(&parse(&[
            "hpc-compose",
            "stats",
            "--format",
            "markdown",
            "--remote=login01"
        ]))
        .is_some(),
        "stats --format markdown --remote must still be rejected offline"
    );
    assert!(
        offline_rejection_reason(&parse(&["hpc-compose", "stats", "--format", "json"])).is_some(),
        "live stats --format json without archive-root remains rejected offline"
    );
    assert_eq!(
        offline_rejection_reason(&parse(&[
            "hpc-compose",
            "jobs",
            "list",
            "--archive-root",
            "/tmp/archive",
            "--with-status"
        ])),
        None,
        "jobs list --archive-root --with-status must be allowed offline"
    );
    assert!(
        offline_rejection_reason(&parse(&["hpc-compose", "jobs", "list", "--with-status"]))
            .is_some(),
        "live jobs list --with-status without archive-root remains rejected offline"
    );
}

#[test]
fn invocation_uses_structured_format_recognizes_matrix_format_and_last_flag_precedence() {
    let opts_for = |argv: &[&str]| GlobalCommandOptions {
        invocation: Invocation::capture(
            &argv.iter().map(OsString::from).collect::<Vec<_>>(),
            &mut Vec::new(),
        ),
        ..GlobalCommandOptions::default()
    };

    assert!(invocation_uses_structured_format(&opts_for(&[
        "hpc-compose",
        "diff",
        "--jobs",
        "1,2",
        "--matrix-format",
        "json",
    ])));
    assert!(invocation_uses_structured_format(&opts_for(&[
        "hpc-compose",
        "diff",
        "--jobs",
        "1,2",
        "--matrix-format=csv",
    ])));
    assert!(!invocation_uses_structured_format(&opts_for(&[
        "hpc-compose",
        "diff",
        "--jobs",
        "1,2",
        "--matrix-format",
        "json",
        "--format",
        "text",
    ])));
    assert!(!invocation_uses_structured_format(&opts_for(&[
        "hpc-compose",
        "run",
        "app",
        "--",
        "--matrix-format",
        "json",
    ])));
}

#[test]
fn relative_parent_display_and_parent_compose_announcement_cover_paths() {
    assert_eq!(
        crate::path_util::relative_path_from(
            Path::new("/work/project/compose.yaml"),
            Path::new("/work/project/sub/deep"),
        ),
        "../../compose.yaml"
    );
    assert_eq!(
        crate::path_util::relative_path_from(
            Path::new("alpha/compose.yaml"),
            Path::new("beta/sub"),
        ),
        "alpha/compose.yaml"
    );

    let temp = tempfile::tempdir().unwrap();
    let parent_dir = temp.path();
    let child_dir = parent_dir.join("nested");
    std::fs::create_dir_all(&child_dir).unwrap();
    let compose = parent_dir.join("compose.yaml");
    std::fs::write(
        &compose,
        "services:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
    )
    .unwrap();
    let ctx = resolve_with_compose_files(
        &ResolveRequest {
            cwd: child_dir,
            ..Default::default()
        },
        &[],
    )
    .unwrap();
    assert_eq!(ctx.compose_file.source, ValueSource::Builtin);

    // Text invocation exercises the stderr announcement path.
    let text_opts = GlobalCommandOptions::default();
    maybe_announce_parent_compose_file(&text_opts, &ctx);

    // Structured output invocation suppresses the stderr announcement.
    let json_opts = GlobalCommandOptions {
        invocation: Invocation::capture(
            &["hpc-compose", "plan", "--format", "json"].map(OsString::from),
            &mut Vec::new(),
        ),
        ..GlobalCommandOptions::default()
    };
    maybe_announce_parent_compose_file(&json_opts, &ctx);
}

#[test]
fn write_all_ignoring_broken_pipe_swallows_broken_pipe_and_propagates_other_errors() {
    struct FailingWriter(std::io::ErrorKind);

    impl std::io::Write for FailingWriter {
        fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::new(self.0, "simulated write failure"))
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut buf = Vec::new();
    write_all_ignoring_broken_pipe(&mut buf, b"hello", "write failed")
        .expect("normal write succeeds");
    assert_eq!(buf, b"hello");

    write_all_ignoring_broken_pipe(
        &mut FailingWriter(std::io::ErrorKind::BrokenPipe),
        b"hello",
        "write failed",
    )
    .expect("broken pipe returns Ok");

    let err = write_all_ignoring_broken_pipe(
        &mut FailingWriter(std::io::ErrorKind::PermissionDenied),
        b"hello",
        "failed to write output",
    )
    .expect_err("non-broken-pipe error propagates");
    assert!(
        err.to_string().contains("failed to write output"),
        "{err:#}"
    );
}

#[test]
fn effective_format_and_completion_endpoint_stop_at_double_dash() {
    let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
    assert_eq!(
        crate::cli::effective_format_from_raw_args(&args(&[
            "hpc-compose",
            "run",
            "--",
            "--format",
            "json"
        ])),
        None
    );
    assert_eq!(
        completion_values_command_index(&args(&["hpc-compose", "--", "__complete-values"])),
        None
    );
}

#[test]
fn run_completion_values_from_raw_args_parses_all_flag_forms_and_env_default() {
    let _lock = crate::test_support::env_lock().lock().expect("env lock");
    let prev_file = env::var_os("HPC_COMPOSE_FILE");
    let temp = tempfile::tempdir().unwrap();
    let compose = temp.path().join("compose.yaml");
    let settings = temp.path().join("settings.toml");
    std::fs::write(
        &compose,
        "services:\n  alpha:\n    image: alpine:3.20\n    command: [echo, hi]\n",
    )
    .unwrap();
    std::fs::write(&settings, "").unwrap();

    let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
    let compose_str = compose.to_str().unwrap();
    let settings_str = settings.to_str().unwrap();

    // Separate-token flags
    let handled = run_completion_values_from_raw_args(&args(&[
        "hpc-compose",
        "--profile",
        "dev",
        "--settings-file",
        settings_str,
        "-f",
        compose_str,
        "--quiet",
        "--offline",
        "__complete-values",
        "--kind",
        "service",
        "--job-id",
        "42",
        "--prefix",
        "a",
    ]))
    .expect("separate-token completion");
    assert!(handled);

    // Inline `=` and short `-f<path>` forms
    let handled_inline = run_completion_values_from_raw_args(&args(&[
        "hpc-compose",
        "--profile=dev",
        &format!("--settings-file={settings_str}"),
        &format!("-f{compose_str}"),
        "__complete-values",
        "--kind=service",
        "--job-id=42",
        "--prefix=a",
    ]))
    .expect("inline completion");
    assert!(handled_inline);

    // Missing --kind and trailing flags missing their values are rejected.
    let err = run_completion_values_from_raw_args(&args(&["hpc-compose", "__complete-values"]))
        .expect_err("missing kind");
    assert!(err.to_string().contains("requires --kind"));
    assert!(
        run_completion_values_from_raw_args(&args(&[
            "hpc-compose",
            "__complete-values",
            "--prefix",
        ]))
        .is_err()
    );
    assert!(
        run_completion_values_from_raw_args(&args(
            &["hpc-compose", "__complete-values", "--file",]
        ))
        .is_err()
    );
    assert!(
        run_completion_values_from_raw_args(&args(
            &["hpc-compose", "__complete-values", "--kind",]
        ))
        .is_err()
    );

    // Environment fallback HPC_COMPOSE_FILE
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var("HPC_COMPOSE_FILE", &compose);
    }
    let handled_env = run_completion_values_from_raw_args(&args(&[
        "hpc-compose",
        "__complete-values",
        "--kind",
        "service",
    ]));
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        match prev_file {
            Some(v) => env::set_var("HPC_COMPOSE_FILE", v),
            None => env::remove_var("HPC_COMPOSE_FILE"),
        }
    }
    assert!(handled_env.expect("env file completion"));
}

#[test]
fn offline_rejection_reason_covers_submission_access_lifecycle_and_report_variants() {
    let parse = |argv: &[&str]| {
        crate::cli::parse_cli_from(&argv.iter().map(OsString::from).collect::<Vec<_>>()).command
    };

    let rejected: &[&[&str]] = &[
        &["hpc-compose", "prepare"],
        &["hpc-compose", "test"],
        &["hpc-compose", "dev"],
        &["hpc-compose", "alloc"],
        &["hpc-compose", "diff", "1", "2"],
        &["hpc-compose", "diff", "1", "2", "--remote=login01"],
        &["hpc-compose", "artifacts", "--remote=login01"],
        &["hpc-compose", "pull", "--remote=login01"],
        &["hpc-compose", "watch", "--remote=login01"],
        &["hpc-compose", "debug", "--remote=login01"],
        &["hpc-compose", "remote", "login"],
        &["hpc-compose", "cancel", "--remote=login01"],
        &["hpc-compose", "restart", "app"],
        &["hpc-compose", "run", "app", "--", "echo", "hi"],
        &[
            "hpc-compose",
            "shell",
            "--service",
            "app",
            "--remote=login01",
        ],
        &["hpc-compose", "shell", "--service", "app"],
        &["hpc-compose", "reach", "app"],
        &["hpc-compose", "jobs", "list", "--all-profiles"],
    ];
    for argv in rejected {
        assert!(
            offline_rejection_reason(&parse(argv)).is_some(),
            "expected offline rejection for {argv:?}"
        );
    }

    let allowed: &[&[&str]] = &[
        &["hpc-compose", "diff", "1", "2", "--svg", "out.svg"],
        &["hpc-compose", "diff", "1", "2", "--open"],
        &["hpc-compose", "artifacts"],
        &["hpc-compose", "pull"],
        &["hpc-compose", "remote", "status"],
        &["hpc-compose", "remote", "logout"],
    ];
    for argv in allowed {
        assert_eq!(
            offline_rejection_reason(&parse(argv)),
            None,
            "expected offline allowance for {argv:?}"
        );
    }
}
