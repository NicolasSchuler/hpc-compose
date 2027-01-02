//! CLI-level remote delegation tests covering flag forwarding, follow-up hints,
//! spec diff over SSH, remote jobs export, and session CLI wrappers.

use super::common::{DiffOutputFormat, JobsExportCliOptions, MetricsOverrides};
use super::remote::{
    FollowupAdjustments, RemoteUpOptions, enrich_spec_diff_remote_error, forwarded_up_flags,
    remote_diff_against_spec, remote_followup_hints, remote_followup_to, remote_jobs_export,
    remote_login, remote_logout, remote_protect_filters,
};
use crate::cli::Invocation;
use crate::remote::{
    FollowupArgRewrite, FollowupEnvDefaults, RemoteFollowupTarget, combine_remote_env_prefix,
    rendered_script_protect_filter, rewrite_followup_args_many,
};
use anyhow::anyhow;
use hpc_compose::cli::{HoldOnExit, OutputFormat, RemoteInstallMode, WatchMode};
use hpc_compose::context::{ResolveRequest, Settings, resolve, write_settings};
use std::fs;

fn remote_options() -> RemoteUpOptions {
    RemoteUpOptions {
        keep_failed_prep: false,
        skip_prepare: false,
        force_rebuild: false,
        no_preflight: false,
        allow_resume_changes: false,
        resume_diff_only: false,
        dry_run: false,
        detach: false,
        format: None,
        print_endpoints: false,
        watch_mode: WatchMode::Auto,
        hold_on_exit: HoldOnExit::Failure,
        notify: None,
        no_receipt: false,
        quiet: false,
        install_mode: RemoteInstallMode::Auto,
        metrics_overrides: MetricsOverrides::default(),
        prepare_verbose: false,
        yes: false,
        parent_job: None,
        relation: crate::cli::LineageRelationArg::Rerun,
        wrap: Vec::new(),
    }
}

fn rewrite_followup_args_cli(
    raw: &[String],
    spec_rel: &str,
    staged_settings_rel: Option<&str>,
    env_defaults: FollowupEnvDefaults<'_>,
    rewrite: FollowupArgRewrite,
) -> Vec<String> {
    let (flags, workload) =
        raw.split_at(crate::cli::find_trailing_payload_start(raw).unwrap_or(raw.len()));
    rewrite_followup_args_many(
        flags,
        workload,
        &[spec_rel.to_string()],
        staged_settings_rel,
        env_defaults,
        rewrite,
    )
}

#[test]
fn forwarded_flags_force_line_mode_preserve_options_and_reject_tui() {
    assert_eq!(
        forwarded_up_flags(remote_options()).unwrap(),
        vec!["--watch-mode", "line"]
    );
    assert_eq!(
        forwarded_up_flags(RemoteUpOptions {
            detach: true,
            ..remote_options()
        })
        .unwrap(),
        vec!["--detach"]
    );
    let flags = forwarded_up_flags(RemoteUpOptions {
        keep_failed_prep: true,
        skip_prepare: true,
        force_rebuild: true,
        no_preflight: true,
        allow_resume_changes: true,
        resume_diff_only: true,
        dry_run: true,
        detach: true,
        format: Some(OutputFormat::Json),
        print_endpoints: true,
        watch_mode: WatchMode::Line,
        hold_on_exit: HoldOnExit::Always,
        notify: None,
        no_receipt: true,
        quiet: false,
        install_mode: RemoteInstallMode::Auto,
        metrics_overrides: MetricsOverrides {
            disable: false,
            interval_seconds: Some(2),
        },
        prepare_verbose: true,
        yes: true,
        parent_job: Some("12345_0".to_string()),
        relation: crate::cli::LineageRelationArg::Rerun,
        wrap: vec!["nsys".to_string()],
    })
    .unwrap();
    assert!(flags.contains(&"--keep-failed-prep".to_string()));
    assert!(flags.contains(&"--prepare-verbose".to_string()));
    assert!(flags.contains(&"--metrics-interval".to_string()));
    assert!(flags.contains(&"--parent-job".to_string()));
    assert!(flags.contains(&"--wrap".to_string()));
    assert!(!flags.contains(&"--no-receipt".to_string()));

    let watched_no_receipt = forwarded_up_flags(RemoteUpOptions {
        no_receipt: true,
        notify: Some(crate::cli::TerminalNotificationMode::Osc),
        metrics_overrides: MetricsOverrides {
            disable: true,
            ..Default::default()
        },
        ..remote_options()
    })
    .unwrap();
    assert!(watched_no_receipt.contains(&"--no-receipt".to_string()));
    assert!(watched_no_receipt.contains(&"--notify=osc".to_string()));
    assert!(watched_no_receipt.contains(&"--no-metrics".to_string()));

    let err = forwarded_up_flags(RemoteUpOptions {
        watch_mode: WatchMode::Tui,
        ..remote_options()
    })
    .unwrap_err()
    .to_string();
    assert!(err.contains("--watch-mode tui"));

    let bad_parent = forwarded_up_flags(RemoteUpOptions {
        parent_job: Some("12345; touch /tmp/pwned".to_string()),
        detach: true,
        ..remote_options()
    })
    .expect_err("must reject metacharacters in --parent-job");
    assert!(bad_parent.to_string().contains("--parent-job"));
}

#[test]
fn remote_followup_hints_substitute_job_id_overlays_and_quote_spaces() {
    let with_id = remote_followup_hints(
        "vy3326@haicore.scc.kit.edu",
        &["hpc/uv.hpc-compose.yaml".to_string()],
        None,
        Some("1653779"),
    );
    assert!(with_id.contains(
        "hpc-compose stats  --remote=vy3326@haicore.scc.kit.edu -f hpc/uv.hpc-compose.yaml --job-id 1653779"
    ));
    assert!(with_id.contains(
        "Stop the job:\n  hpc-compose cancel --remote=vy3326@haicore.scc.kit.edu -f hpc/uv.hpc-compose.yaml --job-id 1653779"
    ));

    let with_overlays = remote_followup_hints(
        "login01",
        &["base.yaml".to_string(), "haicore.yaml".to_string()],
        Some("haicore"),
        Some("42"),
    );
    assert!(with_overlays.contains(
        "hpc-compose status --remote=login01 -f base.yaml -f haicore.yaml --profile haicore --job-id 42"
    ));

    let placeholder = remote_followup_hints("host", &["c.yaml".to_string()], None, None);
    assert!(placeholder.contains("--job-id <job-id>"));

    let spaced = remote_followup_hints(
        "login01",
        &["my specs/app's compose.yaml".to_string()],
        None,
        Some("42"),
    );
    assert!(spaced.contains(
        "hpc-compose status --remote=login01 -f 'my specs/app'\"'\"'s compose.yaml' --job-id 42"
    ));
}

#[test]
fn combine_remote_env_prefix_merges_notify_and_delegated_hint_assignments() {
    let hint_env = super::run_receipt::remote_hint_env_assignments(
        "user@login",
        &["local/compose.yaml".to_string()],
        Some("gpu"),
    );
    let combined = combine_remote_env_prefix(
        Some("env HPC_COMPOSE_FORCE_NOTIFY=1 HPC_COMPOSE_NOTIFY_DIALECT=osc9"),
        &hint_env,
    )
    .expect("combined prefix");
    assert!(combined.starts_with("env "), "{combined}");
    assert_eq!(combined.matches("env ").count(), 1, "{combined}");
    assert!(
        combined.contains("HPC_COMPOSE_FORCE_NOTIFY=1")
            && combined.contains("HPC_COMPOSE_HINT_REMOTE='user@login'")
            && combined.contains("HPC_COMPOSE_HINT_FILES='[\"local/compose.yaml\"]'")
            && combined.contains("HPC_COMPOSE_HINT_PROFILE='gpu'"),
        "{combined}"
    );
}

#[test]
fn rewrite_followup_args_cli_preserves_bare_shell_trailing_payload_without_separator() {
    let raw = vec![
        "shell".to_string(),
        "--service".to_string(),
        "app".to_string(),
        "--remote".to_string(),
        "curl".to_string(),
        "-fsSL".to_string(),
        "https://example.com".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args_cli(
            &raw,
            "compose.yaml",
            None,
            FollowupEnvDefaults::default(),
            FollowupArgRewrite::default(),
        ),
        vec![
            "shell",
            "--service",
            "app",
            "-f",
            "compose.yaml",
            "--",
            "curl",
            "-fsSL",
            "https://example.com",
        ]
    );
}

#[test]
fn remote_protect_filters_use_context_vars_and_protect_every_ancestor() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project = tmpdir.path();
    let compose = project.join("compose.yaml");
    fs::write(
        &compose,
        "services:\n  app:\n    image: redis:7\nslurm:\n  artifacts:\n    export_dir: ./${OUT_ROOT}/${SLURM_JOB_ID}\n    paths:\n      - /hpc-compose/job/metrics/**\n",
    )
    .expect("compose");
    let mut context = resolve(&ResolveRequest {
        cwd: project.to_path_buf(),
        compose_file_override: Some(compose.clone()),
        ..ResolveRequest::default()
    })
    .expect("resolve context");
    context
        .interpolation_vars
        .insert("OUT_ROOT".to_string(), "out/run[1]".to_string());
    let filters = remote_protect_filters(&context, project).expect("filters");
    assert_eq!(
        filters,
        vec![
            "--filter=P /out/",
            "--filter=P /out/run\\[1\\]/",
            "--filter=P /out/run\\[1\\]/**",
            "--filter=P /hpc-compose.sbatch",
        ],
    );

    fs::write(&compose, "services: [\n").expect("broken compose");
    assert!(
        crate::commands::load::LoadRequest::from_context(&context)
            .verify_unchanged()
            .is_err()
    );
    let fresh = resolve(&ResolveRequest {
        cwd: project.to_path_buf(),
        compose_file_override: Some(compose.clone()),
        ..ResolveRequest::default()
    })
    .expect("resolve after edit");
    assert!(remote_protect_filters(&fresh, project).is_err());
    assert_eq!(
        rendered_script_protect_filter(&compose, project).as_deref(),
        Some("--filter=P /hpc-compose.sbatch")
    );
}

#[test]
fn enrich_spec_diff_remote_error_translates_unknown_flag_errors_and_passes_others_through() {
    for raw in [
        "error: unexpected argument '--for-spec-diff' found",
        "unknown option --for-spec-diff",
        "unrecognized flag --for-spec-diff",
        "found argument '--for-spec-diff' which wasn't expected",
    ] {
        let enriched = enrich_spec_diff_remote_error(anyhow!("{raw}"), "alice@cluster");
        assert!(
            enriched
                .to_string()
                .contains("does not support `status --for-spec-diff`"),
            "{enriched:#}"
        );
    }
    let other = enrich_spec_diff_remote_error(anyhow!("network reset"), "alice@cluster");
    assert_eq!(other.to_string(), "network reset");
}

#[cfg(unix)]
#[test]
fn remote_login_and_logout_never_delete_regular_files_and_report_failures() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("compose");
    let precious_file = tmp.path().join("important.dat");
    fs::write(&precious_file, "do-not-delete").expect("precious file");

    let mut settings = Settings::default();
    settings.defaults.login_host = Some("alice@login01".to_string());
    settings.defaults.binaries.ssh = Some(tmp.path().join("no-such-ssh").display().to_string());
    settings.defaults.ssh_opts = vec![
        "-o".to_string(),
        format!("ControlPath={}", precious_file.display()),
    ];
    let settings_path = tmp.path().join(".hpc-compose/settings.toml");
    write_settings(&settings_path, &settings).expect("write settings");
    let ctx = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: None,
        settings_file: Some(settings_path.clone()),
        compose_file_override: Some(compose.clone()),
        binary_overrides: Default::default(),
        huggingface_cli_bin: None,
    })
    .expect("resolve");

    let logout_err = remote_logout(&ctx, None, None, false, Some(OutputFormat::Json))
        .expect_err("spawn failure must fail remote logout");
    assert!(logout_err.to_string().contains("failed to close"));
    assert!(precious_file.is_file());

    let fake_ssh = tmp.path().join("fake-ssh-no-master");
    fs::write(
        &fake_ssh,
        "#!/bin/sh\n\
         case \"$*\" in\n\
           *\"-O check\"*) echo 'Control socket connect(/x): Connection refused' >&2; exit 255 ;;\n\
           *\"-MNf\"*) exit 0 ;;\n\
         esac\n\
         exit 0\n",
    )
    .expect("write fake ssh");
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");
    settings.defaults.binaries.ssh = Some(fake_ssh.display().to_string());
    write_settings(&settings_path, &settings).expect("write settings 2");
    let ctx2 = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: None,
        settings_file: Some(settings_path),
        compose_file_override: Some(compose),
        binary_overrides: Default::default(),
        huggingface_cli_bin: None,
    })
    .expect("resolve 2");

    let login_err = remote_login(&ctx2, None, Some(OutputFormat::Json), true)
        .expect_err("login must fail when post-login -O check sees no live ControlMaster");
    assert!(
        login_err
            .to_string()
            .contains("no live ControlMaster session is active")
    );
    assert!(precious_file.is_file());

    let target = RemoteFollowupTarget::resolve(&ctx2, "").expect("target");
    let mux_err = remote_followup_to(
        &Invocation::default(),
        &ctx2,
        &target,
        FollowupAdjustments {
            mux_only: true,
            ..FollowupAdjustments::default()
        },
        true,
    )
    .expect_err("mux-only single-host follow-up must fail closed");
    assert!(
        mux_err.to_string().contains("auth_required")
            && mux_err.to_string().contains("remote login")
    );
}

#[cfg(unix)]
#[test]
fn remote_diff_against_spec_gates_older_remote_and_enriches_unsupported_flag_error() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(
        &compose,
        concat!(
            "name: diff-skew\n",
            "slurm:\n",
            "  cache_dir: /shared/cache\n",
            "services:\n",
            "  app:\n",
            "    image: alpine:3.20\n",
            "    command: [echo, ok]\n",
        ),
    )
    .expect("compose");

    let old_ssh = tmp.path().join("fake-ssh-old");
    fs::write(
        &old_ssh,
        "#!/bin/sh\n\
         case \"$*\" in\n\
           *\"-G\"*) exit 1 ;;\n\
           *\"-O check\"*) exit 0 ;;\n\
           *\"--version\"*) printf '/usr/local/bin/hpc-compose\\thpc-compose 0.3.0\\n'; exit 0 ;;\n\
         esac\n\
         echo 'SHOULD_NOT_RUN_STATUS' >&2\n\
         exit 99\n",
    )
    .expect("old ssh");
    fs::set_permissions(&old_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");

    let mut settings = Settings::default();
    settings.defaults.login_host = Some("alice@login01".to_string());
    settings.defaults.binaries.ssh = Some(old_ssh.display().to_string());
    let settings_path = tmp.path().join(".hpc-compose/settings.toml");
    write_settings(&settings_path, &settings).expect("write settings");
    let ctx_old = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: None,
        settings_file: Some(settings_path.clone()),
        compose_file_override: Some(compose.clone()),
        binary_overrides: Default::default(),
        huggingface_cli_bin: None,
    })
    .expect("resolve old");

    let err_old = remote_diff_against_spec(
        &ctx_old,
        "",
        Some("42".to_string()),
        false,
        Some(DiffOutputFormat::Json),
        true,
    )
    .expect_err("older remote must be rejected");
    let msg_old = err_old.to_string();
    assert!(
        msg_old.contains("older than required")
            && msg_old.contains("Update hpc-compose on both hosts")
    );
    assert!(!msg_old.contains("SHOULD_NOT_RUN_STATUS"));

    let clap_err_ssh = tmp.path().join("fake-ssh-clap-err");
    fs::write(
        &clap_err_ssh,
        format!(
            "#!/bin/sh\n\
             case \"$*\" in\n\
               *\"-G\"*) exit 1 ;;\n\
               *\"-O check\"*) exit 0 ;;\n\
               *\"--version\"*) printf '/usr/local/bin/hpc-compose\\thpc-compose {}\\n'; exit 0 ;;\n\
             esac\n\
             echo \"error: unexpected argument '--for-spec-diff' found\" >&2\n\
             exit 2\n",
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("clap err ssh");
    fs::set_permissions(&clap_err_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");
    settings.defaults.binaries.ssh = Some(clap_err_ssh.display().to_string());
    write_settings(&settings_path, &settings).expect("write settings 2");
    let ctx_clap = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: None,
        settings_file: Some(settings_path),
        compose_file_override: Some(compose),
        binary_overrides: Default::default(),
        huggingface_cli_bin: None,
    })
    .expect("resolve clap");

    let err_clap = remote_diff_against_spec(
        &ctx_clap,
        "",
        Some("42".to_string()),
        false,
        Some(DiffOutputFormat::Json),
        true,
    )
    .expect_err("unsupported --for-spec-diff must error");
    let msg_clap = err_clap.to_string();
    assert!(msg_clap.contains("Update hpc-compose on both hosts"));
    assert!(!msg_clap.contains("unexpected argument"));
}

#[cfg(unix)]
#[test]
fn remote_diff_against_spec_redacts_name_matched_env_secrets_with_diagnostic_values() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        concat!(
            "name: remote-redact-diff\n",
            "slurm:\n",
            "  cache_dir: /shared/cache\n",
            "services:\n",
            "  app:\n",
            "    image: alpine:3.20\n",
            "    command: [echo, ok]\n",
            "    environment:\n",
            "      BENIGN_NOTE: \"${API_TOKEN}\"\n",
        ),
    )
    .expect("compose");
    fs::write(
        root.join(".env"),
        "API_TOKEN=super-secret-token-value-1234\n",
    )
    .expect("dotenv");

    let payload_file = root.join("status-payload.json");
    let fake_ssh = root.join("fake-ssh-diff");
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\n\
             case \"$*\" in\n\
               *\"-G\"*) exit 1 ;;\n\
               *\"-O check\"*) exit 0 ;;\n\
               *\"--version\"*) printf '/usr/local/bin/hpc-compose\\thpc-compose {}\\n'; exit 0 ;;\n\
             esac\n\
             cat '{}'\n",
            env!("CARGO_PKG_VERSION"),
            payload_file.display()
        ),
    )
    .expect("fake ssh");
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");

    let mut settings = Settings::default();
    settings.defaults.login_host = Some("alice@login01".to_string());
    settings.defaults.binaries.ssh = Some(fake_ssh.display().to_string());
    let settings_path = root.join(".hpc-compose/settings.toml");
    write_settings(&settings_path, &settings).expect("write settings");
    let ctx = resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        profile: None,
        settings_file: Some(settings_path),
        compose_file_override: Some(compose),
        binary_overrides: Default::default(),
        huggingface_cli_bin: None,
    })
    .expect("resolve");
    assert!(ctx.secret_values().is_empty());

    let (effective, _) = crate::commands::load::load_effective_config_with_spec_cache_dir(
        crate::commands::load::LoadRequest::from_context(&ctx),
    )
    .expect("load effective");
    let redacted_yaml = crate::job::repository::effective_config_snapshot_yaml(
        &effective,
        &ctx.diagnostic_secret_values(),
    )
    .expect("snapshot yaml");
    assert!(!redacted_yaml.contains("super-secret-token-value-1234"));
    let comparison_yaml =
        crate::job::diagnosis::remote_comparison_yaml(&redacted_yaml).expect("comparison yaml");
    let payload = serde_json::json!({
        "record": {
            "job_id": "555",
            "submitted_at": 1_765_000_000u64,
            "comparison_yaml": comparison_yaml
        }
    });
    fs::write(
        &payload_file,
        serde_json::to_string(&payload).expect("json"),
    )
    .expect("payload");

    remote_diff_against_spec(
        &ctx,
        "",
        Some("555".to_string()),
        true,
        Some(DiffOutputFormat::Json),
        true,
    )
    .expect("remote_diff_against_spec should match redacted snapshot with no spurious diff");
}

#[cfg(unix)]
#[test]
fn remote_followup_to_forwards_discovered_staged_settings_file() {
    use std::ffi::OsString;
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let ssh_log = root.join("ssh.log");
    let fake_ssh = root.join("fake-ssh-followup");
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\n\
             printf '%s\\n' \"$*\" >> '{}'\n\
             case \"$*\" in\n\
               *\"-G\"*) exit 1 ;;\n\
               *\"-O check\"*) exit 0 ;;\n\
               *\"--version\"*) printf '/usr/local/bin/hpc-compose\\thpc-compose {}\\n'; exit 0 ;;\n\
             esac\n\
             exit 0\n",
            ssh_log.display(),
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("fake ssh");
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");

    let compose = root.join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("compose");
    let mut settings = Settings::default();
    settings.defaults.login_host = Some("alice@login01".to_string());
    settings.defaults.binaries.ssh = Some(fake_ssh.display().to_string());
    let settings_path = root.join(".hpc-compose/settings.toml");
    write_settings(&settings_path, &settings).expect("write settings");

    let ctx = resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        profile: None,
        settings_file: None,
        compose_file_override: Some(compose),
        binary_overrides: Default::default(),
        huggingface_cli_bin: None,
    })
    .expect("resolve");
    assert!(ctx.settings_path.is_some());

    let target = RemoteFollowupTarget::resolve(&ctx, "").expect("target");
    let raw = [
        OsString::from("hpc-compose"),
        OsString::from("status"),
        OsString::from("--remote"),
    ];
    let invocation = Invocation::capture(&raw, &mut Vec::new());
    remote_followup_to(
        &invocation,
        &ctx,
        &target,
        FollowupAdjustments::default(),
        true,
    )
    .expect("remote_followup_to");

    let logged = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(logged.contains("'--settings-file' '.hpc-compose/settings.toml'"));
    assert!(logged.contains("/bin/sh -c 'cd -- \"$1\" && shift && exec \"$@\"' _ '"));
}

#[cfg(unix)]
#[test]
fn remote_jobs_export_cleans_local_and_remote_staging_on_rsync_spawn_failure() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let ssh_log = root.join("ssh.log");
    let fake_ssh = root.join("fake-ssh-export");
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\n\
             printf '%s\\n' \"$*\" >> '{}'\n\
             case \"$*\" in\n\
               *\"-G\"*) exit 1 ;;\n\
               *\"-O check\"*) exit 0 ;;\n\
               *\"--version\"*) printf '/usr/local/bin/hpc-compose\\thpc-compose {}\\n'; exit 0 ;;\n\
             esac\n\
             exit 0\n",
            ssh_log.display(),
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("fake ssh");
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");

    let compose = root.join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("compose");
    let mut settings = Settings::default();
    settings.defaults.login_host = Some("alice@login01".to_string());
    settings.defaults.binaries.ssh = Some(fake_ssh.display().to_string());
    settings.defaults.binaries.rsync = Some(root.join("no-such-rsync").display().to_string());
    let settings_path = root.join(".hpc-compose/settings.toml");
    write_settings(&settings_path, &settings).expect("write settings");
    let ctx = resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        profile: None,
        settings_file: Some(settings_path),
        compose_file_override: Some(compose),
        binary_overrides: Default::default(),
        huggingface_cli_bin: None,
    })
    .expect("resolve");

    let out_parent = root.join("exports");
    let out_dir = out_parent.join("bundle-out");
    let err = remote_jobs_export(
        &ctx,
        "",
        JobsExportCliOptions {
            job_id: Some("101".to_string()),
            jobs: Vec::new(),
            out: Some(out_dir),
            tarball: false,
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: false,
            report: false,
            badge: false,
            verify: None,
            sign: false,
            sign_key: None,
            verify_key: None,
            allowed_signers: None,
            archive_root: None,
            format: Some(OutputFormat::Json),
        },
        true,
    )
    .expect_err("missing rsync must fail remote_jobs_export");
    assert!(err.to_string().contains("no-such-rsync"), "{err:#}");

    let logged = fs::read_to_string(&ssh_log).expect("ssh log");
    assert!(logged.contains("/bin/sh -c 'rm -rf -- \"$HOME/$1\"' _ '.hpc-compose-export-"));
    assert!(logged.contains("mkdir -p -- \"$remote_export_root\" && cd -- \"$stage_dir\""));
    let leaked_local: Vec<_> = fs::read_dir(&out_parent)
        .expect("out parent exists")
        .filter_map(|entry| entry.ok())
        .collect();
    assert!(leaked_local.is_empty());
}
