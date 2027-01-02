use super::super::command::{
    FollowupArgRewrite, FollowupEnvDefaults, RemoteCommandBuilder, build_remote_command,
    forwarded_global_flags, rewrite_followup_args_many,
};
use super::super::install::{
    InstallPolicy, RemoteAction, build_install_command_for_version, build_probe_command,
    parse_probe_candidates, parse_version, post_install_too_old, remote_binary_action,
    resolve_install_policy, select_probe_candidate,
};
use super::super::probe_cache::{ProbePreference, RemoteBinary};
use super::super::relay::{delegated_job_id_from_line, run_delegate_capturing_job_id};
use super::super::staging::{
    RemoteFollowupTarget, apply_login_user, remote_stage_path, remote_stage_root,
    resolve_remote_host, volume_source_escapes_stage,
};
use super::super::sync::{
    RsyncProgress, build_rsync_args, choose_rsync_progress, export_dir_protect_prefix,
    parse_rsync_deletions, remote_deletion_details, remote_protect_filters_for_spec,
    rendered_script_protect_filter, rsync_preview_args, rsync_protect_rule, summarize_rsync_stats,
    without_rsync_delete,
};
use super::super::transport::{
    build_base_ssh_args, build_interactive_ssh_args, child_status_result,
};
use crate::context::{ResolveRequest, Settings, SettingsProfile, resolve, write_settings};
use crate::exit::ExitCodeError;
use crate::spec::ComposeSpec;
use std::fs;
use std::path::Path;
use std::process::Command;

#[test]
fn resolve_remote_host_prefers_flag_over_login_host() {
    assert_eq!(
        resolve_remote_host("login01", Some("default-login")).unwrap(),
        "login01"
    );
}

#[test]
fn resolve_remote_host_falls_back_to_login_host() {
    assert_eq!(
        resolve_remote_host("", Some("default-login")).unwrap(),
        "default-login"
    );
    assert_eq!(
        resolve_remote_host("  ", Some("default-login")).unwrap(),
        "default-login"
    );
}

#[test]
fn resolve_remote_host_errors_when_no_destination() {
    let err = resolve_remote_host("", None).unwrap_err().to_string();
    assert!(err.contains("--remote=<host>"));
    assert!(err.contains("login_host"));
    assert!(resolve_remote_host("", Some("   ")).is_err());
}

#[test]
fn resolve_remote_host_rejects_values_that_are_not_safe_ssh_operands() {
    for destination in [
        "-oProxyCommand=touch /tmp/pwned",
        "user@-oProxyCommand=touch",
        "login node",
        "login\nnode",
        "host/path",
        r"host\path",
        "user@@host",
        "@host",
        "user@",
        "host:2222",
        "[localhost]",
        "[]",
    ] {
        assert!(
            resolve_remote_host(destination, None).is_err(),
            "destination {destination:?} must be rejected before ssh/rsync"
        );
        assert!(
            resolve_remote_host("", Some(destination)).is_err(),
            "configured destination {destination:?} must be rejected before ssh/rsync"
        );
    }
}

#[test]
fn resolve_remote_host_accepts_host_user_and_bracketed_ipv6_operands() {
    for destination in [
        "login01",
        "login-alias.example",
        "nicolas@login01",
        "[2001:db8::1]",
        "nicolas@[fe80::1%en0]",
    ] {
        assert_eq!(resolve_remote_host(destination, None).unwrap(), destination);
    }
}

#[test]
fn remote_stage_path_sanitizes_the_project_name() {
    let stage = remote_stage_path(Path::new("/home/me/my proj!"));
    let suffix = stage
        .strip_prefix(".hpc-compose-remote/my-proj--")
        .expect("sanitized basename prefix");
    assert_eq!(suffix.len(), 12, "stage: {stage}");
    assert!(suffix.chars().all(|c| c.is_ascii_hexdigit()), "{stage}");
    assert!(
        remote_stage_path(Path::new("/home/me/specs")).starts_with(".hpc-compose-remote/specs-")
    );
    assert_eq!(
        remote_stage_path(Path::new("/home/me/specs")),
        remote_stage_path(Path::new("/home/me/specs"))
    );
}

#[test]
fn remote_stage_path_separates_projects_sharing_a_basename() {
    let a = remote_stage_path(Path::new("/a/app"));
    let b = remote_stage_path(Path::new("/b/app"));
    assert!(a.starts_with(".hpc-compose-remote/app-"), "{a}");
    assert!(b.starts_with(".hpc-compose-remote/app-"), "{b}");
    assert_ne!(a, b, "same basename must not share a --delete stage");
}

#[test]
fn parse_rsync_deletions_reads_itemized_deleting_lines() {
    let stdout = "\
*deleting   results/12345/metrics.json
*deleting   old dir/
<f+++++++++ compose.yaml
cd+++++++++ src/
*deleting\x20\x20\x20
";
    assert_eq!(
        parse_rsync_deletions(stdout),
        vec!["results/12345/metrics.json", "old dir/"]
    );
    assert!(parse_rsync_deletions("<f.st...... compose.yaml\n").is_empty());
}

#[test]
fn rsync_preview_args_insert_dry_run_before_operands() {
    let live = build_rsync_args(
        Path::new("/p"),
        "h",
        "s",
        "ssh",
        None,
        &[],
        RsyncProgress::None,
    );
    let preview = rsync_preview_args(&live);
    let separator = preview.iter().position(|arg| arg == "--").expect("--");
    assert!(preview[..separator].contains(&"--dry-run".to_string()));
    assert!(preview[..separator].contains(&"--itemize-changes".to_string()));
    assert!(preview[..separator].contains(&"--delete".to_string()));
    assert_eq!(&preview[separator..], &live[live.len() - 3..]);
}

#[test]
fn remote_deletion_details_cap_listed_paths() {
    let deletions = (0..25).map(|i| format!("f{i}")).collect::<Vec<_>>();
    let details = remote_deletion_details("login01", ".hpc-compose-remote/app-abc123", &deletions);
    assert!(
        details
            .iter()
            .any(|d| d.contains("will delete: 25 path(s)"))
    );
    assert!(
        details
            .iter()
            .any(|d| d == "will delete: .hpc-compose-remote/app-abc123/f0")
    );
    assert!(!details.iter().any(|d| d.ends_with("/f20")));
    assert!(details.iter().any(|d| d == "... and 5 more"));
}

#[test]
fn export_dir_protect_prefix_keeps_static_relative_parent() {
    let project = Path::new("/home/me/proj");
    let compose_dir = Path::new("/home/me/proj/specs");
    assert_eq!(
        export_dir_protect_prefix("./results/${SLURM_JOB_ID}", project, project).as_deref(),
        Some("results")
    );
    assert_eq!(
        export_dir_protect_prefix("out/runs", compose_dir, project).as_deref(),
        Some("specs/out/runs")
    );
    assert_eq!(
        export_dir_protect_prefix("../results", compose_dir, project).as_deref(),
        Some("results")
    );
    assert_eq!(
        export_dir_protect_prefix("/shared/results", project, project),
        None
    );
    assert_eq!(
        export_dir_protect_prefix("../../elsewhere", compose_dir, project),
        None
    );
    assert_eq!(
        export_dir_protect_prefix("${OUT}/x", project, project),
        None
    );
    assert_eq!(export_dir_protect_prefix("./", project, project), None);
}

#[test]
fn remote_protect_filters_for_spec_cover_export_dir_and_rendered_script() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project = tmpdir.path();
    let compose = project.join("compose.yaml");
    let spec: ComposeSpec = serde_norway::from_str(
        "services:\n  app:\n    image: redis:7\nslurm:\n  artifacts:\n    export_dir: ./results/${SLURM_JOB_ID}\n    paths:\n      - /hpc-compose/job/metrics/**\n",
    )
    .expect("parse spec");
    let filters = remote_protect_filters_for_spec(&spec, &compose, project);
    assert!(
        filters.contains(&"--filter=P /results/".to_string()),
        "{filters:?}"
    );
    assert!(
        filters.contains(&"--filter=P /results/**".to_string()),
        "{filters:?}"
    );
    assert!(
        filters.contains(&"--filter=P /hpc-compose.sbatch".to_string()),
        "{filters:?}"
    );
    assert_eq!(
        rendered_script_protect_filter(&compose, project).as_deref(),
        Some("--filter=P /hpc-compose.sbatch")
    );
    assert_eq!(
        rsync_protect_rule(&["a\\b", "c"], "/"),
        "--filter=P /a\\b/c/"
    );
    assert_eq!(
        rsync_protect_rule(&["a\\b", "x*y?"], "/**"),
        "--filter=P /a\\\\b/x\\*y\\?/**"
    );
}

#[test]
fn remote_followup_target_names_login_node_and_stage_for_confirmation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project = tmpdir.path();
    let compose = project.join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let context = resolve(&ResolveRequest {
        cwd: project.to_path_buf(),
        compose_file_override: Some(compose.clone()),
        ..ResolveRequest::default()
    })
    .expect("resolve context");

    let target = RemoteFollowupTarget::resolve(&context, "alice@login.example").expect("target");
    let stage = remote_stage_path(&remote_stage_root(&context, &compose).expect("stage root"));
    assert_eq!(
        target.confirmation_details(),
        vec![
            "login node: alice@login.example".to_string(),
            format!("stage: alice@login.example:{stage}"),
        ]
    );
    assert!(RemoteFollowupTarget::resolve(&context, "-oProxyCommand=evil").is_err());
}

#[test]
fn live_rsync_without_previewed_deletions_drops_delete_before_operands() {
    let live = build_rsync_args(
        Path::new("/p/--delete"),
        "h",
        "s",
        "ssh",
        None,
        &[],
        RsyncProgress::None,
    );
    assert!(live.contains(&"--delete".to_string()));
    let safe = without_rsync_delete(live.clone());
    let separator = safe.iter().position(|arg| arg == "--").expect("--");
    assert!(!safe[..separator].contains(&"--delete".to_string()));
    assert_eq!(&safe[separator..], &live[live.len() - 3..]);
    assert_eq!(safe.len(), live.len() - 1);
}

#[test]
fn remote_stage_root_and_globals_preserve_project_settings_context() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    fs::create_dir_all(root.join(".hpc-compose")).expect("settings dir");
    fs::create_dir_all(root.join("configs")).expect("configs dir");
    fs::write(root.join("configs/app.yaml"), "name: demo\nservices: {}\n").expect("compose");

    let mut settings = Settings {
        default_profile: Some("gpu".to_string()),
        ..Settings::default()
    };
    settings
        .profiles
        .insert("gpu".to_string(), SettingsProfile::default());
    write_settings(&root.join(".hpc-compose/settings.toml"), &settings).expect("settings");

    let context = resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        compose_file_override: Some(root.join("configs/app.yaml")),
        ..ResolveRequest::default()
    })
    .expect("resolve context");
    let stage_root = remote_stage_root(&context, &context.compose_file.value).unwrap();
    assert_eq!(stage_root, root);
    assert_eq!(
        forwarded_global_flags(&context, &stage_root, true).unwrap(),
        vec![
            "--quiet",
            "--settings-file",
            ".hpc-compose/settings.toml",
            "--profile",
            "gpu",
        ]
    );
}

#[test]
fn build_remote_command_quotes_and_chains() {
    let cmd = build_remote_command(
        "hpc-compose",
        ".hpc-compose-remote/specs",
        "configs/hello.yaml",
        &[
            "--settings-file".to_string(),
            ".hpc-compose/settings.toml".to_string(),
        ],
        &[
            "--detach".to_string(),
            "--format".to_string(),
            "json".to_string(),
        ],
    );
    assert_eq!(
        cmd,
        "/bin/sh -c 'cd -- \"$1\" && shift && exec \"$@\"' _ '.hpc-compose-remote/specs' 'hpc-compose' '--settings-file' '.hpc-compose/settings.toml' 'up' '-f' 'configs/hello.yaml' '--detach' '--format' 'json'"
    );
}

#[test]
fn build_remote_command_uses_resolved_absolute_binary() {
    let cmd = build_remote_command(
        "/home/u/.local/bin/hpc-compose",
        ".hpc-compose-remote/specs",
        "hello.yaml",
        &[],
        &["--detach".to_string()],
    );
    assert_eq!(
        cmd,
        "/bin/sh -c 'cd -- \"$1\" && shift && exec \"$@\"' _ '.hpc-compose-remote/specs' '/home/u/.local/bin/hpc-compose' 'up' '-f' 'hello.yaml' '--detach'"
    );
}

#[test]
fn apply_login_user_prepends_user_and_respects_explicit_at() {
    assert_eq!(
        apply_login_user("haicore", Some("vy3326"), None),
        "vy3326@haicore"
    );
    assert_eq!(
        apply_login_user("haicore", Some("settings"), Some("envuser")),
        "envuser@haicore"
    );
    assert_eq!(
        apply_login_user("real@haicore", Some("vy3326"), Some("envuser")),
        "real@haicore"
    );
    assert_eq!(apply_login_user("haicore", None, None), "haicore");
    assert_eq!(apply_login_user("haicore", Some("  "), Some("")), "haicore");
}

#[test]
fn parse_version_reads_version_lines_and_bare_semvers() {
    assert_eq!(parse_version("hpc-compose 0.1.49"), Some((0, 1, 49)));
    assert_eq!(parse_version("0.1.49"), Some((0, 1, 49)));
    assert_eq!(parse_version("hpc-compose 1.2.3-rc1"), Some((1, 2, 3)));
    assert_eq!(parse_version("not a version"), None);
}

#[test]
fn parse_probe_candidates_handles_missing_and_resolved() {
    assert_eq!(
        parse_probe_candidates("MISSING\n"),
        Vec::<RemoteBinary>::new()
    );
    assert_eq!(parse_probe_candidates("   \n"), Vec::<RemoteBinary>::new());
    let candidates = parse_probe_candidates("/home/u/.local/bin/hpc-compose\thpc-compose 0.1.49\n");
    let resolved = candidates.first().expect("resolved");
    assert_eq!(resolved.path, "/home/u/.local/bin/hpc-compose");
    assert_eq!(resolved.version, Some((0, 1, 49)));
    let candidates = parse_probe_candidates("/bin/hpc-compose\tgarbage");
    let unknown = candidates.first().expect("present");
    assert_eq!(unknown.version, None);
}

#[test]
fn select_probe_candidate_picks_matching_or_falls_back_to_first() {
    let selected = select_probe_candidate(
        "/usr/bin/hpc-compose\thpc-compose 0.1.40\n\
         /home/u/.local/bin/hpc-compose\thpc-compose 0.1.49\n",
        (0, 1, 49),
    )
    .expect("selected");
    assert_eq!(selected.path, "/home/u/.local/bin/hpc-compose");
    assert_eq!(selected.version, Some((0, 1, 49)));

    let fallback = select_probe_candidate(
        "/usr/bin/hpc-compose\thpc-compose 0.1.40\n\
         /home/u/.local/bin/hpc-compose\thpc-compose 0.1.45\n",
        (0, 1, 49),
    )
    .expect("fallback");
    assert_eq!(fallback.path, "/usr/bin/hpc-compose");
    assert_eq!(fallback.version, Some((0, 1, 40)));
}

#[cfg(unix)]
#[test]
fn probe_command_reports_path_and_install_dir_candidates() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path_dir = tmpdir.path().join("path-bin");
    let home = tmpdir.path().join("home");
    let install_dir = home.join(".local/bin");
    fs::create_dir_all(&path_dir).expect("path bin");
    fs::create_dir_all(&install_dir).expect("install bin");

    let write_binary = |path: &Path, version: &str| {
        fs::write(path, format!("#!/bin/sh\necho 'hpc-compose {version}'\n"))
            .expect("write fake hpc-compose");
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod fake binary");
    };
    write_binary(&path_dir.join("hpc-compose"), "0.1.40");
    write_binary(&install_dir.join("hpc-compose"), "0.1.49");

    let output = Command::new("/bin/sh")
        .arg("-c")
        .arg(build_probe_command(ProbePreference::PathFirst))
        .env("HOME", &home)
        .env("PATH", &path_dir)
        .env_remove("HPC_COMPOSE_INSTALL_DIR")
        .output()
        .expect("run probe");
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    let candidates = parse_probe_candidates(&stdout);
    assert_eq!(candidates.len(), 2, "probe stdout was {stdout:?}");

    let selected = select_probe_candidate(&stdout, (0, 1, 49)).expect("selected");
    assert_eq!(
        selected.path,
        install_dir.join("hpc-compose").display().to_string()
    );
    assert_eq!(selected.version, Some((0, 1, 49)));
}

#[test]
fn resolve_install_policy_env_overrides_default() {
    assert_eq!(
        resolve_install_policy(InstallPolicy::Auto, Some("never")),
        InstallPolicy::Never
    );
    assert_eq!(
        resolve_install_policy(InstallPolicy::Never, Some(" FORCE ")),
        InstallPolicy::Force
    );
    assert_eq!(
        resolve_install_policy(InstallPolicy::Force, Some("bogus")),
        InstallPolicy::Force
    );
    assert_eq!(
        resolve_install_policy(InstallPolicy::Auto, None),
        InstallPolicy::Auto
    );
}

#[test]
fn remote_binary_action_decides_per_policy() {
    let required = (0, 1, 49);
    let ok = RemoteBinary {
        path: "/bin/hpc-compose".to_string(),
        version: Some((0, 1, 49)),
    };
    let old = RemoteBinary {
        path: "/bin/hpc-compose".to_string(),
        version: Some((0, 1, 40)),
    };
    assert_eq!(
        remote_binary_action(InstallPolicy::Auto, Some(ok.clone()), required).unwrap(),
        RemoteAction::Use(ok.clone())
    );
    assert_eq!(
        remote_binary_action(InstallPolicy::Auto, Some(old.clone()), required).unwrap(),
        RemoteAction::Install
    );
    assert_eq!(
        remote_binary_action(InstallPolicy::Auto, None, required).unwrap(),
        RemoteAction::Install
    );
    assert_eq!(
        remote_binary_action(InstallPolicy::Force, Some(ok.clone()), required).unwrap(),
        RemoteAction::Install
    );
    assert_eq!(
        remote_binary_action(InstallPolicy::Never, Some(ok.clone()), required).unwrap(),
        RemoteAction::Use(ok)
    );
    assert!(remote_binary_action(InstallPolicy::Never, Some(old), required).is_err());
    assert!(remote_binary_action(InstallPolicy::Never, None, required).is_err());
}

#[test]
fn post_install_too_old_only_flags_known_older_versions() {
    let required = (0, 1, 49);
    assert!(post_install_too_old(Some((0, 1, 40)), required));
    assert!(!post_install_too_old(Some((0, 1, 49)), required));
    assert!(!post_install_too_old(Some((0, 2, 0)), required));
    assert!(!post_install_too_old(None, required));
}

#[cfg(unix)]
#[test]
fn delegated_output_captures_owned_job_id_from_first_valid_line() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_ssh = tmpdir.path().join("fake-ssh");
    fs::write(
        &fake_ssh,
        "#!/bin/sh\nprintf '%s\\n' 'Submitted batch job nope' 'Submitted batch job 1653779 (cluster)' 'Submitted batch job 42'\n",
    )
    .expect("write fake ssh");
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod fake ssh");

    let (status, job_id) =
        run_delegate_capturing_job_id(fake_ssh.to_str().expect("fake ssh path"), &[])
            .expect("capture delegated output");

    assert!(status.success());
    assert_eq!(job_id.as_deref(), Some("1653779"));
}

#[test]
fn delegated_job_id_reads_result_line_and_legacy_marker() {
    for (line, expected) in [
        ("✓ Job 4242 submitted  (2 services)", Some("4242")),
        ("+ Job 4242 submitted  (1 service)", Some("4242")),
        ("Job 77 submitted", Some("77")),
        (
            "\u{1b}[32m✓\u{1b}[39m Job \u{1b}[1m88\u{1b}[22m submitted  \u{1b}[2m(1 service)\u{1b}[22m",
            Some("88"),
        ),
        ("Submitted batch job 991", Some("991")),
        ("  Submitted batch job 992 on cluster alpha", Some("992")),
        ("Job abc submitted", None),
        ("✓ Job 5 launched locally", None),
        ("Welcome to cluster 2026, Job 12 submitted elsewhere", None),
    ] {
        assert_eq!(
            delegated_job_id_from_line(line).as_deref(),
            expected,
            "{line:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn delegated_output_captures_job_id_from_stdout_result_or_stderr_legacy_line() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let write_fake = |name: &str, body: &str| {
        let path = tmpdir.path().join(name);
        fs::write(&path, body).expect("write fake ssh");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("chmod");
        path
    };

    let modern = write_fake(
        "fake-ssh-modern",
        "#!/bin/sh\nprintf 'Submitted batch job 4242\\n' >&2\nprintf '%s\\n' '✓ Job 4242 submitted  (1 service)'\n",
    );
    let (_, job_id) = run_delegate_capturing_job_id(modern.to_str().expect("path"), &[])
        .expect("capture modern output");
    assert_eq!(job_id.as_deref(), Some("4242"));

    let stderr_only = write_fake(
        "fake-ssh-stderr",
        "#!/bin/sh\nprintf 'Submitted batch job 5150\\n' >&2\nprintf 'watching\\n'\n",
    );
    let (_, job_id) = run_delegate_capturing_job_id(stderr_only.to_str().expect("path"), &[])
        .expect("capture stderr output");
    assert_eq!(job_id.as_deref(), Some("5150"));
}

#[test]
fn build_base_and_interactive_ssh_args_put_user_opts_first() {
    let args = build_base_ssh_args(&["-o".to_string(), "ControlPersist=1h".to_string()]);
    assert_eq!(&args[0], "-o");
    assert_eq!(&args[1], "ControlPersist=1h");
    assert!(args.windows(2).any(|w| w == ["-o", "RemoteCommand=none"]));
    assert!(args.windows(2).any(|w| w == ["-o", "RequestTTY=no"]));
    assert!(args.iter().any(|a| a == "ControlMaster=auto"));
    let first_persist = args
        .iter()
        .position(|a| a.starts_with("ControlPersist="))
        .expect("a ControlPersist value");
    assert_eq!(args[first_persist], "ControlPersist=1h");

    let tty = build_interactive_ssh_args(&["-p".to_string(), "2222".to_string()], false);
    assert!(tty.contains(&"-t".to_string()));
    let forced_tty = build_interactive_ssh_args(&[], true);
    assert!(forced_tty.contains(&"-tt".to_string()));
}

#[test]
fn rewrite_followup_args_many_drops_remote_pins_paths_and_preserves_workload() {
    let flags = vec![
        "logs".to_string(),
        "--remote=login".to_string(),
        "--mux-only".to_string(),
        "--grep".to_string(),
        "x".to_string(),
    ];
    let workload = vec![
        "--".to_string(),
        "-f".to_string(),
        "--yes".to_string(),
        "--remote".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args_many(
            &flags,
            &workload,
            &["c.yaml".to_string()],
            Some("cfg/settings.toml"),
            FollowupEnvDefaults {
                profile: Some("dev"),
                settings_file: true,
            },
            FollowupArgRewrite {
                assume_yes: true,
                force_line_watch: true,
                extra_args: Vec::new(),
            },
        ),
        vec![
            "logs",
            "--grep",
            "x",
            "-f",
            "c.yaml",
            "--profile",
            "dev",
            "--settings-file",
            "cfg/settings.toml",
            "--watch-mode",
            "line",
            "--yes",
            "--",
            "-f",
            "--yes",
            "--remote",
        ]
    );

    // Explicit -f, --settings-file, -y, --watch-mode=auto
    let explicit = vec![
        "--settings-file".to_string(),
        "/local/settings.toml".to_string(),
        "watch".to_string(),
        "--watch-mode=auto".to_string(),
        "--remote".to_string(),
        "-fc.yaml".to_string(),
        "-y".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args_many(
            &explicit,
            &[],
            &["staged.yaml".to_string()],
            Some(".hpc-compose/settings.toml"),
            FollowupEnvDefaults::default(),
            FollowupArgRewrite {
                assume_yes: true,
                force_line_watch: true,
                extra_args: Vec::new(),
            },
        ),
        vec![
            "--settings-file",
            ".hpc-compose/settings.toml",
            "watch",
            "--watch-mode",
            "line",
            "-f",
            "staged.yaml",
            "-y",
        ]
    );
}

#[cfg(unix)]
#[test]
fn child_status_result_preserves_nonzero_exit_code() {
    use std::os::unix::process::ExitStatusExt;

    let err =
        child_status_result(std::process::ExitStatus::from_raw(7 << 8), "terminated").unwrap_err();
    let exit = err
        .downcast_ref::<ExitCodeError>()
        .expect("exit code survives anyhow");
    assert_eq!(exit.code(), 7);
}

#[test]
fn volume_source_escapes_stage_flags_relative_escapes_only() {
    let project = Path::new("/repo/sub");
    let base = Path::new("/repo/sub");
    assert!(!volume_source_escapes_stage("./data", base, project));
    assert!(!volume_source_escapes_stage("data/out", base, project));
    assert!(volume_source_escapes_stage("../common", base, project));
    assert!(volume_source_escapes_stage("../../outside", base, project));
    assert!(!volume_source_escapes_stage(
        "/scratch/workspace",
        base,
        project
    ));
    assert!(!volume_source_escapes_stage(
        "${WORKSPACE}/data",
        base,
        project
    ));
    assert!(!volume_source_escapes_stage("", base, project));
}

#[test]
fn build_probe_and_install_commands_are_posix() {
    let probe = build_probe_command(ProbePreference::PathFirst);
    assert!(probe.contains("for c in hpc-compose \"$install_path\""));
    assert!(probe.contains("HPC_COMPOSE_INSTALL_DIR"));
    assert!(probe.contains(".local/bin"));
    assert!(probe.contains("--version"));
    assert!(probe.contains("MISSING"));
    let post_install_probe = build_probe_command(ProbePreference::InstallDirFirst);
    assert!(post_install_probe.contains("for c in \"$install_path\" hpc-compose"));
    assert_eq!(
        build_install_command_for_version("https://example.test/install.sh", Some("0.3.0")),
        "curl -fsSL 'https://example.test/install.sh' | HPC_COMPOSE_VERSION='v0.3.0' sh"
    );
    assert_eq!(
        build_install_command_for_version(
            "https://example.test/install.sh",
            Some("0.3.0; rm -rf /")
        ),
        "curl -fsSL 'https://example.test/install.sh' | HPC_COMPOSE_VERSION='v0.3.0; rm -rf /' sh"
    );
    assert_eq!(
        build_install_command_for_version("https://example.test/install.sh", None),
        "curl -fsSL 'https://example.test/install.sh' | sh"
    );
    assert_eq!(
        RemoteCommandBuilder::posix_snippet("echo hi").to_posix_sh(),
        "/bin/sh -c 'echo hi'"
    );
}

#[test]
fn build_rsync_args_targets_stage_carries_excludes_and_progress_flags() {
    let args = build_rsync_args(
        Path::new("/home/me/specs"),
        "login01",
        ".hpc-compose-remote/specs",
        "ssh -o ControlMaster=auto",
        Some(Path::new("/home/me/specs/.hpcignore")),
        &[],
        RsyncProgress::None,
    );
    assert!(args.contains(&"-az".to_string()));
    assert!(args.contains(&"ssh -o ControlMaster=auto".to_string()));
    assert!(args.contains(&".hpc-compose/jobs/".to_string()));
    assert!(args.contains(&"--exclude-from".to_string()));
    assert_eq!(args[args.len() - 3], "--");
    assert_eq!(args[args.len() - 2], "/home/me/specs/");
    assert_eq!(args[args.len() - 1], "login01:.hpc-compose-remote/specs/");

    let build = |progress| build_rsync_args(Path::new("/p"), "h", "s", "ssh", None, &[], progress);
    let live = build(choose_rsync_progress(true, true, || true));
    assert!(live.contains(&"--info=progress2".to_string()));
    let stats = build(choose_rsync_progress(true, false, || {
        panic!("non-interactive runs must not probe rsync")
    }));
    assert!(stats.contains(&"--stats".to_string()));
    assert_eq!(
        choose_rsync_progress(true, true, || false),
        RsyncProgress::Stats
    );
    let quiet = build(choose_rsync_progress(false, true, || {
        panic!("quiet runs must not probe rsync")
    }));
    assert!(!quiet.contains(&"--stats".to_string()));
    assert!(!quiet.contains(&"--info=progress2".to_string()));
}

#[test]
fn summarize_rsync_stats_reads_rsync3_and_rsync2_spellings() {
    let rsync3 = "\nNumber of files: 12 (reg: 10, dir: 2)\nNumber of created files: 1\n\
                  Number of regular files transferred: 3\nTotal file size: 9,999 bytes\n\
                  Total transferred file size: 2,048 bytes\n";
    assert_eq!(
        summarize_rsync_stats(rsync3).as_deref(),
        Some("3 files updated (2.0 KiB transferred)")
    );
    let rsync2 = "Number of files: 4\nNumber of files transferred: 1\n\
                  Total transferred file size: 10 bytes\n";
    assert_eq!(
        summarize_rsync_stats(rsync2).as_deref(),
        Some("1 file updated (10 B transferred)")
    );
    assert_eq!(summarize_rsync_stats("no stats here"), None);
}
