//! Command construction and transport contracts using local fixtures.

use super::super::MetricsOverrides;
use super::capture::{
    RemoteHostCaptureOutcome, run_remote_host_command_capture,
    run_remote_host_command_capture_with_timeout, strip_jump_host_ssh_opts,
};
#[cfg(unix)]
use super::capture::{prepare_followup_ssh_opts, run_remote_host_command_capture_with_options};
use super::command::{
    FollowupAdjustments, FollowupEnvDefaults, RemoteCommandBuilder, RemoteUpOptions,
    build_remote_command, build_remote_command_many_with_env, forwarded_global_flags,
    forwarded_up_flags, rewrite_followup_args,
};
use super::followup::{RemoteFollowupTarget, remote_followup_to};
#[cfg(unix)]
use super::followup::{remote_diff_against_spec, remote_jobs_export};
use super::install::{
    RemoteAction, build_install_command_for_version, build_probe_command, parse_probe_candidates,
    parse_version, post_install_too_old, probe_remote_binary_with_preference_timeout,
    remote_binary_action, resolve_install_mode, select_probe_candidate,
};
use super::probe_cache::{
    ProbeCacheEntry, ProbePreference, RemoteBinary, probe_cache_dir_from, probe_cache_key_path_in,
    read_probe_cache_in, write_probe_cache_in,
};
use super::relay::{delegated_job_id_from_line, run_delegate_capturing_job_id};
#[cfg(unix)]
use super::session::remove_stale_login_socket_with_cache_dir;
use super::session::{remote_login, remote_logout, resolve_all_profile_session_targets};
use super::staging::{
    apply_login_user, remote_stage_path, remote_stage_root, resolve_remote_host,
    stage_relative_compose_files, validate_remote_destination, volume_source_escapes_stage,
};
use super::sync::{
    RsyncProgress, build_rsync_args, build_rsync_ssh_transport, choose_rsync_progress,
    export_dir_protect_prefix, parse_rsync_deletions, remote_deletion_details,
    remote_protect_filters, rendered_script_protect_filter, rsync_preview_args, rsync_protect_rule,
    summarize_rsync_stats, without_rsync_delete,
};
#[cfg(unix)]
use super::transport::ControlSocketInfo;
use super::transport::{
    MAX_CONTROL_SOCKET_PATH_BYTES, build_base_ssh_args, check_control_master_local_with_timeout,
    child_status_result, classify_remote_unreachable_reason, parse_extra_ssh_opts,
    resolve_control_socket_info,
};
use super::{format_remote_ssh_preview, remote_followup_hints};
use crate::cli::Invocation;
use crate::exit::ExitCodeError;
use hpc_compose::cli::{HoldOnExit, OutputFormat, RemoteInstallMode, WatchMode};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use hpc_compose::context::{ResolveRequest, Settings, SettingsProfile, resolve, write_settings};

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
    // Deterministic so repeated runs reuse the same stage.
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
    // Absolute, escaping, fully templated, or project-root dirs are skipped.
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
fn remote_protect_filters_cover_export_dir_and_rendered_script() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project = tmpdir.path();
    let compose = project.join("compose.yaml");
    fs::write(
            &compose,
            "services:\n  app:\n    image: redis:7\nslurm:\n  artifacts:\n    export_dir: ./results/${SLURM_JOB_ID}\n    paths:\n      - /hpc-compose/job/metrics/**\n",
        )
        .expect("compose");
    let context = resolve(&ResolveRequest {
        cwd: project.to_path_buf(),
        compose_file_override: Some(compose.clone()),
        ..ResolveRequest::default()
    })
    .expect("resolve context");
    let filters = remote_protect_filters(&context, project).expect("filters");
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
    let args = build_rsync_args(
        project,
        "h",
        "s",
        "ssh",
        None,
        &filters,
        RsyncProgress::None,
    );
    let separator = args.iter().position(|arg| arg == "--").expect("--");
    assert!(args[..separator].contains(&"--filter=P /results/**".to_string()));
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

    // Resolved before any prompt, so the confirmation shows exactly the
    // host and stage the delegated cancel/down will touch.
    let target = RemoteFollowupTarget::resolve(&context, "alice@login.example").expect("target");
    let stage = remote_stage_path(&remote_stage_root(&context, &compose).expect("stage root"));
    assert_eq!(
        target.confirmation_details(),
        vec![
            "login node: alice@login.example".to_string(),
            format!("stage: alice@login.example:{stage}"),
        ]
    );
    // An unusable destination fails during resolution, before prompting.
    assert!(RemoteFollowupTarget::resolve(&context, "-oProxyCommand=evil").is_err());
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
    // Each ancestor is protected so rsync never offers `*deleting out/`;
    // wildcard rules escape the literal `[`/`]` in the directory name.
    assert_eq!(
        filters,
        vec![
            "--filter=P /out/",
            "--filter=P /out/run\\[1\\]/",
            "--filter=P /out/run\\[1\\]/**",
            "--filter=P /hpc-compose.sbatch",
        ],
    );
    assert_eq!(
        rsync_protect_rule(&["a\\b", "c"], "/"),
        "--filter=P /a\\b/c/",
        "a pattern without wildcards keeps backslashes literal"
    );
    assert_eq!(
        rsync_protect_rule(&["a\\b", "x*y?"], "/**"),
        "--filter=P /a\\\\b/x\\*y\\?/**"
    );

    // A spec that cannot be loaded is an error, never silently unprotected.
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
fn forwarded_flags_force_line_mode_unless_detached() {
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
    assert_eq!(
        forwarded_up_flags(RemoteUpOptions {
            dry_run: true,
            no_preflight: true,
            ..remote_options()
        })
        .unwrap(),
        vec!["--no-preflight", "--dry-run", "--watch-mode", "line"]
    );
}

#[test]
fn forwarded_flags_preserve_behavioral_up_options() {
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
        no_receipt: false,
        quiet: false,
        install_mode: RemoteInstallMode::Auto,
        metrics_overrides: MetricsOverrides::default(),
        prepare_verbose: false,
        yes: true,
        parent_job: None,
        relation: crate::cli::LineageRelationArg::Rerun,
        wrap: Vec::new(),
    })
    .unwrap();
    assert_eq!(
        flags,
        vec![
            "--keep-failed-prep",
            "--skip-prepare",
            "--force-rebuild",
            "--no-preflight",
            "--allow-resume-changes",
            "--resume-diff-only",
            "--dry-run",
            "--detach",
            "--format",
            "json",
            "--print-endpoints",
            "--watch-mode",
            "line",
            "--hold-on-exit",
            "always",
        ]
    );
}

fn remote_opts_with_metrics(metrics: MetricsOverrides) -> RemoteUpOptions {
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
        watch_mode: WatchMode::Line,
        hold_on_exit: HoldOnExit::Always,
        notify: None,
        no_receipt: false,
        quiet: false,
        install_mode: RemoteInstallMode::Auto,
        metrics_overrides: metrics,
        prepare_verbose: false,
        yes: false,
        parent_job: None,
        relation: crate::cli::LineageRelationArg::Rerun,
        wrap: Vec::new(),
    }
}

#[test]
fn forwarded_up_flags_forwards_metrics_overrides() {
    // --no-metrics forwards through up --remote.
    let disabled = forwarded_up_flags(remote_opts_with_metrics(MetricsOverrides {
        disable: true,
        ..Default::default()
    }))
    .unwrap();
    assert!(disabled.iter().any(|flag| flag == "--no-metrics"));
    assert!(!disabled.iter().any(|flag| flag == "--metrics-interval"));

    // --metrics-interval N forwards the interval as a separate argument.
    let interval = forwarded_up_flags(remote_opts_with_metrics(MetricsOverrides {
        disable: false,
        interval_seconds: Some(2),
    }))
    .unwrap();
    let position = interval
        .iter()
        .position(|flag| flag == "--metrics-interval")
        .expect("interval flag forwarded");
    assert_eq!(interval.get(position + 1).map(String::as_str), Some("2"));
    assert!(!interval.iter().any(|flag| flag == "--no-metrics"));

    // Default overrides forward neither flag.
    let none = forwarded_up_flags(remote_opts_with_metrics(MetricsOverrides::default())).unwrap();
    assert!(!none.iter().any(|flag| flag == "--no-metrics"));
    assert!(!none.iter().any(|flag| flag == "--metrics-interval"));
}

#[test]
fn forwarded_up_flags_forwards_no_receipt_only_for_a_watched_run() {
    let watched = forwarded_up_flags(RemoteUpOptions {
        no_receipt: true,
        ..remote_options()
    })
    .unwrap();
    assert!(watched.iter().any(|flag| flag == "--no-receipt"));
    // A detached run prints no receipt, so there is nothing to suppress.
    let detached = forwarded_up_flags(RemoteUpOptions {
        no_receipt: true,
        detach: true,
        ..remote_options()
    })
    .unwrap();
    assert!(!detached.iter().any(|flag| flag == "--no-receipt"));
    let default = forwarded_up_flags(remote_options()).unwrap();
    assert!(!default.iter().any(|flag| flag == "--no-receipt"));
}

#[test]
fn forwarded_up_flags_forwards_prepare_verbose() {
    let on = forwarded_up_flags(RemoteUpOptions {
        prepare_verbose: true,
        ..remote_options()
    })
    .unwrap();
    assert!(on.iter().any(|flag| flag == "--prepare-verbose"));
    // Off by default, so a normal remote run does not enable it.
    let off = forwarded_up_flags(remote_options()).unwrap();
    assert!(!off.iter().any(|flag| flag == "--prepare-verbose"));
}

#[test]
fn forwarded_flags_reject_tui_remote_watch() {
    let err = forwarded_up_flags(RemoteUpOptions {
        watch_mode: WatchMode::Tui,
        ..remote_options()
    })
    .unwrap_err()
    .to_string();
    assert!(err.contains("--watch-mode tui"));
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
        context
            .compose_file
            .value
            .strip_prefix(&stage_root)
            .unwrap()
            .to_string_lossy(),
        "configs/app.yaml"
    );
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
    // env user wins over settings user
    assert_eq!(
        apply_login_user("haicore", Some("settings"), Some("envuser")),
        "envuser@haicore"
    );
    // explicit user@host is left untouched
    assert_eq!(
        apply_login_user("real@haicore", Some("vy3326"), Some("envuser")),
        "real@haicore"
    );
    // no user configured anywhere -> bare host (ssh config decides)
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
    // path present but unparsable version
    let candidates = parse_probe_candidates("/bin/hpc-compose\tgarbage");
    let unknown = candidates.first().expect("present");
    assert_eq!(unknown.version, None);
}

#[test]
fn select_probe_candidate_uses_installed_binary_when_path_candidate_is_old() {
    let selected = select_probe_candidate(
        "/usr/bin/hpc-compose\thpc-compose 0.1.40\n\
             /home/u/.local/bin/hpc-compose\thpc-compose 0.1.49\n",
        (0, 1, 49),
    )
    .expect("selected");

    assert_eq!(selected.path, "/home/u/.local/bin/hpc-compose");
    assert_eq!(selected.version, Some((0, 1, 49)));
}

#[test]
fn select_probe_candidate_reports_first_candidate_when_none_are_new_enough() {
    let selected = select_probe_candidate(
        "/usr/bin/hpc-compose\thpc-compose 0.1.40\n\
             /home/u/.local/bin/hpc-compose\thpc-compose 0.1.45\n",
        (0, 1, 49),
    )
    .expect("selected");

    assert_eq!(selected.path, "/usr/bin/hpc-compose");
    assert_eq!(selected.version, Some((0, 1, 40)));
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
fn resolve_install_mode_env_overrides_flag() {
    assert_eq!(
        resolve_install_mode(RemoteInstallMode::Auto, Some("never")),
        RemoteInstallMode::Never
    );
    assert_eq!(
        resolve_install_mode(RemoteInstallMode::Never, Some(" FORCE ")),
        RemoteInstallMode::Force
    );
    assert_eq!(
        resolve_install_mode(RemoteInstallMode::Force, Some("bogus")),
        RemoteInstallMode::Force
    );
    assert_eq!(
        resolve_install_mode(RemoteInstallMode::Auto, None),
        RemoteInstallMode::Auto
    );
}

#[test]
fn remote_binary_action_decides_per_mode() {
    let required = (0, 1, 49);
    let ok = RemoteBinary {
        path: "/bin/hpc-compose".to_string(),
        version: Some((0, 1, 49)),
    };
    let old = RemoteBinary {
        path: "/bin/hpc-compose".to_string(),
        version: Some((0, 1, 40)),
    };
    // auto
    assert_eq!(
        remote_binary_action(RemoteInstallMode::Auto, Some(&ok), required).unwrap(),
        RemoteAction::Use
    );
    assert_eq!(
        remote_binary_action(RemoteInstallMode::Auto, Some(&old), required).unwrap(),
        RemoteAction::Install
    );
    assert_eq!(
        remote_binary_action(RemoteInstallMode::Auto, None, required).unwrap(),
        RemoteAction::Install
    );
    // force always installs
    assert_eq!(
        remote_binary_action(RemoteInstallMode::Force, Some(&ok), required).unwrap(),
        RemoteAction::Install
    );
    // never: use if adequate, else error
    assert_eq!(
        remote_binary_action(RemoteInstallMode::Never, Some(&ok), required).unwrap(),
        RemoteAction::Use
    );
    assert!(remote_binary_action(RemoteInstallMode::Never, Some(&old), required).is_err());
    assert!(remote_binary_action(RemoteInstallMode::Never, None, required).is_err());
}

#[test]
fn post_install_too_old_only_flags_known_older_versions() {
    let required = (0, 1, 49);
    // A known-older install is rejected (fail hard instead of delegating).
    assert!(post_install_too_old(Some((0, 1, 40)), required));
    // Equal or newer is accepted.
    assert!(!post_install_too_old(Some((0, 1, 49)), required));
    assert!(!post_install_too_old(Some((0, 2, 0)), required));
    // Unparseable version is allowed through (cannot prove it is too old).
    assert!(!post_install_too_old(None, required));
}

#[test]
fn remote_followup_hints_substitute_real_job_id_or_placeholder() {
    // A captured job id is embedded so the hints are copy-pasteable.
    let with_id = remote_followup_hints(
        "vy3326@haicore.scc.kit.edu",
        &["hpc/uv.hpc-compose.yaml".to_string()],
        None,
        Some("1653779"),
    );
    assert!(with_id.contains(
            "hpc-compose stats  --remote=vy3326@haicore.scc.kit.edu -f hpc/uv.hpc-compose.yaml --job-id 1653779"
        ));
    // All follow-up commands, plus the stop line, are advertised.
    assert!(with_id.contains(
            "Stop the job:\n  hpc-compose cancel --remote=vy3326@haicore.scc.kit.edu -f hpc/uv.hpc-compose.yaml --job-id 1653779"
        ));
    for cmd in ["status", "stats", "logs", "pull", "cancel"] {
        assert!(
            with_id.contains(&format!("hpc-compose {cmd}")),
            "missing {cmd} hint"
        );
    }
    // Overlays and profile are preserved verbatim.
    let with_overlays = remote_followup_hints(
        "login01",
        &["base.yaml".to_string(), "haicore.yaml".to_string()],
        Some("haicore"),
        Some("42"),
    );
    assert!(with_overlays.contains(
            "hpc-compose status --remote=login01 -f base.yaml -f haicore.yaml --profile haicore --job-id 42"
        ));
    // With no captured id, fall back to a fillable placeholder.
    let placeholder = remote_followup_hints("host", &["c.yaml".to_string()], None, None);
    assert!(placeholder.contains("--job-id <job-id>"));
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

    // Modern remote `up`: result line on stdout, raw sbatch chatter on stderr.
    let modern = write_fake(
        "fake-ssh-modern",
        "#!/bin/sh\nprintf 'Submitted batch job 4242\\n' >&2\nprintf '%s\\n' '✓ Job 4242 submitted  (1 service)'\n",
    );
    let (_, job_id) = run_delegate_capturing_job_id(modern.to_str().expect("path"), &[])
        .expect("capture modern output");
    assert_eq!(job_id.as_deref(), Some("4242"));

    // Only stderr carries an id (stdout has no result line).
    let stderr_only = write_fake(
        "fake-ssh-stderr",
        "#!/bin/sh\nprintf 'Submitted batch job 5150\\n' >&2\nprintf 'watching\\n'\n",
    );
    let (_, job_id) = run_delegate_capturing_job_id(stderr_only.to_str().expect("path"), &[])
        .expect("capture stderr output");
    assert_eq!(job_id.as_deref(), Some("5150"));
}

#[test]
fn remote_followup_hints_quote_paths_with_spaces() {
    let hints = remote_followup_hints(
        "login01",
        &["my specs/app's compose.yaml".to_string()],
        None,
        Some("42"),
    );
    assert!(
        hints.contains(
            "hpc-compose status --remote=login01 -f 'my specs/app'\"'\"'s compose.yaml' --job-id 42"
        ),
        "{hints}"
    );
}

#[test]
fn rewrite_followup_args_keeps_payload_after_separator_verbatim() {
    let raw = vec![
        "logs".to_string(),
        "--remote=login".to_string(),
        "--grep".to_string(),
        "x".to_string(),
        "--".to_string(),
        "-f".to_string(),
        "--yes".to_string(),
        "--remote".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "c.yaml",
            Some("cfg/settings.toml"),
            FollowupEnvDefaults {
                profile: Some("dev"),
                settings_file: true,
            },
            FollowupAdjustments {
                assume_yes: true,
                force_line_watch: true,
                ..FollowupAdjustments::default()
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
}

#[test]
fn build_base_ssh_args_puts_user_opts_first_then_defaults() {
    let args = build_base_ssh_args(&["-o".to_string(), "ControlPersist=1h".to_string()]);
    // User opts come first so they win ssh's first-value-wins precedence.
    assert_eq!(&args[0], "-o");
    assert_eq!(&args[1], "ControlPersist=1h");
    // Interactive-alias neutralizers and multiplexing defaults are present.
    assert!(args.windows(2).any(|w| w == ["-o", "RemoteCommand=none"]));
    assert!(args.windows(2).any(|w| w == ["-o", "RequestTTY=no"]));
    assert!(args.iter().any(|a| a == "ControlMaster=auto"));
    // The user's ControlPersist precedes the hardcoded one, so it is the
    // first value ssh obtains.
    let first_persist = args
        .iter()
        .position(|a| a.starts_with("ControlPersist="))
        .expect("a ControlPersist value");
    assert_eq!(args[first_persist], "ControlPersist=1h");
}

#[test]
fn rewrite_followup_args_drops_remote_and_pins_spec_path() {
    // --remote=HOST is dropped; -f is rewritten to the stage-relative path;
    // everything else is forwarded verbatim.
    let raw = vec![
        "stats".to_string(),
        "--remote=vy3326@host".to_string(),
        "-f".to_string(),
        "hpc/local-compose.yaml".to_string(),
        "--job-id".to_string(),
        "123".to_string(),
        "--format".to_string(),
        "json".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "hpc/haicore/uv.hpc-compose.yaml",
            None,
            FollowupEnvDefaults::default(),
            FollowupAdjustments::default()
        ),
        vec![
            "stats",
            "-f",
            "hpc/haicore/uv.hpc-compose.yaml",
            "--job-id",
            "123",
            "--format",
            "json",
        ]
    );

    // Bare `--remote` (require_equals: no value token) and `--file=VALUE`; the
    // next arg must not be swallowed.
    let raw = vec![
        "logs".to_string(),
        "--remote".to_string(),
        "--file=compose.yaml".to_string(),
        "--follow".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "compose.yaml",
            None,
            FollowupEnvDefaults::default(),
            FollowupAdjustments::default()
        ),
        vec!["logs", "-f", "compose.yaml", "--follow"]
    );

    // No -f at all: the staged spec path is appended so discovery is pinned.
    let raw = vec!["status".to_string(), "--remote=host".to_string()];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "x.yaml",
            None,
            FollowupEnvDefaults::default(),
            FollowupAdjustments::default()
        ),
        vec!["status", "-f", "x.yaml"]
    );
}

#[test]
fn rewrite_followup_args_rewrites_explicit_settings_file() {
    let raw = vec![
        "--settings-file".to_string(),
        "/Users/me/project/.hpc-compose/settings.toml".to_string(),
        "stats".to_string(),
        "--remote=login".to_string(),
        "-f".to_string(),
        "/Users/me/project/compose.yaml".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "compose.yaml",
            Some(".hpc-compose/settings.toml"),
            FollowupEnvDefaults::default(),
            FollowupAdjustments::default()
        ),
        vec![
            "--settings-file",
            ".hpc-compose/settings.toml",
            "stats",
            "-f",
            "compose.yaml",
        ]
    );

    let raw = vec![
        "logs".to_string(),
        "--settings-file=/tmp/local-settings.toml".to_string(),
        "--remote".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "subdir/compose.yaml",
            Some("settings/cluster.toml"),
            FollowupEnvDefaults::default(),
            FollowupAdjustments::default()
        ),
        vec![
            "logs",
            "--settings-file",
            "settings/cluster.toml",
            "-f",
            "subdir/compose.yaml",
        ]
    );
}

#[test]
fn rewrite_followup_args_applies_remote_parity_adjustments() {
    // cancel/down: confirmed locally, so the remote run gets --yes once.
    let raw = vec![
        "-f".to_string(),
        "/laptop/compose.yaml".to_string(),
        "cancel".to_string(),
        "--remote".to_string(),
        "--job-id".to_string(),
        "42".to_string(),
    ];
    let confirmed = FollowupAdjustments {
        assume_yes: true,
        ..FollowupAdjustments::default()
    };
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "compose.yaml",
            None,
            FollowupEnvDefaults::default(),
            confirmed.clone()
        ),
        vec!["-f", "compose.yaml", "cancel", "--job-id", "42", "--yes"]
    );
    let raw = vec!["down".to_string(), "-y".to_string(), "--remote".to_string()];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "c.yaml",
            None,
            FollowupEnvDefaults::default(),
            confirmed
        ),
        vec!["down", "-y", "-f", "c.yaml"]
    );

    // watch: an explicit mode is replaced and a missing one is pinned to line.
    let line_only = FollowupAdjustments {
        force_line_watch: true,
        ..FollowupAdjustments::default()
    };
    let raw = vec![
        "watch".to_string(),
        "--watch-mode=auto".to_string(),
        "--remote=login".to_string(),
        "-fc.yaml".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "c.yaml",
            None,
            FollowupEnvDefaults::default(),
            line_only.clone()
        ),
        vec!["watch", "--watch-mode", "line", "-f", "c.yaml"]
    );
    let raw = vec!["watch".to_string(), "--remote".to_string()];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "c.yaml",
            None,
            FollowupEnvDefaults::default(),
            line_only
        ),
        vec!["watch", "-f", "c.yaml", "--watch-mode", "line"]
    );

    // HPC_COMPOSE_PROFILE / HPC_COMPOSE_SETTINGS_FILE do not cross SSH, so
    // they are spelled out unless the argv already names them.
    let env_defaults = FollowupEnvDefaults {
        profile: Some("dev"),
        settings_file: true,
    };
    let raw = vec!["status".to_string(), "--remote".to_string()];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "c.yaml",
            Some("cfg/settings.toml"),
            env_defaults,
            FollowupAdjustments::default()
        ),
        vec![
            "status",
            "-f",
            "c.yaml",
            "--profile",
            "dev",
            "--settings-file",
            "cfg/settings.toml"
        ]
    );
    let raw = vec![
        "--profile".to_string(),
        "prod".to_string(),
        "status".to_string(),
        "--remote".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "c.yaml",
            None,
            env_defaults,
            FollowupAdjustments::default()
        ),
        vec!["--profile", "prod", "status", "-f", "c.yaml"]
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
    // In-tree relative sources are fine.
    assert!(!volume_source_escapes_stage("./data", base, project));
    assert!(!volume_source_escapes_stage("data/out", base, project));
    // Relative sources that climb out of the staged subset are flagged.
    assert!(volume_source_escapes_stage("../common", base, project));
    assert!(volume_source_escapes_stage("../../outside", base, project));
    // Absolute (cluster) paths and still-interpolated sources are left alone.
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
    assert!(!probe.contains("exit 0; fi;"));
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
    // The snippet is wrapped to run under /bin/sh, not the login shell.
    assert_eq!(
        RemoteCommandBuilder::posix_snippet("echo hi").to_posix_sh(),
        "/bin/sh -c 'echo hi'"
    );
}

#[test]
fn build_rsync_args_targets_stage_and_carries_ssh_and_excludes() {
    let args = build_rsync_args(
        Path::new("/home/me/specs"),
        "login01",
        ".hpc-compose-remote/specs",
        "ssh -o ControlMaster=auto",
        None,
        &[],
        RsyncProgress::None,
    );
    assert!(args.contains(&"-az".to_string()));
    assert!(args.contains(&"ssh -o ControlMaster=auto".to_string()));
    // Runtime state is excluded, but the parent settings dir stays mutable:
    // changed or removed config files must not be protected from rsync.
    assert!(
        !args
            .windows(2)
            .any(|w| w == ["--filter", "P .hpc-compose/"])
    );
    assert!(args.contains(&".git".to_string()));
    assert!(args.contains(&"target".to_string()));
    assert!(!args.contains(&".hpc-compose".to_string()));
    assert!(args.contains(&".hpc-compose/jobs/".to_string()));
    assert!(args.contains(&".hpc-compose/locks/".to_string()));
    assert!(args.contains(&".hpc-compose/latest*.json".to_string()));
    assert!(args.contains(&".hpc-compose/[0-9]*/".to_string()));
    assert!(args.contains(&".hpc-compose/local-*/".to_string()));
    // Source has a trailing slash; destination is host:stage/.
    assert_eq!(args[args.len() - 3], "--");
    assert_eq!(args[args.len() - 2], "/home/me/specs/");
    assert_eq!(args[args.len() - 1], "login01:.hpc-compose-remote/specs/");
}

#[test]
fn build_rsync_args_appends_hpcignore_when_present() {
    let args = build_rsync_args(
        Path::new("/p"),
        "h",
        "s",
        "ssh",
        Some(Path::new("/p/.hpcignore")),
        &[],
        RsyncProgress::None,
    );
    let idx = args
        .iter()
        .position(|a| a == "--exclude-from")
        .expect("exclude-from present");
    assert_eq!(args[idx + 1], "/p/.hpcignore");
}

#[test]
fn build_rsync_args_uses_live_progress_on_terminals_and_stats_elsewhere() {
    let build = |progress| build_rsync_args(Path::new("/p"), "h", "s", "ssh", None, &[], progress);
    // Interactive terminal with rsync >= 3.1: rsync draws its own
    // whole-transfer progress line.
    let live = build(choose_rsync_progress(true, true, || true));
    assert!(live.contains(&"--info=progress2".to_string()));
    assert!(!live.contains(&"--stats".to_string()));
    // Progress flags stay options: they precede the `--` operand separator.
    let separator = live.iter().position(|arg| arg == "--").expect("separator");
    let flag = live
        .iter()
        .position(|arg| arg == "--info=progress2")
        .expect("progress flag");
    assert!(flag < separator);
    // Non-interactive stderr (CI, pipes): a condensed --stats summary, and
    // the rsync version is never probed.
    let stats = build(choose_rsync_progress(true, false, || {
        panic!("non-interactive runs must not probe rsync")
    }));
    assert!(stats.contains(&"--stats".to_string()));
    assert!(!stats.contains(&"--info=progress2".to_string()));
    // An interactive terminal with an rsync too old for progress2.
    assert_eq!(
        choose_rsync_progress(true, true, || false),
        RsyncProgress::Stats
    );
    // --quiet: no progress flags at all.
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

#[test]
fn parse_extra_ssh_opts_splits_shell_quoted_words() {
    assert_eq!(parse_extra_ssh_opts(None).unwrap(), Vec::<String>::new());
    assert_eq!(
        parse_extra_ssh_opts(Some("")).unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        parse_extra_ssh_opts(Some("-p 2222 -i /k")).unwrap(),
        vec!["-p", "2222", "-i", "/k"]
    );
    assert_eq!(
        parse_extra_ssh_opts(Some(
            r#"-p 2222 -i "/path with spaces/id_ed25519" -o 'ProxyCommand=ssh -W %h:%p jump'"#
        ))
        .unwrap(),
        vec![
            "-p",
            "2222",
            "-i",
            "/path with spaces/id_ed25519",
            "-o",
            "ProxyCommand=ssh -W %h:%p jump",
        ]
    );
    let err = parse_extra_ssh_opts(Some("-i '/unclosed")).unwrap_err();
    assert!(err.to_string().contains("HPC_COMPOSE_REMOTE_SSH_OPTS"));
    assert!(err.downcast_ref::<crate::exit::UsageError>().is_some());
}

#[test]
fn forwarded_up_flags_rejects_shell_metacharacters_in_parent_job() {
    let bad = RemoteUpOptions {
        parent_job: Some("12345; touch /tmp/pwned".to_string()),
        detach: true,
        ..remote_options()
    };
    let err =
        forwarded_up_flags(bad).expect_err("must reject shell metacharacters in --parent-job");
    assert!(
        err.to_string().contains("--parent-job") && err.to_string().contains("unsupported"),
        "got: {err:#}"
    );

    let ok = RemoteUpOptions {
        parent_job: Some("12345_0".to_string()),
        detach: true,
        ..remote_options()
    };
    let flags = forwarded_up_flags(ok).expect("valid array job id");
    assert!(flags.iter().any(|f| f == "--parent-job"));
    assert!(flags.iter().any(|f| f == "12345_0"));
}

#[cfg(unix)]
#[test]
fn stage_relative_compose_files_rejects_symlink_escaping_project_root() {
    use std::os::unix::fs::symlink;

    let outside = tempfile::tempdir().expect("outside");
    let secret = outside.path().join("outside.yaml");
    fs::write(&secret, "services: {}\n").expect("outside yaml");
    let project = tempfile::tempdir().expect("project");
    let link = project.path().join("escape.yaml");
    symlink(&secret, &link).expect("symlink");

    let err = stage_relative_compose_files(&[link], project.path())
        .expect_err("symlink escaping project root must be rejected");
    assert!(
        err.to_string().contains("outside staged project"),
        "got: {err:#}"
    );
}

#[test]
fn rewrite_followup_args_preserves_bare_shell_trailing_payload_without_separator() {
    let raw = vec![
        "shell".to_string(),
        "--service".to_string(),
        "app".to_string(),
        "--remote".to_string(),
        "hostname".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args(
            &raw,
            "compose.yaml",
            None,
            FollowupEnvDefaults::default(),
            FollowupAdjustments::default(),
        ),
        vec![
            "shell",
            "--service",
            "app",
            "-f",
            "compose.yaml",
            "--",
            "hostname"
        ]
    );

    let raw_with_dash_f = vec![
        "shell".to_string(),
        "--service".to_string(),
        "app".to_string(),
        "--remote".to_string(),
        "curl".to_string(),
        "-fsSL".to_string(),
        "https://example.com".to_string(),
    ];
    assert_eq!(
        rewrite_followup_args(
            &raw_with_dash_f,
            "compose.yaml",
            None,
            FollowupEnvDefaults::default(),
            FollowupAdjustments::default(),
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

#[cfg(unix)]
#[test]
fn run_remote_host_command_capture_flags_older_remote_binary_as_version_skew() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tmpdir");
    let fake_ssh = dir.path().join("fake-ssh");
    fs::write(
        &fake_ssh,
        "#!/bin/sh\nprintf '/usr/local/bin/hpc-compose\\thpc-compose 0.3.0\\n'\n",
    )
    .expect("write fake ssh");
    let mut perms = fs::metadata(&fake_ssh).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&fake_ssh, perms).expect("chmod");

    let outcome = run_remote_host_command_capture(
        fake_ssh.to_str().expect("path"),
        "login.example.edu",
        None,
        &[],
        &["jobs".into(), "list".into()],
    );
    match outcome {
        RemoteHostCaptureOutcome::VersionSkew(msg) => {
            assert!(msg.contains("0.3.0"), "got: {msg}");
        }
        other => panic!("expected VersionSkew, got {other:?}"),
    }
}

#[test]
fn classify_remote_unreachable_reason_distinguishes_controlpath_auth_and_generic_errors() {
    assert_eq!(
        classify_remote_unreachable_reason(
            "ControlPath \"/very/long/path\" too long for Unix domain socket"
        ),
        "controlpath_too_long"
    );
    assert_eq!(
        classify_remote_unreachable_reason(
            "Control socket connect(/home/alice/.ssh/cm-a@b:22): No such file or directory"
        ),
        "auth_required"
    );
    assert_eq!(
        classify_remote_unreachable_reason("no active ControlMaster session for login01"),
        "auth_required"
    );
    // Bogus `Master running` (OpenSSH success banner) and unrelated missing files
    // must never be misclassified as `auth_required`.
    assert_eq!(
        classify_remote_unreachable_reason("Master running (pid=1234)"),
        "ssh_error"
    );
    assert_eq!(
        classify_remote_unreachable_reason(
            "Warning: Identity file /nonexistent/id_ed25519 not accessible: No such file or directory."
        ),
        "ssh_error"
    );
    assert_eq!(
        classify_remote_unreachable_reason("ssh: Could not resolve hostname login.example"),
        "network"
    );
    assert_eq!(
        classify_remote_unreachable_reason("ssh -O check timed out after 10s"),
        "timeout"
    );
}

#[test]
fn probe_cache_dir_prefers_xdg_then_home_and_never_uses_shared_tmp() {
    use std::ffi::OsStr;

    assert_eq!(
        probe_cache_dir_from(
            Some(OsStr::new("/custom/xdg-cache")),
            Some(OsStr::new("/home/alice")),
        ),
        Some(PathBuf::from("/custom/xdg-cache/hpc-compose/probe-cache"))
    );
    assert_eq!(
        probe_cache_dir_from(None, Some(OsStr::new("/home/alice"))),
        Some(PathBuf::from("/home/alice/.cache/hpc-compose/probe-cache"))
    );
    assert_eq!(
        probe_cache_dir_from(Some(OsStr::new("")), Some(OsStr::new("/home/alice"))),
        Some(PathBuf::from("/home/alice/.cache/hpc-compose/probe-cache"))
    );
    assert_eq!(
        probe_cache_dir_from(None, None),
        None,
        "missing XDG_CACHE_HOME and HOME must skip caching instead of using /tmp"
    );
    assert_eq!(
        probe_cache_dir_from(Some(OsStr::new("")), Some(OsStr::new(""))),
        None,
        "empty XDG_CACHE_HOME and HOME must skip caching instead of using /tmp"
    );
}

#[cfg(unix)]
#[test]
fn probe_cache_rejects_symlinks_loose_permissions_and_future_timestamps() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let tmp = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmp.path().join("probe-cache");
    let bin = RemoteBinary {
        path: "/usr/local/bin/hpc-compose".to_string(),
        version: Some((9, 0, 0)),
    };

    // 1. Valid write creates 0700 dir and 0600 file, and round-trips cleanly.
    write_probe_cache_in(
        &cache_dir,
        "ssh",
        "login01",
        (1, 2),
        ProbePreference::PathFirst,
        &bin,
    );
    assert_eq!(
        fs::symlink_metadata(&cache_dir)
            .expect("dir meta")
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    let cache_file = probe_cache_key_path_in(
        &cache_dir,
        "ssh",
        "login01",
        (1, 2),
        ProbePreference::PathFirst,
    );
    assert_eq!(
        fs::symlink_metadata(&cache_file)
            .expect("file meta")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        read_probe_cache_in(
            &cache_dir,
            "ssh",
            "login01",
            (1, 2),
            ProbePreference::PathFirst,
            (0, 4, 0),
        ),
        Some(bin.clone())
    );

    // 2. Reject group/world-accessible file.
    fs::set_permissions(&cache_file, fs::Permissions::from_mode(0o644)).expect("chmod 644");
    assert!(
        read_probe_cache_in(
            &cache_dir,
            "ssh",
            "login01",
            (1, 2),
            ProbePreference::PathFirst,
            (0, 4, 0),
        )
        .is_none()
    );
    fs::set_permissions(&cache_file, fs::Permissions::from_mode(0o600)).expect("chmod 600");

    // 3. Reject future checked_at_unix (> now + 60).
    let future_entry = ProbeCacheEntry {
        path: "/evil/hpc-compose".to_string(),
        version: Some((99, 0, 0)),
        checked_at_unix: hpc_compose::time_util::unix_timestamp_now().saturating_add(3600),
    };
    fs::write(
        &cache_file,
        serde_json::to_vec(&future_entry).expect("serialize future"),
    )
    .expect("write future");
    assert!(
        read_probe_cache_in(
            &cache_dir,
            "ssh",
            "login01",
            (1, 2),
            ProbePreference::PathFirst,
            (0, 4, 0),
        )
        .is_none()
    );

    // 4. Reject symlinked cache file and symlinked cache directory.
    let decoy = tmp.path().join("decoy.json");
    fs::write(&decoy, b"{}").expect("write decoy");
    fs::set_permissions(&decoy, fs::Permissions::from_mode(0o600)).expect("chmod decoy");
    fs::remove_file(&cache_file).expect("rm file");
    symlink(&decoy, &cache_file).expect("symlink file");
    assert!(
        read_probe_cache_in(
            &cache_dir,
            "ssh",
            "login01",
            (1, 2),
            ProbePreference::PathFirst,
            (0, 4, 0),
        )
        .is_none()
    );
    write_probe_cache_in(
        &cache_dir,
        "ssh",
        "login01",
        (1, 2),
        ProbePreference::PathFirst,
        &bin,
    );
    assert_eq!(
        fs::read_to_string(&decoy).expect("read decoy"),
        "{}",
        "write_probe_cache_in must refuse to follow a symlinked cache entry"
    );

    let symlink_dir = tmp.path().join("symlink-cache-dir");
    symlink(&cache_dir, &symlink_dir).expect("symlink dir");
    assert!(
        read_probe_cache_in(
            &symlink_dir,
            "ssh",
            "login01",
            (1, 2),
            ProbePreference::PathFirst,
            (0, 4, 0),
        )
        .is_none()
    );
}

#[cfg(unix)]
#[test]
fn ssh_g_runs_with_explicit_ssh_bin_path_and_flags_long_controlpath() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let fake_ssh = tmp.path().join("custom-ssh");
    let long_path = format!(
        "{}/cm-{}",
        tmp.path().display(),
        "a".repeat(MAX_CONTROL_SOCKET_PATH_BYTES + 20)
    );
    fs::write(
            &fake_ssh,
            format!(
                "#!/bin/sh\nprintf 'user alice\\nhostname login.cluster.edu\\nport 2222\\ncontrolpath {long_path}\\ncontrolpersist 10m\\n'\n"
            ),
        )
        .expect("write fake ssh");
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");

    let info = resolve_control_socket_info(fake_ssh.to_str().expect("path"), &[], "alias-host");
    assert_eq!(info.socket_path, Some(PathBuf::from(&long_path)));
    assert!(info.socket_path_too_long);
    assert_eq!(info.control_persist_seconds, Some(600));
    assert_eq!(info.estimated_expires_in_seconds, None);
}

#[cfg(unix)]
#[test]
fn noninteractive_ssh_helpers_kill_and_reap_timed_out_children() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let slow_ssh = tmp.path().join("slow-ssh");
    fs::write(&slow_ssh, "#!/bin/sh\nexec sleep 30\n").expect("write slow ssh");
    fs::set_permissions(&slow_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");
    let ssh_path = slow_ssh.to_str().expect("path");

    let started = Instant::now();
    let check_err = check_control_master_local_with_timeout(
        ssh_path,
        &[],
        "login01",
        Duration::from_millis(150),
    )
    .expect_err("check should time out");
    assert_eq!(check_err.reason, "timeout");
    assert!(!check_err.stale_socket);
    assert!(started.elapsed() < Duration::from_secs(5));

    let started = Instant::now();
    let probe_err = probe_remote_binary_with_preference_timeout(
        ssh_path,
        &[],
        "login01",
        ProbePreference::PathFirst,
        (0, 4, 0),
        Duration::from_millis(150),
    )
    .expect_err("probe should time out");
    assert!(probe_err.to_string().contains("timed out"), "{probe_err}");
    assert!(started.elapsed() < Duration::from_secs(5));

    let started = Instant::now();
    let slow_cmd_ssh = tmp.path().join("slow-cmd-ssh");
    fs::write(
            &slow_cmd_ssh,
            format!(
                "#!/bin/sh\n\
                 case \"$*\" in\n\
                   *\"-G\"*) exit 1 ;;\n\
                   *\"--version\"*) printf '/usr/local/bin/hpc-compose\\thpc-compose {}\\n'; exit 0 ;;\n\
                 esac\n\
                 exec sleep 30\n",
                env!("CARGO_PKG_VERSION")
            ),
        )
        .expect("write slow cmd ssh");
    fs::set_permissions(&slow_cmd_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");
    let cap = run_remote_host_command_capture_with_timeout(
        slow_cmd_ssh.to_str().expect("path"),
        "login01",
        None,
        &[],
        &["jobs".into(), "list".into()],
        false,
        Duration::from_millis(150),
    );
    match cap {
        RemoteHostCaptureOutcome::Unreachable {
            reason_kind: Some(reason),
            detail,
        } => {
            assert_eq!(reason, "timeout");
            assert!(detail.contains("timed out"), "{detail}");
        }
        other => panic!("expected timeout Unreachable, got {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn rewrite_followup_args_strips_mux_only_flag() {
    let raw = vec![
        "jobs".to_string(),
        "list".to_string(),
        "--remote=login01".to_string(),
        "--mux-only".to_string(),
        "--with-status".to_string(),
    ];
    let rewritten = rewrite_followup_args(
        &raw,
        "compose.yaml",
        None,
        FollowupEnvDefaults::default(),
        FollowupAdjustments {
            mux_only: true,
            ..FollowupAdjustments::default()
        },
    );
    assert!(
        !rewritten.iter().any(|arg| arg == "--mux-only"),
        "{rewritten:?}"
    );
    assert!(
        rewritten.iter().any(|arg| arg == "--with-status"),
        "{rewritten:?}"
    );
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

    // 1. Missing ssh binary (spawn error): remote_logout must NOT delete
    //    the regular file at ControlPath and must return a non-zero error.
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
    assert!(
        logout_err.to_string().contains("failed to close"),
        "{logout_err}"
    );
    assert!(
        precious_file.is_file(),
        "remote_logout must never unlink a non-socket regular file"
    );

    // 2. Fake ssh whose `-O check` reports stale socket and `-MNf` exits 0
    //    WITHOUT creating a live master: remote_login must neither delete
    //    the regular file nor report `authenticated: true`.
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
        settings_file: Some(settings_path.clone()),
        compose_file_override: Some(compose.clone()),
        binary_overrides: Default::default(),
        huggingface_cli_bin: None,
    })
    .expect("resolve 2");

    let login_err = remote_login(&ctx2, None, Some(OutputFormat::Json), true)
        .expect_err("login must fail when post-login -O check sees no live ControlMaster");
    assert!(
        login_err
            .to_string()
            .contains("no live ControlMaster session is active"),
        "{login_err}"
    );
    assert!(
        precious_file.is_file(),
        "remote_login must never unlink a non-socket regular file"
    );

    // 3. Single-host `--mux-only` follow-up fails closed with zero remote
    //    probe/command calls when no live ControlMaster exists.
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
            && mux_err.to_string().contains("remote login"),
        "{mux_err}"
    );
}

#[test]
fn run_remote_host_command_capture_classifies_missing_ssh_bin_as_unreachable() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let missing_ssh = dir.path().join("no-such-ssh");
    let outcome = run_remote_host_command_capture(
        missing_ssh.to_str().expect("path"),
        "login.example.edu",
        None,
        &[],
        &["jobs".into(), "list".into()],
    );
    match outcome {
        RemoteHostCaptureOutcome::Unreachable {
            detail,
            reason_kind,
        } => {
            assert_eq!(
                reason_kind.as_deref(),
                Some("ssh_error"),
                "detail: {detail}"
            );
        }
        other => panic!("expected Unreachable(ssh_error) for missing ssh_bin, got {other:?}"),
    }
}

#[test]
fn strip_jump_host_ssh_opts_drops_separate_and_attached_dash_j_only() {
    let input: Vec<String> = [
        "-p",
        "2222",
        "-J",
        "bastion.example",
        "-i",
        "/tmp/-Jkey",
        "-Jjump2.example",
        "-o",
        "ControlPath=/tmp/cm",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    assert_eq!(
        strip_jump_host_ssh_opts(&input),
        vec![
            "-p",
            "2222",
            "-i",
            "/tmp/-Jkey",
            "-o",
            "ControlPath=/tmp/cm",
        ]
    );
}

#[cfg(unix)]
#[test]
fn mux_only_helpers_strip_jump_hosts_before_prepending_proxy_command_false() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let ssh_log = tmp.path().join("ssh.log");
    let fake_ssh = tmp.path().join("fake-ssh-mux");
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
             printf 'ok-output'\n",
            ssh_log.display(),
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("fake ssh");
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");

    let compose = tmp.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("compose");
    let mut settings = Settings::default();
    settings.defaults.login_host = Some("alice@login01".to_string());
    settings.defaults.binaries.ssh = Some(fake_ssh.display().to_string());
    settings.defaults.ssh_opts = vec![
        "-J".to_string(),
        "bastion.example".to_string(),
        "-Jjump2".to_string(),
        "-p".to_string(),
        "2222".to_string(),
    ];
    let settings_path = tmp.path().join(".hpc-compose/settings.toml");
    write_settings(&settings_path, &settings).expect("write settings");
    let ctx = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: None,
        settings_file: Some(settings_path),
        compose_file_override: Some(compose),
        binary_overrides: Default::default(),
        huggingface_cli_bin: None,
    })
    .expect("resolve");

    let followup_opts = prepare_followup_ssh_opts(&ctx, "alice@login01", true).expect("mux opts");
    assert!(
        followup_opts.iter().any(|opt| opt == "ProxyCommand=false"),
        "{followup_opts:?}"
    );
    assert!(
        !followup_opts.iter().any(|opt| opt.starts_with("-J")),
        "mux-only followup opts must strip -J: {followup_opts:?}"
    );
    assert!(
        followup_opts.windows(2).any(|w| w == ["-p", "2222"]),
        "non-jump ssh opts must be preserved: {followup_opts:?}"
    );

    let outcome = run_remote_host_command_capture_with_options(
        fake_ssh.to_str().expect("path"),
        "alice@login01",
        Some(".hpc-compose-remote/app"),
        &[
            "-J".to_string(),
            "bastion.example".to_string(),
            "-p".to_string(),
            "2222".to_string(),
        ],
        &["jobs".into(), "list".into()],
        true,
    );
    match outcome {
        RemoteHostCaptureOutcome::Ok(out) => assert_eq!(out, "ok-output"),
        other => panic!("expected Ok, got {other:?}"),
    }
    let logged = fs::read_to_string(&ssh_log).expect("ssh log");
    let probe_or_cmd_lines: Vec<&str> = logged
        .lines()
        .filter(|line| line.contains("ProxyCommand=false"))
        .collect();
    assert!(!probe_or_cmd_lines.is_empty(), "{logged}");
    for line in &probe_or_cmd_lines {
        assert!(
            !line.contains("-J"),
            "mux-only ssh call must not combine -J with ProxyCommand=false: {line}"
        );
    }
    assert!(
        logged.contains(
            "/bin/sh -c 'cd -- \"$1\" && shift && exec \"$@\"' _ '.hpc-compose-remote/app'"
        ),
        "expected posix_sh `cd --` wrapper in remote capture command: {logged}"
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

    // 1. Older remote version (0.3.0) is rejected before invoking `status --for-spec-diff`.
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
        Some(crate::commands::runtime::DiffOutputFormat::Json),
        true,
    )
    .expect_err("older remote must be rejected");
    let msg_old = err_old.to_string();
    assert!(
        msg_old.contains("older than required")
            && msg_old.contains("Update hpc-compose on both hosts"),
        "got: {msg_old}"
    );
    assert!(
        !msg_old.contains("SHOULD_NOT_RUN_STATUS"),
        "older remote should fail at probe check before executing status: {msg_old}"
    );

    // 2. Remote with matching semver that still rejects `--for-spec-diff` with a
    //    Clap error surfaces the actionable version-skew guidance.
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
        Some(crate::commands::runtime::DiffOutputFormat::Json),
        true,
    )
    .expect_err("unsupported --for-spec-diff must error");
    let msg_clap = err_clap.to_string();
    assert!(
        msg_clap.contains("Update hpc-compose on both hosts"),
        "expected actionable version-skew guidance, got: {msg_clap}"
    );
    assert!(
        !msg_clap.contains("unexpected argument"),
        "raw Clap error must be replaced with actionable guidance: {msg_clap}"
    );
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
        &crate::redaction::diagnostic_secret_values(&ctx),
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
        Some(crate::commands::runtime::DiffOutputFormat::Json),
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
    assert!(
        logged.contains("'--settings-file' '.hpc-compose/settings.toml'"),
        "remote_followup_to must forward discovered staged settings file: {logged}"
    );
    assert!(
        logged.contains("/bin/sh -c 'cd -- \"$1\" && shift && exec \"$@\"' _ '"),
        "remote_followup_to must wrap `cd --` via /bin/sh -c: {logged}"
    );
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
        super::super::lifecycle::JobsExportCliOptions {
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
    assert!(
        logged.contains("/bin/sh -c 'rm -rf -- \"$HOME/$1\"' _ '.hpc-compose-export-"),
        "RAII guard must clean up remote temp dir via positional $HOME/$1 on early error: {logged}"
    );
    assert!(
        logged.contains("mkdir -p -- \"$remote_export_root\" && cd -- \"$stage_dir\""),
        "remote export command must pass positional `mkdir -p --` and `cd --`: {logged}"
    );
    let leaked_local: Vec<_> = fs::read_dir(&out_parent)
        .expect("out parent exists")
        .filter_map(|entry| entry.ok())
        .collect();
    assert!(
        leaked_local.is_empty(),
        "RAII guard must remove local staging dir on early error, found: {leaked_local:?}"
    );
}

#[test]
fn resolve_all_profile_session_targets_trims_and_falls_back_on_blank_fields() {
    let mut settings = Settings::default();
    settings.defaults.login_host = Some("  default.cluster.edu  ".to_string());
    settings.defaults.login_user = Some("  alice  ".to_string());

    settings.profiles.insert(
        "blank_overrides".to_string(),
        SettingsProfile {
            login_host: Some("   ".to_string()),
            login_user: Some(" \t ".to_string()),
            ..SettingsProfile::default()
        },
    );
    settings.profiles.insert(
        "trimmed_override".to_string(),
        SettingsProfile {
            login_host: Some("  gpu.cluster.edu  ".to_string()),
            login_user: Some("  bob  ".to_string()),
            ..SettingsProfile::default()
        },
    );

    let targets = resolve_all_profile_session_targets(&settings, &[], None).expect("targets");
    assert_eq!(targets.len(), 2);
    let by_profile: std::collections::BTreeMap<_, _> = targets
        .into_iter()
        .map(|t| (t.profile.expect("profile"), t.login_host))
        .collect();
    assert_eq!(
        by_profile["blank_overrides"], "alice@default.cluster.edu",
        "whitespace-only profile overrides must fall back to defaults"
    );
    assert_eq!(
        by_profile["trimmed_override"], "bob@gpu.cluster.edu",
        "profile host and user must be trimmed individually"
    );
}

#[cfg(unix)]
#[test]
fn resolve_control_socket_info_treats_controlpath_none_as_no_socket() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let fake_ssh = tmp.path().join("ssh-controlpath-none");
    fs::write(
        &fake_ssh,
        "#!/bin/sh\nprintf 'user alice\\nhostname login.cluster.edu\\nport 22\\ncontrolpath none\\ncontrolpersist no\\n'\n",
    )
    .expect("fake ssh");
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");

    let info = resolve_control_socket_info(fake_ssh.to_str().expect("path"), &[], "login01");
    assert_eq!(info.socket_path, None);
    assert!(!info.socket_present);
    assert!(!info.socket_path_too_long);
}

#[cfg(unix)]
#[test]
fn remove_stale_login_socket_invalidates_probe_cache_before_unlink() {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::net::UnixListener;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let sock_path = tmp.path().join("cm.sock");
    let listener = UnixListener::bind(&sock_path).expect("bind unix socket");
    drop(listener);
    let meta = fs::symlink_metadata(&sock_path).expect("sock meta");
    let dev_ino = (meta.dev(), meta.ino());

    let cache_dir = tmp.path().join("probe-cache");
    let bin = RemoteBinary {
        path: "/usr/local/bin/hpc-compose".to_string(),
        version: Some((9, 0, 0)),
    };
    write_probe_cache_in(
        &cache_dir,
        "ssh",
        "alice@login01",
        dev_ino,
        ProbePreference::PathFirst,
        &bin,
    );
    assert!(
        read_probe_cache_in(
            &cache_dir,
            "ssh",
            "alice@login01",
            dev_ino,
            ProbePreference::PathFirst,
            (0, 4, 0),
        )
        .is_some()
    );

    let info = ControlSocketInfo {
        socket_path: Some(sock_path.clone()),
        socket_path_bytes: sock_path.as_os_str().len(),
        socket_path_too_long: false,
        socket_present: true,
        is_unix_socket: true,
        socket_dev_ino: Some(dev_ino),
        control_persist_seconds: Some(600),
        socket_age_seconds: Some(1),
        estimated_expires_in_seconds: None,
    };
    assert!(remove_stale_login_socket_with_cache_dir(
        Some(&cache_dir),
        "ssh",
        "alice@login01",
        &info,
        true,
    ));
    assert!(!sock_path.exists(), "stale socket must be unlinked");
    assert!(
        read_probe_cache_in(
            &cache_dir,
            "ssh",
            "alice@login01",
            dev_ino,
            ProbePreference::PathFirst,
            (0, 4, 0),
        )
        .is_none(),
        "probe cache for stale socket (dev, ino) must be invalidated before unlink"
    );
}

#[test]
fn format_remote_ssh_preview_quotes_embedded_single_quotes_safely() {
    let remote_cmd = "cd -- '.hpc-compose-remote/app' && '/bin/hpc-compose' up -f 'compose.yaml'";
    let preview = format_remote_ssh_preview("alice@login01", remote_cmd);
    let words = crate::shell_quote::split_shell_words(preview.trim()).expect("valid shell words");
    assert_eq!(words, vec!["ssh", "alice@login01", remote_cmd]);
}

#[test]
fn validate_remote_destination_rejects_empty_string() {
    let err = validate_remote_destination("").expect_err("empty destination must be rejected");
    assert!(err.to_string().contains("must not be empty"), "{err}");
}

#[cfg(unix)]
#[test]
fn mux_only_capture_respects_caller_timeout_for_local_control_check() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let slow_ssh = tmp.path().join("slow-ssh-mux");
    fs::write(&slow_ssh, "#!/bin/sh\nexec sleep 30\n").expect("slow ssh");
    fs::set_permissions(&slow_ssh, fs::Permissions::from_mode(0o755)).expect("chmod");

    let started = Instant::now();
    let outcome = run_remote_host_command_capture_with_timeout(
        slow_ssh.to_str().expect("path"),
        "login01",
        None,
        &[],
        &["jobs".into(), "list".into()],
        true,
        Duration::from_millis(150),
    );
    match outcome {
        RemoteHostCaptureOutcome::Unreachable {
            reason_kind: Some(reason),
            ..
        } => assert_eq!(reason, "timeout"),
        other => panic!("expected timeout Unreachable, got {other:?}"),
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "mux-only capture must bound local control check by caller timeout"
    );
}

#[test]
fn forwarded_up_flags_and_remote_command_with_env_preserve_notify_hints() {
    let opts = RemoteUpOptions {
        notify: Some(crate::cli::TerminalNotificationMode::Osc),
        ..remote_options()
    };
    let flags = forwarded_up_flags(opts).expect("flags");
    assert!(
        flags.contains(&"--notify=osc".to_string()),
        "expected --notify=osc in forwarded flags: {flags:?}"
    );

    // Detach and dry-run must never forward --notify (remote clap conflict).
    for (detach, dry_run) in [(true, false), (false, true)] {
        let suppressed = forwarded_up_flags(RemoteUpOptions {
            detach,
            dry_run,
            notify: Some(crate::cli::TerminalNotificationMode::Auto),
            ..remote_options()
        })
        .expect("suppressed flags");
        assert!(
            !suppressed.iter().any(|f| f.starts_with("--notify")),
            "detach={detach} dry_run={dry_run} must not emit --notify: {suppressed:?}"
        );
    }

    let cmd = build_remote_command_many_with_env(
        "/usr/local/bin/hpc-compose",
        ".hpc-compose-remote/app-123456",
        &["compose.yaml".to_string()],
        &[],
        &flags,
        Some("env HPC_COMPOSE_FORCE_NOTIFY=1 HPC_COMPOSE_NOTIFY_DIALECT=osc9"),
    );
    assert!(
        cmd.starts_with("/bin/sh -c 'cd -- \"$1\" && shift && exec \"$@\"' _ '.hpc-compose-remote/app-123456' 'env' 'HPC_COMPOSE_FORCE_NOTIFY=1' 'HPC_COMPOSE_NOTIFY_DIALECT=osc9' '/usr/local/bin/hpc-compose' 'up'"),
        "expected posix_sh positional env notify prefix immediately before remote binary: {cmd}"
    );
}

#[test]
fn combine_remote_env_prefix_merges_notify_and_delegated_hint_assignments() {
    let hint_env = crate::commands::runtime::run_receipt::remote_hint_env_assignments(
        "user@login",
        &["local/compose.yaml".to_string()],
        Some("gpu"),
    );
    let combined = super::combine_remote_env_prefix(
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
    assert_eq!(super::combine_remote_env_prefix(None, &[]), None);
}

#[test]
fn remote_command_builder_wraps_every_ssh_shape_in_posix_sh_and_quotes_dynamic_operands() {
    let mkdir = RemoteCommandBuilder::mkdir("-leading/dir's name").to_posix_sh();
    assert_eq!(
        mkdir,
        "/bin/sh -c 'mkdir -p -- \"$1\"' _ '-leading/dir'\"'\"'s name'"
    );

    let cleanup = RemoteCommandBuilder::remove_home_relative("$(touch /tmp/pwn)\"x").to_posix_sh();
    assert_eq!(
        cleanup,
        "/bin/sh -c 'rm -rf -- \"$HOME/$1\"' _ '$(touch /tmp/pwn)\"x'"
    );

    let no_stage = RemoteCommandBuilder::exec("/usr/bin/hpc-compose")
        .args(["jobs", "list", "--format", "json"])
        .to_posix_sh();
    assert_eq!(
        no_stage,
        "/bin/sh -c 'exec \"$@\"' _ '/usr/bin/hpc-compose' 'jobs' 'list' '--format' 'json'"
    );

    let export = RemoteCommandBuilder::home_relative_export(
        ".hpc-compose-export-1",
        ".hpc-compose-export-1/bundle",
        ".hpc-compose-remote/app's",
        "/usr/bin/hpc-compose",
    )
    .args(["jobs", "export", "--format", "json"])
    .to_posix_sh();
    assert!(export.starts_with("/bin/sh -c 'remote_export_root=\"$HOME/$1\"; remote_export_out=\"$HOME/$2\"; stage_dir=\"$3\"; shift 3 && mkdir -p -- \"$remote_export_root\" && cd -- \"$stage_dir\" && exec \"$@\" --out \"$remote_export_out\"' _ "));
    assert!(export.contains("'.hpc-compose-export-1' '.hpc-compose-export-1/bundle' '.hpc-compose-remote/app'\"'\"'s' '/usr/bin/hpc-compose' 'jobs' 'export' '--format' 'json'"));

    let transport = build_rsync_ssh_transport(
        "/opt/my ssh/ssh",
        &[
            "-o".to_string(),
            "ControlPath=~/.ssh/cm-%r@%h:%p".to_string(),
            "-o".to_string(),
            "ProxyCommand=ssh -W %h:%p jump".to_string(),
        ],
    );
    assert_eq!(
        transport,
        "'/opt/my ssh/ssh' -o ControlPath=~/.ssh/cm-%r@%h:%p -o 'ProxyCommand=ssh -W %h:%p jump'"
    );
}

#[cfg(unix)]
#[test]
fn remote_command_builder_executes_safely_under_posix_and_csh_login_shells() {
    let mut shells = vec!["/bin/sh"];
    for candidate in ["/bin/csh", "/bin/tcsh"] {
        if Path::new(candidate).is_file() {
            shells.push(candidate);
        }
    }

    for shell in shells {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let home = tmp.path().join("home");
        fs::create_dir_all(&home).expect("home");

        // 1. mkdir with leading dash, space, embedded single quote, and shell metacharacters.
        let stage_rel = "-stage dir/it's $HOME `id`";
        let mkdir_cmd = RemoteCommandBuilder::mkdir(stage_rel).to_posix_sh();
        let mkdir_out = Command::new(shell)
            .args(["-c", &mkdir_cmd])
            .current_dir(tmp.path())
            .env("HOME", &home)
            .output()
            .expect("run mkdir under login shell");
        assert!(
            mkdir_out.status.success(),
            "shell={shell} mkdir failed: {}",
            String::from_utf8_lossy(&mkdir_out.stderr)
        );
        let stage_path = tmp.path().join(stage_rel);
        assert!(
            stage_path.is_dir(),
            "shell={shell} must create literal stage dir"
        );

        // 2. cd + env + exec preserving exact arguments and env values without expansion.
        let capture_bin = tmp.path().join("capture-bin");
        let capture_out = tmp.path().join("captured.txt");
        crate::platform::write_test_script(
            &capture_bin,
            &format!(
                "#!/bin/sh\nprintf 'PWD=%s\\nENV=%s\\n' \"$PWD\" \"${{HPC_COMPOSE_HINT_FILES:-}}\" > '{out}'\nfor arg in \"$@\"; do printf 'ARG=%s\\n' \"$arg\" >> '{out}'; done\n",
                out = capture_out.display()
            ),
        );
        let env_prefix = super::combine_remote_env_prefix(
            Some("env HPC_COMPOSE_FORCE_NOTIFY=1"),
            &crate::commands::runtime::run_receipt::remote_hint_env_assignments(
                "alice@cluster",
                &["dir with space/it's.yaml".to_string()],
                None,
            ),
        );
        let exec_cmd = RemoteCommandBuilder::exec(capture_bin.to_string_lossy().as_ref())
            .in_stage(stage_rel)
            .env_prefix(env_prefix.as_deref())
            .args(["up", "-f", "my'spec $HOME;echo bad.yaml"])
            .to_posix_sh();
        let exec_out = Command::new(shell)
            .args(["-c", &exec_cmd])
            .current_dir(tmp.path())
            .env("HOME", &home)
            .output()
            .expect("run exec under login shell");
        assert!(
            exec_out.status.success(),
            "shell={shell} exec failed: {}",
            String::from_utf8_lossy(&exec_out.stderr)
        );
        let captured = fs::read_to_string(&capture_out).expect("read captured");
        assert!(
            captured.contains("ENV=[\"dir with space/it's.yaml\"]\n"),
            "shell={shell} env mangled:\n{captured}"
        );
        assert!(
            captured.contains("ARG=up\nARG=-f\nARG=my'spec $HOME;echo bad.yaml\n"),
            "shell={shell} args mangled:\n{captured}"
        );

        // 3. Positional $HOME/$1 export & cleanup keep metacharacters literal and never touch siblings.
        let untouched = home.join("keep-me");
        fs::write(&untouched, "safe").expect("keep-me");
        let sneaky_rel = ".hpc-compose-export-$(echo bad)'x";
        let sneaky_out_rel = format!("{sneaky_rel}/bundle");
        let export_cmd = RemoteCommandBuilder::home_relative_export(
            sneaky_rel,
            &sneaky_out_rel,
            stage_rel,
            capture_bin.to_string_lossy().as_ref(),
        )
        .args(["jobs", "export"])
        .to_posix_sh();
        let export_out = Command::new(shell)
            .args(["-c", &export_cmd])
            .current_dir(tmp.path())
            .env("HOME", &home)
            .output()
            .expect("run export under login shell");
        assert!(
            export_out.status.success(),
            "shell={shell} export failed: {}",
            String::from_utf8_lossy(&export_out.stderr)
        );
        assert!(
            home.join(sneaky_rel).is_dir(),
            "shell={shell} export root must be created literally under $HOME"
        );
        let captured_export = fs::read_to_string(&capture_out).expect("read export capture");
        assert!(
            captured_export.contains(&format!(
                "ARG=--out\nARG={}/{sneaky_out_rel}\n",
                home.display()
            )),
            "shell={shell} export --out mangled:\n{captured_export}"
        );

        let rm_cmd = RemoteCommandBuilder::remove_home_relative(sneaky_rel).to_posix_sh();
        let rm_out = Command::new(shell)
            .args(["-c", &rm_cmd])
            .current_dir(tmp.path())
            .env("HOME", &home)
            .output()
            .expect("run cleanup under login shell");
        assert!(
            rm_out.status.success(),
            "shell={shell} cleanup failed: {}",
            String::from_utf8_lossy(&rm_out.stderr)
        );
        assert!(
            !home.join(sneaky_rel).exists(),
            "shell={shell} cleanup must remove literal dir"
        );
        assert!(
            untouched.is_file(),
            "shell={shell} cleanup must not affect sibling files"
        );
    }
}
