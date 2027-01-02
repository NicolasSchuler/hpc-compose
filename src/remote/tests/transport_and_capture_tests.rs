use super::super::capture::{
    RemoteHostCaptureOutcome, prepare_followup_ssh_opts, run_remote_host_command_capture,
    run_remote_host_command_capture_with_options, run_remote_host_command_capture_with_timeout,
    strip_jump_host_ssh_opts,
};
use super::super::command::{
    RemoteCommandBuilder, build_remote_command_many_with_env, combine_remote_env_prefix,
    format_remote_ssh_preview, validate_forwarded_job_id,
};
use super::super::install::probe_remote_binary_with_preference_timeout;
use super::super::probe_cache::{
    ProbeCacheEntry, ProbePreference, RemoteBinary, probe_cache_dir_from, probe_cache_key_path_in,
    read_probe_cache_in, write_probe_cache_in,
};
#[cfg(unix)]
use super::super::session::remove_stale_login_socket_with_cache_dir;
use super::super::session::resolve_all_profile_session_targets;
use super::super::staging::{stage_relative_compose_files, validate_remote_destination};
use super::super::sync::build_rsync_ssh_transport;
#[cfg(unix)]
use super::super::transport::ControlSocketInfo;
use super::super::transport::{
    MAX_CONTROL_SOCKET_PATH_BYTES, RemoteUnreachableReason,
    check_control_master_local_with_timeout, classify_remote_unreachable_reason,
    parse_extra_ssh_opts, resolve_control_socket_info,
};
use crate::context::{ResolveRequest, Settings, SettingsProfile, resolve, write_settings};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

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
fn validate_forwarded_job_id_rejects_shell_metacharacters_and_accepts_array_ids() {
    assert!(validate_forwarded_job_id("12345; touch /tmp/pwned").is_err());
    assert!(validate_forwarded_job_id(" 123 ").is_err());
    assert!(validate_forwarded_job_id("").is_err());
    assert!(validate_forwarded_job_id("12345_0").is_ok());
    assert!(validate_forwarded_job_id("local-abc.1").is_ok());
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
fn classify_remote_unreachable_reason_returns_typed_variants_with_stable_wire_strings() {
    assert_eq!(
        classify_remote_unreachable_reason(
            "ControlPath \"/very/long/path\" too long for Unix domain socket"
        ),
        RemoteUnreachableReason::ControlPathTooLong
    );
    assert_eq!(
        RemoteUnreachableReason::ControlPathTooLong.as_str(),
        "controlpath_too_long"
    );
    assert_eq!(
        classify_remote_unreachable_reason(
            "Control socket connect(/home/alice/.ssh/cm-a@b:22): No such file or directory"
        ),
        RemoteUnreachableReason::AuthRequired
    );
    assert_eq!(
        classify_remote_unreachable_reason("no active ControlMaster session for login01"),
        RemoteUnreachableReason::AuthRequired
    );
    assert_eq!(
        classify_remote_unreachable_reason("Master running (pid=1234)"),
        RemoteUnreachableReason::SshError
    );
    assert_eq!(
        classify_remote_unreachable_reason(
            "Warning: Identity file /nonexistent/id_ed25519 not accessible: No such file or directory."
        ),
        RemoteUnreachableReason::SshError
    );
    assert_eq!(
        classify_remote_unreachable_reason("ssh: Could not resolve hostname login.example"),
        RemoteUnreachableReason::Network
    );
    assert_eq!(
        classify_remote_unreachable_reason("ssh -O check timed out after 10s"),
        RemoteUnreachableReason::Timeout
    );
    assert_eq!(
        RemoteUnreachableReason::MissingBinary.to_string(),
        "missing_binary"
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
    assert_eq!(probe_cache_dir_from(None, None), None);
    assert_eq!(
        probe_cache_dir_from(Some(OsStr::new("")), Some(OsStr::new(""))),
        None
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

    let future_entry = ProbeCacheEntry {
        path: "/evil/hpc-compose".to_string(),
        version: Some((99, 0, 0)),
        checked_at_unix: crate::time_util::unix_timestamp_now().saturating_add(3600),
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

    let decoy = tmp.path().join("decoy.json");
    fs::write(&decoy, b"{}").expect("write decoy");
    fs::set_permissions(&decoy, fs::Permissions::from_mode(0o600)).expect("chmod decoy");
    fs::remove_file(&cache_file).expect("rm file");
    symlink(&decoy, &cache_file).expect("symlink file");
    write_probe_cache_in(
        &cache_dir,
        "ssh",
        "login01",
        (1, 2),
        ProbePreference::PathFirst,
        &bin,
    );
    assert_eq!(fs::read_to_string(&decoy).expect("read decoy"), "{}");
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
    assert_eq!(check_err.reason, RemoteUnreachableReason::Timeout);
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
        RemoteHostCaptureOutcome::Unreachable { reason, detail } => {
            assert_eq!(reason, RemoteUnreachableReason::Timeout);
            assert!(detail.contains("timed out"), "{detail}");
        }
        other => panic!("expected timeout Unreachable, got {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(5));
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
        RemoteHostCaptureOutcome::Unreachable { detail, reason } => {
            assert_eq!(
                reason,
                RemoteUnreachableReason::SshError,
                "detail: {detail}"
            );
        }
        other => panic!("expected Unreachable(SshError) for missing ssh_bin, got {other:?}"),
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
    assert!(followup_opts.iter().any(|opt| opt == "ProxyCommand=false"));
    assert!(!followup_opts.iter().any(|opt| opt.starts_with("-J")));
    assert!(followup_opts.windows(2).any(|w| w == ["-p", "2222"]));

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
        assert!(!line.contains("-J"), "{line}");
    }
    assert!(
        logged.contains(
            "/bin/sh -c 'cd -- \"$1\" && shift && exec \"$@\"' _ '.hpc-compose-remote/app'"
        )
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
    assert_eq!(by_profile["blank_overrides"], "alice@default.cluster.edu");
    assert_eq!(by_profile["trimmed_override"], "bob@gpu.cluster.edu");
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
    assert!(!sock_path.exists());
    assert!(
        read_probe_cache_in(
            &cache_dir,
            "ssh",
            "alice@login01",
            dev_ino,
            ProbePreference::PathFirst,
            (0, 4, 0),
        )
        .is_none()
    );
}

#[test]
fn format_remote_ssh_preview_and_combine_env_prefix_quote_safely() {
    let remote_cmd = "cd -- '.hpc-compose-remote/app' && '/bin/hpc-compose' up -f 'compose.yaml'";
    let preview = format_remote_ssh_preview("alice@login01", remote_cmd);
    let words = crate::shell_quote::split_shell_words(preview.trim()).expect("valid shell words");
    assert_eq!(words, vec!["ssh", "alice@login01", remote_cmd]);

    let combined = combine_remote_env_prefix(
        Some("env HPC_COMPOSE_FORCE_NOTIFY=1"),
        &["HPC_COMPOSE_HINT_REMOTE='alice@login01'".to_string()],
    )
    .expect("combined");
    assert_eq!(combined.matches("env ").count(), 1);
    assert!(combined.contains("HPC_COMPOSE_HINT_REMOTE='alice@login01'"));
    assert_eq!(combine_remote_env_prefix(None, &[]), None);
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
        RemoteHostCaptureOutcome::Unreachable { reason, .. } => {
            assert_eq!(reason, RemoteUnreachableReason::Timeout)
        }
        other => panic!("expected timeout Unreachable, got {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(5));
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

    let cmd = build_remote_command_many_with_env(
        "/usr/local/bin/hpc-compose",
        ".hpc-compose-remote/app-123456",
        &["compose.yaml".to_string()],
        &[],
        &["--notify=osc".to_string()],
        Some("env HPC_COMPOSE_FORCE_NOTIFY=1 HPC_COMPOSE_NOTIFY_DIALECT=osc9"),
    );
    assert!(cmd.starts_with("/bin/sh -c 'cd -- \"$1\" && shift && exec \"$@\"' _ '.hpc-compose-remote/app-123456' 'env' 'HPC_COMPOSE_FORCE_NOTIFY=1' 'HPC_COMPOSE_NOTIFY_DIALECT=osc9' '/usr/local/bin/hpc-compose' 'up'"));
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
        assert!(stage_path.is_dir());

        let capture_bin = tmp.path().join("capture-bin");
        let capture_out = tmp.path().join("captured.txt");
        crate::platform::write_test_script(
            &capture_bin,
            &format!(
                "#!/bin/sh\nprintf 'PWD=%s\\nENV=%s\\n' \"$PWD\" \"${{HPC_COMPOSE_HINT_FILES:-}}\" > '{out}'\nfor arg in \"$@\"; do printf 'ARG=%s\\n' \"$arg\" >> '{out}'; done\n",
                out = capture_out.display()
            ),
        );
        let env_prefix = combine_remote_env_prefix(
            Some("env HPC_COMPOSE_FORCE_NOTIFY=1"),
            &[format!(
                "HPC_COMPOSE_HINT_FILES={}",
                crate::shell_quote::quote("[\"dir with space/it's.yaml\"]")
            )],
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
        assert!(captured.contains("ENV=[\"dir with space/it's.yaml\"]\n"));
        assert!(captured.contains("ARG=up\nARG=-f\nARG=my'spec $HOME;echo bad.yaml\n"));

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
        assert!(export_out.status.success());
        assert!(home.join(sneaky_rel).is_dir());
        let captured_export = fs::read_to_string(&capture_out).expect("read export capture");
        assert!(captured_export.contains(&format!(
            "ARG=--out\nARG={}/{sneaky_out_rel}\n",
            home.display()
        )));

        let rm_cmd = RemoteCommandBuilder::remove_home_relative(sneaky_rel).to_posix_sh();
        let rm_out = Command::new(shell)
            .args(["-c", &rm_cmd])
            .current_dir(tmp.path())
            .env("HOME", &home)
            .output()
            .expect("run cleanup under login shell");
        assert!(rm_out.status.success());
        assert!(!home.join(sneaky_rel).exists());
        assert!(untouched.is_file());
    }
}
