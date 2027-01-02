use std::env;
use std::fs;
use std::time::Duration;

use super::super::install::{
    InstallPolicy, RemoteAction, RemoteInstallEvent, ensure_remote_binary, format_version,
    manual_install_hint, parse_probe_candidates, probe_remote_binary_with_preference_timeout,
    remote_binary_action, resolve_install_policy, select_probe_candidate,
};
use super::super::probe_cache::{ProbePreference, RemoteBinary};
use super::super::session::{
    RemoteSessionTarget, close_remote_session, open_remote_login_session,
    probe_remote_session_status, resolve_all_profile_session_targets,
    resolve_remote_session_targets,
};
use super::super::transport::{
    REMOTE_MUX_ONLY_ENV, REMOTE_SSH_OPTS_ENV, RemoteUnreachableReason,
    check_control_master_local_with_timeout, child_status_result, effective_remote_ssh_opts,
    effective_remote_ssh_opts_for_context, ensure_control_master_dir, env_mux_only_enabled,
    resolve_control_socket_info,
};
use crate::context::{ResolveRequest, Settings, resolve};

struct EnvRestore {
    key: &'static str,
    prev: Option<std::ffi::OsString>,
}

impl EnvRestore {
    fn capture(key: &'static str) -> Self {
        Self {
            key,
            prev: env::var_os(key),
        }
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        // SAFETY: callers hold `crate::test_support::env_lock()`.
        unsafe {
            match self.prev.take() {
                Some(val) => env::set_var(self.key, val),
                None => env::remove_var(self.key),
            }
        }
    }
}

#[test]
fn resolve_remote_session_targets_covers_all_profiles_conflicts_and_single_target() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let settings_path = tmp.path().join("settings.toml");
    let settings_toml = r#"
version = 1
[profiles.no_host]
remote_dir = "~/work"

[profiles.gpu]
login_host = "gpu.cluster.edu"
login_user = "alice"
"#;
    fs::write(&settings_path, settings_toml).expect("write settings");

    // Profile with no login_host and no default login_host is skipped cleanly.
    let parsed: Settings = toml::from_str(settings_toml).expect("parse settings");
    let targets =
        resolve_all_profile_session_targets(&parsed, &[], None).expect("resolve all profiles");
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].profile.as_deref(), Some("gpu"));
    assert_eq!(targets[0].login_host, "alice@gpu.cluster.edu");

    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let _opts_restore = EnvRestore::capture(REMOTE_SSH_OPTS_ENV);
    let _user_restore = EnvRestore::capture("HPC_COMPOSE_REMOTE_USER");
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::remove_var(REMOTE_SSH_OPTS_ENV);
        env::remove_var("HPC_COMPOSE_REMOTE_USER");
    }

    let ctx = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(settings_path.clone()),
        profile: Some("gpu".to_string()),
        ..ResolveRequest::default()
    })
    .expect("resolve context");

    // Combining `--all-profiles` and `--remote` returns a UsageError.
    let err = resolve_remote_session_targets(&ctx, None, Some("other.edu"), true)
        .expect_err("cannot combine --all-profiles with --remote");
    assert!(err.downcast_ref::<crate::exit::UsageError>().is_some());
    assert!(
        err.to_string()
            .contains("cannot combine --all-profiles with --remote")
    );

    // `--all-profiles` with explicit settings path resolves configured profiles.
    let all = resolve_remote_session_targets(&ctx, Some(settings_path), None, true)
        .expect("resolve all from explicit settings");
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].login_host, "alice@gpu.cluster.edu");

    // `--all-profiles` with nonexistent explicit settings file returns empty vec.
    let none = resolve_remote_session_targets(
        &ctx,
        Some(tmp.path().join("missing-settings.toml")),
        None,
        true,
    )
    .expect("missing settings yields empty targets");
    assert!(none.is_empty());

    // Single target resolves from context or `--remote` override.
    let single = resolve_remote_session_targets(&ctx, None, Some("override.edu"), false)
        .expect("single target");
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].login_host, "alice@override.edu");
}

#[cfg(unix)]
#[test]
fn probe_open_and_close_remote_session_cover_long_controlpath_and_failure_branches() {
    use std::os::unix::net::UnixListener;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let long_controlpath = "/tmp/extremely-long-segment-one/extremely-long-segment-two/extremely-long-segment-three/cm.sock";

    // 1. Long ControlPath promotes SshError to ControlPathTooLong, appends hint on AuthRequired,
    //    and reports `--remote=...` next_command when profile is None.
    let ssh_long_err = tmp.path().join("ssh-long-err");
    crate::platform::write_test_script(
        &ssh_long_err,
        &format!(
            "#!/bin/sh\ncase \"$*\" in\n  *\"-G\"*) printf 'controlpath {long_controlpath}\\n'; exit 0 ;;\n  *\"-O check\"*) echo 'unexpected ssh error' >&2; exit 255 ;;\n  *\"-MNf\"*) exit 255 ;;\nesac\nexit 1\n"
        ),
    );
    let long_target = RemoteSessionTarget {
        profile: None,
        login_host: "alice@login.edu".to_string(),
        ssh_bin: ssh_long_err.display().to_string(),
        extra_opts: Vec::new(),
    };
    let probed = probe_remote_session_status(long_target.clone());
    assert!(!probed.authenticated);
    assert_eq!(
        probed.failure_reason,
        Some(RemoteUnreachableReason::ControlPathTooLong)
    );
    assert!(
        probed
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("exceeds the Unix domain socket limit")
                && d.contains("unexpected ssh error")),
        "{:?}",
        probed.detail
    );

    // `open_remote_login_session` when `-MNf` exits non-zero includes the long-path hint.
    let login_fail =
        open_remote_login_session(long_target.clone(), false, |_| {}).expect_err("login fails");
    assert!(
        login_fail
            .to_string()
            .contains("exceeds the Unix domain socket limit"),
        "{login_fail:#}"
    );

    // `close_remote_session` when `-O check` returns a non-stale SshError reports detail directly.
    let close_non_stale = close_remote_session(long_target);
    assert!(!close_non_stale.closed);
    assert!(!close_non_stale.already_closed);
    assert_eq!(
        close_non_stale.detail.as_deref(),
        Some("unexpected ssh error")
    );

    // 2. ControlPathTooLong from stderr without long local socket_path hits the `(ControlPathTooLong, None)` branch.
    let ssh_stderr_long = tmp.path().join("ssh-stderr-long");
    crate::platform::write_test_script(
        &ssh_stderr_long,
        "#!/bin/sh\ncase \"$*\" in\n  *\"-G\"*) printf 'controlpath none\\n'; exit 0 ;;\n  *\"-O check\"*) echo 'ControlPath too long for Unix domain socket' >&2; exit 255 ;;\n  *\"-MNf\"*) exit 0 ;;\nesac\nexit 0\n",
    );
    let stderr_long_target = RemoteSessionTarget {
        profile: None,
        login_host: "alice@login.edu".to_string(),
        ssh_bin: ssh_stderr_long.display().to_string(),
        extra_opts: Vec::new(),
    };
    let probed_stderr_long = probe_remote_session_status(stderr_long_target.clone());
    assert_eq!(
        probed_stderr_long.failure_reason,
        Some(RemoteUnreachableReason::ControlPathTooLong)
    );
    assert!(
        probed_stderr_long
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("ControlPath=~/.ssh/cm-%C"))
    );

    // `-MNf` exits 0 but re-check still fails with ControlPathTooLong -> includes hint.
    let zero_no_master = open_remote_login_session(stderr_long_target, false, |_| {})
        .expect_err("exited 0 without active master must fail");
    assert!(
        zero_no_master
            .to_string()
            .contains("exited 0, but no live ControlMaster session is active")
            && zero_no_master
                .to_string()
                .contains("ControlPath=~/.ssh/cm-%C"),
        "{zero_no_master:#}"
    );

    // 3. AuthRequired without profile formats `--remote=` next_command AND appends long-path hint.
    let ssh_auth_long = tmp.path().join("ssh-auth-long");
    crate::platform::write_test_script(
        &ssh_auth_long,
        &format!(
            "#!/bin/sh\ncase \"$*\" in\n  *\"-G\"*) printf 'controlpath {long_controlpath}\\n'; exit 0 ;;\n  *\"-O check\"*) echo 'Control socket connect(/x): No such file or directory' >&2; exit 255 ;;\nesac\nexit 1\n"
        ),
    );
    let auth_long = probe_remote_session_status(RemoteSessionTarget {
        profile: None,
        login_host: "alice@login.edu".to_string(),
        ssh_bin: ssh_auth_long.display().to_string(),
        extra_opts: Vec::new(),
    });
    assert_eq!(
        auth_long.failure_reason,
        Some(RemoteUnreachableReason::AuthRequired)
    );
    assert!(
        auth_long
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("exceeds the Unix domain socket limit"))
    );
    assert_eq!(
        auth_long.next_command.as_deref(),
        Some("hpc-compose remote login --remote='alice@login.edu'")
    );

    // 4. Missing `ssh_bin` fails spawn in `open_remote_login_session`.
    let missing_bin_err = open_remote_login_session(
        RemoteSessionTarget {
            profile: None,
            login_host: "alice@login.edu".to_string(),
            ssh_bin: tmp.path().join("no-such-ssh").display().to_string(),
            extra_opts: Vec::new(),
        },
        false,
        |_| {},
    )
    .expect_err("missing ssh binary must fail");
    assert!(missing_bin_err.to_string().contains("failed to run"));

    // 5. `close_remote_session` unlinks stale Unix domain socket and reports `already_closed`;
    //    and reports exit-status detail when `-O exit` fails with empty stderr;
    //    and reports spawn error if `ssh_bin` disappears between `-O check` and `-O exit`.
    let stale_sock = tmp.path().join("stale.sock");
    let listener = UnixListener::bind(&stale_sock).expect("bind stale sock");
    drop(listener);
    let ssh_stale_close = tmp.path().join("ssh-stale-close");
    crate::platform::write_test_script(
        &ssh_stale_close,
        &format!(
            "#!/bin/sh\ncase \"$*\" in\n  *\"-G\"*) printf 'controlpath {}\\n'; exit 0 ;;\n  *\"-O check\"*) echo 'Control socket connect: Connection refused' >&2; exit 255 ;;\nesac\nexit 0\n",
            stale_sock.display()
        ),
    );
    let stale_out = close_remote_session(RemoteSessionTarget {
        profile: None,
        login_host: "alice@login.edu".to_string(),
        ssh_bin: ssh_stale_close.display().to_string(),
        extra_opts: Vec::new(),
    });
    assert!(stale_out.already_closed);
    assert!(!stale_sock.exists(), "stale socket must be unlinked");

    let ssh_empty_exit_err = tmp.path().join("ssh-empty-exit-err");
    crate::platform::write_test_script(
        &ssh_empty_exit_err,
        "#!/bin/sh\ncase \"$*\" in\n  *\"-G\"*) printf 'controlpath none\\n'; exit 0 ;;\n  *\"-O check\"*) exit 0 ;;\n  *\"-O exit\"*) exit 9 ;;\nesac\nexit 0\n",
    );
    let empty_exit = close_remote_session(RemoteSessionTarget {
        profile: None,
        login_host: "alice@login.edu".to_string(),
        ssh_bin: ssh_empty_exit_err.display().to_string(),
        extra_opts: Vec::new(),
    });
    assert!(!empty_exit.closed);
    assert!(
        empty_exit
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("ssh -O exit exited with")),
        "{:?}",
        empty_exit.detail
    );

    let self_deleting_ssh = tmp.path().join("ssh-vanish-after-check");
    crate::platform::write_test_script(
        &self_deleting_ssh,
        &format!(
            "#!/bin/sh\ncase \"$*\" in\n  *\"-G\"*) printf 'controlpath none\\n'; exit 0 ;;\n  *\"-O check\"*) rm -f '{}'; exit 0 ;;\nesac\nexit 0\n",
            self_deleting_ssh.display()
        ),
    );
    let vanish_out = close_remote_session(RemoteSessionTarget {
        profile: None,
        login_host: "alice@login.edu".to_string(),
        ssh_bin: self_deleting_ssh.display().to_string(),
        extra_opts: Vec::new(),
    });
    assert!(!vanish_out.closed);
    assert!(
        vanish_out
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("failed to run ssh -O exit")),
        "{:?}",
        vanish_out.detail
    );
}

#[cfg(unix)]
#[test]
fn transport_helpers_cover_display_durations_sockets_env_opts_signals_and_ssh_dir() {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixListener;
    use std::os::unix::process::ExitStatusExt;

    // Display for every RemoteUnreachableReason variant matches `as_str()`.
    for reason in [
        RemoteUnreachableReason::ControlPathTooLong,
        RemoteUnreachableReason::AuthRequired,
        RemoteUnreachableReason::Network,
        RemoteUnreachableReason::Timeout,
        RemoteUnreachableReason::MissingBinary,
        RemoteUnreachableReason::SshError,
    ] {
        assert_eq!(reason.to_string(), reason.as_str());
    }

    // Signal-terminated ExitStatus hits `child_status_result` signal message branch.
    let sig_status = std::process::ExitStatus::from_raw(9);
    let sig_err = child_status_result(sig_status, "killed by signal").expect_err("signal error");
    assert_eq!(sig_err.to_string(), "killed by signal");

    let tmp = tempfile::tempdir().expect("tmpdir");

    // `resolve_control_socket_info`: parses compound durations (`1w2d3h4m5s`, `30`, `no`, `invalid`),
    // expands `%C` length, inspects live Unix domain socket vs regular file, and extracts `-p`/`-o`.
    let sock_path = tmp.path().join("cm.sock");
    let _listener = UnixListener::bind(&sock_path).expect("bind socket");
    let ssh_g_sock = tmp.path().join("ssh-g-sock");
    crate::platform::write_test_script(
        &ssh_g_sock,
        &format!(
            "#!/bin/sh\nprintf 'user bob\\nhostname hpc.edu\\nport 2222\\ncontrolpath {}\\ncontrolpersist 1w2d3h4m5s\\n'\nexit 0\n",
            sock_path.display()
        ),
    );
    let sock_info = resolve_control_socket_info(&ssh_g_sock.display().to_string(), &[], "hpc.edu");
    assert!(sock_info.socket_present);
    assert!(sock_info.is_unix_socket);
    assert!(sock_info.socket_dev_ino.is_some());
    assert!(sock_info.socket_age_seconds.is_some());
    assert_eq!(
        sock_info.control_persist_seconds,
        Some(604_800 + 2 * 86_400 + 3 * 3600 + 4 * 60 + 5)
    );

    // Fallback path when `ssh -G` fails: exercises `-p2200`, `-oControlPath`, `-o ControlPersist=45`,
    // and regular file (not socket) at ControlPath.
    let reg_file = tmp.path().join("not-a-sock");
    fs::write(&reg_file, "x").expect("write reg file");
    let ssh_g_fail = tmp.path().join("ssh-g-fail");
    crate::platform::write_test_script(&ssh_g_fail, "#!/bin/sh\nexit 1\n");
    let fallback_info = resolve_control_socket_info(
        &ssh_g_fail.display().to_string(),
        &[
            "-p2200".to_string(),
            format!("-oControlPath={}", reg_file.display()),
            "-o".to_string(),
            "ControlPersist=45".to_string(),
        ],
        "barehost",
    );
    assert!(fallback_info.socket_present);
    assert!(!fallback_info.is_unix_socket);
    assert_eq!(fallback_info.socket_dev_ino, None);
    assert_eq!(fallback_info.control_persist_seconds, Some(45));

    // `%C` expansion adds 38 bytes; `controlpersist no` and invalid suffix parse to `None`.
    let pct_c_info = resolve_control_socket_info(
        &ssh_g_fail.display().to_string(),
        &[
            "-o".to_string(),
            "Port 2201".to_string(),
            "-oControlPath=/tmp/cm-%C".to_string(),
            "-oControlPersist=12x".to_string(),
        ],
        "u@h",
    );
    assert_eq!(pct_c_info.socket_path_bytes, "/tmp/cm-%C".len() + 38);
    assert_eq!(pct_c_info.control_persist_seconds, None);

    // `check_control_master_local_with_timeout`: missing binary and empty stderr fallback.
    let missing_check = check_control_master_local_with_timeout(
        &tmp.path().join("missing-ssh").display().to_string(),
        &[],
        "h",
        Duration::from_secs(1),
    )
    .expect_err("missing ssh fails");
    assert_eq!(missing_check.reason, RemoteUnreachableReason::SshError);
    assert!(!missing_check.stale_socket);

    let empty_stderr_check = check_control_master_local_with_timeout(
        &ssh_g_fail.display().to_string(),
        &[],
        "h",
        Duration::from_secs(1),
    )
    .expect_err("empty stderr exit 1");
    assert_eq!(
        empty_stderr_check.reason,
        RemoteUnreachableReason::AuthRequired
    );
    assert!(empty_stderr_check.stale_socket);
    assert!(
        empty_stderr_check
            .detail
            .contains("no active ControlMaster session for h")
    );

    // Env-backed helpers: `env_mux_only_enabled`, `effective_remote_ssh_opts`,
    // `effective_remote_ssh_opts_for_context`, and `ensure_control_master_dir`.
    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let _mux_restore = EnvRestore::capture(REMOTE_MUX_ONLY_ENV);
    let _opts_restore = EnvRestore::capture(REMOTE_SSH_OPTS_ENV);
    let _home_restore = EnvRestore::capture("HOME");

    for truthy in ["1", "true", "YES", "on"] {
        // SAFETY: serialized via `env_lock()`.
        unsafe { env::set_var(REMOTE_MUX_ONLY_ENV, truthy) };
        assert!(env_mux_only_enabled(), "truthy={truthy}");
    }
    // SAFETY: serialized via `env_lock()`.
    unsafe { env::set_var(REMOTE_MUX_ONLY_ENV, "0") };
    assert!(!env_mux_only_enabled());

    // SAFETY: serialized via `env_lock()`.
    unsafe { env::set_var(REMOTE_SSH_OPTS_ENV, "-p 2222 -o 'BatchMode=yes'") };
    assert_eq!(
        effective_remote_ssh_opts().expect("parse opts"),
        vec!["-p", "2222", "-o", "BatchMode=yes"]
    );
    let ctx = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        ..ResolveRequest::default()
    })
    .expect("resolve ctx");
    assert_eq!(
        effective_remote_ssh_opts_for_context(&ctx).expect("context opts"),
        vec!["-p", "2222", "-o", "BatchMode=yes"]
    );

    let fake_home = tmp.path().join("fresh-home");
    fs::create_dir_all(&fake_home).expect("mkdir home");
    // SAFETY: serialized via `env_lock()`.
    unsafe { env::set_var("HOME", &fake_home) };
    ensure_control_master_dir().expect("create ~/.ssh");
    let ssh_dir = fake_home.join(".ssh");
    assert!(ssh_dir.is_dir());
    assert_eq!(
        fs::metadata(&ssh_dir).expect("meta").permissions().mode() & 0o777,
        0o700
    );
}

#[cfg(unix)]
#[test]
fn install_helpers_cover_probe_caching_force_invalidation_and_version_edge_cases() {
    use std::os::unix::net::UnixListener;

    assert_eq!(format_version((1, 2, 3)), "1.2.3");
    assert!(manual_install_hint().contains("install.sh"));
    assert_eq!(
        resolve_install_policy(InstallPolicy::Never, Some("AUTO")),
        InstallPolicy::Auto
    );
    assert_eq!(
        parse_probe_candidates("\nMISSING\n/usr/bin/hpc-compose\n  \t  \n"),
        vec![RemoteBinary {
            path: "/usr/bin/hpc-compose".to_string(),
            version: None,
        }]
    );
    assert_eq!(select_probe_candidate("MISSING\n", (0, 5, 0)), None);
    let unknown_ver = RemoteBinary {
        path: "/usr/bin/hpc-compose".to_string(),
        version: None,
    };
    let never_err =
        remote_binary_action(InstallPolicy::Never, Some(unknown_ver.clone()), (0, 5, 0))
            .expect_err("never with unknown version fails");
    assert!(never_err.to_string().contains("found unknown"));
    assert_eq!(
        remote_binary_action(InstallPolicy::Auto, Some(unknown_ver), (0, 5, 0)).expect("auto"),
        RemoteAction::Install
    );
    let ok_bin = RemoteBinary {
        path: "/usr/bin/hpc-compose".to_string(),
        version: Some((9, 0, 0)),
    };
    assert_eq!(
        remote_binary_action(InstallPolicy::Never, Some(ok_bin.clone()), (0, 5, 0))
            .expect("never ok"),
        RemoteAction::Use(ok_bin)
    );

    // Live Unix domain socket enables probe cache write + cached second read without re-running ssh,
    // and `InstallPolicy::Force` invalidates the cache after install.
    let tmp = tempfile::tempdir().expect("tmpdir");
    let xdg_cache = tmp.path().join("xdg-cache");
    let sock_path = tmp.path().join("cm.sock");
    let _listener = UnixListener::bind(&sock_path).expect("bind sock");
    let probe_count_file = tmp.path().join("probe.count");
    let ssh_cached = tmp.path().join("ssh-cached");
    crate::platform::write_test_script(
        &ssh_cached,
        &format!(
            r#"#!/bin/sh
case "$*" in
  *"-G"*) printf 'controlpath {sock}\n'; exit 0 ;;
  *"curl -fsSL"*) exit 0 ;;
  *"command -v"*)
    printf '1\n' >> '{cnt}'
    printf '/home/u/.local/bin/hpc-compose\thpc-compose 9.9.9\n'
    exit 0 ;;
esac
exit 0
"#,
            sock = sock_path.display(),
            cnt = probe_count_file.display()
        ),
    );

    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let _xdg_restore = EnvRestore::capture("XDG_CACHE_HOME");
    let _url_restore = EnvRestore::capture("HPC_COMPOSE_REMOTE_INSTALL_URL");
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var("XDG_CACHE_HOME", &xdg_cache);
        env::set_var(
            "HPC_COMPOSE_REMOTE_INSTALL_URL",
            "https://mirror.example.org/install.sh",
        );
    }

    let first = probe_remote_binary_with_preference_timeout(
        &ssh_cached.display().to_string(),
        &[],
        "alice@cached",
        ProbePreference::PathFirst,
        (0, 5, 0),
        Duration::from_secs(5),
    )
    .expect("first probe")
    .expect("found binary");
    assert_eq!(first.version, Some((9, 9, 9)));
    assert_eq!(
        fs::read_to_string(&probe_count_file)
            .expect("count")
            .lines()
            .count(),
        1
    );

    // Second call hits the probe cache (probe_count remains 1!).
    let second = probe_remote_binary_with_preference_timeout(
        &ssh_cached.display().to_string(),
        &[],
        "alice@cached",
        ProbePreference::PathFirst,
        (0, 5, 0),
        Duration::from_secs(5),
    )
    .expect("cached probe")
    .expect("cached binary");
    assert_eq!(second, first);
    assert_eq!(
        fs::read_to_string(&probe_count_file)
            .expect("count")
            .lines()
            .count(),
        1
    );

    // Force install runs installer, invalidates socket cache, and re-probes with InstallDirFirst.
    let mut events = Vec::new();
    let installed_path = ensure_remote_binary(
        &ssh_cached.display().to_string(),
        &[],
        "alice@cached",
        InstallPolicy::Force,
        |ev| match ev {
            RemoteInstallEvent::Installing { reason } => events.push(format!("install:{reason}")),
            RemoteInstallEvent::Installed(_) => events.push("installed".to_string()),
            RemoteInstallEvent::UsingExisting(_) => events.push("use".to_string()),
        },
    )
    .expect("force install succeeds");
    assert_eq!(installed_path, "/home/u/.local/bin/hpc-compose");
    assert_eq!(events, vec!["install:version 9.9.9", "installed"]);
    assert_eq!(
        fs::read_to_string(&probe_count_file)
            .expect("count")
            .lines()
            .count(),
        2
    );

    // Missing ssh binary surfaces spawn error.
    let missing_err = probe_remote_binary_with_preference_timeout(
        &tmp.path().join("no-such-ssh").display().to_string(),
        &[],
        "alice@missing",
        ProbePreference::PathFirst,
        (0, 5, 0),
        Duration::from_secs(2),
    )
    .expect_err("missing ssh must fail");
    assert!(
        missing_err
            .to_string()
            .contains("failed to run ssh while probing")
    );
}
