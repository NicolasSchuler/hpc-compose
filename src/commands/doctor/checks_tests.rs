
use std::os::unix::fs::PermissionsExt;

use super::*;
use crate::context::ResolvedValue;

fn runtimes(apptainer: bool) -> ContainerRuntimes {
    ContainerRuntimes {
        enroot: None,
        pyxis: Some(false),
        apptainer: apptainer.then(|| "apptainer version 1.3.0".to_string()),
        singularity: None,
    }
}

fn runtime_items(runtimes: &ContainerRuntimes, requested: Option<RuntimeBackend>) -> Vec<Item> {
    let mut items = Vec::new();
    check_container_runtimes(&mut items, runtimes, requested);
    items
}

fn errors(items: &[Item]) -> Vec<&str> {
    items
        .iter()
        .filter(|item| item.level == Level::Error)
        .map(|item| item.message.as_str())
        .collect()
}

#[test]
fn container_backends_are_alternatives_without_a_compose_file() {
    let items = runtime_items(&runtimes(true), None);
    assert!(errors(&items).is_empty(), "{items:?}");
    let enroot = items
        .iter()
        .find(|item| item.message.starts_with("enroot not found"))
        .expect("enroot item");
    assert!(enroot.contextual);
    assert_eq!(
        enroot.message,
        "enroot not found (only needed for runtime.backend=pyxis; apptainer is available here)"
    );
    assert!(
        items
            .iter()
            .any(|item| item.level == Level::Ok && item.message.starts_with("apptainer: "))
    );

    let none_usable = runtime_items(&runtimes(false), None);
    assert_eq!(
        errors(&none_usable),
        vec![
            "no container runtime is usable: Enroot+Pyxis, Apptainer, and Singularity were all not found"
        ]
    );
    // The shared fix is printed once, on the blocker, not per backend.
    assert_eq!(
        none_usable
            .iter()
            .filter(|item| item.remediation.is_some())
            .count(),
        1
    );
}

#[test]
fn requested_backend_is_the_only_blocker_and_names_alternatives() {
    let items = runtime_items(&runtimes(true), Some(RuntimeBackend::Pyxis));
    assert_eq!(
        errors(&items),
        vec![
            "enroot not found; the compose file selects runtime.backend=pyxis",
            "Pyxis not available (srun --help does not advertise --container-image); the compose file selects runtime.backend=pyxis",
        ]
    );
    let enroot = items
        .iter()
        .find(|item| item.message.starts_with("enroot not found"))
        .expect("enroot item");
    assert_eq!(
        enroot.remediation.as_deref(),
        Some(
            "Load it (for example `module load enroot`) or ask your site support, or switch runtime.backend to apptainer, which is available here."
        )
    );

    let none_usable = runtime_items(&runtimes(false), Some(RuntimeBackend::Pyxis));
    let singularity = none_usable
        .iter()
        .find(|item| item.message.starts_with("singularity not found"))
        .expect("singularity item");
    assert!(singularity.contextual);
    assert_eq!(
        singularity.message,
        "singularity not found (only needed for runtime.backend=singularity; the compose file selects runtime.backend=pyxis)"
    );

    let host = runtime_items(&runtimes(false), Some(RuntimeBackend::Host));
    assert!(errors(&host).is_empty(), "{host:?}");
    assert!(host.iter().all(
            |item| item.level == Level::Ok || item.message.contains("runs without containers")
        ));
}

#[test]
fn authoring_only_platform_marks_missing_builtin_cluster_tools_contextual_and_passes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let builtin_missing = |name: &str| ResolvedValue {
        value: format!("/definitely/missing-{name}"),
        source: ValueSource::Builtin,
    };
    let binaries = ResolvedBinaries {
        enroot: builtin_missing("enroot"),
        apptainer: builtin_missing("apptainer"),
        singularity: builtin_missing("singularity"),
        salloc: builtin_missing("salloc"),
        sbatch: builtin_missing("sbatch"),
        srun: builtin_missing("srun"),
        scontrol: builtin_missing("scontrol"),
        sinfo: builtin_missing("sinfo"),
        squeue: builtin_missing("squeue"),
        sacct: builtin_missing("sacct"),
        sstat: builtin_missing("sstat"),
        scancel: builtin_missing("scancel"),
        ssh: builtin_missing("ssh"),
        rsync: builtin_missing("rsync"),
        ssh_keygen: builtin_missing("ssh-keygen"),
        cosign: builtin_missing("cosign"),
    };
    let target = DoctorTarget {
        binaries: &binaries,
        cache_dir: Some(tmpdir.path()),
        backend: None,
        command_context: None,
    };

    // On an authoring-only platform (macOS laptop) with default Builtin
    // binaries, missing cluster tools are expected (contextual), producing
    // zero blockers and zero actionable warnings.
    let authoring = run_doctor_for_platform(&target, false, true);
    let grouped = authoring.report.grouped();
    assert_eq!(grouped.summary.blockers, 0, "{:?}", grouped.blockers);
    assert_eq!(
        grouped.summary.actionable_warnings, 0,
        "{:?}",
        grouped.actionable_warnings
    );
    for tool in [
        "sbatch",
        "srun",
        "squeue",
        "sacct",
        "scancel",
        "enroot",
        "Pyxis",
        "apptainer",
        "singularity",
    ] {
        assert!(
            grouped
                .contextual_warnings
                .iter()
                .any(|item| item.message.starts_with(tool)),
            "expected missing {tool} under contextual items: {:?}",
            grouped.contextual_warnings
        );
    }
    assert!(authoring.authoring_only_without_slurm);
    assert!(
        doctor_next_step(false, authoring.authoring_only_without_slurm, "")
            .contains("hpc-compose up --remote=<login-host>"),
        "next step should suggest remote submission"
    );

    // Even with a compose file requesting pyxis, missing Builtin runtime
    // tools stay contextual on an authoring-only platform.
    let with_backend = DoctorTarget {
        binaries: &binaries,
        cache_dir: Some(tmpdir.path()),
        backend: Some(RuntimeBackend::Pyxis),
        command_context: None,
    };
    let authoring_with_backend = run_doctor_for_platform(&with_backend, false, true);
    assert_eq!(
        authoring_with_backend.report.grouped().summary.blockers,
        0,
        "{:?}",
        authoring_with_backend.report.grouped().blockers
    );

    // An explicit CLI override (e.g. `--sbatch-bin /nonexistent/sbatch`)
    // still blocks even on an authoring-only platform.
    let mut explicit_binaries = binaries.clone();
    explicit_binaries.sbatch.source = ValueSource::Cli;
    let explicit_target = DoctorTarget {
        binaries: &explicit_binaries,
        cache_dir: Some(tmpdir.path()),
        backend: None,
        command_context: None,
    };
    let explicit_outcome = run_doctor_for_platform(&explicit_target, false, true);
    assert_eq!(explicit_outcome.report.grouped().summary.blockers, 1);
    assert_eq!(
        explicit_outcome.report.grouped().blockers[0].message,
        "sbatch not found"
    );

    // On a non-authoring Linux host, missing Builtin cluster tools still block
    // and the healthy next step remains `preflight`.
    let linux_outcome = run_doctor_for_platform(&target, false, false);
    assert!(
        linux_outcome.report.grouped().summary.blockers >= 3,
        "{:?}",
        linux_outcome.report.grouped().blockers
    );
    assert!(!linux_outcome.authoring_only_without_slurm);
    assert!(doctor_next_step(false, false, "").contains("hpc-compose preflight"));
}

#[test]
fn cache_dir_check_reports_would_create_without_touching_disk() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = tmpdir.path().join("cache/hpc-compose");
    let mut items = Vec::new();
    check_cache_dir(&mut items, &missing);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].level, Level::Ok);
    assert_eq!(
        items[0].message,
        format!(
            "cache dir: {} does not exist yet; would create it ({} is writable)",
            missing.display(),
            tmpdir.path().display()
        )
    );
    assert!(!missing.exists(), "doctor must not create the cache dir");
    assert!(!tmpdir.path().join("cache").exists());

    let mut existing = Vec::new();
    check_cache_dir(&mut existing, tmpdir.path());
    assert_eq!(
        existing[0].message,
        format!("cache dir: {} (writable)", tmpdir.path().display())
    );

    let file = tmpdir.path().join("not-a-dir");
    fs::write(&file, "").expect("file");
    let mut not_dir = Vec::new();
    check_cache_dir(&mut not_dir, &file);
    assert_eq!(not_dir[0].level, Level::Error);
    assert!(
        not_dir[0]
            .message
            .ends_with("exists but is not a directory")
    );

    // Root bypasses permission bits, so only check read-only parents as a user.
    if unsafe { libc::geteuid() } != 0 {
        let locked = tmpdir.path().join("locked");
        fs::create_dir(&locked).expect("locked dir");
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o555)).expect("chmod");
        let mut blocked = Vec::new();
        check_cache_dir(&mut blocked, &locked.join("cache"));
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).expect("chmod back");
        assert_eq!(blocked[0].level, Level::Error);
        assert!(blocked[0].message.ends_with("is not writable"));
    }
}

#[test]
fn cache_dir_check_blocks_on_file_or_unreadable_ancestors_instead_of_climbing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // A file in the middle of the path: prepare could never create the
    // cache below it, even though the tmpdir above it is writable.
    let file = tmpdir.path().join("plain-file");
    fs::write(&file, "").expect("file");
    let mut below_file = Vec::new();
    check_cache_dir(&mut below_file, &file.join("sub/cache"));
    assert_eq!(below_file.len(), 1);
    assert_eq!(below_file[0].level, Level::Error, "{:?}", below_file[0]);
    assert_eq!(
        below_file[0].message,
        format!(
            "cache dir {} cannot be created: {} exists but is not a directory",
            file.join("sub/cache").display(),
            file.display()
        )
    );

    // Root bypasses permission bits, so only check unsearchable parents as a user.
    if unsafe { libc::geteuid() } != 0 {
        let sealed = tmpdir.path().join("sealed");
        fs::create_dir(&sealed).expect("sealed dir");
        fs::set_permissions(&sealed, fs::Permissions::from_mode(0o000)).expect("chmod");
        let mut denied = Vec::new();
        check_cache_dir(&mut denied, &sealed.join("sub/cache"));
        fs::set_permissions(&sealed, fs::Permissions::from_mode(0o755)).expect("chmod back");
        assert_eq!(denied[0].level, Level::Error, "{:?}", denied[0]);
        assert!(
            denied[0].message.contains("cannot be inspected"),
            "{}",
            denied[0].message
        );
    }
}

#[test]
fn completion_detection_checks_user_install_paths_and_rc_files() {
    let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
    let saved =
        ["HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "FPATH"].map(|key| (key, env::var_os(key)));
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let home = tmpdir.path().join("home");
    fs::create_dir_all(&home).expect("home");
    // SAFETY: serialized by the shared env lock and restored below.
    unsafe {
        env::set_var("HOME", &home);
        env::remove_var("XDG_CONFIG_HOME");
        env::remove_var("XDG_DATA_HOME");
        env::set_var("FPATH", tmpdir.path().join("fpath"));
    }

    let none = installed_completions();

    fs::write(
        home.join(".bashrc"),
        "source <(hpc-compose completions bash)\n",
    )
    .expect("rc");
    let from_rc = installed_completions();

    let fpath_dir = tmpdir.path().join("fpath");
    fs::create_dir_all(&fpath_dir).expect("fpath dir");
    fs::write(fpath_dir.join("_hpc-compose"), "#compdef hpc-compose\n").expect("zsh");
    let from_fpath = installed_completions();

    let fish = home.join(".config/fish/completions/hpc-compose.fish");
    fs::create_dir_all(fish.parent().expect("parent")).expect("fish dir");
    fs::write(&fish, "complete -c hpc-compose\n").expect("fish");
    let from_fish = installed_completions();

    for (key, value) in saved {
        // SAFETY: serialized by the shared env lock.
        unsafe {
            match value {
                Some(value) => env::set_var(key, value),
                None => env::remove_var(key),
            }
        }
    }

    assert_eq!(none, None);
    assert_eq!(from_rc, Some(home.join(".bashrc").display().to_string()));
    assert_eq!(
        from_fpath,
        Some(fpath_dir.join("_hpc-compose").display().to_string())
    );
    assert_eq!(from_fish, Some(fish.display().to_string()));
}

#[test]
fn completion_tip_names_the_install_command_for_the_login_shell() {
    assert!(completion_tip(Some("/bin/zsh")).contains("completions zsh > ~/.zfunc/_hpc-compose"));
    assert!(
        completion_tip(Some("/usr/bin/fish"))
            .contains("~/.config/fish/completions/hpc-compose.fish")
    );
    assert_eq!(
        completion_tip(None),
        "enable shell completions: add `source <(hpc-compose completions bash)` to ~/.bashrc"
    );
}

#[test]
fn resolve_doctor_cache_dir_matches_default_cache_dir_and_never_uses_xdg_or_tmp() {
    struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (key, value) in self.0.drain(..) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match value {
                        Some(val) => env::set_var(key, val),
                        None => env::remove_var(key),
                    }
                }
            }
        }
    }

    let explicit = Path::new("/shared/project/cache");
    assert_eq!(resolve_doctor_cache_dir(Some(explicit)), explicit);

    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let _restore = EnvRestore(vec![
        ("HOME", env::var_os("HOME")),
        ("XDG_CACHE_HOME", env::var_os("XDG_CACHE_HOME")),
    ]);

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var("HOME", "/shared/home/alice");
        env::set_var("XDG_CACHE_HOME", "/tmp/xdg-cache");
    }
    assert_eq!(
        resolve_doctor_cache_dir(None),
        PathBuf::from("/shared/home/alice/.cache/hpc-compose")
    );

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::remove_var("HOME");
    }
    let fallback = resolve_doctor_cache_dir(None);
    assert_eq!(fallback, PathBuf::from("./.cache/hpc-compose"));
    assert!(!crate::path_util::is_node_local_path(
        &fallback.to_string_lossy()
    ));
}
