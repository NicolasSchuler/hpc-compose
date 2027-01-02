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

struct TestEnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);

impl Drop for TestEnvRestore {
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

fn write_fake_bin(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write fake bin");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("chmod fake bin");
    path.display().to_string()
}

fn resolved_binaries_from(make: impl Fn(&str) -> ResolvedValue<String>) -> ResolvedBinaries {
    ResolvedBinaries {
        enroot: make("enroot"),
        apptainer: make("apptainer"),
        singularity: make("singularity"),
        salloc: make("salloc"),
        sbatch: make("sbatch"),
        srun: make("srun"),
        scontrol: make("scontrol"),
        sinfo: make("sinfo"),
        squeue: make("squeue"),
        sacct: make("sacct"),
        sstat: make("sstat"),
        scancel: make("scancel"),
        ssh: make("ssh"),
        rsync: make("rsync"),
        ssh_keygen: make("ssh-keygen"),
        cosign: make("cosign"),
    }
}

#[test]
fn doctor_command_reports_json_and_text_outputs_and_maps_blocker_counts_to_environment_error() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bin_dir = tmpdir.path().join("bin");
    let cache_dir = tmpdir.path().join("cache");
    let home = tmpdir.path().join("home");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    fs::create_dir_all(&cache_dir).expect("cache dir");
    fs::create_dir_all(&home).expect("home dir");

    let sbatch = write_fake_bin(&bin_dir, "sbatch", "echo 'slurm 24.05.1'");
    let srun = write_fake_bin(
        &bin_dir,
        "srun",
        "if [ \"$1\" = '--help' ]; then echo '  --container-image=IMAGE'; else echo 'slurm 24.05.1'; fi",
    );
    let squeue = write_fake_bin(&bin_dir, "squeue", "echo 'slurm 24.05.1'");
    let sacct = write_fake_bin(&bin_dir, "sacct", "echo 'slurm 24.05.1'");
    let scancel = write_fake_bin(&bin_dir, "scancel", "echo 'slurm 24.05.1'");
    let enroot = write_fake_bin(&bin_dir, "enroot", "echo '3.5.0'");

    let healthy_binaries = resolved_binaries_from(|name| {
        let value = match name {
            "sbatch" => sbatch.clone(),
            "srun" => srun.clone(),
            "squeue" => squeue.clone(),
            "sacct" => sacct.clone(),
            "scancel" => scancel.clone(),
            "enroot" => enroot.clone(),
            other => format!("/definitely/missing-{other}"),
        };
        ResolvedValue {
            value,
            source: ValueSource::Builtin,
        }
    });

    let _lock = crate::test_support::env_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _restore = TestEnvRestore(vec![
        ("HOME", env::var_os("HOME")),
        ("XDG_CONFIG_HOME", env::var_os("XDG_CONFIG_HOME")),
        ("XDG_DATA_HOME", env::var_os("XDG_DATA_HOME")),
        ("FPATH", env::var_os("FPATH")),
        ("SHELL", env::var_os("SHELL")),
    ]);
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var("HOME", &home);
        env::remove_var("XDG_CONFIG_HOME");
        env::remove_var("XDG_DATA_HOME");
        env::remove_var("FPATH");
        env::set_var("SHELL", "/bin/zsh");
    }

    // Healthy environment succeeds in quiet text, verbose text (with completion tip),
    // and JSON modes, and covers `DoctorTarget::binaries_only`.
    let binaries_only = DoctorTarget::binaries_only(&healthy_binaries);
    doctor(
        Some(OutputFormat::Json),
        binaries_only,
        DoctorOptions {
            quiet: true,
            verbose: false,
        },
    )
    .expect("healthy binaries_only json doctor");

    doctor(
        Some(OutputFormat::Text),
        DoctorTarget {
            binaries: &healthy_binaries,
            cache_dir: Some(&cache_dir),
            backend: Some(RuntimeBackend::Pyxis),
            command_context: Some(" -f compose.yaml".into()),
        },
        DoctorOptions {
            quiet: false,
            verbose: true,
        },
    )
    .expect("healthy verbose text doctor with completion tip");

    // Installing completions flips `run_doctor_for_platform` into the ok-item branch.
    let zfunc = home.join(".zfunc");
    fs::create_dir_all(&zfunc).expect("zfunc");
    fs::write(zfunc.join("_hpc-compose"), "#compdef hpc-compose\n").expect("comp");
    let with_comp = run_doctor_for_platform(
        &DoctorTarget {
            binaries: &healthy_binaries,
            cache_dir: Some(&cache_dir),
            backend: Some(RuntimeBackend::Pyxis),
            command_context: None,
        },
        false,
        false,
    );
    assert_eq!(with_comp.completion_tip, None);
    assert!(
        with_comp
            .report
            .items
            .iter()
            .any(|item| item.level == Level::Ok
                && item.message.starts_with("shell completions: installed"))
    );

    doctor(
        Some(OutputFormat::Text),
        DoctorTarget {
            binaries: &healthy_binaries,
            cache_dir: Some(&cache_dir),
            backend: None,
            command_context: None,
        },
        DoctorOptions {
            quiet: true,
            verbose: false,
        },
    )
    .expect("quiet text doctor returns early cleanly");

    // Single blocker (explicitly overridden missing `sbatch`) reports singular count.
    let mut one_blocker = healthy_binaries.clone();
    one_blocker.sbatch = ResolvedValue {
        value: "/definitely/missing-sbatch".into(),
        source: ValueSource::Cli,
    };
    let err_one = doctor(
        Some(OutputFormat::Json),
        DoctorTarget {
            binaries: &one_blocker,
            cache_dir: Some(&cache_dir),
            backend: Some(RuntimeBackend::Host),
            command_context: None,
        },
        DoctorOptions {
            quiet: true,
            verbose: false,
        },
    )
    .expect_err("single blocker errors");
    assert!(
        err_one.to_string().contains("doctor found 1 blocker"),
        "{err_one:#}"
    );

    // Two blockers (missing `sbatch` + non-directory cache path) report plural count.
    let not_a_dir = tmpdir.path().join("cache-file");
    fs::write(&not_a_dir, "file").expect("cache file");
    let err_two = doctor(
        Some(OutputFormat::Text),
        DoctorTarget {
            binaries: &one_blocker,
            cache_dir: Some(&not_a_dir),
            backend: Some(RuntimeBackend::Host),
            command_context: None,
        },
        DoctorOptions {
            quiet: false,
            verbose: false,
        },
    )
    .expect_err("two blockers error");
    assert!(
        err_two.to_string().contains("doctor found 2 blockers"),
        "{err_two:#}"
    );
}

#[test]
fn run_capture_runtime_version_pyxis_and_service_not_found_handle_edge_cases() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let ok_bin = write_fake_bin(tmpdir.path(), "ok-bin", "printf '  version 1.2.3  \\n'");
    let empty_bin = write_fake_bin(tmpdir.path(), "empty-bin", "printf '   \\n'");
    let fail_bin = write_fake_bin(tmpdir.path(), "fail-bin", "exit 1");
    assert_eq!(
        run_capture(&ok_bin, &["--version"]).as_deref(),
        Some("version 1.2.3")
    );
    assert_eq!(run_capture(&empty_bin, &["--version"]), None);
    assert_eq!(run_capture(&fail_bin, &["--version"]), None);

    // `runtime_version` falls back from `--version` to `version` subcommand.
    let fallback_bin = write_fake_bin(
        tmpdir.path(),
        "singularity-like",
        "if [ \"$1\" = 'version' ]; then echo 'singularity version 3.11.4'; else exit 1; fi",
    );
    assert_eq!(
        runtime_version(&fallback_bin).as_deref(),
        Some("singularity version 3.11.4")
    );

    // `pyxis_available` recognizes `--container-image` on stdout or stderr and rejects absence.
    let pyxis_stdout = write_fake_bin(
        tmpdir.path(),
        "srun-stdout",
        "echo 'Usage: srun --container-image=IMG'",
    );
    let pyxis_stderr = write_fake_bin(
        tmpdir.path(),
        "srun-stderr",
        "echo 'Usage: srun --container-image=IMG' >&2",
    );
    let no_pyxis = write_fake_bin(tmpdir.path(), "srun-plain", "echo 'Usage: srun [OPTIONS]'");
    assert!(pyxis_available(&pyxis_stdout));
    assert!(pyxis_available(&pyxis_stderr));
    assert!(!pyxis_available(&no_pyxis));

    // `service_not_found_message` lists available services and suggests nearest match.
    let sqsh = tmpdir.path().join("app.sqsh");
    fs::write(&sqsh, "sqsh").expect("sqsh");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: demo\nservices:\n  api:\n    image: {}\n    command: /bin/true\n  worker:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
            sqsh.display(),
            sqsh.display(),
            tmpdir.path().join("cache").display()
        ),
    )
    .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let msg = service_not_found_message(&plan, "ap", "compose.yaml");
    assert!(msg.contains("api"), "{msg}");
    assert!(msg.contains("worker"), "{msg}");
}

#[test]
fn check_gpu_detects_nvidia_amd_smi_rocm_smi_and_contextual_absence() {
    let _lock = crate::test_support::env_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _restore = TestEnvRestore(vec![("PATH", env::var_os("PATH"))]);

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bin_dir = tmpdir.path().join("gpu-bins");
    fs::create_dir_all(&bin_dir).expect("mkdir");
    // Prepend `bin_dir` ahead of existing PATH so standard system utilities
    // (`/bin`, `/usr/bin`) stay reachable for any concurrent tests while our
    // stubs deterministically control GPU tool discovery.
    let orig_path = env::var_os("PATH").unwrap_or_default();
    let mut paths = vec![bin_dir.clone()];
    paths.extend(env::split_paths(&orig_path));
    let joined_path = env::join_paths(paths).expect("join PATH");
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var("PATH", &joined_path);
    }

    // 1. All GPU tools absent/failing -> contextual login-node message.
    write_fake_bin(&bin_dir, "nvidia-smi", "exit 1");
    write_fake_bin(&bin_dir, "amd-smi", "exit 1");
    write_fake_bin(&bin_dir, "rocm-smi", "exit 1");
    let mut absent = Vec::new();
    check_gpu(&mut absent);
    assert_eq!(absent.len(), 1);
    assert!(absent[0].contextual);
    assert!(absent[0].message.contains("no GPU tool"));

    // 2. nvidia-smi detected.
    write_fake_bin(
        &bin_dir,
        "nvidia-smi",
        "printf 'GPU 0: NVIDIA A100\\nGPU 1: NVIDIA A100\\n'",
    );
    let mut nvidia = Vec::new();
    check_gpu(&mut nvidia);
    assert_eq!(nvidia.len(), 1);
    assert_eq!(nvidia[0].level, Level::Ok);
    assert_eq!(nvidia[0].message, "GPU: 2 NVIDIA device(s) detected");

    // 3. Failing nvidia-smi falls through to amd-smi.
    write_fake_bin(&bin_dir, "nvidia-smi", "exit 1");
    write_fake_bin(
        &bin_dir,
        "amd-smi",
        "printf 'GPU: 0\\n    MODEL: MI300X\\nGPU: 1\\n'",
    );
    let mut amd = Vec::new();
    check_gpu(&mut amd);
    assert_eq!(amd.len(), 1);
    assert_eq!(amd[0].level, Level::Ok);
    assert_eq!(
        amd[0].message,
        "GPU: 2 AMD ROCm device(s) detected via amd-smi"
    );

    // 4. Failing amd-smi falls through to rocm-smi and deduplicates GPU indices.
    write_fake_bin(&bin_dir, "amd-smi", "exit 1");
    write_fake_bin(
        &bin_dir,
        "rocm-smi",
        "printf 'GPU[0] : GPU ID: 0x740c\\nGPU[0] : Rev: 1\\nGPU[1] : GPU ID: 0x740c\\nGPU[] : ignored\\n'",
    );
    let mut rocm = Vec::new();
    check_gpu(&mut rocm);
    assert_eq!(rocm.len(), 1);
    assert_eq!(rocm[0].level, Level::Ok);
    assert_eq!(
        rocm[0].message,
        "GPU: 2 AMD ROCm device(s) detected via rocm-smi"
    );
}

#[test]
fn container_runtime_checks_cover_all_backends_overrides_and_partial_pyxis() {
    let overrides = ContainerBinaryOverrides {
        enroot: false,
        srun: true,
        apptainer: false,
        singularity: true,
    };
    assert!(overrides.for_backend(RuntimeBackend::Pyxis));
    assert!(!overrides.for_backend(RuntimeBackend::Apptainer));
    assert!(overrides.for_backend(RuntimeBackend::Singularity));
    assert!(!overrides.for_backend(RuntimeBackend::Host));
    assert!(overrides.any_runtime());
    assert_eq!(backend_module_hint(RuntimeBackend::Host), "");

    let full = ContainerRuntimes {
        enroot: Some("3.5.0".into()),
        pyxis: Some(true),
        apptainer: Some("1.3.0".into()),
        singularity: Some("3.11.0".into()),
    };
    for backend in [
        RuntimeBackend::Pyxis,
        RuntimeBackend::Apptainer,
        RuntimeBackend::Singularity,
        RuntimeBackend::Host,
    ] {
        assert!(full.usable(backend), "{backend:?}");
    }
    let mut full_items = Vec::new();
    check_container_runtimes(&mut full_items, &full, None);
    assert!(full_items.iter().all(|item| item.level == Level::Ok));

    // Requested Apptainer and Singularity missing without alternatives name each module hint.
    let empty = ContainerRuntimes {
        enroot: None,
        pyxis: None,
        apptainer: None,
        singularity: None,
    };
    for (backend, expected_hint) in [
        (RuntimeBackend::Apptainer, "module load apptainer"),
        (RuntimeBackend::Singularity, "module load singularity"),
    ] {
        let items = runtime_items(&empty, Some(backend));
        let blocker = items
            .iter()
            .find(|item| item.level == Level::Error)
            .expect("requested backend blocker");
        assert!(
            blocker
                .remediation
                .as_deref()
                .is_some_and(|rem| rem.contains(expected_hint)),
            "{blocker:?}"
        );
    }

    // Authoring-only platform with an explicit runtime override still flags unusable runtimes.
    let mut override_items = Vec::new();
    check_container_runtimes_for_platform(
        &mut override_items,
        &empty,
        None,
        true,
        ContainerBinaryOverrides {
            apptainer: true,
            ..ContainerBinaryOverrides::default()
        },
    );
    assert!(
        errors(&override_items)
            .iter()
            .any(|msg| msg.contains("no container runtime is usable")),
        "{override_items:?}"
    );
}

#[test]
fn cache_dir_check_handles_readonly_dir_empty_path_relative_path_and_nul_byte() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // Empty path has no existing parent directory.
    let mut empty_items = Vec::new();
    check_cache_dir(&mut empty_items, Path::new(""));
    assert_eq!(empty_items.len(), 1);
    assert_eq!(empty_items[0].level, Level::Error);
    assert!(
        empty_items[0]
            .message
            .contains("has no existing parent directory"),
        "{:?}",
        empty_items[0]
    );

    // Single-component relative missing path climbs to `.`.
    let mut rel_items = Vec::new();
    check_cache_dir(
        &mut rel_items,
        Path::new("hpc-compose-doctor-nonexistent-relative-cache"),
    );
    assert_eq!(rel_items.len(), 1);
    assert_eq!(rel_items[0].level, Level::Ok);
    assert!(
        rel_items[0]
            .message
            .contains("would create it (. is writable)"),
        "{:?}",
        rel_items[0]
    );

    // Embedded NUL byte is rejected cleanly by `dir_is_writable`.
    assert!(!dir_is_writable(Path::new("bad\0dir")));

    if unsafe { libc::geteuid() } != 0 {
        // Existing directory that is read-only itself reports not writable.
        let ro_dir = tmpdir.path().join("readonly-cache");
        fs::create_dir(&ro_dir).expect("create ro_dir");
        fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o555)).expect("chmod ro_dir");
        let mut ro_items = Vec::new();
        check_cache_dir(&mut ro_items, &ro_dir);
        fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o755)).expect("restore ro_dir");
        assert_eq!(ro_items.len(), 1);
        assert_eq!(ro_items[0].level, Level::Error);
        assert!(ro_items[0].message.ends_with("is not writable"));

        // Direct child of an unsearchable `0o000` directory fails initial inspection.
        let sealed = tmpdir.path().join("sealed-direct");
        fs::create_dir(&sealed).expect("create sealed");
        fs::set_permissions(&sealed, fs::Permissions::from_mode(0o000)).expect("chmod sealed");
        let mut direct_denied = Vec::new();
        check_cache_dir(&mut direct_denied, &sealed.join("cache"));
        fs::set_permissions(&sealed, fs::Permissions::from_mode(0o755)).expect("restore sealed");
        assert_eq!(direct_denied.len(), 1);
        assert_eq!(direct_denied[0].level, Level::Error);
        assert!(
            direct_denied[0].message.contains("cannot be inspected"),
            "{:?}",
            direct_denied[0]
        );
    }
}

#[test]
fn doctor_next_step_and_installed_completions_handle_errors_missing_home_and_zshrc() {
    assert_eq!(
        doctor_next_step(true, false, " -f prod.yaml"),
        "hpc-compose doctor -f prod.yaml   # after fixing the blockers above"
    );

    let _lock = crate::test_support::env_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _restore = TestEnvRestore(vec![
        ("HOME", env::var_os("HOME")),
        ("XDG_CONFIG_HOME", env::var_os("XDG_CONFIG_HOME")),
        ("XDG_DATA_HOME", env::var_os("XDG_DATA_HOME")),
        ("FPATH", env::var_os("FPATH")),
    ]);

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::remove_var("HOME");
    }
    assert_eq!(installed_completions(), None);

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let home = tmpdir.path().join("home");
    fs::create_dir_all(&home).expect("home");
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var("HOME", &home);
        env::remove_var("XDG_CONFIG_HOME");
        env::remove_var("XDG_DATA_HOME");
        env::remove_var("FPATH");
    }
    fs::write(
        home.join(".zshrc"),
        "eval \"$(hpc-compose completions zsh)\"\n",
    )
    .expect("zshrc");
    assert_eq!(
        installed_completions(),
        Some(home.join(".zshrc").display().to_string())
    );

    // Explicit XDG_DATA_HOME overrides the default ~/.local/share bash-completion path.
    let xdg_data = tmpdir.path().join("xdg-data");
    let bash_comp = xdg_data.join("bash-completion/completions/hpc-compose");
    fs::create_dir_all(bash_comp.parent().expect("bash comp parent")).expect("mkdir");
    fs::write(&bash_comp, "# bash completion\n").expect("write bash comp");
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var("XDG_DATA_HOME", &xdg_data);
    }
    assert_eq!(
        installed_completions(),
        Some(bash_comp.display().to_string())
    );
}
