
use std::fs;

use super::*;
use crate::context::{ResolveRequest, resolve_with_compose_files};

#[test]
fn static_checks_do_not_depend_on_the_contents_of_local_images_or_build_mounts() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let compose = root.join("compose.yaml");
    let image = root.join("base.sqsh");
    let mount = root.join("input");
    fs::write(
        &compose,
        r#"
services:
  app:
    image: ./base.sqsh
    command: echo hello
    prepare:
      commands: [echo]
      mounts: ["./input:/input:ro"]
"#,
    )
    .unwrap();
    fs::write(&image, "first image").unwrap();
    fs::write(&mount, "first input").unwrap();
    let plan = load_plan_from_path(&compose).unwrap();
    let diagnostic = analysis_plan(&plan).ordered_services[0]
        .runtime_image
        .clone();
    let first = build_runtime_plan(&plan).ordered_services[0]
        .runtime_image
        .clone();
    fs::write(&image, "different image").unwrap();
    let second = build_runtime_plan(&plan).ordered_services[0]
        .runtime_image
        .clone();
    assert_ne!(first, second);
    assert_eq!(
        diagnostic,
        analysis_plan(&plan).ordered_services[0].runtime_image
    );
    fs::write(&mount, "different input").unwrap();
    assert_ne!(
        second,
        build_runtime_plan(&plan).ordered_services[0].runtime_image
    );
    assert_eq!(
        diagnostic,
        analysis_plan(&plan).ordered_services[0].runtime_image
    );
}

#[test]
fn one_overlay_read_feeds_secrets_provenance_variables_and_the_execution_request() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let base = root.join("compose.yaml");
    let overlay = root.join("overlay.yaml");
    let template = root.join("template.yaml");
    let primary = "extends: template.yaml\nservices:\n  app:\n    image: alpine:3.20\n";
    fs::write(&base, primary).unwrap();
    fs::write(&template, "services:\n  app:\n    command: echo hello\n").unwrap();
    fs::write(root.join("secret"), "a-private-input").unwrap();
    fs::write(
        &overlay,
        r#"
secrets:
  MESSAGE: {file: secret}
services:
  app:
    environment:
      VALUE: ${MESSAGE}
      DEFAULT: ${HPC_TEST_UNUSED_CAPTURE:-fallback}
"#,
    )
    .unwrap();
    let context = resolve_with_compose_files(
        &ResolveRequest {
            cwd: root.to_owned(),
            ..Default::default()
        },
        &[base.clone(), overlay.clone()],
    )
    .unwrap();
    for path in [&base, &template, &overlay] {
        fs::write(path, "services: [").unwrap();
    }
    let request = LoadRequest::from_context(&context);
    assert!(request.verify_unchanged().is_err());
    let (resolved, plan) = request.clone().resolve().unwrap();
    assert_eq!(resolved.primary_text.as_ref(), primary);
    assert!(resolved.referenced.contains("MESSAGE"));
    assert!(
        resolved
            .missing_defaults
            .contains("HPC_TEST_UNUSED_CAPTURE")
    );
    assert_eq!(
        resolved
            .provenance
            .source_file_for("services.app.environment.VALUE"),
        Some(overlay.as_path())
    );
    assert!(context.secret_values().contains("a-private-input"));
    assert!(
        plan.ordered_services[0]
            .environment
            .contains(&("VALUE".into(), "a-private-input".into()))
    );
    let submission = load_submission_with_overrides(request.clone(), |slurm| {
        slurm.time = Some("00:02:00".into())
    })
    .unwrap();
    assert_eq!(
        submission.effective_config.slurm.time,
        submission.runtime_plan.slurm.time
    );
    assert!(load_effective_config(request).unwrap().slurm.time.is_none());
    assert!(LoadRequest::reload(&context).resolve().is_err());
}

#[test]
fn malformed_overlay_preserves_original_diagnostics_until_a_fresh_load() {
    let temp = tempfile::tempdir().unwrap();
    let compose = temp.path().join("compose.yaml");
    fs::write(&compose, "services: [").unwrap();
    let context = resolve_with_compose_files(
        &ResolveRequest {
            cwd: temp.path().to_owned(),
            ..Default::default()
        },
        std::slice::from_ref(&compose),
    )
    .unwrap();
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").unwrap();
    let error = load_plan(LoadRequest::from_context(&context)).expect_err("original YAML");
    assert!(format!("{error:#}").contains("failed to parse YAML"));
    assert_eq!(crate::exit::exit_code_for(&error), 2);
    let request = LoadRequest::reload(&context);
    assert!(load_plan(request.clone()).is_ok());
    let invalid = load_submission_with_overrides(request, |slurm| slurm.time = Some("1h".into()));
    let error = invalid.err().expect("invalid override");
    assert_eq!(crate::exit::exit_code_for(&error), 2);
    assert!(error.to_string().contains("Slurm time"));
}

struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);

impl EnvRestore {
    fn capture(keys: &[&'static str]) -> Self {
        Self(
            keys.iter()
                .map(|&key| (key, std::env::var_os(key)))
                .collect(),
        )
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (key, prev) in &self.0 {
            // SAFETY: callers hold `crate::test_support::env_lock()`.
            unsafe {
                match prev {
                    Some(val) => std::env::set_var(key, val),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}

#[test]
fn parse_and_apply_wrap_overrides_reject_invalid_inputs() {
    assert!(
        parse_wrap_override("nsys profile\n--stats=true")
            .expect_err("multiline")
            .to_string()
            .contains("single-line")
    );
    assert!(
        parse_wrap_override("   ")
            .expect_err("whitespace")
            .to_string()
            .contains("at least one wrapper token")
    );
    assert!(
        parse_wrap_override("app=")
            .expect_err("empty service argv")
            .to_string()
            .contains("at least one wrapper token")
    );
    assert!(
        parse_wrap_override("''")
            .expect_err("empty program name")
            .to_string()
            .contains("must not be empty")
    );
    assert!(
        parse_wrap_override("--trace=cuda")
            .expect_err("leading dash")
            .to_string()
            .contains("srun would parse")
    );

    let temp = tempfile::tempdir().unwrap();
    let compose = temp.path().join("compose.yaml");
    fs::write(
        &compose,
        "services:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
    )
    .unwrap();
    let mut spec = ComposeSpec::load(&compose).unwrap();
    let invalid = [WrapOverride {
        service: Some("app".to_string()),
        argv: vec!["".to_string()],
    }];
    let err = apply_wrap_overrides(&mut spec, &invalid).expect_err("empty wrap argv token");
    assert!(
        err.to_string()
            .contains("invalid --wrap override for service 'app'"),
        "{err:#}"
    );
}

#[test]
fn missing_required_variables_stops_on_non_variable_errors_and_collects_required_unset() {
    let temp = tempfile::tempdir().unwrap();
    let bad = temp.path().join("bad.yaml");
    fs::write(&bad, "services: [").unwrap();
    let ctx = resolve_with_compose_files(
        &ResolveRequest {
            cwd: temp.path().to_owned(),
            ..Default::default()
        },
        std::slice::from_ref(&bad),
    )
    .unwrap();
    assert!(
        LoadRequest::from_context(&ctx)
            .missing_required_variables()
            .is_empty()
    );

    let compose = temp.path().join("compose.yaml");
    fs::write(
            &compose,
            "services:\n  app:\n    image: alpine:3.20\n    environment:\n      REQ: ${MISSING_VAR:?must be set}\n",
        )
        .unwrap();
    let ctx = resolve_with_compose_files(
        &ResolveRequest {
            cwd: temp.path().to_owned(),
            ..Default::default()
        },
        std::slice::from_ref(&compose),
    )
    .unwrap();
    let missing = LoadRequest::from_context(&ctx).missing_required_variables();
    assert!(missing.contains("MISSING_VAR"));
}

#[test]
fn validate_compose_input_paths_accepts_stdin_and_rejects_directories_and_empty_yaml() {
    let temp = tempfile::tempdir().unwrap();
    validate_compose_input_paths(&[PathBuf::from("-")]).expect("stdin dash");

    let dir_err =
        validate_compose_input_paths(&[temp.path().to_path_buf()]).expect_err("directory rejected");
    assert_eq!(crate::exit::exit_code_for(&dir_err), 2);
    assert!(dir_err.to_string().contains("is a directory"));

    let empty = temp.path().join("empty.yaml");
    fs::write(&empty, "# only comments\n---\n...\n").unwrap();
    let empty_err =
        validate_compose_input_paths(std::slice::from_ref(&empty)).expect_err("empty YAML");
    assert_eq!(crate::exit::exit_code_for(&empty_err), 2);
    assert!(empty_err.to_string().contains("is empty"));
}

#[test]
fn detect_shared_cache_candidates_filters_tmp_and_home_and_detects_ws_find() {
    let _lock = crate::test_support::env_lock().lock().expect("env lock");
    let _restore = EnvRestore::capture(&[
        "HOME",
        "WORK",
        "SCRATCH",
        "PROJECT",
        "LSDFPROJECTS",
        "BEEOND",
        "PATH",
    ]);
    let temp = tempfile::tempdir().unwrap();
    let bin_dir = temp.path().join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let home_dir = temp.path().join("home");
    fs::create_dir_all(&home_dir).unwrap();
    // Use a non-/tmp path so Linux (where tempfile::tempdir() lives under /tmp)
    // does not filter LSDFPROJECTS out as node-local.
    let work_dir = PathBuf::from("/shared/lsdf/work_shared");

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::set_var("HOME", &home_dir);
        std::env::set_var("WORK", "   ");
        std::env::set_var("SCRATCH", "/tmp/node-local");
        std::env::set_var("PROJECT", home_dir.join("nested"));
        std::env::set_var("LSDFPROJECTS", &work_dir);
        std::env::remove_var("BEEOND");
        std::env::set_var("PATH", &bin_dir);
    }

    let candidates = detect_shared_cache_candidates(None);
    assert_eq!(candidates.len(), 1);
    assert!(candidates[0].contains("$LSDFPROJECTS/hpc-compose-cache"));

    // With `ws_find` on PATH and no named workspace, suggest workspace allocation.
    crate::platform::write_test_script(&bin_dir.join("ws_find"), "#!/bin/sh\nexit 0\n");
    let candidates_ws = detect_shared_cache_candidates(None);
    assert!(
        candidates_ws
            .iter()
            .any(|c| c.contains("hpc-compose workspace allocate")),
        "{candidates_ws:?}"
    );

    // With an explicit workspace name, prefer $(ws_find <name>).
    let named = detect_shared_cache_candidates(Some("train-ws"));
    assert!(
        named
            .iter()
            .any(|c| c == "$(ws_find train-ws)/hpc-compose-cache"),
        "{named:?}"
    );

    // When PATH is unset, ws_find_on_path returns false.
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::remove_var("PATH");
    }
    assert!(!ws_find_on_path());
}

#[test]
fn enrich_preflight_report_and_cluster_profile_loading_cover_edge_branches() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).unwrap();
    let compose = root.join("compose.yaml");
    fs::write(
            &compose,
            format!(
                "slurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
                cache_dir.display()
            ),
        )
        .unwrap();
    let mut context = resolve_with_compose_files(
        &ResolveRequest {
            cwd: root.to_owned(),
            ..Default::default()
        },
        std::slice::from_ref(&compose),
    )
    .unwrap();
    context.login_host = Some("login01.cluster".to_string());
    let runtime_plan = load_runtime_plan(LoadRequest::from_context(&context)).unwrap();

    assert!(is_builtin_cluster_binary("apptainer", &context));
    assert!(is_builtin_cluster_binary("singularity", &context));
    assert!(!is_builtin_cluster_binary("custom-tool", &context));

    use crate::diagnostics::ItemKind;
    let mut report = Report {
        items: vec![
            hpc_compose::diagnostics::Item::error(
                "srun --help failed to detect Pyxis support",
                "install pyxis",
            )
            .with_kind(ItemKind::PyxisSupportProbeFailed),
            hpc_compose::diagnostics::Item::error(
                "required binary 'sbatch' was not found",
                "install slurm",
            )
            .with_kind(ItemKind::MissingRequiredBinary {
                binary: "sbatch".to_string(),
            }),
            hpc_compose::diagnostics::Item::warn(
                "cache directory resolves under HOME: /home/u/.cache",
                "move cache",
            )
            .with_kind(ItemKind::CacheDirUnderHome { defaulted: false }),
            hpc_compose::diagnostics::Item::warn(
                "Docker Hub credentials not found for service 'app'",
                "configure creds",
            )
            .with_kind(ItemKind::MissingDockerHubCredentials {
                service: "app".to_string(),
            }),
        ],
        ..Report::default()
    };

    enrich_preflight_report(&runtime_plan, &context, &mut report);

    assert!(
        report
            .items
            .iter()
            .any(|item| item.message.contains("resolves under HOME"))
    );
    if crate::platform::is_macos() {
        assert!(
            report
                .items
                .iter()
                .any(|item| item.contextual && item.message.contains("srun --help"))
        );
        assert!(
            report
                .items
                .iter()
                .any(|item| item.contextual && item.message.contains("sbatch not found"))
        );
        assert!(
            !report
                .items
                .iter()
                .any(|item| item.message.contains("Docker Hub credentials"))
        );
    }

    // Configured cluster profile path triggers explicit loading.
    let profile_path = root.join("cluster.toml");
    fs::write(&profile_path, "schema_version = 1\n").unwrap();
    context.cluster_profile = Some(profile_path);
    let loaded = load_discovered_cluster_profile(&context).expect("explicit cluster profile");
    assert!(loaded.is_some());

    // Empty compose path has no parent and falls back to "." for discovery.
    context.cluster_profile = None;
    context.compose_file.value = PathBuf::new();
    let _ = load_discovered_cluster_profile(&context).expect("fallback discovery");
}

#[test]
fn detect_shared_cache_candidates_rejects_all_node_local_roots() {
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

    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let keys = [
        "HOME",
        "WORK",
        "SCRATCH",
        "PROJECT",
        "LSDFPROJECTS",
        "BEEOND",
    ];
    let _restore = EnvRestore(keys.iter().map(|k| (*k, env::var_os(k))).collect());

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var("HOME", "/home/alice");
        env::set_var("WORK", "/tmp/work");
        env::set_var("SCRATCH", "/var/tmp/scratch");
        env::set_var("PROJECT", "/private/tmp/project");
        env::set_var("LSDFPROJECTS", "/dev/shm/lsdf");
        env::set_var("BEEOND", "/beeond/team");
    }

    let candidates = detect_shared_cache_candidates(None);
    assert!(
        candidates
            .iter()
            .any(|c| c == "$BEEOND/hpc-compose-cache (/beeond/team/hpc-compose-cache)"),
        "expected shared $BEEOND candidate: {candidates:?}"
    );
    for forbidden in ["/tmp", "/var/tmp", "/private/tmp", "/dev/shm"] {
        assert!(
            candidates.iter().all(|c| !c.contains(forbidden)),
            "node-local root {forbidden} must not be suggested: {candidates:?}"
        );
    }
}

#[test]
fn prepare_options_resolves_explicit_verbose_without_mutating_env() {
    struct EnvRestore(Option<std::ffi::OsString>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: caller holds `crate::test_support::env_lock()`.
            unsafe {
                match &self.0 {
                    Some(val) => env::set_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV, val),
                    None => env::remove_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV),
                }
            }
        }
    }

    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let _restore = EnvRestore(env::var_os(hpc_compose::prepare::PREPARE_VERBOSE_ENV));
    // SAFETY: serialized via `env_lock()`.
    unsafe { env::remove_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV) };

    let temp = tempfile::tempdir().expect("tempdir");
    let compose = temp.path().join("compose.yaml");
    fs::write(
        &compose,
        "services:\n  app:\n    image: alpine:3.20\n    command: echo ok\n",
    )
    .expect("write compose");
    let context = resolve_with_compose_files(
        &ResolveRequest {
            cwd: temp.path().to_path_buf(),
            ..ResolveRequest::default()
        },
        &[compose],
    )
    .expect("resolve context");

    let explicit_on = prepare_options(&context, false, false, true);
    assert_eq!(explicit_on.verbose, Some(true));
    assert!(explicit_on.effective_verbose());
    assert_eq!(env::var_os(hpc_compose::prepare::PREPARE_VERBOSE_ENV), None);

    let explicit_off = prepare_options(&context, false, false, false);
    assert_eq!(explicit_off.verbose, Some(false));
    assert!(!explicit_off.effective_verbose());

    // SAFETY: serialized via `env_lock()`.
    unsafe { env::set_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV, "1") };
    let from_env = prepare_options(&context, false, false, false);
    assert_eq!(from_env.verbose, Some(true));
    assert!(from_env.effective_verbose());
}
