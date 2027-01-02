use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use super::binaries::DEFAULT_SSTAT_BIN;
use super::resolve::{
    parse_env_file, resolve_optional_setting, resolve_string_path, resolve_workspace_settings,
};
use super::settings::{
    SETTINGS_RELATIVE_PATH, default_resolved_compose_files, default_settings_schema_version,
    is_empty_resolved_compose_files,
};
use super::*;

#[test]
fn secret_value_set_projects_exact_secret_values_without_filtering() {
    let vars = BTreeMap::from([
        ("empty".to_string(), String::new()),
        ("short".to_string(), "1".to_string()),
        ("whitespace".to_string(), "  secret value\t".to_string()),
        ("unicode".to_string(), "sëcret-🔐".to_string()),
        ("first_duplicate".to_string(), "shared".to_string()),
        ("second_duplicate".to_string(), "shared".to_string()),
        ("process".to_string(), "visible".to_string()),
        ("unsourced".to_string(), "not-selected".to_string()),
    ]);
    let sources = BTreeMap::from([
        ("empty".to_string(), ValueSource::Secret),
        ("short".to_string(), ValueSource::Secret),
        ("whitespace".to_string(), ValueSource::Secret),
        ("unicode".to_string(), ValueSource::Secret),
        ("first_duplicate".to_string(), ValueSource::Secret),
        ("second_duplicate".to_string(), ValueSource::Secret),
        ("process".to_string(), ValueSource::ProcessEnv),
        ("missing_value".to_string(), ValueSource::Secret),
    ]);

    assert_eq!(
        secret_value_set(&vars, &sources),
        BTreeSet::from([
            String::new(),
            "1".to_string(),
            "  secret value\t".to_string(),
            "shared".to_string(),
            "sëcret-🔐".to_string(),
        ])
    );
}

fn settings_fixture() -> Settings {
    let mut settings = Settings {
        default_profile: Some("dev".into()),
        ..Settings::default()
    };
    settings.defaults.compose_file = Some("compose-default.yaml".into());
    settings.defaults.env_files = vec![".env.defaults".into()];
    settings
        .defaults
        .env
        .insert("A".into(), "defaults-map".into());
    settings.defaults.binaries.srun = Some("/defaults/srun".into());
    settings.defaults.cache.dir = Some("defaults-cache".into());
    settings.defaults.login_host = Some("login-defaults.example".into());
    settings.defaults.workspace = Some(WorkspaceSettings {
        name: Some("defaults-workspace".into()),
        duration_days: Some(10),
        warn_days_left: Some(4),
        ..WorkspaceSettings::default()
    });

    let mut profile = SettingsProfile {
        compose_file: Some("compose-profile.yaml".into()),
        env_files: vec![".env.profile".into()],
        ..SettingsProfile::default()
    };
    profile.env.insert("A".into(), "profile-map".into());
    profile.binaries.srun = Some("/profile/srun".into());
    profile.cache.dir = Some("profile-cache".into());
    profile.login_host = Some("login-profile.example".into());
    profile.workspace = Some(WorkspaceSettings {
        name: Some("profile-workspace".into()),
        ..WorkspaceSettings::default()
    });
    settings.profiles.insert("dev".into(), profile);
    settings
}

#[test]
fn resolve_workspace_settings_merges_profile_over_defaults_per_field() {
    let defaults = WorkspaceSettings {
        name: Some("d".into()),
        duration_days: Some(10),
        auto_allocate: Some(false),
        ..WorkspaceSettings::default()
    };
    let profile = WorkspaceSettings {
        name: Some("p".into()),
        queue_buffer_days: Some(3),
        ..WorkspaceSettings::default()
    };

    let merged =
        resolve_workspace_settings(Some(&profile), Some(&defaults)).expect("both layers present");
    assert_eq!(merged.name.as_deref(), Some("p"));
    assert_eq!(merged.duration_days, Some(10));
    assert_eq!(merged.auto_allocate, Some(false));
    assert_eq!(merged.queue_buffer_days, Some(3));
    assert_eq!(merged.warn_days_left, None);

    let defaults_only =
        resolve_workspace_settings(None, Some(&defaults)).expect("defaults present");
    assert_eq!(defaults_only.name.as_deref(), Some("d"));
    assert!(resolve_workspace_settings(None, None).is_none());
}

#[test]
fn resolve_optional_setting_prefers_profile_then_defaults() {
    assert_eq!(
        resolve_optional_setting(Some("p"), Some("d")).as_deref(),
        Some("p")
    );
    assert_eq!(
        resolve_optional_setting(None, Some("d")).as_deref(),
        Some("d")
    );
    assert_eq!(
        resolve_optional_setting(Some("p"), None).as_deref(),
        Some("p")
    );
    assert_eq!(resolve_optional_setting(None, None), None);
}

#[test]
fn discover_settings_path_walks_upward() {
    let tmp = tempfile::tempdir().expect("tmp");
    let repo = tmp.path().join("repo");
    let nested = repo.join("a/b/c");
    fs::create_dir_all(nested.clone()).expect("mkdir");
    let settings_path = repo.join(".hpc-compose/settings.toml");
    fs::create_dir_all(settings_path.parent().expect("parent")).expect("mkdir");
    fs::write(
        &settings_path,
        "version = 1\n[profiles.dev]\ncompose_file = \"compose.yaml\"\n",
    )
    .expect("write");

    assert_eq!(discover_settings_path(&nested), Some(settings_path));
}

#[test]
fn resolve_applies_profile_and_defaults_precedence() {
    let tmp = tempfile::tempdir().expect("tmp");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".hpc-compose")).expect("mkdir");
    fs::write(
        repo.join(".hpc-compose/settings.toml"),
        toml::to_string_pretty(&settings_fixture()).expect("settings"),
    )
    .expect("write");
    fs::write(repo.join(".env.defaults"), "A=defaults-file\n").expect("write defaults env");
    fs::write(repo.join(".env.profile"), "A=profile-file\n").expect("write profile env");
    fs::write(
        repo.join("compose-profile.yaml"),
        "services:\n  app:\n    image: redis:7\n",
    )
    .expect("compose");

    let resolved = resolve(&ResolveRequest {
        cwd: repo.clone(),
        ..ResolveRequest::default()
    })
    .expect("resolve");

    assert_eq!(resolved.selected_profile.as_deref(), Some("dev"));
    assert!(
        resolved
            .compose_file
            .value
            .ends_with("repo/compose-profile.yaml")
    );
    assert_eq!(resolved.compose_file.source, ValueSource::Profile);
    assert_eq!(resolved.binaries.srun.value, "/profile/srun");
    assert_eq!(resolved.binaries.srun.source, ValueSource::Profile);
    assert_eq!(resolved.cache_dir.value, repo.join("profile-cache"));
    assert_eq!(resolved.cache_dir.source, ValueSource::Profile);
    // Profile login_host overrides the shared default.
    assert_eq!(
        resolved.login_host.as_deref(),
        Some("login-profile.example")
    );
    // Workspace settings merge field-wise: the profile's name wins while
    // unset profile fields fall back to the shared defaults.
    let workspace = resolved.workspace.as_ref().expect("workspace resolved");
    assert_eq!(workspace.name.as_deref(), Some("profile-workspace"));
    assert_eq!(workspace.duration_days, Some(10));
    assert_eq!(workspace.warn_days_left, Some(4));
    assert_eq!(workspace.auto_allocate, None);
    assert_eq!(
        resolved.interpolation_vars.get("A").map(String::as_str),
        Some("profile-map")
    );
    assert_eq!(
        resolved.interpolation_var_sources.get("A"),
        Some(&ValueSource::Profile)
    );
}

#[test]
fn resolve_prefers_cli_overrides() {
    let tmp = tempfile::tempdir().expect("tmp");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".hpc-compose")).expect("mkdir");
    fs::write(
        repo.join(".hpc-compose/settings.toml"),
        toml::to_string_pretty(&settings_fixture()).expect("settings"),
    )
    .expect("write");
    fs::write(repo.join(".env.defaults"), "A=defaults-file\n").expect("write defaults env");
    fs::write(repo.join(".env.profile"), "A=profile-file\n").expect("write profile env");
    fs::write(
        repo.join("compose-cli.yaml"),
        "services:\n  app:\n    image: redis:7\n",
    )
    .expect("compose");

    let binary_overrides = BinaryOverrides {
        srun: Some("/cli/srun".into()),
        ..BinaryOverrides::default()
    };
    let resolved = resolve(&ResolveRequest {
        cwd: repo,
        compose_file_override: Some(PathBuf::from("compose-cli.yaml")),
        binary_overrides,
        ..ResolveRequest::default()
    })
    .expect("resolve");
    assert_eq!(resolved.compose_file.source, ValueSource::Cli);
    assert!(resolved.compose_file.value.ends_with("compose-cli.yaml"));
    assert_eq!(resolved.binaries.srun.value, "/cli/srun");
    assert_eq!(resolved.binaries.srun.source, ValueSource::Cli);
}

#[test]
fn resolve_cache_settings_use_defaults_tilde_and_builtin_fallback() {
    let tmp = tempfile::tempdir().expect("tmp");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".hpc-compose")).expect("mkdir");
    let mut settings = settings_fixture();
    settings.profiles.get_mut("dev").expect("dev").cache.dir = None;
    settings.defaults.cache.dir = Some("~/hpc-compose-cache".into());
    fs::write(
        repo.join(".hpc-compose/settings.toml"),
        toml::to_string_pretty(&settings).expect("settings"),
    )
    .expect("write");
    fs::write(repo.join(".env.defaults"), "A=defaults-file\n").expect("write defaults env");
    fs::write(repo.join(".env.profile"), "A=profile-file\n").expect("write profile env");
    fs::write(
        repo.join("compose-profile.yaml"),
        "services:\n  app:\n    image: redis:7\n",
    )
    .expect("compose");

    let resolved = resolve(&ResolveRequest {
        cwd: repo.clone(),
        ..ResolveRequest::default()
    })
    .expect("resolve");
    assert_eq!(resolved.cache_dir.source, ValueSource::Defaults);
    assert!(resolved.cache_dir.value.ends_with("hpc-compose-cache"));

    let no_settings = tmp.path().join("no-settings");
    fs::create_dir_all(&no_settings).expect("no settings dir");
    fs::write(
        no_settings.join("compose.yaml"),
        "services:\n  app:\n    image: redis:7\n",
    )
    .expect("compose");
    let fallback = resolve(&ResolveRequest {
        cwd: no_settings,
        settings_file: None,
        compose_file_override: Some(PathBuf::from("compose.yaml")),
        ..ResolveRequest::default()
    })
    .expect("fallback");
    assert_eq!(fallback.cache_dir.source, ValueSource::Builtin);
    assert!(fallback.cache_dir.value.ends_with(".cache/hpc-compose"));
}

#[test]
fn builtin_compose_discovery_prefers_hpc_compose_before_compose_yaml_and_yml() {
    let tmp = tempfile::tempdir().expect("tmp");
    let resolve_in = |dir: &Path| {
        resolve(&ResolveRequest {
            cwd: dir.to_path_buf(),
            ..ResolveRequest::default()
        })
        .expect("resolve")
        .compose_file
    };

    let neither = tmp.path().join("neither");
    fs::create_dir_all(&neither).expect("mkdir");
    let resolved = resolve_in(&neither);
    assert_eq!(resolved.source, ValueSource::Builtin);
    assert!(resolved.value.ends_with("compose.yaml"));

    let yml_only = tmp.path().join("yml-only");
    fs::create_dir_all(&yml_only).expect("mkdir");
    fs::write(yml_only.join("compose.yml"), "services: {}\n").expect("write yml");
    assert!(resolve_in(&yml_only).value.ends_with("compose.yml"));

    let compose_both = tmp.path().join("compose-both");
    fs::create_dir_all(&compose_both).expect("mkdir");
    fs::write(compose_both.join("compose.yml"), "services: {}\n").expect("write yml");
    fs::write(compose_both.join("compose.yaml"), "services: {}\n").expect("write yaml");
    assert!(resolve_in(&compose_both).value.ends_with("compose.yaml"));

    let hpc_yml_over_compose = tmp.path().join("hpc-yml-over-compose");
    fs::create_dir_all(&hpc_yml_over_compose).expect("mkdir");
    fs::write(hpc_yml_over_compose.join("compose.yaml"), "services: {}\n")
        .expect("write compose.yaml");
    fs::write(
        hpc_yml_over_compose.join("hpc-compose.yml"),
        "services: {}\n",
    )
    .expect("write hpc-compose.yml");
    assert!(
        resolve_in(&hpc_yml_over_compose)
            .value
            .ends_with("hpc-compose.yml")
    );

    let all_four = tmp.path().join("all-four");
    fs::create_dir_all(&all_four).expect("mkdir");
    for name in [
        "compose.yml",
        "compose.yaml",
        "hpc-compose.yml",
        "hpc-compose.yaml",
    ] {
        fs::write(all_four.join(name), "services: {}\n").expect("write");
    }
    assert!(resolve_in(&all_four).value.ends_with("hpc-compose.yaml"));
}

#[test]
fn settings_schema_version_must_match() {
    let tmp = tempfile::tempdir().expect("tmp");
    let path = tmp.path().join("settings.toml");
    fs::write(&path, "version = 2\n").expect("write");
    let err = load_settings(&path).expect_err("schema mismatch");
    assert!(
        err.to_string()
            .contains("unsupported settings schema version")
    );
}

#[test]
fn watch_settings_accept_schema_boundaries_on_load_and_write() {
    let tmp = tempfile::tempdir().expect("tmp");
    let loaded_path = tmp.path().join("loaded.toml");
    fs::write(
        &loaded_path,
        "version = 1\n[watch]\nsort = \"spec\"\nrefresh_ms = 100\nmetrics_refresh_ms = 500\n",
    )
    .expect("write boundary settings");

    let loaded = load_settings(&loaded_path).expect("load boundary settings");
    assert_eq!(loaded.watch.sort.as_deref(), Some("spec"));
    assert_eq!(loaded.watch.refresh_ms, Some(100));
    assert_eq!(loaded.watch.metrics_refresh_ms, Some(500));

    let written_path = tmp.path().join("written.toml");
    let settings = Settings {
        watch: WatchSettings {
            sort: Some("triage".into()),
            refresh_ms: Some(100),
            metrics_refresh_ms: Some(500),
            ..WatchSettings::default()
        },
        ..Settings::default()
    };
    write_settings(&written_path, &settings).expect("write boundary settings");
    assert_eq!(
        load_settings(&written_path)
            .expect("reload boundary settings")
            .watch,
        settings.watch
    );
}

#[test]
fn load_settings_rejects_invalid_watch_values() {
    let tmp = tempfile::tempdir().expect("tmp");
    let path = tmp.path().join("settings.toml");
    for (watch, expected) in [
        ("sort = \"banana\"", "invalid [watch].sort 'banana'"),
        ("refresh_ms = 99", "invalid [watch].refresh_ms 99"),
        (
            "metrics_refresh_ms = 499",
            "invalid [watch].metrics_refresh_ms 499",
        ),
    ] {
        fs::write(&path, format!("version = 1\n[watch]\n{watch}\n"))
            .expect("write invalid settings");
        let err = load_settings(&path).expect_err("invalid watch settings");
        assert!(
            err.to_string().contains(expected),
            "unexpected error for {watch}: {err:#}"
        );
    }
}

#[test]
fn write_settings_rejects_invalid_watch_values_before_writing() {
    let tmp = tempfile::tempdir().expect("tmp");
    let invalid = [
        (
            WatchSettings {
                sort: Some("banana".into()),
                ..WatchSettings::default()
            },
            "invalid [watch].sort 'banana'",
        ),
        (
            WatchSettings {
                refresh_ms: Some(99),
                ..WatchSettings::default()
            },
            "invalid [watch].refresh_ms 99",
        ),
        (
            WatchSettings {
                metrics_refresh_ms: Some(499),
                ..WatchSettings::default()
            },
            "invalid [watch].metrics_refresh_ms 499",
        ),
    ];

    for (index, (watch, expected)) in invalid.into_iter().enumerate() {
        let path = tmp.path().join(format!("invalid-{index}/settings.toml"));
        let settings = Settings {
            watch,
            ..Settings::default()
        };
        let err = write_settings(&path, &settings).expect_err("invalid watch settings");
        assert!(
            err.to_string().contains(expected),
            "unexpected write error: {err:#}"
        );
        assert!(!path.exists(), "invalid settings should not be written");
    }
}

#[cfg(unix)]
#[test]
fn write_settings_restricts_existing_file_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmp");
    let path = tmp.path().join("settings.toml");
    fs::write(&path, "version = 1\n").expect("seed");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("seed mode");

    write_settings(&path, &Settings::default()).expect("write settings");

    let mode = fs::metadata(&path).expect("metadata").permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "settings.toml should be owner-only");
    assert!(
        fs::read_dir(tmp.path())
            .expect("read tmpdir")
            .filter_map(Result::ok)
            .all(|entry| !entry.file_name().to_string_lossy().contains(".tmp.")),
        "settings writes should not leave atomic temp files behind"
    );
}

#[test]
fn resolve_login_user_prefers_profile_then_default() {
    // Profile wins over the shared default.
    assert_eq!(
        resolve_optional_setting(Some("vy3326"), Some("fallback")).as_deref(),
        Some("vy3326")
    );
    // Default applies when the profile is silent.
    assert_eq!(
        resolve_optional_setting(None, Some("fallback")).as_deref(),
        Some("fallback")
    );
    // Neither set: no login user, so the bare host (or user@host) is used as-is
    // — not the local laptop username (the original bug this guards).
    assert_eq!(resolve_optional_setting(None, None), None);
}

#[test]
fn repo_adjacent_settings_path_uses_git_root_when_present() {
    let tmp = tempfile::tempdir().expect("tmp");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git")).expect("mkdir");
    let nested = repo.join("a/b/c");
    fs::create_dir_all(&nested).expect("mkdir nested");

    let expected = repo.join(".hpc-compose/settings.toml");
    assert_eq!(repo_adjacent_settings_path(&nested), expected);
}

#[test]
fn helper_functions_cover_defaults_paths_and_env_parsing() {
    assert_eq!(default_settings_schema_version(), 1);
    let request = ResolveRequest::from_current_dir().expect("request");
    assert_eq!(request.cwd, env::current_dir().expect("cwd"));

    let tmp = tempfile::tempdir().expect("tmp");
    let missing = tmp.path().join("missing.toml");
    assert!(
        load_settings_if_exists(&missing)
            .expect("missing")
            .is_none()
    );

    let invalid_settings = Settings {
        version: 99,
        ..Settings::default()
    };
    let err = write_settings(&tmp.path().join("nested/settings.toml"), &invalid_settings)
        .expect_err("invalid version");
    assert!(err.to_string().contains("unsupported schema version"));

    let env_file = tmp.path().join("vars.env");
    fs::write(
        &env_file,
        "\n# comment\nexport QUOTED=\"value\"\nSINGLE='two'\nPLAIN=three\n",
    )
    .expect("env file");
    let parsed = parse_env_file(&env_file).expect("parse env");
    assert_eq!(parsed.get("QUOTED").map(String::as_str), Some("value"));
    assert_eq!(parsed.get("SINGLE").map(String::as_str), Some("two"));
    assert_eq!(parsed.get("PLAIN").map(String::as_str), Some("three"));

    let invalid_syntax = tmp.path().join("invalid-syntax.env");
    fs::write(&invalid_syntax, "MISSING\n").expect("invalid syntax env");
    assert!(
        parse_env_file(&invalid_syntax)
            .expect_err("missing equals")
            .to_string()
            .contains("must use KEY=VALUE syntax")
    );

    let invalid_key = tmp.path().join("invalid-key.env");
    fs::write(&invalid_key, "=oops\n").expect("invalid key env");
    assert!(
        parse_env_file(&invalid_key)
            .expect_err("empty key")
            .to_string()
            .contains("empty variable name")
    );

    assert_eq!(
        settings_base_dir(&tmp.path().join("settings.toml")),
        tmp.path()
    );
    assert_eq!(
        resolve_string_path("compose.yaml", tmp.path()),
        tmp.path().join("compose.yaml")
    );
    assert_eq!(
        crate::path_util::absolute_path(Path::new("/tmp/absolute"), tmp.path()),
        PathBuf::from("/tmp/absolute")
    );
}

#[test]
fn env_file_parser_preserves_dotenv_edge_grammar() {
    let tmp = tempfile::tempdir().expect("tmp");
    let path = tmp.path().join("vars.env");
    fs::write(
        &path,
        concat!(
            "  # comment with leading whitespace\n",
            " export EMPTY =   \n",
            "DUPLICATE=first\n",
            " DUPLICATE = second \n",
            "DOUBLE=\"two words\"\n",
            "SINGLE='one word'\n",
            "EMPTY_DOUBLE=\"\"\n",
            "EMPTY_SINGLE=''\n",
            "UNMATCHED_SINGLE='left\n",
            "UNMATCHED_DOUBLE=\"right\n",
            "MISMATCHED_SINGLE='left\"\n",
            "MISMATCHED_DOUBLE=\"right'\n",
        ),
    )
    .expect("env file");

    let parsed = parse_env_file(&path).expect("parse env");
    assert_eq!(parsed.get("EMPTY").map(String::as_str), Some(""));
    assert_eq!(parsed.get("DUPLICATE").map(String::as_str), Some("second"));
    assert_eq!(parsed.get("DOUBLE").map(String::as_str), Some("two words"));
    assert_eq!(parsed.get("SINGLE").map(String::as_str), Some("one word"));
    assert_eq!(parsed.get("EMPTY_DOUBLE").map(String::as_str), Some(""));
    assert_eq!(parsed.get("EMPTY_SINGLE").map(String::as_str), Some(""));
    assert_eq!(
        parsed.get("UNMATCHED_SINGLE").map(String::as_str),
        Some("'left")
    );
    assert_eq!(
        parsed.get("UNMATCHED_DOUBLE").map(String::as_str),
        Some("\"right")
    );
    assert_eq!(
        parsed.get("MISMATCHED_SINGLE").map(String::as_str),
        Some("'left\"")
    );
    assert_eq!(
        parsed.get("MISMATCHED_DOUBLE").map(String::as_str),
        Some("\"right'")
    );
}

#[test]
fn env_file_parser_reports_exact_line_and_reason() {
    let tmp = tempfile::tempdir().expect("tmp");
    let path = tmp.path().join("vars.env");

    fs::write(&path, "GOOD=1\n# comment\nBROKEN\n").expect("env file");
    assert_eq!(
        parse_env_file(&path)
            .expect_err("missing equals")
            .to_string(),
        format!(
            "failed to parse {}: line 3 must use KEY=VALUE syntax",
            path.display()
        )
    );

    fs::write(&path, "GOOD=1\n\n = value\n").expect("env file");
    assert_eq!(
        parse_env_file(&path).expect_err("empty key").to_string(),
        format!(
            "failed to parse {}: line 3 has an empty variable name",
            path.display()
        )
    );
}

#[test]
fn resolve_binaries_only_preserves_settings_and_missing_profile_errors() {
    let tmp = tempfile::tempdir().expect("tmp");

    let missing_settings = tmp.path().join("missing-settings.toml");
    let error = resolve_binaries_only(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(missing_settings.clone()),
        ..ResolveRequest::default()
    })
    .expect_err("missing explicit settings");
    assert_eq!(
        error.to_string(),
        format!(
            "settings file does not exist: {}",
            missing_settings.display()
        )
    );

    let malformed_settings = tmp.path().join("malformed-settings.toml");
    fs::write(&malformed_settings, "version = [\n").expect("malformed settings");
    let error = resolve_binaries_only(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(malformed_settings.clone()),
        ..ResolveRequest::default()
    })
    .expect_err("malformed explicit settings");
    assert_eq!(
        error.to_string(),
        format!(
            "failed to parse settings file {}",
            malformed_settings.display()
        )
    );

    let no_settings = tmp.path().join("no-settings");
    fs::create_dir(&no_settings).expect("no-settings dir");
    let error = resolve_binaries_only(&ResolveRequest {
        cwd: no_settings,
        profile: Some("missing".into()),
        ..ResolveRequest::default()
    })
    .expect_err("profile without settings");
    assert_eq!(
        error.to_string(),
        format!(
            "profile 'missing' was requested, but no settings file was found (expected {} in this repository tree)",
            SETTINGS_RELATIVE_PATH
        )
    );
}

#[test]
fn resolve_binaries_only_preserves_undefined_explicit_and_default_profile_errors() {
    let tmp = tempfile::tempdir().expect("tmp");
    let settings_path = tmp.path().join("settings.toml");
    let settings = Settings {
        default_profile: Some("undefined-default".into()),
        ..Settings::default()
    };
    write_settings(&settings_path, &settings).expect("settings");

    let error = resolve_binaries_only(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: Some("undefined-explicit".into()),
        settings_file: Some(settings_path.clone()),
        ..ResolveRequest::default()
    })
    .expect_err("undefined explicit profile");
    assert_eq!(
        error.to_string(),
        format!(
            "profile 'undefined-explicit' not found in settings file {}",
            settings_path.display()
        )
    );

    let error = resolve_binaries_only(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(settings_path.clone()),
        ..ResolveRequest::default()
    })
    .expect_err("undefined default profile");
    assert_eq!(
        error.to_string(),
        format!(
            "profile 'undefined-default' not found in settings file {}",
            settings_path.display()
        )
    );

    let mut settings = Settings::default();
    settings
        .profiles
        .insert("gpu-large".into(), SettingsProfile::default());
    settings
        .profiles
        .insert("cpu".into(), SettingsProfile::default());
    write_settings(&settings_path, &settings).expect("settings");
    let error = resolve_binaries_only(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: Some("gpu-larg".into()),
        settings_file: Some(settings_path.clone()),
        ..ResolveRequest::default()
    })
    .expect_err("misspelled profile");
    assert_eq!(
        error.to_string(),
        format!(
            "profile 'gpu-larg' not found in settings file {}; did you mean 'gpu-large'? (available: cpu, gpu-large)",
            settings_path.display()
        )
    );
}

#[test]
fn resolve_binaries_only_preserves_cli_profile_defaults_builtin_precedence() {
    let tmp = tempfile::tempdir().expect("tmp");
    let settings_path = tmp.path().join("settings.toml");
    let mut settings = Settings {
        default_profile: Some("unused-default".into()),
        ..Settings::default()
    };
    settings.defaults.binaries.srun = Some("/defaults/srun".into());
    settings.defaults.binaries.squeue = Some("/defaults/squeue".into());
    settings.defaults.binaries.sacct = Some("/defaults/sacct".into());
    let mut selected = SettingsProfile::default();
    selected.binaries.srun = Some("/profile/srun".into());
    selected.binaries.squeue = Some("/profile/squeue".into());
    settings.profiles.insert("selected".into(), selected);
    settings
        .profiles
        .insert("unused-default".into(), SettingsProfile::default());
    write_settings(&settings_path, &settings).expect("settings");

    let binaries = resolve_binaries_only(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: Some("selected".into()),
        settings_file: Some(settings_path),
        binary_overrides: BinaryOverrides {
            srun: Some("/cli/srun".into()),
            ..BinaryOverrides::default()
        },
        ..ResolveRequest::default()
    })
    .expect("resolve binaries");

    assert_eq!(binaries.srun.value, "/cli/srun");
    assert_eq!(binaries.srun.source, ValueSource::Cli);
    assert_eq!(binaries.squeue.value, "/profile/squeue");
    assert_eq!(binaries.squeue.source, ValueSource::Profile);
    assert_eq!(binaries.sacct.value, "/defaults/sacct");
    assert_eq!(binaries.sacct.source, ValueSource::Defaults);
    assert_eq!(binaries.sstat.value, DEFAULT_SSTAT_BIN);
    assert_eq!(binaries.sstat.source, ValueSource::Builtin);
}

#[test]
fn resolve_binaries_only_does_not_read_compose_env_or_secret_inputs() {
    let tmp = tempfile::tempdir().expect("tmp");
    let settings_path = tmp.path().join("settings.toml");
    let compose_path = tmp.path().join("compose.yaml");
    let mut settings = Settings::default();
    settings.defaults.compose_file = Some("compose.yaml".into());
    settings.defaults.env_files = vec!["missing.env".into()];
    settings.defaults.binaries.sbatch = Some("/defaults/sbatch".into());
    write_settings(&settings_path, &settings).expect("settings");
    fs::write(
        &compose_path,
        "secrets:\n  TOKEN:\n    file: missing-secret.txt\nservices:\n  app:\n    image: redis:7\n",
    )
    .expect("compose");

    let request = ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(settings_path.clone()),
        ..ResolveRequest::default()
    };
    let binaries = resolve_binaries_only(&request).expect("ignore missing env and secret files");
    assert_eq!(binaries.sbatch.value, "/defaults/sbatch");
    assert_eq!(binaries.sbatch.source, ValueSource::Defaults);

    fs::remove_file(compose_path).expect("remove compose");
    let binaries = resolve_binaries_only(&ResolveRequest {
        compose_file_override: Some(PathBuf::from("also-missing.yaml")),
        ..request
    })
    .expect("ignore missing compose file");
    assert_eq!(binaries.sbatch.value, "/defaults/sbatch");
    assert_eq!(binaries.sbatch.source, ValueSource::Defaults);
}

#[test]
fn resolve_with_explicit_settings_file_covers_defaults_and_errors() {
    let tmp = tempfile::tempdir().expect("tmp");

    let settings_dir = tmp.path().join("config");
    fs::create_dir_all(&settings_dir).expect("settings dir");
    let settings_path = settings_dir.join("settings.toml");

    let mut settings = Settings::default();
    settings.defaults.compose_file = Some("compose-default.yaml".into());
    settings.defaults.env_files = vec!["defaults.env".into()];
    settings
        .defaults
        .env
        .insert("MAP".into(), "defaults-map".into());
    settings.defaults.binaries.squeue = Some("/defaults/squeue".into());
    write_settings(&settings_path, &settings).expect("write settings");

    fs::write(
        settings_dir.join("compose-default.yaml"),
        "services:\n  app:\n    image: redis:7\n",
    )
    .expect("compose");
    fs::write(settings_dir.join(".env"), "DOTENV=compose\n").expect("dotenv");
    fs::write(settings_dir.join("defaults.env"), "FILE_ENV=defaults\n").expect("defaults env");

    let resolved = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(settings_path.clone()),
        ..ResolveRequest::default()
    })
    .expect("resolve explicit settings");
    assert_eq!(resolved.compose_file.source, ValueSource::Defaults);
    assert_eq!(resolved.binaries.squeue.source, ValueSource::Defaults);
    assert_eq!(
        resolved
            .interpolation_vars
            .get("DOTENV")
            .map(String::as_str),
        Some("compose")
    );
    assert_eq!(
        resolved.interpolation_var_sources.get("DOTENV"),
        Some(&ValueSource::Compose)
    );
    assert_eq!(
        resolved
            .interpolation_vars
            .get("FILE_ENV")
            .map(String::as_str),
        Some("defaults")
    );
    assert_eq!(
        resolved.interpolation_var_sources.get("FILE_ENV"),
        Some(&ValueSource::Defaults)
    );
    assert_eq!(
        resolved.interpolation_vars.get("MAP").map(String::as_str),
        Some("defaults-map")
    );
    assert_eq!(resolved.settings_base_dir, Some(settings_dir.clone()));

    let missing_settings = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(tmp.path().join("missing.toml")),
        ..ResolveRequest::default()
    })
    .expect_err("missing settings");
    assert!(
        missing_settings
            .to_string()
            .contains("settings file does not exist")
    );

    let missing_profile = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: Some("dev".into()),
        ..ResolveRequest::default()
    })
    .expect_err("profile without settings");
    assert!(
        missing_profile
            .to_string()
            .contains("no settings file was found")
    );

    let bad_dir = tmp.path().join("bad");
    fs::create_dir_all(&bad_dir).expect("bad dir");
    let bad_settings_path = bad_dir.join("settings.toml");
    let mut bad_settings = Settings::default();
    bad_settings.defaults.compose_file = Some("compose.yaml".into());
    bad_settings.defaults.env_files = vec!["missing.env".into()];
    write_settings(&bad_settings_path, &bad_settings).expect("bad settings");
    fs::write(
        bad_dir.join("compose.yaml"),
        "services:\n  app:\n    image: redis:7\n",
    )
    .expect("bad compose");

    let missing_env = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(bad_settings_path),
        ..ResolveRequest::default()
    })
    .expect_err("missing env file");
    assert!(
        missing_env
            .to_string()
            .contains("settings env file does not exist")
    );
}

#[test]
fn resolve_reads_relative_settings_file_against_request_cwd() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let workdir = tmp.path().join("project");
    let config_dir = workdir.join("configs");
    fs::create_dir_all(&config_dir).expect("config dir");
    fs::write(
        workdir.join("compose.yaml"),
        "services:\n  app:\n    image: redis:7\n",
    )
    .expect("compose");
    let mut settings = Settings::default();
    settings.defaults.login_host = Some("login.example.edu".into());
    write_settings(&config_dir.join("cluster.toml"), &settings).expect("write settings");

    let resolved = resolve(&ResolveRequest {
        cwd: workdir.clone(),
        settings_file: Some(PathBuf::from("configs/cluster.toml")),
        ..ResolveRequest::default()
    })
    .expect("resolve relative settings against request.cwd");
    assert_eq!(
        resolved.settings_path,
        Some(config_dir.join("cluster.toml"))
    );
    assert_eq!(resolved.login_host.as_deref(), Some("login.example.edu"));
}

#[test]
fn compose_discovery_stops_at_nearest_git_root_even_with_ancestor_home_settings() {
    let tmp = tempfile::tempdir().expect("tmp");
    let fake_home = tmp.path().join("home");
    fs::create_dir_all(fake_home.join(".hpc-compose")).expect("home settings dir");
    write_settings(
        &fake_home.join(".hpc-compose/settings.toml"),
        &Settings::default(),
    )
    .expect("write home settings");
    fs::write(
        fake_home.join("compose.yaml"),
        "services:\n  home_app:\n    image: alpine:3.20\n",
    )
    .expect("write home compose");

    let nested_repo = fake_home.join("projects/my-repo");
    let subdir = nested_repo.join("src/nested");
    fs::create_dir_all(nested_repo.join(".git")).expect("nested git dir");
    fs::create_dir_all(&subdir).expect("subdir");

    // Neither helper nor full `resolve` may escape the nested git repo into
    // `~/compose.yaml`, even though `~/.hpc-compose/settings.toml` was discovered.
    let discovered = default_discovered_compose_file(&subdir);
    assert_eq!(discovered, subdir.join("compose.yaml"));
    assert_ne!(discovered, fake_home.join("compose.yaml"));

    let resolved = resolve(&ResolveRequest {
        cwd: subdir.clone(),
        ..ResolveRequest::default()
    })
    .expect("resolve inside nested git repo");
    assert_eq!(
        resolved.settings_path,
        Some(fake_home.join(".hpc-compose/settings.toml"))
    );
    assert_eq!(resolved.compose_file.value, subdir.join("compose.yaml"));
    assert_eq!(resolved.compose_file.source, ValueSource::Builtin);

    // Once the nested repo itself contains a compose file, discovery finds it
    // within the repo boundary without escaping above `.git`.
    let repo_compose = nested_repo.join("compose.yaml");
    fs::write(
        &repo_compose,
        "services:\n  repo_app:\n    image: alpine:3.20\n",
    )
    .expect("write repo compose");
    assert_eq!(default_discovered_compose_file(&subdir), repo_compose);
    let resolved_in_repo = resolve(&ResolveRequest {
        cwd: subdir,
        ..ResolveRequest::default()
    })
    .expect("resolve finds repo compose");
    assert_eq!(resolved_in_repo.compose_file.value, repo_compose);
}

#[test]
fn context_container_runtime_and_compose_files_validation_cover_edge_branches() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let resolved = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        ..ResolveRequest::default()
    })
    .expect("default context");
    assert_eq!(
        resolved
            .binaries
            .container_runtime(crate::spec::RuntimeBackend::Pyxis),
        Some(resolved.binaries.enroot.value.as_str())
    );
    assert_eq!(
        resolved
            .binaries
            .container_runtime(crate::spec::RuntimeBackend::Apptainer),
        Some(resolved.binaries.apptainer.value.as_str())
    );
    assert_eq!(
        resolved
            .binaries
            .container_runtime(crate::spec::RuntimeBackend::Singularity),
        Some(resolved.binaries.singularity.value.as_str())
    );
    assert_eq!(
        resolved
            .binaries
            .container_runtime(crate::spec::RuntimeBackend::Host),
        None
    );

    let empty_resolved = default_resolved_compose_files();
    assert!(is_empty_resolved_compose_files(&empty_resolved));
    let mut fallback_ctx = resolved.clone();
    fallback_ctx.compose_files.value.clear();
    assert_eq!(
        fallback_ctx.effective_compose_files(),
        vec![fallback_ctx.compose_file.value.clone()]
    );

    // Top-level compose_files triggers actionable hint.
    let top_level_bad = tmp.path().join("top-level-bad.toml");
    fs::write(&top_level_bad, "compose_files = [\"a.yaml\"]\n").expect("write top-level bad");
    let err = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(top_level_bad),
        ..ResolveRequest::default()
    })
    .expect_err("top-level compose_files must fail");
    assert!(format!("{err:#}").contains("compose_files belongs under [defaults]"));

    // Profile setting both compose_file and compose_files is rejected.
    let both_bad = tmp.path().join("both-bad.toml");
    fs::write(
        &both_bad,
        "[profiles.p]\ncompose_file = \"a.yaml\"\ncompose_files = [\"b.yaml\"]\n",
    )
    .expect("write both bad");
    let err = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(both_bad),
        profile: Some("p".into()),
        ..ResolveRequest::default()
    })
    .expect_err("conflicting compose_file and compose_files must fail");
    assert!(err.to_string().contains("use only one"));

    // [defaults] compose_files resolves relative to settings base dir.
    let defaults_files = tmp.path().join("defaults-files.toml");
    fs::write(
        &defaults_files,
        "[defaults]\ncompose_files = [\"base.yaml\", \"override.yaml\"]\n",
    )
    .expect("write defaults files");
    let ctx_multi = resolve(&ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        settings_file: Some(defaults_files),
        ..ResolveRequest::default()
    })
    .expect("defaults compose_files");
    assert_eq!(ctx_multi.compose_files.source, ValueSource::Defaults);
    assert_eq!(ctx_multi.compose_files.value.len(), 2);
}

#[test]
fn settings_layer_aliases_deny_unknown_fields_and_match_cluster_report_context() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let bad_path = tmp.path().join("unknown-field.toml");
    fs::write(&bad_path, "version = 1\n[defaults]\nunknown_key = true\n")
        .expect("write unknown field");
    assert!(
        load_settings(&bad_path).is_err(),
        "SettingsLayer must keep deny_unknown_fields"
    );

    let settings_path = tmp.path().join("settings.toml");
    let mut settings = Settings::default();
    settings.defaults.login_host = Some("defaults-host.example".into());
    settings.defaults.login_user = Some("default-user".into());
    settings.defaults.ssh_opts = vec!["-J".into(), "bastion".into()];
    settings.defaults.cluster_profile = Some("profiles/default.toml".into());
    settings.defaults.binaries.sinfo = Some("/defaults/sinfo".into());

    let profile = SettingsLayer {
        login_host: Some("profile-host.example".into()),
        ssh_opts: vec!["-p".into(), "2222".into()],
        binaries: BinaryOverrides {
            srun: Some("/profile/srun".into()),
            ..BinaryOverrides::default()
        },
        ..SettingsLayer::default()
    };
    settings.profiles.insert("gpu".into(), profile);
    write_settings(&settings_path, &settings).expect("write settings");

    fs::write(
        tmp.path().join("compose.yaml"),
        "services:\n  app:\n    image: redis:7\n",
    )
    .expect("write compose");

    let request = ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        profile: Some("gpu".into()),
        settings_file: Some(settings_path),
        binary_overrides: BinaryOverrides {
            scontrol: Some("/cli/scontrol".into()),
            ..BinaryOverrides::default()
        },
        ..ResolveRequest::default()
    };
    let full = resolve(&request).expect("resolve full");
    let cluster_ctx = resolve_cluster_report_context(&request).expect("resolve cluster report");

    assert_eq!(cluster_ctx.binaries, full.binaries);
    assert_eq!(cluster_ctx.cluster_profile, full.cluster_profile);
    assert_eq!(cluster_ctx.login_host, full.login_host);
    assert_eq!(cluster_ctx.login_user, full.login_user);
    assert_eq!(cluster_ctx.ssh_opts, full.ssh_opts);
}

#[test]
fn resolve_with_compose_files_binaries_only_and_settings_selection_errors() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let sub = tmp.path().join("nested");
    fs::create_dir_all(&sub).expect("mkdir sub");

    // 1. Explicit missing settings_file returns UsageError for both `resolve` and `resolve_binaries_only`.
    let missing_req = ResolveRequest {
        cwd: sub.clone(),
        settings_file: Some(PathBuf::from("does-not-exist.toml")),
        ..ResolveRequest::default()
    };
    let err = resolve_binaries_only(&missing_req).expect_err("missing settings must fail");
    assert!(err.downcast_ref::<crate::exit::UsageError>().is_some());
    assert!(err.to_string().contains("settings file does not exist"));

    // 2. Requesting a profile when no settings file exists returns clear UsageError.
    let no_settings_profile = ResolveRequest {
        cwd: sub.clone(),
        profile: Some("gpu".into()),
        ..ResolveRequest::default()
    };
    let err = resolve(&no_settings_profile).expect_err("profile without settings must fail");
    assert!(err.downcast_ref::<crate::exit::UsageError>().is_some());
    assert!(err.to_string().contains("no settings file was found"));

    // 3. Settings with `default_profile`, unknown-profile typo suggestion, and `resolve_binaries_only`.
    let settings_path = tmp.path().join("settings.toml");
    fs::write(
        &settings_path,
        r#"
version = 1
default_profile = "gpu"
[defaults.binaries]
sbatch = "/defaults/sbatch"
[profiles.gpu]
compose_files = ["a.yaml", "b.yaml"]
[profiles.gpu.binaries]
srun = "/profile/srun"
"#,
    )
    .expect("write settings");
    let unknown_profile_err = resolve(&ResolveRequest {
        cwd: sub.clone(),
        settings_file: Some(settings_path.clone()),
        profile: Some("gup".into()),
        ..ResolveRequest::default()
    })
    .expect_err("unknown profile must fail");
    assert!(unknown_profile_err.to_string().contains("gpu"));

    let bins = resolve_binaries_only(&ResolveRequest {
        cwd: sub.clone(),
        settings_file: Some(settings_path.clone()),
        binary_overrides: BinaryOverrides {
            enroot: Some("/cli/enroot".into()),
            ..BinaryOverrides::default()
        },
        ..ResolveRequest::default()
    })
    .expect("resolve binaries only");
    assert_eq!(bins.enroot.value, "/cli/enroot");
    assert_eq!(bins.srun.value, "/profile/srun");
    assert_eq!(bins.sbatch.value, "/defaults/sbatch");

    // 4. `resolve_with_compose_files` supersedes `compose_file_override` and profile `compose_files`.
    fs::write(
        sub.join("first.yaml"),
        "services:\n  a:\n    image: alpine\n",
    )
    .expect("first");
    fs::write(sub.join("second.yaml"), "slurm:\n  nodes: 2\n").expect("second");
    let multi = resolve_with_compose_files(
        &ResolveRequest {
            cwd: sub.clone(),
            settings_file: Some(settings_path.clone()),
            compose_file_override: Some(PathBuf::from("ignored.yaml")),
            ..ResolveRequest::default()
        },
        &[PathBuf::from("first.yaml"), PathBuf::from("second.yaml")],
    )
    .expect("resolve with compose_files override");
    assert_eq!(multi.selected_profile.as_deref(), Some("gpu"));
    assert_eq!(multi.compose_files.source, ValueSource::Cli);
    assert_eq!(
        multi.compose_files.value,
        vec![sub.join("first.yaml"), sub.join("second.yaml")]
    );

    // 5. Profile `compose_files` resolves relative to settings base when CLI omits `-f`.
    let from_profile = resolve(&ResolveRequest {
        cwd: sub,
        settings_file: Some(settings_path),
        ..ResolveRequest::default()
    })
    .expect("resolve profile compose_files");
    assert_eq!(from_profile.compose_files.source, ValueSource::Profile);
    assert_eq!(
        from_profile.compose_files.value,
        vec![tmp.path().join("a.yaml"), tmp.path().join("b.yaml")]
    );
}

#[test]
fn resolve_trust_env_files_secrets_and_dotenv_error_paths() {
    struct AllowedSignersRestore(Option<std::ffi::OsString>);
    impl Drop for AllowedSignersRestore {
        fn drop(&mut self) {
            // SAFETY: caller holds `crate::test_support::env_lock()`.
            unsafe {
                match self.0.take() {
                    Some(v) => env::set_var(super::resolve::ALLOWED_SIGNERS_ENV, v),
                    None => env::remove_var(super::resolve::ALLOWED_SIGNERS_ENV),
                }
            }
        }
    }

    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();

    // 1. Trust settings resolve paths vs inline OpenSSH pubkeys/"auto", and honor ALLOWED_SIGNERS_ENV.
    let settings_path = root.join("settings.toml");
    fs::write(
        &settings_path,
        r#"
version = 1
[defaults.trust]
sign = false
signing_key = "auto"
verify_key = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest user@host"
allowed_signers = "trust/default_signers"
container_verify_key = "keys/container.pub"
verify_containers_at_launch = false

[profiles.prod.trust]
sign = true
signing_key = "keys/prod_sign"
verify_key = "sk-ssh-ed25519@openssh.com AAAAGnTest user@host"
verify_containers_at_launch = true
"#,
    )
    .expect("write trust settings");
    fs::write(
        root.join("compose.yaml"),
        concat!(
            "secrets:\n",
            "  file_tok:\n",
            "    file: secret.txt\n",
            "  env_tok:\n",
            "    env: SRC_TOKEN\n",
            "services:\n",
            "  app:\n",
            "    image: alpine:3.20\n",
        ),
    )
    .expect("write compose");
    fs::write(root.join("secret.txt"), "  top-secret-value \n").expect("write secret file");
    fs::write(root.join(".env"), "SRC_TOKEN=from-dotenv\n").expect("write .env");

    {
        let _guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = AllowedSignersRestore(env::var_os(super::resolve::ALLOWED_SIGNERS_ENV));
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            env::set_var(super::resolve::ALLOWED_SIGNERS_ENV, "env_allowed_signers");
        }
        let prod = resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            settings_file: Some(settings_path.clone()),
            profile: Some("prod".into()),
            ..ResolveRequest::default()
        })
        .expect("resolve prod trust + secrets");
        assert!(prod.trust.sign);
        assert!(prod.trust.verify_containers_at_launch);
        assert_eq!(
            prod.trust.signing_key.as_deref(),
            Some(root.join("keys/prod_sign").to_str().expect("utf8 path"))
        );
        assert_eq!(
            prod.trust.verify_key.as_deref(),
            Some("sk-ssh-ed25519@openssh.com AAAAGnTest user@host")
        );
        assert_eq!(
            prod.trust.allowed_signers,
            Some(root.join("env_allowed_signers"))
        );
        assert_eq!(
            prod.trust.container_verify_key.as_deref(),
            Some(root.join("keys/container.pub").to_str().expect("utf8 path"))
        );
        assert_eq!(
            prod.interpolation_vars.get("file_tok").map(String::as_str),
            Some("top-secret-value")
        );
        assert_eq!(
            prod.interpolation_vars.get("env_tok").map(String::as_str),
            Some("from-dotenv")
        );
        assert_eq!(
            prod.interpolation_var_sources.get("file_tok"),
            Some(&ValueSource::Secret)
        );

        // SAFETY: serialized via `env_lock()`.
        unsafe {
            env::remove_var(super::resolve::ALLOWED_SIGNERS_ENV);
        }
        let defaults_ctx = resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            settings_file: Some(settings_path),
            ..ResolveRequest::default()
        })
        .expect("resolve defaults trust");
        assert_eq!(defaults_ctx.trust.signing_key.as_deref(), Some("auto"));
        assert_eq!(
            defaults_ctx.trust.allowed_signers,
            Some(root.join("trust/default_signers"))
        );
    }

    // 2. Missing settings env_file fails clearly.
    let bad_env_settings = root.join("bad-env-settings.toml");
    fs::write(
        &bad_env_settings,
        "[defaults]\nenv_files = [\"missing.env\"]\n",
    )
    .expect("write");
    let err = resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        settings_file: Some(bad_env_settings),
        ..ResolveRequest::default()
    })
    .expect_err("missing settings env_file must fail");
    assert!(err.to_string().contains("settings env file does not exist"));

    // 3. Missing secret file and unset secret env var fail with actionable context.
    let missing_file_compose = root.join("missing-secret-file.yaml");
    fs::write(
        &missing_file_compose,
        "secrets:\n  api:\n    file: nope.secret\nservices:\n  app:\n    image: alpine\n",
    )
    .expect("write");
    let err = resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        compose_file_override: Some(missing_file_compose),
        ..ResolveRequest::default()
    })
    .expect_err("missing secret file must fail");
    assert!(err.to_string().contains("secret 'api' file"));

    let missing_env_compose = root.join("missing-secret-env.yaml");
    fs::write(
        &missing_env_compose,
        "secrets:\n  api:\n    env: DEFINITELY_UNSET_SECRET_VAR_XYZ\nservices:\n  app:\n    image: alpine\n",
    )
    .expect("write");
    let err = resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        compose_file_override: Some(missing_env_compose),
        ..ResolveRequest::default()
    })
    .expect_err("unset secret env must fail");
    assert!(err.to_string().contains("is not set"));

    // 4. `parse_env_file` errors cleanly on missing file and malformed dotenv line.
    assert!(
        parse_env_file(&root.join("no-such.env"))
            .expect_err("missing env file")
            .to_string()
            .contains("failed to read env file")
    );
    let malformed = root.join("bad.env");
    fs::write(&malformed, "NOT_A_VALID_LINE\n").expect("write bad env");
    assert!(
        parse_env_file(&malformed)
            .expect_err("malformed dotenv")
            .to_string()
            .contains("failed to parse")
    );
}
