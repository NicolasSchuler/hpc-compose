use super::*;

#[test]
fn load_config_validates_quiet_hours_and_ntfy_url() {
    let tmp = tempfile::tempdir().unwrap();
    // Default / valid config passes.
    fs::write(
        tmp.path().join("config.toml"),
        r#"
[quiet_hours]
enabled = true
start = "22:00"
end = "07:00"

[notifications]
ntfy_url = "https://ntfy.example/private-topic"
"#,
    )
    .unwrap();
    let cfg = load_config(tmp.path()).unwrap();
    assert_eq!(cfg.quiet_hours.start, "22:00");
    assert_eq!(
        cfg.notifications.ntfy_url.as_deref(),
        Some("https://ntfy.example/private-topic")
    );

    // Invalid quiet_hours rejected.
    for bad in ["24:00", "23:60", "7:00", "not-a-time", "99:99"] {
        fs::write(
            tmp.path().join("config.toml"),
            format!("[quiet_hours]\nenabled = true\nstart = {bad:?}\nend = \"07:00\"\n"),
        )
        .unwrap();
        let err = load_config(tmp.path()).unwrap_err().to_string();
        assert!(err.contains("invalid config"), "{bad}: {err}");
    }

    // Invalid ntfy_url rejected.
    for bad_url in [
        "http://ntfy.example/topic",
        "https://",
        "https:///topic",
        "https://ntfy.example/my topic",
        "https://ntfy.example/topic\nX-Evil: 1",
    ] {
        fs::write(
            tmp.path().join("config.toml"),
            format!("[notifications]\nntfy_url = {bad_url:?}\n"),
        )
        .unwrap();
        assert!(load_config(tmp.path()).is_err(), "{bad_url:?}");
    }
}

#[test]
fn load_config_and_projects_reject_unknown_keys_with_typo_suggestions() {
    let tmp = tempfile::tempdir().unwrap();

    fs::write(
        tmp.path().join("config.toml"),
        "poll_intervall_seconds = 5\n",
    )
    .unwrap();
    let err = format!("{:#}", load_config(tmp.path()).unwrap_err());
    assert!(err.contains("poll_intervall_seconds"), "{err}");
    assert!(
        err.contains("did you mean 'poll_interval_seconds'"),
        "{err}"
    );

    fs::write(
        tmp.path().join("config.toml"),
        "[notification]\nmacos = true\n",
    )
    .unwrap();
    let err = format!("{:#}", load_config(tmp.path()).unwrap_err());
    assert!(err.contains("notification"), "{err}");
    assert!(err.contains("did you mean 'notifications'"), "{err}");

    fs::write(
        tmp.path().join("config.toml"),
        "[quiet_hours]\nenabeld = false\nstart = \"22:00\"\nend = \"07:00\"\n",
    )
    .unwrap();
    let err = format!("{:#}", load_config(tmp.path()).unwrap_err());
    assert!(err.contains("enabeld"), "{err}");
    assert!(err.contains("did you mean 'enabled'"), "{err}");

    fs::write(
        tmp.path().join("config.toml"),
        "[notifications]\nntfy = \"https://ntfy.example/topic\"\n",
    )
    .unwrap();
    let err = format!("{:#}", load_config(tmp.path()).unwrap_err());
    assert!(err.contains("ntfy"), "{err}");
    assert!(err.contains("did you mean 'ntfy_url'"), "{err}");

    fs::write(
        tmp.path().join("config.toml"),
        "[keepalive_policy]\nmode = \"manual\"\ncap_hours = 4\n",
    )
    .unwrap();
    assert!(load_config(tmp.path()).is_err());

    fs::write(
        tmp.path().join("projects.toml"),
        "[[projects]]\nalias = \"a\"\nproject_root = \"/tmp\"\ncompose_fil = \"compose.yaml\"\n",
    )
    .unwrap();
    let err = format!("{:#}", load_projects(tmp.path()).unwrap_err());
    assert!(err.contains("compose_fil"), "{err}");
    assert!(err.contains("did you mean 'compose_file'"), "{err}");

    fs::write(
        tmp.path().join("projects.toml"),
        "[[project]]\nalias = \"a\"\nproject_root = \"/tmp\"\n",
    )
    .unwrap();
    let err = format!("{:#}", load_projects(tmp.path()).unwrap_err());
    assert!(err.contains("project"), "{err}");
    assert!(err.contains("did you mean 'projects'"), "{err}");
}

#[test]
fn default_config_toml_parses_to_default_and_documents_all_sections() {
    let tmp = tempfile::tempdir().unwrap();
    let rendered = default_config_toml();
    for required in [
        "poll_interval_seconds",
        "glance_mode",
        "pet_enabled",
        "hpc_compose_bin",
        "ssh_bin",
        "terminal",
        "keepalive_policy",
        "quiet_hours",
        "notifications",
        "macos",
        "linux_notify",
        "ntfy_url",
        "shell_hook",
    ] {
        assert!(
            rendered.contains(required),
            "missing {required} in default config"
        );
    }
    fs::write(tmp.path().join("config.toml"), rendered).unwrap();
    let parsed = load_config(tmp.path()).unwrap();
    assert_eq!(parsed, BarConfig::default());
}

#[test]
fn derive_default_alias_sanitizes_directory_names() {
    assert_eq!(derive_default_alias(Path::new("/work/train")), "train");
    assert_eq!(
        derive_default_alias(Path::new("/work/my project!")),
        "my-project"
    );
    assert_eq!(derive_default_alias(Path::new("/work/.hidden")), "hidden");
    assert_eq!(derive_default_alias(Path::new("/work/foo..bar")), "foo-bar");
    assert_eq!(derive_default_alias(Path::new("/work/---")), "project");
    assert_eq!(derive_default_alias(Path::new("/")), "project");
}

#[test]
fn partial_quiet_hours_table_uses_default_fields() {
    let tmp = tempfile::tempdir().unwrap();
    fs::write(
        tmp.path().join("config.toml"),
        "[quiet_hours]\nenabled = false\n",
    )
    .unwrap();
    let cfg = load_config(tmp.path()).unwrap();
    assert!(!cfg.quiet_hours.enabled);
    assert_eq!(cfg.quiet_hours.start, "22:00");
    assert_eq!(cfg.quiet_hours.end, "07:00");

    fs::write(
        tmp.path().join("config.toml"),
        "[quiet_hours]\nstart = \"23:30\"\n",
    )
    .unwrap();
    let cfg2 = load_config(tmp.path()).unwrap();
    assert!(cfg2.quiet_hours.enabled);
    assert_eq!(cfg2.quiet_hours.start, "23:30");
    assert_eq!(cfg2.quiet_hours.end, "07:00");
}

#[test]
fn add_project_deduplicates_against_existing_entry_without_compose_file() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg_dir = tmp.path().join("cfg");
    let proj = tmp.path().join("my-proj");
    fs::create_dir_all(&cfg_dir).unwrap();
    fs::create_dir_all(&proj).unwrap();
    fs::write(proj.join("compose.yaml"), "services: {}\n").unwrap();
    let projects_toml = format!(
        "[[projects]]\nalias = \"existing\"\nproject_root = {:?}\n",
        proj.display().to_string()
    );
    fs::write(cfg_dir.join("projects.toml"), &projects_toml).unwrap();

    let outcome = add_project(
        &cfg_dir,
        &AddProjectOptions {
            path: proj.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        outcome,
        AddProjectOutcome::AlreadyTracked {
            existing_alias: "existing".to_string(),
            projects_path: cfg_dir.join("projects.toml"),
        }
    );
    // projects.toml was not rewritten with a duplicate entry.
    assert_eq!(
        fs::read_to_string(cfg_dir.join("projects.toml")).unwrap(),
        projects_toml
    );
}

#[test]
fn default_state_and_config_dirs_follow_env_precedence() {
    let saved: Vec<(&str, Option<String>)> = [
        "HPC_COMPOSE_BAR_STATE_DIR",
        "XDG_STATE_HOME",
        "HPC_COMPOSE_BAR_CONFIG_DIR",
        "XDG_CONFIG_HOME",
        "HOME",
    ]
    .into_iter()
    .map(|k| (k, std::env::var(k).ok()))
    .collect();

    // SAFETY: nextest runs each unit test in its own process; we restore all vars below.
    unsafe {
        std::env::set_var("HOME", "/tmp/bar-test-home");
        std::env::set_var("HPC_COMPOSE_BAR_STATE_DIR", "/tmp/explicit-state");
        std::env::set_var("HPC_COMPOSE_BAR_CONFIG_DIR", "/tmp/explicit-cfg");
    }
    assert_eq!(default_state_dir(), PathBuf::from("/tmp/explicit-state"));
    assert_eq!(default_config_dir(), PathBuf::from("/tmp/explicit-cfg"));

    unsafe {
        std::env::remove_var("HPC_COMPOSE_BAR_STATE_DIR");
        std::env::remove_var("HPC_COMPOSE_BAR_CONFIG_DIR");
        std::env::set_var("XDG_STATE_HOME", "/tmp/xdg-state");
        std::env::set_var("XDG_CONFIG_HOME", "/tmp/xdg-cfg");
    }
    assert_eq!(
        default_state_dir(),
        PathBuf::from("/tmp/xdg-state/hpc-compose-bar")
    );
    assert_eq!(
        default_config_dir(),
        PathBuf::from("/tmp/xdg-cfg/hpc-compose-bar")
    );

    unsafe {
        std::env::remove_var("XDG_STATE_HOME");
        std::env::remove_var("XDG_CONFIG_HOME");
    }
    assert_eq!(
        default_state_dir(),
        PathBuf::from("/tmp/bar-test-home/.local/state/hpc-compose-bar")
    );
    assert_eq!(
        default_config_dir(),
        PathBuf::from("/tmp/bar-test-home/.config/hpc-compose-bar")
    );

    unsafe {
        for (k, v) in saved {
            match v {
                Some(val) => std::env::set_var(k, val),
                None => std::env::remove_var(k),
            }
        }
    }
}

#[test]
fn config_validation_raw_keys_edit_distance_and_projects_dedup_edges() {
    // `is_valid_hhmm` rejects malformed strings and `validate_config` checks `quiet_hours.end`.
    assert!(!is_valid_hhmm("9:00"));
    assert!(!is_valid_hhmm("ab:cd"));
    let mut bad_end = BarConfig::default();
    bad_end.quiet_hours.end = "25:99".to_string();
    assert!(
        validate_config(&bad_end)
            .unwrap_err()
            .to_string()
            .contains("quiet_hours.end")
    );

    // `edit_distance` empty-string base cases.
    assert_eq!(edit_distance("", "abc"), 3);
    assert_eq!(edit_distance("abc", ""), 3);

    // `validate_config_raw_keys` allows `cap_hours` for non-manual/non-while_jobs_active mode.
    assert!(
        validate_config_raw_keys("[keepalive_policy]\nmode = \"until_cap\"\ncap_hours = 4\n")
            .is_ok()
    );
    // `validate_projects_raw_keys` tolerates non-table items in raw check before serde rejects.
    assert!(validate_projects_raw_keys("projects = [\"not-a-table\"]\n").is_ok());

    // `load_projects` deduplicates identical project identities and warns on duplicate aliases.
    let tmp = tempfile::tempdir().unwrap();
    let proj_a = tmp.path().join("proj-a");
    let proj_b = tmp.path().join("proj-b");
    fs::create_dir_all(&proj_a).unwrap();
    fs::create_dir_all(&proj_b).unwrap();
    fs::write(
        tmp.path().join("projects.toml"),
        format!(
            concat!(
                "[[projects]]\nalias = \"shared\"\nproject_root = {:?}\n\n",
                "[[projects]]\nalias = \"shared\"\nproject_root = {:?}\n\n",
                "[[projects]]\nalias = \"shared\"\nproject_root = {:?}\n",
            ),
            proj_a.display().to_string(),
            proj_a.display().to_string(),
            proj_b.display().to_string(),
        ),
    )
    .unwrap();
    let reg = load_projects(tmp.path()).unwrap();
    assert_eq!(reg.projects.len(), 2);
    assert_eq!(reg.duplicate_aliases().len(), 1);

    // `validate_compose_file_arg` rejects empty, control/bidi, and leading `-`.
    assert!(validate_compose_file_arg("   ").is_err());
    assert!(validate_compose_file_arg("compose\u{202E}.yaml").is_err());
    assert!(validate_compose_file_arg("-evil.yaml").is_err());

    // `format_project_entry` emits `compose_file` and `notify_email_configured = true`.
    let rendered = format_project_toml_entry(&TrackedProject {
        alias: "demo".into(),
        project_root: proj_a.clone(),
        compose_file: Some("train.yaml".into()),
        profile: Some("gpu".into()),
        remote: Some("login.example.edu".into()),
        notify_email_configured: true,
    });
    assert!(rendered.contains("compose_file = \"train.yaml\""));
    assert!(rendered.contains("notify_email_configured = true"));
}

#[test]
fn add_project_handles_absolute_compose_file_missing_existing_root_canonical_dedup_and_append() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg_dir = tmp.path().join("cfg");
    let proj = tmp.path().join("proj");
    let proj2 = tmp.path().join("proj2");
    fs::create_dir_all(&cfg_dir).unwrap();
    fs::create_dir_all(&proj).unwrap();
    fs::create_dir_all(&proj2).unwrap();
    let abs_spec = proj.join("custom.yaml");
    fs::write(&abs_spec, "services: {}\n").unwrap();
    fs::write(proj2.join("compose.yaml"), "services: {}\n").unwrap();

    // Seed projects.toml with: (1) a stale nonexistent root, (2) proj with `./custom.yaml`,
    // and NO trailing newline to test newline normalization when appending.
    fs::write(
        cfg_dir.join("projects.toml"),
        format!(
            concat!(
                "[[projects]]\nalias = \"gone\"\nproject_root = {:?}\n\n",
                "[[projects]]\nalias = \"proj\"\nproject_root = {:?}\ncompose_file = \"./custom.yaml\""
            ),
            tmp.path().join("does-not-exist").display().to_string(),
            proj.display().to_string(),
        ),
    )
    .unwrap();

    // Adding with absolute path pointing to the same canonical `custom.yaml` deduplicates.
    let dup = add_project(
        &cfg_dir,
        &AddProjectOptions {
            path: proj.clone(),
            compose_file: Some(abs_spec.display().to_string()),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(matches!(
        dup,
        AddProjectOutcome::AlreadyTracked { existing_alias, .. } if existing_alias == "proj"
    ));

    // Adding a new project appends cleanly with normalized blank line separation.
    let added = add_project(
        &cfg_dir,
        &AddProjectOptions {
            path: proj2.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(matches!(added, AddProjectOutcome::Added { .. }));
    let reg = load_projects(&cfg_dir).unwrap();
    assert_eq!(reg.projects.len(), 3);
}

#[test]
fn effective_config_output_round_trips_all_bar_config_fields_as_json() {
    let cfg = BarConfig {
        poll_interval_seconds: 60,
        glance_mode: GlanceMode::Worst,
        pet_enabled: true,
        keepalive_policy: KeepalivePolicy::CapHours { cap_hours: 8 },
        quiet_hours: QuietHoursConfig {
            enabled: false,
            start: "23:30".to_string(),
            end: "06:15".to_string(),
        },
        hpc_compose_bin: "/opt/bin/hpc-compose".to_string(),
        ssh_bin: "/usr/bin/ssh".to_string(),
        terminal: Some("ghostty".to_string()),
        notifications: NotificationSinksConfig {
            macos: true,
            terminal: true,
            linux_notify: false,
            ntfy_url: Some("https://ntfy.example/topic".to_string()),
            shell_hook: Some(vec!["/usr/local/bin/hook".to_string()]),
        },
    };
    let path = Path::new("/tmp/cfg/config.toml");
    let output = EffectiveConfigOutput::from_config(path, &cfg);
    let json = serde_json::to_string_pretty(&output).unwrap();
    let decoded: EffectiveConfigOutput = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded, output);
    assert_eq!(decoded.schema_version, CONFIG_SCHEMA_VERSION);
    assert_eq!(decoded.config_path, "/tmp/cfg/config.toml");
    assert_eq!(decoded.hpc_compose_bin, "/opt/bin/hpc-compose");
    assert_eq!(
        decoded.keepalive_policy,
        KeepalivePolicy::CapHours { cap_hours: 8 }
    );
}
