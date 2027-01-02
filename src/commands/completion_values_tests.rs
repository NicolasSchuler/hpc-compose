
use super::*;

struct CurrentDirReset(PathBuf);

impl Drop for CurrentDirReset {
    fn drop(&mut self) {
        let _ = env::set_current_dir(&self.0);
    }
}

fn write_test_cluster_profile(root: &Path, name: &str) -> PathBuf {
    let path = root.join(hpc_compose::cluster::CLUSTER_PROFILE_RELATIVE_PATH);
    fs::create_dir_all(path.parent().expect("profile parent")).expect("create profile parent");
    fs::write(
        &path,
        format!("schema_version = 1\n[site]\nname = \"{name}\"\n"),
    )
    .expect("write cluster profile");
    path
}

#[test]
fn write_candidates_sorts_deduplicates_and_prefix_filters() {
    let candidates = BTreeSet::from(["gpu".to_string(), "gpu-long".to_string(), "cpu".to_string()]);
    let mut output = Vec::new();

    write_candidates(&mut output, &candidates, "gpu").expect("write candidates");

    assert_eq!(String::from_utf8(output).expect("utf8"), "gpu\ngpu-long\n");
}

#[test]
fn profile_completion_lists_settings_profiles_even_when_selection_is_invalid() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let settings = tmpdir.path().join("settings.toml");
    fs::write(
        &settings,
        "version = 1\n[profiles.dev]\n[profiles.gpu-long]\n",
    )
    .expect("write settings");
    let options = GlobalCommandOptions {
        settings_file: Some(settings),
        profile: Some("missing".to_string()),
        ..GlobalCommandOptions::default()
    };

    let candidates = collect_completion_values(&options, CompletionValueKind::Profile, &[], None);

    assert_eq!(
        candidates,
        BTreeSet::from(["dev".to_string(), "gpu-long".to_string()])
    );
}

#[test]
fn service_candidates_parse_unresolved_compose_yaml() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        "\
services:
  trainer:
    image: ${MISSING_IMAGE}
  worker:
    image: alpine
",
    )
    .expect("write compose");
    let options = GlobalCommandOptions::default();

    let candidates = collect_completion_values(
        &options,
        CompletionValueKind::Service,
        std::slice::from_ref(&compose),
        None,
    );

    assert_eq!(
        candidates,
        BTreeSet::from(["trainer".to_string(), "worker".to_string()])
    );
}

#[test]
fn cluster_profile_completion_preserves_context_file_cwd_precedence_and_fails_quietly() {
    let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
    let original_cwd = env::current_dir().expect("current directory");
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cwd_root = tmpdir.path().join("cwd");
    let file_root = tmpdir.path().join("file");
    let context_root = tmpdir.path().join("context");
    for root in [&cwd_root, &file_root, &context_root] {
        fs::create_dir_all(root).expect("create lookup root");
    }
    write_test_cluster_profile(&cwd_root, "cwd");
    write_test_cluster_profile(&file_root, "file");
    let context_profile_path = write_test_cluster_profile(&context_root, "context");
    let explicit_file = file_root.join("compose.yaml");
    let context_file = context_root.join("compose.yaml");
    let compose = "services:\n  app:\n    image: alpine\n";
    fs::write(&explicit_file, compose).expect("write explicit compose");
    fs::write(&context_file, compose).expect("write context compose");

    env::set_current_dir(&cwd_root).expect("set current directory");
    let _cwd_reset = CurrentDirReset(original_cwd);
    let context =
        resolve_context_quiet(&GlobalCommandOptions::default(), vec![context_file.clone()])
            .expect("resolve context");

    let from_context =
        load_cluster_profile_quiet(Some(&context), Some(&explicit_file)).expect("context profile");
    let from_file =
        load_cluster_profile_quiet(None, Some(&explicit_file)).expect("explicit file profile");
    let from_cwd = load_cluster_profile_quiet(None, None).expect("cwd profile");
    assert_eq!(from_context.site.name.as_deref(), Some("context"));
    assert_eq!(from_file.site.name.as_deref(), Some("file"));
    assert_eq!(from_cwd.site.name.as_deref(), Some("cwd"));

    fs::write(&context_profile_path, "schema_version = [\n").expect("corrupt context profile");
    assert!(
        load_cluster_profile_quiet(Some(&context), Some(&explicit_file)).is_none(),
        "an invalid context-selected profile must fail quietly without falling back"
    );
}

#[test]
fn job_id_completion_stays_scoped_to_selected_compose_metadata_root() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let project_a = tmpdir.path().join("project-a");
    let project_b = tmpdir.path().join("project-b");
    fs::create_dir_all(&project_a).expect("project a");
    fs::create_dir_all(&project_b).expect("project b");

    let compose_a = project_a.join("compose.yaml");
    let other_a = project_a.join("eval.yaml");
    let compose_b = project_b.join("compose.yaml");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let spec_body = format!(
        "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
        local_image.display(),
        tmpdir.path().join("cache").display()
    );
    for path in [&compose_a, &other_a, &compose_b] {
        fs::write(path, &spec_body).expect("write spec");
    }

    for (spec_path, submit_dir, job_id) in [
        (&compose_a, &project_a, "11111"),
        (&other_a, &project_a, "22222"),
        (&compose_b, &project_b, "33333"),
    ] {
        let plan = crate::commands::load::load_runtime_plan_from_path(spec_path).expect("plan");
        let record = hpc_compose::job::repository::build_submission_record(
            spec_path,
            submit_dir,
            &submit_dir.join(format!("{job_id}.sbatch")),
            &plan,
            job_id,
        )
        .expect("record");
        hpc_compose::job::repository::write_submission_record(&record).expect("write record");
    }

    let candidates = collect_completion_values(
        &GlobalCommandOptions::default(),
        CompletionValueKind::JobId,
        std::slice::from_ref(&compose_a),
        None,
    );
    assert_eq!(
        candidates,
        BTreeSet::from(["11111".to_string()]),
        "job-id TAB completion must stay scoped to the selected compose file's metadata root"
    );
}

#[test]
fn partition_and_resources_completion_collect_from_settings_and_cluster_profile() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let settings = tmpdir.path().join("settings.toml");
    fs::write(
        &settings,
        r#"
version = 1
[resource_profiles.small-gpu]
partition = "gpu-short"
gpus = 1
[resource_profiles.large-cpu]
partition = "cpu-batch"
"#,
    )
    .expect("write settings");
    let profile_path = tmpdir
        .path()
        .join(hpc_compose::cluster::CLUSTER_PROFILE_RELATIVE_PATH);
    fs::create_dir_all(profile_path.parent().expect("parent")).expect("mkdir");
    fs::write(
        &profile_path,
        r#"
schema_version = 1
[[partitions]]
name = "gpu-a100"
[[partitions]]
name = "gpu-short"
"#,
    )
    .expect("write cluster profile");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("write compose");

    let options = GlobalCommandOptions {
        settings_file: Some(settings),
        ..GlobalCommandOptions::default()
    };

    let partitions = collect_completion_values(
        &options,
        CompletionValueKind::Partition,
        std::slice::from_ref(&compose),
        None,
    );
    assert_eq!(
        partitions,
        BTreeSet::from([
            "cpu-batch".to_string(),
            "gpu-a100".to_string(),
            "gpu-short".to_string(),
        ])
    );

    let resources = collect_completion_values(
        &options,
        CompletionValueKind::Resources,
        std::slice::from_ref(&compose),
        None,
    );
    assert_eq!(
        resources,
        BTreeSet::from(["large-cpu".to_string(), "small-gpu".to_string()])
    );
    assert!(resource_profile_candidates(None).is_empty());
}

#[test]
fn service_completion_supports_multi_file_reset_and_steps_key() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let base = tmpdir.path().join("base.yaml");
    let overlay = tmpdir.path().join("overlay.yaml");
    fs::write(
        &base,
        "services:\n  db:\n    image: postgres\n  api:\n    image: alpine\n",
    )
    .expect("write base");
    fs::write(
        &overlay,
        "services:\n  db: !reset\n  worker:\n    image: alpine\n",
    )
    .expect("write overlay");

    let merged = collect_completion_values(
        &GlobalCommandOptions::default(),
        CompletionValueKind::Service,
        &[base, overlay],
        None,
    );
    assert_eq!(
        merged,
        BTreeSet::from(["api".to_string(), "worker".to_string()])
    );

    // `steps:` alias instead of `services:`
    let steps_file = tmpdir.path().join("steps.yaml");
    fs::write(
        &steps_file,
        "steps:\n  prep:\n    image: alpine\n  train:\n    image: alpine\n",
    )
    .expect("write steps");
    let steps_candidates = collect_completion_values(
        &GlobalCommandOptions::default(),
        CompletionValueKind::Service,
        std::slice::from_ref(&steps_file),
        None,
    );
    assert_eq!(
        steps_candidates,
        BTreeSet::from(["prep".to_string(), "train".to_string()])
    );

    // Empty / invalid YAML fails quietly
    let empty = tmpdir.path().join("empty.yaml");
    fs::write(&empty, "name: only-name\n").expect("write empty");
    assert!(
        collect_completion_values(
            &GlobalCommandOptions::default(),
            CompletionValueKind::Service,
            std::slice::from_ref(&empty),
            None,
        )
        .is_empty()
    );
    assert!(service_candidates(None, &[tmpdir.path().join("missing.yaml")]).is_empty());
}

#[test]
fn job_id_and_bundle_completion_cover_sorting_named_legacy_and_missing_manifests() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
            &compose,
            format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                local_image.display(),
                tmpdir.path().join("cache").display()
            ),
        )
        .expect("write compose");

    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let mut rec_old = hpc_compose::job::repository::build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("10001.sbatch"),
        &plan,
        "10001",
    )
    .expect("rec old");
    rec_old.submitted_at = 1_700_000_000;
    hpc_compose::job::repository::write_submission_record(&rec_old).expect("write old");

    let mut rec_new = hpc_compose::job::repository::build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("10002.sbatch"),
        &plan,
        "10002",
    )
    .expect("rec new");
    rec_new.submitted_at = 1_700_086_400;
    hpc_compose::job::repository::write_submission_record(&rec_new).expect("write new");

    // Verify scoped_submission_records sorts newest submitted_at first
    let records = scoped_submission_records(None, Some(&compose));
    assert_eq!(
        records
            .iter()
            .map(|r| r.job_id.as_str())
            .collect::<Vec<_>>(),
        vec!["10002", "10001"]
    );

    // Missing manifest -> empty bundle candidates
    assert!(
        collect_completion_values(
            &GlobalCommandOptions::default(),
            CompletionValueKind::Bundle,
            std::slice::from_ref(&compose),
            Some("10002"),
        )
        .is_empty()
    );

    // Named bundles in manifest
    let named_manifest_path = artifact_manifest_path_for_record(&rec_new);
    fs::create_dir_all(named_manifest_path.parent().expect("manifest parent")).expect("mkdir");
    fs::write(
        &named_manifest_path,
        serde_json::json!({
            "schema_version": 1,
            "job_id": "10002",
            "collect_policy": "on_success",
            "collected_at": "2026-01-01T00:00:00Z",
            "job_outcome": "completed",
            "declared_source_patterns": [],
            "matched_source_paths": [],
            "copied_relative_paths": [],
            "files": [],
            "bundles": {
                "checkpoints": {
                    "declared_source_patterns": [],
                    "matched_source_paths": [],
                    "copied_relative_paths": [],
                    "files": [],
                    "warnings": []
                },
                "metrics": {
                    "declared_source_patterns": [],
                    "matched_source_paths": [],
                    "copied_relative_paths": [],
                    "files": [],
                    "warnings": []
                }
            },
            "warnings": []
        })
        .to_string(),
    )
    .expect("write named manifest");
    let named = collect_completion_values(
        &GlobalCommandOptions::default(),
        CompletionValueKind::Bundle,
        std::slice::from_ref(&compose),
        None,
    );
    assert_eq!(
        named,
        BTreeSet::from(["checkpoints".to_string(), "metrics".to_string()])
    );

    // Legacy manifest (bundles empty, declared_source_patterns non-empty -> "default")
    let legacy_manifest_path = artifact_manifest_path_for_record(&rec_old);
    fs::create_dir_all(legacy_manifest_path.parent().expect("manifest parent")).expect("mkdir");
    fs::write(
        &legacy_manifest_path,
        serde_json::json!({
            "schema_version": 1,
            "job_id": "10001",
            "collect_policy": "on_success",
            "collected_at": "2026-01-01T00:00:00Z",
            "job_outcome": "completed",
            "declared_source_patterns": ["out/**"],
            "matched_source_paths": [],
            "copied_relative_paths": [],
            "files": [],
            "bundles": {},
            "warnings": []
        })
        .to_string(),
    )
    .expect("write legacy manifest");
    let legacy = collect_completion_values(
        &GlobalCommandOptions::default(),
        CompletionValueKind::Bundle,
        std::slice::from_ref(&compose),
        Some("10001"),
    );
    assert_eq!(legacy, BTreeSet::from(["default".to_string()]));

    // Corrupt manifest fails quietly
    fs::write(&legacy_manifest_path, "{not-json").expect("corrupt manifest");
    assert!(
        collect_completion_values(
            &GlobalCommandOptions::default(),
            CompletionValueKind::Bundle,
            std::slice::from_ref(&compose),
            Some("10001"),
        )
        .is_empty()
    );

    // write_candidates with empty prefix outputs all sorted candidates
    let mut all_out = Vec::new();
    write_candidates(
        &mut all_out,
        &BTreeSet::from(["b".to_string(), "a".to_string()]),
        "",
    )
    .expect("write all");
    assert_eq!(String::from_utf8(all_out).expect("utf8"), "a\nb\n");
    assert!(!valid_candidate(""));
    assert!(!valid_candidate("bad\nname"));
    assert!(!valid_candidate("bad\rname"));
}
