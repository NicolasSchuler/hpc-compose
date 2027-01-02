use tempfile::tempdir;

use super::*;
use crate::job::metadata_io::write_json;
use crate::job::model::SubmissionRecord;
use crate::job::record::{
    build_submission_record, jobs_dir_for, metadata_root_for, tracked_record,
    write_submission_record,
};

fn write_compose(root: &Path, cache_dir: &Path) -> PathBuf {
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: deep-clean-test\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: docker://python:3.12\n    command: ['true']\n",
            cache_dir.display()
        ),
    )
    .expect("write compose");
    compose
}

#[test]
fn cleanup_mode_label_matches_variants() {
    assert_eq!(cleanup_mode_label(CleanupMode::Age { age_days: 7 }), "age");
    assert_eq!(
        cleanup_mode_label(CleanupMode::AllExceptLatest),
        "all_except_latest"
    );
}

#[test]
fn cleanup_skips_unsafe_records_without_touching_outside_sentinels() {
    struct Case {
        name: &'static str,
        file_id: &'static str,
        record_id: &'static str,
        configure: fn(&mut SubmissionRecord, &Path) -> PathBuf,
    }

    let cases = [
        Case {
            name: "empty id",
            file_id: "empty",
            record_id: "",
            configure: |record, root| {
                record.submit_dir = root.to_path_buf();
                metadata_root_for(&record.compose_file).join("sentinel-empty")
            },
        },
        Case {
            name: "traversal id",
            file_id: "escape",
            record_id: "../outside",
            configure: |record, root| {
                record.submit_dir = root.to_path_buf();
                root.join("outside/sentinel-traversal")
            },
        },
        Case {
            name: "mismatched file id",
            file_id: "alias",
            record_id: "victim",
            configure: |record, root| {
                record.submit_dir = root.to_path_buf();
                metadata_root_for(&record.compose_file).join("victim/sentinel-mismatch")
            },
        },
        Case {
            name: "unowned managed batch log",
            file_id: "owned",
            record_id: "owned",
            configure: |record, root| {
                record.batch_log_managed = true;
                record.batch_log = root.join("sentinel-batch.log");
                record.batch_log.clone()
            },
        },
    ];

    for case in cases {
        let tmpdir = tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "").expect("compose");
        let mut record = tracked_record(&compose, case.record_id, 0, "main");
        let sentinel = (case.configure)(&mut record, tmpdir.path());
        if let Some(parent) = sentinel.parent() {
            fs::create_dir_all(parent).expect("sentinel parent");
        }
        fs::write(&sentinel, case.name).expect("sentinel");

        let jobs_dir = jobs_dir_for(&compose);
        fs::create_dir_all(&jobs_dir).expect("jobs dir");
        let record_path = jobs_dir.join(format!("{}.json", case.file_id));
        write_json(&record_path, &record).expect("unsafe record fixture");

        let report = build_cleanup_report(&compose, CleanupMode::Age { age_days: 0 }, false, false)
            .expect("cleanup planning should degrade past an unsafe record");
        run_cleanup_report(&report).expect("unsafe records must not break cleanup");
        assert!(
            sentinel.exists(),
            "{} must not remove {}",
            case.name,
            sentinel.display()
        );
        assert!(
            report.jobs.is_empty(),
            "{} should not enter a destructive cleanup plan",
            case.name
        );
        assert!(
            record_path.exists(),
            "the skipped record should remain available for diagnosis"
        );
    }
}

#[test]
fn cleanup_rejects_a_tampered_plan_before_removing_anything() {
    let tmpdir = tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "").expect("compose");
    write_submission_record(&tracked_record(&compose, "11111", 10, "main")).expect("older");
    write_submission_record(&tracked_record(&compose, "22222", 20, "main")).expect("newer");

    let outside = tmpdir.path().join("outside/sentinel");
    fs::create_dir_all(outside.parent().expect("outside parent")).expect("outside parent");
    fs::write(&outside, "keep").expect("outside sentinel");

    let mut report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false)
        .expect("cleanup report");
    let selected = report
        .jobs
        .iter_mut()
        .find(|job| job.selected)
        .expect("selected old job");
    selected.removable_paths.push(outside.clone());

    let err = run_cleanup_report(&report).expect_err("tampered cleanup plan must be rejected");
    assert!(err.to_string().contains("cleanup plan"), "got: {err}");
    assert!(outside.exists(), "outside sentinel must survive");
    assert!(
        jobs_dir_for(&compose).join("11111.json").exists(),
        "validation must happen before the first removal"
    );
}

#[test]
fn cleanup_rejects_tampered_inventory_even_when_removal_paths_match_it() {
    let tmpdir = tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "").expect("compose");
    let mut older = tracked_record(&compose, "11111", 10, "main");
    older.runtime_root = Some(tmpdir.path().join("owned-runtime"));
    write_submission_record(&older).expect("older");
    write_submission_record(&tracked_record(&compose, "22222", 20, "main")).expect("newer");

    let outside_root = tmpdir.path().join("unowned/11111");
    fs::create_dir_all(&outside_root).expect("outside root");
    let sentinel = outside_root.join("sentinel");
    fs::write(&sentinel, "keep").expect("outside sentinel");

    let mut report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false)
        .expect("cleanup report");
    let selected = report
        .jobs
        .iter_mut()
        .find(|job| job.selected)
        .expect("selected old job");
    let original_runtime_root = selected.inventory.runtime_job_root.clone();
    selected.inventory.runtime_job_root = outside_root.clone();
    selected.removable_paths = selected
        .removable_paths
        .iter()
        .map(|path| {
            if *path == original_runtime_root {
                outside_root.clone()
            } else {
                path.clone()
            }
        })
        .collect();

    let err = run_cleanup_report(&report)
        .expect_err("cleanup inventory must be checked against the persisted record");
    assert!(err.to_string().contains("cleanup plan"), "got: {err}");
    assert!(
        sentinel.exists(),
        "unowned job-shaped directory must survive"
    );
    assert!(
        jobs_dir_for(&compose).join("11111.json").exists(),
        "all selected records must be validated before any removal"
    );
}

#[cfg(unix)]
#[test]
fn cleanup_keeps_the_canonical_record_when_owned_path_removal_fails() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let mut older = tracked_record(&compose, "11111", 10, "main");
    older.cache_dir = tmpdir.path().join("cache");
    write_submission_record(&older).expect("older");
    write_submission_record(&tracked_record(&compose, "22222", 20, "main")).expect("newer");
    let runtime_cache_job = crate::tracked_paths::enroot_runtime_job_dir(&older.cache_dir, "11111");
    fs::create_dir_all(&runtime_cache_job).expect("runtime cache job");
    let report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false)
        .expect("cleanup report");
    let runtime_cache_parent = older.cache_dir.join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
    fs::set_permissions(&runtime_cache_parent, fs::Permissions::from_mode(0o500))
        .expect("make runtime cache parent read-only");

    let error = run_cleanup_report(&report).expect_err("owned path removal must fail");
    let record_survived = jobs_dir_for(&compose).join("11111.json").exists();
    fs::set_permissions(&runtime_cache_parent, fs::Permissions::from_mode(0o700))
        .expect("restore runtime cache parent");
    assert!(error.to_string().contains("remove"), "got: {error:#}");
    assert!(
        record_survived,
        "cleanup must retain the canonical record as its retry authority"
    );
}

#[test]
fn deep_report_selects_only_unreferenced_runtime_dirs() {
    let root = tempdir().expect("root");
    let cache = tempdir().expect("cache");
    let compose = write_compose(root.path(), cache.path());
    let spec = crate::spec::ComposeSpec::load(&compose).expect("load spec");
    let plan = crate::planner::build_plan(&compose, spec).expect("build plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
    let record = build_submission_record(
        &compose,
        root.path(),
        &root.path().join("submit.sbatch"),
        &runtime_plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    let referenced = tracked_paths::enroot_runtime_job_dir(cache.path(), "12345");
    let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
    fs::create_dir_all(referenced.join("cache")).expect("referenced runtime");
    fs::create_dir_all(orphan.join("cache")).expect("orphan runtime");
    fs::write(orphan.join("cache/blob"), "payload").expect("orphan payload");

    let report = build_deep_cleanup_report(
        &compose,
        cache.path(),
        CleanupMode::AllExceptLatest,
        true,
        true,
    )
    .expect("deep report");
    let deep = report.deep.expect("deep section");
    assert_eq!(deep.orphan_runtime_dirs.len(), 1);
    assert_eq!(deep.orphan_runtime_dirs[0].job_id, "99999");
    assert!(deep.orphan_runtime_dirs[0].selected);
    assert!(
        deep.orphan_runtime_dirs[0]
            .bytes_reclaimed
            .expect("orphan bytes")
            > 0
    );
}

#[test]
fn deep_report_preserves_runtime_dirs_referenced_by_other_compose_contexts() {
    let repo = tempdir().expect("repo");
    fs::create_dir(repo.path().join(".git")).expect("git marker");
    let cache = tempdir().expect("cache");
    let first = repo.path().join("first");
    let second = repo.path().join("second");
    fs::create_dir_all(&first).expect("first dir");
    fs::create_dir_all(&second).expect("second dir");
    let first_compose = write_compose(&first, cache.path());
    let second_compose = write_compose(&second, cache.path());
    let second_spec = crate::spec::ComposeSpec::load(&second_compose).expect("load spec");
    let second_plan = crate::planner::build_plan(&second_compose, second_spec).expect("build plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&second_plan);
    let record = build_submission_record(
        &second_compose,
        &second,
        &second.join("submit.sbatch"),
        &runtime_plan,
        "22222",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    let referenced_elsewhere = tracked_paths::enroot_runtime_job_dir(cache.path(), "22222");
    let corrupt_record_runtime = tracked_paths::enroot_runtime_job_dir(cache.path(), "33333");
    let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
    fs::create_dir_all(referenced_elsewhere.join("cache")).expect("referenced runtime");
    fs::create_dir_all(corrupt_record_runtime.join("cache")).expect("corrupt runtime");
    fs::create_dir_all(orphan.join("cache")).expect("orphan runtime");
    let corrupt_jobs = second.join(tracked_paths::METADATA_DIR_NAME).join("jobs");
    fs::create_dir_all(&corrupt_jobs).expect("corrupt jobs dir");
    fs::write(corrupt_jobs.join("33333.json"), "{not json").expect("corrupt record");

    let report = build_deep_cleanup_report(
        &first_compose,
        cache.path(),
        CleanupMode::AllExceptLatest,
        false,
        true,
    )
    .expect("deep report");
    let deep = report.deep.expect("deep section");
    let job_ids = deep
        .orphan_runtime_dirs
        .iter()
        .map(|entry| entry.job_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(job_ids, vec!["99999"]);
}

#[test]
fn deep_dry_run_does_not_remove_orphan_runtime_dirs() {
    let root = tempdir().expect("root");
    let cache = tempdir().expect("cache");
    let compose = write_compose(root.path(), cache.path());
    let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
    fs::create_dir_all(&orphan).expect("orphan runtime");

    let report = build_deep_cleanup_report(
        &compose,
        cache.path(),
        CleanupMode::AllExceptLatest,
        false,
        true,
    )
    .expect("deep report");
    assert!(orphan.exists());
    assert!(report.deep.expect("deep").orphan_runtime_dirs[0].selected);
}

#[test]
fn run_deep_cleanup_removes_orphan_runtime_dirs() {
    let root = tempdir().expect("root");
    let cache = tempdir().expect("cache");
    let compose = write_compose(root.path(), cache.path());
    let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
    fs::create_dir_all(&orphan).expect("orphan runtime");

    let report = build_deep_cleanup_report(
        &compose,
        cache.path(),
        CleanupMode::AllExceptLatest,
        false,
        false,
    )
    .expect("deep report");
    run_deep_cleanup_report(&report).expect("run deep cleanup");
    assert!(!orphan.exists());
}

#[test]
fn run_deep_cleanup_rejects_out_of_bounds_or_symlinked_targets() {
    let root = tempdir().expect("root");
    let cache = tempdir().expect("cache");
    let outside = tempdir().expect("outside");
    let compose = write_compose(root.path(), cache.path());
    let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
    fs::create_dir_all(&orphan).expect("orphan runtime");

    let mut tampered = build_deep_cleanup_report(
        &compose,
        cache.path(),
        CleanupMode::AllExceptLatest,
        false,
        false,
    )
    .expect("deep report");
    tampered.deep.as_mut().expect("deep").orphan_runtime_dirs[0].path =
        outside.path().to_path_buf();
    let err = run_deep_cleanup_report(&tampered).expect_err("must reject outside path");
    assert!(
        err.to_string().contains("unsafe deep cleanup plan"),
        "unexpected error: {err:#}"
    );
    assert!(outside.path().exists());

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let symlink_cache = tempdir().expect("symlink cache");
        let real_target = tempdir().expect("real target");
        fs::create_dir_all(real_target.path().join("88888")).expect("target job dir");
        symlink(
            real_target.path(),
            symlink_cache
                .path()
                .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME),
        )
        .expect("symlink runtime root");
        let mut symlink_report = build_deep_cleanup_report(
            &compose,
            symlink_cache.path(),
            CleanupMode::AllExceptLatest,
            false,
            false,
        )
        .expect("report");
        symlink_report.deep = Some(DeepCleanupDetails {
            cache_dir: symlink_cache.path().to_path_buf(),
            orphan_runtime_dirs: vec![OrphanRuntimeDirReport {
                job_id: "88888".into(),
                path: tracked_paths::enroot_runtime_job_dir(symlink_cache.path(), "88888"),
                selected: true,
                reason: "orphan".into(),
                modified_at: None,
                bytes_reclaimed: None,
            }],
        });
        let err = run_deep_cleanup_report(&symlink_report)
            .expect_err("must reject symlinked runtime root");
        assert!(
            err.to_string().contains("symlink"),
            "unexpected error: {err:#}"
        );
        assert!(real_target.path().join("88888").exists());

        // Symlink inside orphan directory must not inflate size by following targets outside.
        let payload_dir = tempdir().expect("payload");
        fs::write(payload_dir.path().join("big.bin"), vec![b'x'; 4096]).expect("big file");
        let orphan_with_link = tempdir().expect("orphan with link");
        let link = orphan_with_link.path().join("escape");
        symlink(payload_dir.path(), &link).expect("symlink");
        // Expect exactly the directory entry plus the link itself. A fixed
        // byte threshold does not hold across filesystems: an empty
        // directory is already 4096 bytes on ext4.
        let own_size = fs::symlink_metadata(orphan_with_link.path())
            .expect("directory metadata")
            .len()
            + fs::symlink_metadata(&link).expect("link metadata").len();
        assert_eq!(
            crate::job::record::size_of_path(orphan_with_link.path()).expect("size"),
            own_size,
            "size_of_path must not follow symlinks"
        );
    }
}

#[test]
fn cleanup_preserves_unclaimed_directory_named_like_archived_script_for_legacy_record() {
    let tmpdir = tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    let compose = write_compose(tmpdir.path(), &cache_dir);
    let old = tracked_record(&compose, "1001", 10, "main");
    let latest = tracked_record(&compose, "1002", 20, "main");
    write_submission_record(&old).expect("old record");
    write_submission_record(&latest).expect("latest record");

    // Legacy record has `archived_script_path: None`, while an unrelated
    // directory happens to sit at `.hpc-compose/jobs/1001.sbatch`.
    let unclaimed_dir = jobs_dir_for(&compose).join("1001.sbatch");
    fs::create_dir_all(&unclaimed_dir).expect("unclaimed dir");
    let sentinel = unclaimed_dir.join("keep.txt");
    fs::write(&sentinel, "do not delete").expect("sentinel");

    let report =
        build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false).expect("report");
    run_cleanup_report(&report).expect("run cleanup");
    assert!(
        sentinel.exists(),
        "cleanup must not delete an unclaimed directory at <id>.sbatch on legacy records"
    );
    assert!(
        !jobs_dir_for(&compose).join("1001.json").exists(),
        "old record json should be removed"
    );
}

#[test]
fn validate_cleanup_job_rejects_every_tampered_inventory_field() {
    let tmpdir = tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    let compose = write_compose(tmpdir.path(), &cache_dir);
    let mut old = tracked_record(&compose, "1001", 10, "main");
    old.batch_log_managed = true;
    old.batch_log = tmpdir.path().join(".hpc-compose/logs/hpc-compose-1001.out");
    old.archived_script_path = Some(jobs_dir_for(&compose).join("1001.sbatch"));
    let latest = tracked_record(&compose, "1002", 20, "main");
    write_submission_record(&old).expect("old record");
    write_submission_record(&latest).expect("latest record");

    let base = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, true, false)
        .expect("base report");
    let base_job = base
        .jobs
        .iter()
        .find(|job| job.selected)
        .expect("selected job")
        .clone();

    // 1. Invalid job_id component.
    let mut bad_id = base_job.clone();
    bad_id.inventory.job_id = "../escape".into();
    assert!(validate_cleanup_job(&base, &bad_id).is_err());

    // 2. Mismatched compose_file.
    let mut bad_compose = base_job.clone();
    bad_compose.inventory.compose_file = tmpdir.path().join("other.yaml");
    assert!(
        validate_cleanup_job(&base, &bad_compose)
            .unwrap_err()
            .to_string()
            .contains("does not match report compose file")
    );

    // 3. Mismatched metadata_root.
    let mut bad_meta = base_job.clone();
    bad_meta.inventory.compose_metadata_root = tmpdir.path().join("other-meta");
    assert!(
        validate_cleanup_job(&base, &bad_meta)
            .unwrap_err()
            .to_string()
            .contains("metadata root")
    );

    // 4. Mismatched record_path.
    let mut bad_record = base_job.clone();
    bad_record.inventory.record_path = jobs_dir_for(&compose).join("9999.json");
    assert!(
        validate_cleanup_job(&base, &bad_record)
            .unwrap_err()
            .to_string()
            .contains("record path")
    );

    // 5. Mismatched archived_script_path.
    let mut bad_archive = base_job.clone();
    bad_archive.inventory.archived_script_path = Some(jobs_dir_for(&compose).join("other.sbatch"));
    assert!(
        validate_cleanup_job(&base, &bad_archive)
            .unwrap_err()
            .to_string()
            .contains("archived script path")
    );

    // 6. runtime_job_root has no parent ("/").
    let mut bad_rt_parent = base_job.clone();
    bad_rt_parent.inventory.runtime_job_root = PathBuf::from("/");
    assert!(
        validate_cleanup_job(&base, &bad_rt_parent)
            .unwrap_err()
            .to_string()
            .contains("has no parent")
    );

    // 7. Mismatched legacy_runtime_job_root.
    let mut bad_legacy = base_job.clone();
    bad_legacy.inventory.legacy_runtime_job_root = tmpdir.path().join("wrong-legacy");
    assert!(
        validate_cleanup_job(&base, &bad_legacy)
            .unwrap_err()
            .to_string()
            .contains("legacy runtime root")
    );

    // 8. runtime_cache_dir has no parent ("/").
    let mut bad_cache_root = base_job.clone();
    bad_cache_root.inventory.runtime_cache_dir = PathBuf::from("/");
    assert!(
        validate_cleanup_job(&base, &bad_cache_root)
            .unwrap_err()
            .to_string()
            .contains("runtime cache directory")
    );

    // 9. runtime_cache_dir not under managed enroot runtime directory.
    let mut bad_cache_parent = base_job.clone();
    bad_cache_parent.inventory.runtime_cache_dir = tmpdir.path().join("other/1001");
    assert!(
        validate_cleanup_job(&base, &bad_cache_parent)
            .unwrap_err()
            .to_string()
            .contains("is not under a managed")
    );

    // 10. runtime_cache_dir under managed dir but wrong child name.
    let mut bad_cache_child = base_job.clone();
    bad_cache_child.inventory.runtime_cache_dir = cache_dir
        .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME)
        .join("wrong-child");
    assert!(validate_cleanup_job(&base, &bad_cache_child).is_err());

    // 11. Managed batch_log mismatch.
    let mut bad_log = base_job.clone();
    bad_log.inventory.batch_log = tmpdir.path().join("unowned.log");
    assert!(
        validate_cleanup_job(&base, &bad_log)
            .unwrap_err()
            .to_string()
            .contains("managed batch log")
    );
}

#[test]
fn deep_cleanup_age_filter_pruned_dirs_non_file_records_and_target_validation() {
    let tmpdir = tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    let compose = write_compose(tmpdir.path(), &cache_dir);
    write_submission_record(&tracked_record(&compose, "1001", 10, "main")).expect("old");
    write_submission_record(&tracked_record(&compose, "1002", 20, "main")).expect("latest");

    // Create extra non-json file in jobs dir, a regular file and a pruned dir in project root,
    // and a non-dir entry + fresh orphan dir in runtime root.
    fs::write(jobs_dir_for(&compose).join("notes.txt"), "ignore").expect("non-json");
    fs::create_dir_all(tmpdir.path().join("target/nested")).expect("pruned dir");
    fs::create_dir_all(tmpdir.path().join("subproject")).expect("subdir");
    let runtime_root = cache_dir.join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
    fs::create_dir_all(runtime_root.join("orphan-fresh")).expect("fresh orphan");
    fs::write(runtime_root.join("orphan-fresh/data.bin"), vec![0_u8; 64]).expect("data");
    fs::write(runtime_root.join("stray-file.txt"), "skip").expect("stray file");

    // Age cutoff = 7 days -> fresh orphan is kept (selected = false) and total_bytes_reclaimed computed.
    let age_report = build_deep_cleanup_report(
        &compose,
        &cache_dir,
        CleanupMode::Age { age_days: 7 },
        true,
        true,
    )
    .expect("age deep report");
    let deep = age_report.deep.as_ref().expect("deep details");
    let fresh = deep
        .orphan_runtime_dirs
        .iter()
        .find(|e| e.job_id == "orphan-fresh")
        .expect("fresh orphan entry");
    assert!(!fresh.selected);
    assert!(fresh.reason.contains("newer than age cutoff"));
    assert_eq!(fresh.bytes_reclaimed, None);
    // Running deep cleanup with no selected orphans hits selected.is_empty() cleanly.
    run_deep_cleanup_report(&age_report).expect("run with no selected orphans");

    // Missing runtime root + mismatched orphan path in validate_deep_cleanup_targets.
    let missing_cache = tmpdir.path().join("no-such-cache");
    let bad_deep = DeepCleanupDetails {
        cache_dir: missing_cache.clone(),
        orphan_runtime_dirs: vec![OrphanRuntimeDirReport {
            job_id: "9999".into(),
            path: tmpdir.path().join("escaped/9999"),
            selected: true,
            reason: "tampered".into(),
            modified_at: None,
            bytes_reclaimed: None,
        }],
    };
    assert!(
        validate_deep_cleanup_targets(&bad_deep)
            .unwrap_err()
            .to_string()
            .contains("unsafe deep cleanup plan for orphan")
    );

    // collect_job_record_stems on non-existent root returns Ok(()).
    let mut protected = BTreeSet::new();
    collect_job_record_stems(&tmpdir.path().join("does-not-exist"), &mut protected)
        .expect("missing root ok");

    // Replace record_path with a symlink before run_cleanup_report -> rejected as non-regular file.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        write_submission_record(&tracked_record(&compose, "1001", 10, "main"))
            .expect("rewrite old record for symlink test");
        write_submission_record(&tracked_record(&compose, "1002", 20, "main"))
            .expect("rewrite latest record for symlink test");
        let report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false)
            .expect("report");
        let rec_path = jobs_dir_for(&compose).join("1001.json");
        let moved = tmpdir.path().join("moved.json");
        fs::rename(&rec_path, &moved).expect("move record");
        symlink(&moved, &rec_path).expect("symlink record");
        let err = run_cleanup_report(&report).expect_err("symlinked record must be rejected");
        assert!(
            err.to_string().contains("not a regular file"),
            "unexpected error: {err:#}"
        );
    }
}

#[test]
fn cleanup_age_mode_disk_usage_empty_selection_and_managed_artifact_deletion() {
    let tmpdir = tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    let compose = write_compose(tmpdir.path(), &cache_dir);

    // 1. Running cleanup when nothing is selected succeeds even before .hpc-compose/ exists.
    let empty_report = build_deep_cleanup_report(
        &compose,
        &cache_dir,
        CleanupMode::Age { age_days: 7 },
        true,
        false,
    )
    .expect("empty deep report");
    assert!(empty_report.jobs.is_empty());
    assert_eq!(empty_report.total_bytes_reclaimed, Some(0));
    assert!(
        empty_report
            .deep
            .as_ref()
            .expect("deep")
            .orphan_runtime_dirs
            .is_empty()
    );
    run_deep_cleanup_report(&empty_report).expect("run empty report");

    // collect_job_ids_from_jobs_dir on missing dir is a no-op.
    let mut protected = BTreeSet::new();
    collect_job_ids_from_jobs_dir(&tmpdir.path().join("no-such-jobs"), &mut protected)
        .expect("missing jobs dir ok");
    assert!(protected.is_empty());

    // 2. Age cutoff selects old job with disk usage, deletes archived .sbatch + managed batch log,
    //    keeps fresh job, and updates latest_job_id_after.
    let now = unix_timestamp_now();
    let mut old = tracked_record(
        &compose,
        "2001",
        now.saturating_sub(10 * SECONDS_PER_DAY),
        "main",
    );
    old.cache_dir = cache_dir.clone();
    old.batch_log_managed = true;
    old.batch_log = tmpdir.path().join(".hpc-compose/logs/hpc-compose-2001.out");
    let old_archive = jobs_dir_for(&compose).join("2001.sbatch");
    old.archived_script_path = Some(old_archive.clone());
    let fresh = tracked_record(&compose, "2002", now, "main");
    crate::job::record::write_submission_record_with_script_bytes(&old, Some(b"#!/bin/bash\n"))
        .expect("write old with script");
    write_submission_record(&fresh).expect("write fresh");
    fs::create_dir_all(old.batch_log.parent().expect("log dir")).expect("mkdir log dir");
    fs::write(&old.batch_log, "old batch output\n").expect("write old batch log");

    let report = build_cleanup_report(&compose, CleanupMode::Age { age_days: 7 }, true, false)
        .expect("age cleanup report");
    assert_eq!(report.removed_job_ids, vec!["2001"]);
    assert_eq!(report.kept_job_ids, vec!["2002"]);
    assert_eq!(report.latest_job_id_before.as_deref(), Some("2002"));
    assert_eq!(report.latest_job_id_after.as_deref(), Some("2002"));
    assert!(report.total_bytes_reclaimed.expect("bytes") > 0);

    // Mismatched removable_paths on selected job is rejected by validate_cleanup_job.
    let mut bad_paths_job = report
        .jobs
        .iter()
        .find(|j| j.selected)
        .expect("selected")
        .clone();
    bad_paths_job.removable_paths.clear();
    assert!(
        validate_cleanup_job(&report, &bad_paths_job)
            .expect_err("empty removable_paths must fail")
            .to_string()
            .contains("removable paths differ")
    );

    run_cleanup_report(&report).expect("run age cleanup");
    assert!(!jobs_dir_for(&compose).join("2001.json").exists());
    assert!(!old_archive.exists());
    assert!(!old.batch_log.exists());
    assert!(jobs_dir_for(&compose).join("2002.json").exists());
}
