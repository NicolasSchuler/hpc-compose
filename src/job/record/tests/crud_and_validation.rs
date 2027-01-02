use super::*;

#[test]
fn removable_paths_deduplicates_identical_paths() {
    let record = PathBuf::from("/tmp/job/42.json");
    let runtime = PathBuf::from("/tmp/job/42");
    let legacy = PathBuf::from("/tmp/job/42");
    let cache = PathBuf::from("/tmp/job/42");
    let paths = removable_paths_from_paths(&record, None, &runtime, &legacy, &cache, Some(&cache));
    assert_eq!(paths.len(), 2);
}

#[test]
fn removable_paths_keeps_distinct_paths() {
    let record = PathBuf::from("/tmp/a/42.json");
    let runtime = PathBuf::from("/tmp/b/42");
    let legacy = PathBuf::from("/tmp/c/42");
    let cache = PathBuf::from("/tmp/d/42");
    let batch = PathBuf::from("/tmp/f/42.out");
    let paths = removable_paths_from_paths(&record, None, &runtime, &legacy, &cache, Some(&batch));
    assert_eq!(paths.len(), 5);
}

#[test]
fn removable_paths_skips_empty_runtime_cache_dir() {
    let record = PathBuf::from("/tmp/a/42.json");
    let runtime = PathBuf::from("/tmp/b/42");
    let legacy = PathBuf::from("/tmp/c/42");
    let cache = PathBuf::new();
    let paths = removable_paths_from_paths(&record, None, &runtime, &legacy, &cache, None);
    assert_eq!(paths.len(), 3);
}

#[test]
fn size_of_path_returns_zero_for_missing() {
    let missing = PathBuf::from("/definitely/does/not/exist/xyz");
    assert_eq!(size_of_path(&missing).expect("size"), 0);
}

#[test]
fn size_of_path_measures_file_and_directory() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let file = tmpdir.path().join("data.bin");
    fs::write(&file, [0u8; 100]).expect("write");
    assert!(size_of_path(&file).expect("file size") >= 100);

    let sub = tmpdir.path().join("sub");
    fs::create_dir_all(&sub).expect("dir");
    fs::write(sub.join("inner.txt"), "hi").expect("inner");
    let dir_size = size_of_path(tmpdir.path()).expect("dir size");
    assert!(dir_size > 0);
}

#[test]
fn remove_path_if_present_is_ok_for_missing() {
    let missing = PathBuf::from("/definitely/does/not/exist/xyz");
    remove_path_if_present(&missing).expect("no error for missing");
}

#[test]
fn remove_path_if_present_removes_file_and_dir() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let file = tmpdir.path().join("f.txt");
    fs::write(&file, "x").expect("write");
    remove_path_if_present(&file).expect("remove file");
    assert!(!file.exists());

    let dir = tmpdir.path().join("d");
    fs::create_dir_all(&dir).expect("dir");
    fs::write(dir.join("inner.txt"), "x").expect("write");
    remove_path_if_present(&dir).expect("remove dir");
    assert!(!dir.exists());
}

#[test]
fn load_submission_record_optional_missing_is_none() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let spec = tmpdir.path().join("compose.yaml");
    // No job records written at all: absent, so a silent None.
    assert!(load_submission_record_optional(&spec, Some("42")).is_none());
}

#[test]
fn load_submission_record_optional_corrupt_is_none() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let spec = tmpdir.path().join("compose.yaml");
    let jobs_dir = jobs_dir_for(&spec);
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::write(jobs_dir.join("42.json"), b"{ truncated").expect("write corrupt record");
    // Present-but-broken: degrades to None (warns) rather than vanishing silently
    // or hard-failing.
    assert!(load_submission_record_optional(&spec, Some("42")).is_none());
}

#[test]
fn scoped_selection_recovers_from_stale_pointers_and_keeps_the_overlay_stack() {
    let tmp = tempfile::tempdir().expect("project");
    let compose = tmp.path().join("primary.yaml");
    let other = tmp.path().join("other.yaml");
    let older = tracked_record(&compose, "201", 1, "main");
    let mut newer = tracked_record(&compose, "202", 2, "main");
    newer.overlay_files = vec![
        tmp.path().join("resources.yaml"),
        tmp.path().join("local.yaml"),
    ];
    let sibling = tracked_record(&other, "203", 3, "main");
    let run = tracked_record(&compose, "204", 4, "run");
    for record in [&older, &newer, &sibling, &run] {
        write_submission_record(record).expect("record");
    }
    let pointer = latest_record_path_for(&compose);
    for stale in [&sibling, &older, &run] {
        write_json(&pointer, stale).expect("replace pointer");
        let selected = load_submission_record(&compose, None).expect("main job");
        assert_eq!(selected.job_id, newer.job_id);
        assert_eq!(selected.compose_files(), newer.compose_files());
        assert_eq!(
            load_submission_record_optional(&compose, None)
                .unwrap()
                .job_id,
            newer.job_id
        );
        assert_eq!(
            load_latest_submission_record(&compose, None)
                .unwrap()
                .job_id,
            run.job_id
        );
        assert_eq!(
            read_json::<SubmissionRecord>(&pointer).unwrap().job_id,
            stale.job_id
        );
    }
    fs::write(&pointer, "{").expect("corrupt pointer");
    assert_eq!(
        load_submission_record(&compose, None).unwrap().job_id,
        newer.job_id
    );
    fs::remove_file(&pointer).expect("missing pointer");
    assert_eq!(
        load_submission_record(&compose, None).unwrap().job_id,
        newer.job_id
    );

    remove_submission_record(&newer).expect("remove latest");
    assert_eq!(
        read_json::<SubmissionRecord>(&pointer).unwrap().job_id,
        sibling.job_id
    );
    assert_eq!(
        load_submission_record(&compose, None).unwrap().job_id,
        older.job_id
    );
    remove_submission_record(&older).expect("remove previous");
    write_json(&pointer, &newer).expect("dangling pointer");
    assert!(load_submission_record(&compose, None).is_err());
    assert!(load_submission_record_optional(&compose, None).is_none());
    assert_eq!(
        load_submission_record(&compose, Some("204"))
            .unwrap()
            .job_id,
        run.job_id
    );
}

#[test]
fn scoped_selection_project_protection_includes_siblings_and_fails_on_incomplete_records() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    fs::create_dir(root.join(".git")).expect("git root");
    let spec = root.join("first/compose.yaml");
    let sibling = root.join("first/sibling.yaml");
    let remote = root.join("second/compose.yaml");
    for path in [&spec, &remote] {
        fs::create_dir_all(path.parent().unwrap()).expect("spec dir");
    }
    for record in [
        tracked_record(&spec, "501", 10, "main"),
        tracked_record(&sibling, "502", 11, "run"),
        tracked_record(&remote, "503", 12, "notebook"),
    ] {
        write_submission_record(&record).expect("write record");
    }
    let ids = scan_project_records(&spec)
        .unwrap()
        .into_iter()
        .map(|record| record.job_id)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        ids,
        BTreeSet::from(["501".into(), "502".into(), "503".into()])
    );
    assert!(
        find_submission_record_by_id(&spec, root, "504")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        find_submission_record_by_id(&spec, root, "503")
            .unwrap()
            .unwrap()
            .kind,
        SubmissionKind::Notebook
    );
    write_json(
        &jobs_dir_for(&remote).join("504.json"),
        &tracked_record(&remote, "505", 13, "main"),
    )
    .expect("record with mismatched id");
    assert!(scan_project_records(&spec).is_err());
    assert!(find_submission_record_by_id(&spec, root, "504").is_err());
    assert_eq!(scan_job_inventory(root, false).unwrap().jobs.len(), 3);
}

#[test]
fn scan_inventory_recursive_skips_git_and_target() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git/objects")).expect("git");
    fs::create_dir_all(tmpdir.path().join("target/debug")).expect("target");
    fs::create_dir_all(
        tmpdir
            .path()
            .join(format!("{}/jobs", tracked_paths::METADATA_DIR_NAME)),
    )
    .expect("meta");
    let mut roots = Vec::new();
    visit_metadata_roots(tmpdir.path(), ScanMode::Inventory, &mut |root| {
        roots.push(root.to_path_buf());
        Ok(())
    })
    .expect("scan");
    assert_eq!(
        roots,
        [tmpdir.path().join(tracked_paths::METADATA_DIR_NAME)]
    );
}

fn record_json(job_id: &str, schema_version: u32) -> serde_json::Value {
    serde_json::json!({
        "schema_version": schema_version,
        "backend": "slurm",
        "kind": "main",
        "job_id": job_id,
        "submitted_at": 0,
        "compose_file": "/tmp/p/compose.yaml",
        "submit_dir": "/tmp/p",
        "script_path": "/tmp/p/run.sbatch",
        "cache_dir": "/tmp/cache",
        "batch_log": "/tmp/p/logs/x.out",
        "service_logs": {}
    })
}

#[test]
fn validate_submission_record_rejects_empty_job_id() {
    let record: SubmissionRecord =
        serde_json::from_value(record_json("   ", SUBMISSION_SCHEMA_VERSION))
            .expect("deserialize record");
    let err = validate_submission_record(record, Path::new("/tmp/p/x.json")).unwrap_err();
    assert!(
        err.to_string().contains("has an empty job id"),
        "got: {err}"
    );
}

#[test]
fn validate_submission_record_rejects_non_component_job_ids() {
    for job_id in ["../outside", "nested/job", ".", ".."] {
        let record: SubmissionRecord =
            serde_json::from_value(record_json(job_id, SUBMISSION_SCHEMA_VERSION))
                .expect("deserialize record");
        let err = validate_submission_record(record, Path::new("/tmp/p/x.json"))
            .expect_err("unsafe job id must be rejected");
        assert!(
            err.to_string().contains("safe path component"),
            "job id {job_id:?}: {err}"
        );
    }
}

#[test]
fn validate_submission_record_rejects_future_schema_version() {
    let record: SubmissionRecord =
        serde_json::from_value(record_json("12345", SUBMISSION_SCHEMA_VERSION + 1))
            .expect("deserialize record");
    let err = validate_submission_record(record, Path::new("/tmp/p/x.json")).unwrap_err();
    assert!(
        err.to_string().contains("uses schema version"),
        "got: {err}"
    );
    assert!(
        err.to_string().contains("please upgrade hpc-compose"),
        "got: {err}"
    );
}

#[test]
fn validate_submission_record_accepts_current_schema_and_nonempty_job_id() {
    let record: SubmissionRecord =
        serde_json::from_value(record_json("12345", SUBMISSION_SCHEMA_VERSION))
            .expect("deserialize record");
    let ok = validate_submission_record(record, Path::new("/tmp/p/x.json"))
        .expect("valid record accepted");
    assert_eq!(ok.job_id, "12345");
}

#[test]
fn scheduler_job_id_reuse_never_replaces_a_different_canonical_record() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let original = tracked_record(&compose, "11111", 10, "main");
    write_submission_record(&original).expect("original record");

    let record_path = jobs_dir_for(&compose).join("11111.json");
    let record_before = fs::read(&record_path).expect("record before");

    let mut reused = original.clone();
    reused.submitted_at = 20;
    reused.config_snapshot_yaml = Some("services:\n  changed: {}\n".to_string());
    let error = write_submission_record(&reused)
        .expect_err("a reused scheduler id must not overwrite its canonical record");
    assert!(
        error.to_string().contains("already tracked"),
        "unexpected error: {error:#}"
    );
    assert_eq!(fs::read(&record_path).expect("record after"), record_before);

    let canonical = load_submission_record(&compose, Some("11111")).expect("canonical record");
    assert_eq!(canonical.submitted_at, 10);
}

#[test]
fn latest_pointer_repair_and_direct_removal_share_the_stable_lock() {
    use std::sync::mpsc;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    write_submission_record(&tracked_record(&compose, "11111", 10, "main")).expect("older");
    let newer = tracked_record(&compose, "22222", 20, "main");
    write_submission_record(&newer).expect("newer");
    let latest_path = latest_record_path_for(&compose);
    let latest_lock_path = latest_pointer_lock_path(&latest_path);

    let repair_guard = crate::secure_io::acquire_flock_strict(
        &latest_lock_path,
        crate::secure_io::LockKind::Exclusive,
        Duration::from_secs(1),
    )
    .expect("hold repair lock");
    let (repair_tx, repair_rx) = mpsc::channel();
    let repair_compose = compose.clone();
    let repair = std::thread::spawn(move || {
        repair_tx
            .send(repair_latest_records(&repair_compose))
            .expect("repair result");
    });
    assert!(
        repair_rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "latest-pointer repair must wait for the stable lock"
    );
    drop(repair_guard);
    repair_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("repair completed")
        .expect("repair result");
    repair.join().expect("repair thread");

    let removal_guard = crate::secure_io::acquire_flock_strict(
        &latest_lock_path,
        crate::secure_io::LockKind::Exclusive,
        Duration::from_secs(1),
    )
    .expect("hold removal lock");
    let (remove_tx, remove_rx) = mpsc::channel();
    let remove = std::thread::spawn(move || {
        remove_tx
            .send(remove_submission_record(&newer))
            .expect("remove result");
    });
    assert!(
        remove_rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "direct removal must wait for the stable latest-pointer lock"
    );
    assert!(
        jobs_dir_for(&compose).join("22222.json").exists(),
        "the canonical record must remain until pointer repair can commit"
    );
    drop(removal_guard);
    remove_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("remove completed")
        .expect("remove result");
    remove.join().expect("remove thread");
    let latest = load_submission_record(&compose, None).expect("repaired latest");
    assert_eq!(latest.job_id, "11111");
}

#[test]
fn write_and_direct_remove_reject_unsafe_job_identity() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    let mut record = tracked_record(&compose, "../outside", 10, "main");
    record.submit_dir = tmpdir.path().to_path_buf();

    let err = write_submission_record(&record).expect_err("unsafe id must not be written");
    assert!(
        err.to_string().contains("safe path component"),
        "got: {err}"
    );
    assert!(
        !metadata_root_for(&compose).join("outside.json").exists(),
        "an unsafe id must not escape the jobs directory"
    );

    let sentinel = tmpdir.path().join("outside/sentinel");
    fs::create_dir_all(sentinel.parent().expect("sentinel parent")).expect("sentinel parent");
    fs::write(&sentinel, "keep").expect("sentinel");
    let err = remove_submission_record(&record)
        .expect_err("unsafe id must be rejected at the destructive boundary");
    assert!(
        err.to_string().contains("safe path component"),
        "got: {err}"
    );
    assert!(sentinel.exists(), "outside sentinel must survive");
}

#[test]
fn direct_remove_rejects_a_stale_or_fabricated_record_before_deleting_anything() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let canonical = tracked_record(&compose, "11111", 10, "main");
    write_submission_record(&canonical).expect("record");

    let runtime_root = runtime_job_root_for_record(&canonical);
    fs::create_dir_all(&runtime_root).expect("runtime root");
    let runtime_sentinel = runtime_root.join("keep");
    fs::write(&runtime_sentinel, "keep").expect("runtime sentinel");
    let record_path = jobs_dir_for(&compose).join("11111.json");

    let mut stale = canonical.clone();
    stale.submitted_at += 1;
    let error = remove_submission_record(&stale)
        .expect_err("a stale caller snapshot must not authorize deletion");
    assert!(error.to_string().contains("canonical"), "got: {error:#}");
    assert!(record_path.exists());
    assert!(runtime_sentinel.exists());

    let mut fabricated = canonical.clone();
    fabricated.cache_dir = tmpdir.path().join("fabricated-cache");
    let fabricated_runtime =
        crate::tracked_paths::enroot_runtime_job_dir(&fabricated.cache_dir, "11111");
    fs::create_dir_all(&fabricated_runtime).expect("fabricated runtime");
    let fabricated_sentinel = fabricated_runtime.join("keep");
    fs::write(&fabricated_sentinel, "keep").expect("fabricated sentinel");
    let error = remove_submission_record(&fabricated)
        .expect_err("a fabricated caller snapshot must not authorize deletion");
    assert!(error.to_string().contains("canonical"), "got: {error:#}");
    assert!(record_path.exists());
    assert!(runtime_sentinel.exists());
    assert!(fabricated_sentinel.exists());
}

#[cfg(unix)]
#[test]
fn direct_remove_commits_the_record_only_after_owned_paths_are_removed() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let mut record = tracked_record(&compose, "11111", 10, "main");
    record.cache_dir = tmpdir.path().join("cache");
    write_submission_record(&record).expect("record");
    let record_path = jobs_dir_for(&compose).join("11111.json");
    let runtime_cache_job =
        crate::tracked_paths::enroot_runtime_job_dir(&record.cache_dir, "11111");
    fs::create_dir_all(&runtime_cache_job).expect("runtime cache job");
    let runtime_cache_parent = record
        .cache_dir
        .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
    fs::set_permissions(&runtime_cache_parent, fs::Permissions::from_mode(0o500))
        .expect("make runtime cache parent read-only");

    let error = remove_submission_record(&record).expect_err("owned path removal must fail");
    let record_survived = record_path.exists();
    let latest_survived = latest_record_path_for(&compose).exists();
    fs::set_permissions(&runtime_cache_parent, fs::Permissions::from_mode(0o700))
        .expect("restore runtime cache parent");
    assert!(error.to_string().contains("remove"), "got: {error:#}");
    assert!(record_survived, "canonical record must remain retryable");
    assert!(latest_survived, "latest pointer must remain retryable");
}

#[cfg(unix)]
#[test]
fn direct_remove_rejects_a_symlinked_cache_runtime_parent() {
    use std::os::unix::fs::symlink;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let mut record = tracked_record(&compose, "11111", 10, "main");
    record.cache_dir = tmpdir.path().join("cache");
    write_submission_record(&record).expect("record");

    fs::create_dir(&record.cache_dir).expect("cache root");
    let outside_runtime = tmpdir.path().join("outside-runtime");
    let outside_job = outside_runtime.join("11111");
    fs::create_dir_all(&outside_job).expect("outside job");
    let sentinel = outside_job.join("keep");
    fs::write(&sentinel, "keep").expect("outside sentinel");
    symlink(
        &outside_runtime,
        record
            .cache_dir
            .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME),
    )
    .expect("runtime parent symlink");

    let error = remove_submission_record(&record)
        .expect_err("a managed runtime-parent symlink must fail closed");
    assert!(error.to_string().contains("runtime"), "got: {error:#}");
    assert!(
        sentinel.exists(),
        "removal must not follow the parent symlink"
    );
    assert!(jobs_dir_for(&compose).join("11111.json").exists());
}

#[cfg(unix)]
#[test]
fn managed_metadata_and_jobs_directory_symlinks_fail_closed() {
    use std::os::unix::fs::symlink;

    let metadata_case = tempfile::tempdir().expect("metadata case");
    let compose = metadata_case.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let outside_metadata = metadata_case.path().join("outside-metadata");
    fs::create_dir(&outside_metadata).expect("outside metadata");
    symlink(&outside_metadata, metadata_root_for(&compose)).expect("metadata symlink");
    let error = write_submission_record(&tracked_record(&compose, "11111", 10, "main"))
        .expect_err("metadata symlink must be rejected");
    assert!(
        error.to_string().contains("real directory"),
        "got: {error:#}"
    );
    assert!(!outside_metadata.join("jobs/11111.json").exists());

    let jobs_case = tempfile::tempdir().expect("jobs case");
    let compose = jobs_case.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let metadata_root = metadata_root_for(&compose);
    fs::create_dir(&metadata_root).expect("metadata root");
    let outside_jobs = jobs_case.path().join("outside-jobs");
    fs::create_dir(&outside_jobs).expect("outside jobs");
    symlink(&outside_jobs, jobs_dir_for(&compose)).expect("jobs symlink");
    let error = write_submission_record(&tracked_record(&compose, "22222", 20, "main"))
        .expect_err("jobs symlink must be rejected");
    assert!(
        error.to_string().contains("real directory"),
        "got: {error:#}"
    );
    assert!(!outside_jobs.join("22222.json").exists());
}

#[test]
fn write_submission_record_with_script_bytes_seals_0600_and_validates_script_sha256() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let mut record = tracked_record(&compose, "33333", 30, "main");
    let script_bytes = b"#!/bin/bash\nexport SECRET_TOKEN=topsecret\n";
    record.script_sha256 = Some(crate::job::file_digest::sha256_bytes(script_bytes));
    record.archived_script_path = Some(jobs_dir_for(&compose).join("33333.sbatch"));

    write_submission_record_with_script_bytes(&record, Some(script_bytes))
        .expect("write record with bytes");
    let loaded = load_submission_record(&compose, Some("33333")).expect("reload record");
    let archived = loaded
        .archived_script_path
        .as_ref()
        .expect("archived_script_path populated");
    assert_eq!(fs::read(archived).expect("read archived"), script_bytes);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(archived).expect("meta").permissions().mode() & 0o777;
        assert_eq!(
            mode, 0o600,
            "archived script must be mode 0600, got {mode:o}"
        );
    }

    // Malformed / non-ASCII script_sha256 must be rejected on load.
    let mut bad = loaded;
    bad.job_id = "bad-sha".to_string();
    bad.script_sha256 = Some("éééééééééééé".to_string());
    let bad_path = jobs_dir_for(&compose).join("bad-sha.json");
    crate::job::metadata_io::write_json(&bad_path, &bad).expect("write bad json");
    let err =
        load_submission_record(&compose, Some("bad-sha")).expect_err("invalid sha256 must fail");
    assert!(
        err.to_string().contains("script_sha256"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn validate_job_id_component_rejects_control_characters() {
    let dummy = Path::new("/tmp/jobs");
    assert!(validate_job_id_component("12345", dummy).is_ok());
    assert!(validate_job_id_component("job_12-34.5", dummy).is_ok());
    for bad in ["123\x1b[31m", "123\n456", "123\r456", "123\t456", "123\x00"] {
        assert!(
            validate_job_id_component(bad, dummy).is_err(),
            "control-char job_id {bad:?} must be rejected"
        );
    }
}

#[test]
fn is_regular_file_within_boundary_rejects_dirs_outside_and_fifos() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("archive");
    let outside = tmpdir.path().join("outside");
    fs::create_dir_all(&root).expect("archive");
    fs::create_dir_all(&outside).expect("outside");
    let regular = root.join("ok.json");
    let external = outside.join("secret.json");
    fs::write(&regular, "{}").expect("regular");
    fs::write(&external, "{}").expect("external");

    assert!(is_regular_file_within_boundary(&regular, Some(&root)));
    assert!(is_regular_file_within_boundary(&regular, None));
    assert!(!is_regular_file_within_boundary(&root, Some(&root)));
    assert!(!is_regular_file_within_boundary(&external, Some(&root)));

    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::symlink;

        let escape = root.join("escape.json");
        symlink(&external, &escape).expect("escape symlink");
        assert!(!is_regular_file_within_boundary(&escape, Some(&root)));

        let fifo = root.join("pipe.jsonl");
        let c_path = CString::new(fifo.as_os_str().as_bytes()).expect("cstring");
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo");
        assert!(
            !is_regular_file_within_boundary(&fifo, Some(&root)),
            "FIFO must be rejected without opening"
        );
        assert!(!is_regular_file_within_boundary(&fifo, None));
    }
}

#[cfg(unix)]
#[test]
fn rebase_archive_record_rejects_escaping_compose_symlink_and_resolves_resume_symlinks() {
    use std::os::unix::fs::symlink;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let archive = tmpdir.path().join("archive");
    let outside = tmpdir.path().join("outside.yaml");
    fs::create_dir_all(archive.join(".hpc-compose/jobs")).expect("jobs");
    fs::write(&outside, "secret: true\n").expect("outside");
    symlink(&outside, archive.join("compose.yaml")).expect("escaping compose");
    let rec = tracked_record(&archive.join("compose.yaml"), "7001", 100, "main");
    crate::job::metadata_io::write_json(&archive.join(".hpc-compose/jobs/7001.json"), &rec)
        .expect("write rec");
    let err = load_submission_record_from_archive_root(&archive, Some("7001"))
        .expect_err("escaping compose.yaml symlink must fail archive load");
    assert!(
        err.to_string().contains("escapes archive root"),
        "unexpected err: {err:#}"
    );

    // Valid resume-layout symlink resolves directly to the real file under attempts/1/.
    let job_root = tmpdir.path().join("resumed-job");
    let attempt1 = job_root.join("attempts/1");
    fs::create_dir_all(&attempt1).expect("attempt1");
    let real_events = attempt1.join("events.jsonl");
    fs::write(
        &real_events,
        "{\"seq\":1,\"ts_unix\":1,\"kind\":\"job.started\"}\n",
    )
    .expect("events");
    symlink("attempts/1/events.jsonl", job_root.join("events.jsonl")).expect("latest link");
    let resolved = latest_or_attempt_child_bounded(&job_root, None, "events.jsonl");
    assert_eq!(
        resolved,
        fs::canonicalize(&real_events).expect("canon real events")
    );
    assert!(
        !fs::symlink_metadata(&resolved)
            .expect("meta")
            .file_type()
            .is_symlink()
    );
}

#[test]
fn record_persist_script_sealing_overlays_scan_and_protected_image_paths_cover_edge_cases() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    fs::create_dir(root.join(".git")).expect("git root");
    let compose = root.join("compose.yaml");
    let overlay = root.join("overlay.yaml");
    let cache_dir = root.join("cache");
    let runtime_override = root.join("custom-runtime");
    fs::write(
        &compose,
        format!(
            "name: rec-test\nruntime:\n  backend: host\nslurm:\n  cache_dir: {}\n  runtime_root: {}\nservices:\n  app:\n    command: [\"true\"]\n",
            cache_dir.display(),
            runtime_override.display()
        ),
    )
    .expect("write compose");
    fs::write(
        &overlay,
        "services:\n  app:\n    command: [\"echo\", \"overlay\"]\n",
    )
    .expect("write overlay");

    assert!(latest_run_record_path_for(&compose).ends_with("latest-run.json"));
    assert!(latest_notebook_record_path_for(&compose).ends_with("latest-notebook.json"));

    let spec = ComposeSpec::load(&compose).expect("load spec");
    let plan = crate::planner::build_plan(&compose, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
    let script_path = root.join("job.sbatch");
    fs::write(&script_path, "#!/bin/bash\necho hello\n").expect("write script");

    // persist_submission_record computes script_sha256 from script_path and seals archived .sbatch.
    let persisted = persist_submission_record(&compose, root, &script_path, &runtime_plan, "6101")
        .expect("persist");
    assert!(persisted.script_sha256.is_some());
    assert_eq!(
        persisted.runtime_root.as_deref(),
        Some(runtime_override.as_path())
    );
    let archived = persisted
        .archived_script_path
        .as_ref()
        .expect("archived script path");
    assert!(archived.is_file());
    // Idempotent rewrite of identical canonical record succeeds.
    write_submission_record(&persisted).expect("idempotent rewrite");

    // build_submission_record_with_options preserves overlay_files and load_recorded_spec loads both.
    let opts = crate::job::model::SubmissionRecordBuildOptions {
        overlay_files: vec![overlay.clone()],
        ..Default::default()
    };
    let with_overlay = build_submission_record_with_options(
        &compose,
        root,
        &script_path,
        &runtime_plan,
        "6102",
        &opts,
    )
    .expect("build with options");
    assert_eq!(with_overlay.overlay_files.len(), 1);
    let merged_spec = load_recorded_spec(&compose, &with_overlay).expect("load recorded spec");
    assert!(merged_spec.services.contains_key("app"));

    // Corrupt sibling record in jobs/ is warned past by scan_job_records.
    fs::write(jobs_dir_for(&compose).join("corrupt.json"), "{broken").expect("write corrupt");
    let scanned = scan_job_records(&compose).expect("scan_job_records tolerates corrupt");
    assert_eq!(scanned.len(), 1);
    assert_eq!(scanned[0].job_id, "6101");
    fs::remove_file(jobs_dir_for(&compose).join("corrupt.json")).expect("rm corrupt");

    // protected_image_paths: collects sibling cached_artifacts, absolute provenance image_refs,
    // and legacy sibling same-cache fallback; rejects modified or missing target.
    let mut r_main = tracked_record(&compose, "6110", 10, "main");
    r_main.cache_dir = cache_dir.clone();
    r_main.cached_artifacts = vec![cache_dir.join("main.sqsh")];
    r_main.provenance = Some(crate::job::provenance::JobProvenance {
        tool_version: "0.5.4".into(),
        git: None,
        image_refs: BTreeMap::from([
            ("local".into(), "/shared/local-base.sqsh".into()),
            ("remote".into(), "docker://python:3.12".into()),
        ]),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: None,
        service_wraps: BTreeMap::new(),
    });
    let mut r_sibling = tracked_record(&compose, "6111", 20, "main");
    r_sibling.cache_dir = cache_dir.clone();
    r_sibling.cached_artifacts = vec![cache_dir.join("sib.sqsh")];
    // r_sibling has provenance: None (legacy) with same cache_dir -> also protects r_main.cached_artifacts.
    write_submission_record(&r_main).expect("write r_main");
    write_submission_record(&r_sibling).expect("write r_sibling");
    let protected = protected_image_paths(&r_main).expect("protected paths");
    assert!(protected.contains(&cache_dir.join("sib.sqsh")));
    assert!(protected.contains(&PathBuf::from("/shared/local-base.sqsh")));
    assert!(!protected.contains(&PathBuf::from("docker://python:3.12")));
    assert!(protected.contains(&cache_dir.join("main.sqsh")));

    let mut mutated = r_main.clone();
    mutated.submitted_at += 5;
    assert!(
        protected_image_paths(&mutated)
            .expect_err("mutated record must fail cache purge")
            .to_string()
            .contains("changed during teardown")
    );
    let untracked = tracked_record(&compose, "6999", 99, "main");
    assert!(
        protected_image_paths(&untracked)
            .expect_err("untracked record must fail cache purge")
            .to_string()
            .contains("is no longer tracked")
    );

    // remove_submission_record removes managed batch log and archived script; missing record fails.
    let managed_log = persisted.batch_log.clone();
    fs::create_dir_all(managed_log.parent().expect("log parent")).expect("mkdir log parent");
    fs::write(&managed_log, "batch log").expect("write batch log");
    remove_submission_record(&persisted).expect("remove persisted");
    assert!(!managed_log.exists());
    assert!(!archived.exists());
    assert!(
        remove_submission_record(&persisted)
            .expect_err("removing already-deleted record must fail")
            .to_string()
            .contains("missing or is not a regular file")
    );

    // Non-regular file (directory) at canonical record path fails write_submission_record.
    let dir_rec = tracked_record(&compose, "6120", 30, "main");
    fs::create_dir_all(jobs_dir_for(&compose).join("6120.json")).expect("mkdir dir record");
    assert!(
        write_submission_record(&dir_rec)
            .expect_err("directory at record path must fail")
            .to_string()
            .contains("not a regular file")
    );
    fs::remove_dir(jobs_dir_for(&compose).join("6120.json")).expect("rm dir record");

    // load_submission_record_optional(None) degrades to None when metadata root is broken.
    let broken_dir = root.join("broken-proj");
    fs::create_dir_all(&broken_dir).expect("mkdir broken");
    let broken_compose = broken_dir.join("compose.yaml");
    fs::write(&broken_compose, "services: {}\n").expect("write broken compose");
    // Place a regular file where `.hpc-compose` dir should be -> managed_directory_exists errors -> None.
    fs::write(metadata_root_for(&broken_compose), b"not-a-dir").expect("file as meta root");
    assert!(load_submission_record_optional(&broken_compose, None).is_none());
}

#[test]
fn validation_location_locks_attempts_and_bounded_paths_cover_edge_cases() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let compose = root.join("proj/compose.yaml");
    let other_compose = root.join("other/compose.yaml");
    fs::create_dir_all(compose.parent().expect("proj")).expect("mkdir proj");
    fs::create_dir_all(other_compose.parent().expect("other")).expect("mkdir other");
    let meta = metadata_root_for(&compose);
    let jobs = jobs_dir_for(&compose);
    fs::create_dir_all(&jobs).expect("mkdir jobs");

    // 1. MetadataRootMismatch, wrong job filename, and unowned managed batch_log.
    let other_rec = tracked_record(&other_compose, "701", 10, "main");
    let err = validate_submission_record_location(&other_rec, &jobs.join("701.json"), &meta, true)
        .expect_err("metadata root mismatch");
    assert!(
        err.downcast_ref::<SubmissionRecordLocationError>()
            .is_some_and(|e| matches!(
                e,
                SubmissionRecordLocationError::MetadataRootMismatch { .. }
            ))
    );

    let rec = tracked_record(&compose, "701", 10, "main");
    assert!(
        validate_submission_record_location(&rec, &jobs.join("wrong.json"), &meta, true)
            .expect_err("wrong filename")
            .to_string()
            .contains("tracked filename must be")
    );

    let mut bad_batch = rec.clone();
    bad_batch.batch_log_managed = true;
    bad_batch.batch_log = root.join("elsewhere.out");
    assert!(
        validate_submission_record_location(&bad_batch, &jobs.join("701.json"), &meta, true)
            .expect_err("bad managed batch log")
            .to_string()
            .contains("marks batch log")
    );

    // 2. lock_latest_pointer and lock_latest_index reject non-regular lock paths (directory).
    let latest_path = latest_record_path_for(&compose);
    let latest_lock = latest_pointer_lock_path(&latest_path);
    fs::create_dir_all(&latest_lock).expect("dir as latest lock");
    assert!(
        lock_latest_pointer(&latest_path)
            .expect_err("dir lock must fail")
            .to_string()
            .contains("not a regular file")
    );
    fs::remove_dir(&latest_lock).expect("rm dir lock");

    let idx_lock = meta.join(format!("{LATEST_INDEX_FILE_NAME}.lock"));
    fs::create_dir_all(&idx_lock).expect("dir as index lock");
    assert!(
        lock_latest_index(&meta)
            .expect_err("dir index lock must fail")
            .to_string()
            .contains("not a regular file")
    );
    fs::remove_dir(&idx_lock).expect("rm dir index lock");

    // 3. log_dir_for_record (empty vs populated service_logs), active_job_runtime_dir_for_record,
    //    attempt_events_path_for_record_bounded, and *_bounded helpers.
    let job_root = runtime_job_root_for_record(&rec);
    assert_eq!(log_dir_for_record(&rec), job_root.join("logs"));
    let mut with_log = rec.clone();
    with_log
        .service_logs
        .insert("api".into(), root.join("custom-logs/api.log"));
    assert_eq!(log_dir_for_record(&with_log), root.join("custom-logs"));

    assert_eq!(active_job_runtime_dir_for_record(&rec), job_root);
    assert_eq!(
        attempt_events_path_for_record_bounded(&rec, 2, Some(root)),
        None
    );

    let attempts = job_root.join("attempts");
    fs::create_dir_all(attempts.join("not-a-number")).expect("mkdir non-num");
    fs::create_dir_all(attempts.join("1")).expect("mkdir att 1");
    fs::create_dir_all(attempts.join("3")).expect("mkdir att 3");
    let att3_events = attempts.join("3/events.jsonl");
    fs::write(&att3_events, "{}\n").expect("write att3 events");
    assert_eq!(active_job_runtime_dir_for_record(&rec), attempts.join("3"));
    assert_eq!(
        attempt_events_path_for_record_bounded(&rec, 3, Some(root)),
        Some(att3_events)
    );
    assert_eq!(
        attempt_events_path_for_record_bounded(&rec, 3, Some(&root.join("other"))),
        None
    );
    assert_eq!(
        state_path_for_record_bounded(&rec, Some(root)),
        attempts.join("3/state.json")
    );
    assert_eq!(
        events_path_for_record_bounded(&rec, Some(root)),
        attempts.join("3/events.jsonl")
    );
    assert_eq!(
        app_metrics_path_for_record_bounded(&rec, Some(root)),
        attempts.join("3/app_metrics.jsonl")
    );

    // 4. Direct symlink escaping archive boundary with NO attempts returns sentinel;
    //    broken direct symlink falls back to highest numeric attempt.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        // Broken direct symlink falls back to attempts/3/state.json.
        symlink("/nonexistent/moved/state.json", job_root.join("state.json")).expect("broken");
        assert_eq!(
            latest_or_attempt_child_bounded(&job_root, Some(root), "state.json"),
            attempts.join("3/state.json")
        );

        // Escaping direct symlink with no attempts returns `.outside-archive-state.json`.
        let solo_root = root.join("proj/.hpc-compose/702");
        fs::create_dir_all(&solo_root).expect("mkdir solo");
        let outside = tmp.path().join("outside-secret.json");
        fs::write(&outside, "{}").expect("outside");
        symlink(&outside, solo_root.join("state.json")).expect("escaping direct");
        assert_eq!(
            latest_or_attempt_child_bounded(&solo_root, Some(&root.join("proj")), "state.json"),
            solo_root.join(".outside-archive-state.json")
        );

        // Escaping attempts/ symlink causes latest_attempt_dir to return None.
        let esc_attempts_root = root.join("proj/.hpc-compose/703");
        fs::create_dir_all(&esc_attempts_root).expect("mkdir 703");
        let ext_attempts = tmp.path().join("ext-attempts");
        fs::create_dir_all(ext_attempts.join("5")).expect("mkdir ext 5");
        symlink(&ext_attempts, esc_attempts_root.join("attempts")).expect("escaping attempts");
        assert_eq!(
            latest_attempt_dir(&esc_attempts_root, Some(&root.join("proj"))),
            None
        );

        // validate_owned_removal_parents rejects a symlinked managed batch log parent.
        let mut sym_batch_rec = tracked_record(&compose, "704", 10, "main");
        sym_batch_rec.batch_log_managed = true;
        sym_batch_rec.batch_log = root.join("proj/.hpc-compose/logs/hpc-compose-704.out");
        let ext_logs = tmp.path().join("ext-logs");
        fs::create_dir_all(&ext_logs).expect("ext logs");
        symlink(&ext_logs, root.join("proj/.hpc-compose/logs")).expect("sym logs");
        assert!(
            validate_owned_removal_parents(&sym_batch_rec, &jobs.join("704.json"))
                .expect_err("symlinked batch log parent must fail")
                .to_string()
                .contains("batch log parent")
        );
    }
}
